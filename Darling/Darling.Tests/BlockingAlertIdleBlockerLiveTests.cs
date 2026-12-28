/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so it is not [Collection("live-postgres")]. */

/// <summary>#13880: the blocking alert's card, from the stored rows through the alert read, names a head blocker that is asleep with an open transaction.</summary>
public sealed class BlockingAlertIdleBlockerLiveTests
{
    private const string StateLabel = "Blocker State";
    private const string Report = "blocked_process_reports";
    private const string Snapshot = "dmv_blocking_snapshots";
    private const int ServerId = -138801;
    private const int OtherServerId = -138802;

    private static readonly DateTime Now = new(DateTime.UtcNow.Ticks / TimeSpan.TicksPerMinute * TimeSpan.TicksPerMinute, DateTimeKind.Unspecified);

    /// <summary>The head blocker 87 slept with one open transaction. "both" is a report without the count, whose snapshot twin has it.
    /// "split" is the same with the end on the report only.</summary>
    [Theory]
    [InlineData("report")]
    [InlineData("snapshot")]
    [InlineData("both")]
    [InlineData("split")]
    public async Task AnAsleepBlockerWithAnOpenTransaction_IsNamedOnTheCard(string source)
    {
        await using var scratch = await CreateStoreAsync();
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedClockAsync(postgres);
        var at = Now.AddMinutes(-5);
        if (source != "snapshot") await SeedAsync(postgres, Report, at, 101, 87, "sleeping", source is "both" or "split" ? null : 1);
        if (source != "report") await SeedAsync(postgres, Snapshot, at, 101, 87, "sleeping", 1, hasEnd: source != "split");

        var card = await CardAsync(postgres);

        var fields = card.Details[0].Fields;
        var state = Assert.Single(fields, f => f.Label == StateLabel).Value;
        Assert.Equal(fields.FindIndex(f => f.Label == "Blocking Query") + 1, fields.FindIndex(f => f.Label == StateLabel));
        Assert.Contains("87", state, StringComparison.Ordinal);
        Assert.Contains("1 open transaction", state, StringComparison.Ordinal);
        /* Stored on the server's clock, five hours behind UTC. */
        Assert.Contains(at.AddMinutes(-1).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture), state, StringComparison.Ordinal);
        Assert.Contains(Assert.Single(card.Incidents!).DetailFields!, f => f.Label == StateLabel && f.Value == state);
    }

    /// <summary>The last case is an incident of two events: 87 slept at the older one and runs at the newest.</summary>
    [Theory]
    [InlineData("running", 1, false)]
    [InlineData("sleeping", 0, false)]
    [InlineData("running", 1, true)]
    public async Task ABlockerThatRunsOrHoldsNoTransaction_GetsNoStateField(string status, int openTransactions, bool sleptBefore)
    {
        await using var scratch = await CreateStoreAsync();
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedClockAsync(postgres);
        await SeedAsync(postgres, Report, Now.AddMinutes(-2), 101, 87, status, openTransactions);
        if (sleptBefore) await SeedAsync(postgres, Report, Now.AddMinutes(-10), 101, 87, "sleeping", 1);

        var card = await CardAsync(postgres);

        Assert.Equal(sleptBefore ? 2 : 1, Assert.Single(card.Incidents!).OccurrenceCount);
        Assert.DoesNotContain(card.Details.SelectMany(d => d.Fields), f => f.Label == StateLabel);
    }

    /// <summary>87 (asleep) blocks 101, and 101 blocks 102. The report of the second pair is written a few milliseconds later.
    /// The incident keeps the dedup key it has when no row carries the facts.</summary>
    [Fact]
    public async Task AChainOfThree_NamesTheAsleepHead_AndKeepsItsDedupKey()
    {
        await using var scratch = await CreateStoreAsync();
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedClockAsync(postgres);
        var at = Now.AddMinutes(-5);
        await SeedAsync(postgres, Report, at, 101, 87, "sleeping", 1);
        await SeedAsync(postgres, Report, at.AddMilliseconds(10), 102, 101, "suspended", 1);
        await SeedAsync(postgres, Report, at, 101, 87, null, null, OtherServerId);

        var card = await CardAsync(postgres);
        var bare = await CardAsync(postgres, OtherServerId);

        Assert.Contains("87", Assert.Single(card.Details[0].Fields, f => f.Label == StateLabel).Value, StringComparison.Ordinal);
        Assert.DoesNotContain(bare.Details.SelectMany(d => d.Fields), f => f.Label == StateLabel);
        Assert.Equal(Assert.Single(bare.Incidents!).DedupKey, Assert.Single(card.Incidents!).DedupKey);
    }

    /// <summary>87 (asleep or not) blocks 101 in a report. The second sample is 40 seconds later in the same minute: the same pair in a snapshot, or
    /// 101 with a lock of its own after 87 let go.</summary>
    [Theory]
    [InlineData("sleeping", Report, 102, 101, "running", false)]
    [InlineData("sleeping", Snapshot, 101, 87, "running", false)]
    [InlineData("running", Snapshot, 101, 87, "sleeping", true)]
    public async Task TheNewestSampleOfTheMinute_DecidesTheState(
        string firstStatus, string laterTable, int laterBlocked, int laterBlocking, string laterStatus, bool named)
    {
        await using var scratch = await CreateStoreAsync();
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedClockAsync(postgres);
        var at = Now.AddMinutes(-5);
        await SeedAsync(postgres, Report, at.AddSeconds(5), 101, 87, firstStatus, 1);
        await SeedAsync(postgres, laterTable, at.AddSeconds(45), laterBlocked, laterBlocking, laterStatus, 1);

        var card = await CardAsync(postgres);

        Assert.Single(card.Incidents!);
        var states = card.Details[0].Fields.Where(f => f.Label == StateLabel).ToList();
        Assert.Equal(named ? 1 : 0, states.Count);
        Assert.All(states, f => Assert.Contains("87", f.Value, StringComparison.Ordinal));
    }

    /// <summary>87 runs in a report and sleeps in a snapshot of the same pair. The card shows the report's statement, so it is called the
    /// session's own only when the snapshot saw the same text. At one time, the asleep sample decides.</summary>
    [Theory]
    [InlineData("SELECT DB_NAME()", 45, true)]
    [InlineData("UPDATE dbo.Orders SET b = 2", 45, false)]
    [InlineData("SELECT DB_NAME()", 5, true)]
    public async Task TheQueryIsCalledTheAsleepSessionsOwn_OnlyWhenItIs(string snapshotSql, int snapshotSecond, bool own)
    {
        await using var scratch = await CreateStoreAsync();
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedClockAsync(postgres);
        var at = Now.AddMinutes(-5);
        await SeedAsync(postgres, Report, at.AddSeconds(5), 101, 87, "running", 1);
        await SeedAsync(postgres, Snapshot, at.AddSeconds(snapshotSecond), 101, 87, "sleeping", 1, blockingSql: snapshotSql);

        var card = await CardAsync(postgres);

        var state = Assert.Single(card.Details[0].Fields, f => f.Label == StateLabel).Value;
        Assert.Equal(own, state.Contains(BlockingIncidentGrouper.QueryIsFromItsLastBatch, StringComparison.Ordinal));
    }

    /// <summary>The waits and the state do not depend on the server's clock, only the time does.</summary>
    [Fact]
    public async Task AFailedClockRead_LeavesOutTheTimeOnly()
    {
        await using var scratch = await CreateStoreAsync();
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedClockAsync(postgres);
        await SeedAsync(postgres, Report, Now.AddMinutes(-5), 101, 87, "sleeping", 1);
        await ExecAsync(postgres, "ALTER TABLE server_properties RENAME COLUMN utc_offset_minutes TO utc_offset_minutes_gone");

        var card = await CardAsync(postgres);

        var state = Assert.Single(card.Details[0].Fields, f => f.Label == StateLabel).Value;
        Assert.Contains("87", state, StringComparison.Ordinal);
        Assert.DoesNotContain("UTC", state, StringComparison.Ordinal);
    }

    private static async Task<ScratchPostgres> CreateStoreAsync()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the idle blocker alert tests (they mint their own scratch database).");
        return await ScratchPostgres.CreateAsync(connectionString!, TestContext.Current.CancellationToken);
    }

    private static async Task<AlertContext> CardAsync(NpgsqlDataSource postgres, int serverId = ServerId)
    {
        var rows = await new DarlingAlertReadAdapter(postgres).GetRecentBlockedProcessReportsAsync(
            serverId.ToString(CultureInfo.InvariantCulture), hoursBack: 1, TestContext.Current.CancellationToken);
        return AlertContextBuilders.BuildBlockingContext("TestSrv", rows, [])!;
    }

    private static Task SeedClockAsync(NpgsqlDataSource postgres) => ExecAsync(postgres,
        "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, 'TestSrv', -300)",
        CollectionIdGenerator.Next(), Now.AddMinutes(-30), ServerId);

    private static Task SeedAsync(
        NpgsqlDataSource postgres, string table, DateTime at, int blocked, int blocking, string? status, int? openTransactions, int serverId = ServerId, bool hasEnd = true, string blockingSql = "SELECT DB_NAME()") =>
        ExecAsync(postgres, $"INSERT INTO {table} ({(table == Report ? "blocked_report_id" : "collection_id")}, collection_time, server_id, server_name, event_time, database_name, "
            + "blocked_spid, blocking_spid, wait_time_ms, lock_mode, contentious_object, blocked_sql_text, blocking_sql_text, blocking_status, blocking_open_transaction_count, "
            + (table == Report ? "blocking_last_batch_completed" : "blocking_last_request_end_time")
            + ") VALUES ($1, $2, $3, 'TestSrv', $2, 'Shop', $4, $5, 20000, 'X', 'Shop.dbo.Orders', 'UPDATE dbo.Orders SET a = 1', $9, $6, $7, $8)",
            CollectionIdGenerator.Next(), at, serverId, blocked, blocking, status, openTransactions, status is null || !hasEnd ? (DateTime?)null : at.AddMinutes(-301), blockingSql);

    private static async Task ExecAsync(NpgsqlDataSource postgres, string sql, params object?[] values)
    {
        await using var command = postgres.CreateCommand(sql);
        foreach (var value in values) command.Parameters.AddWithValue(value ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
