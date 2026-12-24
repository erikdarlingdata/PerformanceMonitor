/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12050: the hourly rollup of <c>pg_statement_stats</c> keyed by the statement fingerprint, and the PostgreSQL arm of
/// <c>get_query_fleet_summary</c> that reads it. The text rows go in through the real batch write
/// (<see cref="PgStatementText.WriteFetchAsync"/>), the hours through the real builder.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementFingerprintHourlyLiveTests
{
    private static readonly DateTime H = new(2026, 11, 18, 3, 0, 0, DateTimeKind.Unspecified);

    private const string Shared = "SELECT a FROM t WHERE id = $1";

    private static string Sha256(string text) => Fingerprints.Uuid(text);

    private static long _collectionId;

    private static async Task SeedServersAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await ExecAsync(c, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (1, 'pg-a', 'Alpha', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (2, 'pg-b', 'Beta',  TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
    }

    private static Task WriteTextAsync(NpgsqlDataSource postgres, int serverId, long[] ids, string[] texts, DateTime at, CancellationToken ct) =>
        PgStatementText.WriteFetchAsync(postgres, serverId, ids, texts, new string?[ids.Length], new string?[ids.Length], at, 120, ct);

    /// <summary>One stored sample: the cumulative calls, and the delta the collector stored for the interval that ended at it.</summary>
    private static Task StatAsync(NpgsqlConnection c, int serverId, long queryId, long databaseId, string databaseName, DateTime at, long calls, long deltaCalls, long deltaMs, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
VALUES ({System.Threading.Interlocked.Increment(ref _collectionId)}, '{at:yyyy-MM-dd HH:mm:ss}', {serverId}, 'pg-{serverId}', {queryId}, {databaseId}, 10, TRUE, {calls}, {deltaMs}, {deltaCalls},
        {deltaCalls}, {deltaMs}, {deltaCalls}, '{databaseName}')"), ct);

    private static Task BuildAsync(NpgsqlConnection c, int serverId, DateTime hour, CancellationToken ct) =>
        PgStatementFingerprintHourlyBuilder.BuildHoursAsync(c, serverId, [hour], hour, hour.AddHours(1), ct);

    private static async Task<JsonElement> FleetAsync(NpgsqlDataSource postgres, string fingerprint, string asOf, CancellationToken ct)
    {
        var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, fingerprint, 24, asOf, 50, null, ct);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    [Fact]
    public async Task TheSameStatementOnTwoDatabasesAndTwoServers_GroupsToOneFingerprint_AndAnUnbuiltHourIsReadFromRawRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* Server 1 runs the statement under two query ids (databases 5 and 6), server 2 under a third. Another statement runs beside them. */
        await WriteTextAsync(postgres, 1, [101, 102, 103], [Shared, Shared, "SELECT b FROM t WHERE id = $1"], H, ct);
        await WriteTextAsync(postgres, 2, [201], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(40), 25, 15, 150, ct);
        await StatAsync(store, 1, 102, 6, "tenant_b", H.AddMinutes(20), 7, 7, 70, ct);
        await StatAsync(store, 1, 103, 5, "tenant_a", H.AddMinutes(20), 99, 99, 990, ct);
        await StatAsync(store, 2, 201, 5, "tenant_a", H.AddMinutes(30), 4, 4, 40, ct);
        await BuildAsync(store, 1, H, ct);
        await BuildAsync(store, 2, H, ct);

        /* An hour the tick has not built: its rows are read from the raw table. */
        await StatAsync(store, 2, 201, 5, "tenant_a", H.AddHours(1).AddMinutes(20), 9, 5, 50, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        Assert.Equal(2, answer.GetProperty("server_count").GetInt32());
        Assert.Equal(3, answer.GetProperty("database_count").GetInt32());
        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        Assert.Equal(3, entries.Count);
        long Calls(string server, string database) =>
            entries.Single(e => e.GetProperty("server_name").GetString() == server && e.GetProperty("database_name").GetString() == database).GetProperty("execution_count").GetInt64();
        Assert.Equal(25, Calls("pg-a", "tenant_a"));
        Assert.Equal(7, Calls("pg-a", "tenant_b"));
        Assert.Equal(9, Calls("pg-b", "tenant_a"));
        Assert.Equal(250, entries.Single(e => e.GetProperty("server_name").GetString() == "pg-a" && e.GetProperty("database_name").GetString() == "tenant_a").GetProperty("cpu_ms").GetInt64());
        Assert.Equal(0, answer.GetProperty("withheld").GetProperty("execution_count").GetInt64());
    }

    [Fact]
    public async Task AWithheldStatement_IsNotAnEntry_AndIsCountedInTheWithheldTotal()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* 301 is the shared placeholder text, 302 has no stored text yet. Neither has a fingerprint. */
        await WriteTextAsync(postgres, 1, [101, 301], [Shared, PgSensitiveStatementFilter.PlaceholderText], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        await StatAsync(store, 1, 301, 5, "tenant_a", H.AddMinutes(11), 6, 6, 60, ct);
        await StatAsync(store, 1, 302, 6, "tenant_b", H.AddMinutes(12), 3, 3, 30, ct);
        await BuildAsync(store, 1, H, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        Assert.Single(entries);
        Assert.Equal(10, entries[0].GetProperty("execution_count").GetInt64());
        Assert.Equal(9, answer.GetProperty("withheld").GetProperty("execution_count").GetInt64());
        Assert.Equal(90, answer.GetProperty("withheld").GetProperty("total_exec_time_ms").GetInt64());

        /* A fingerprint nothing ran under is empty, and still says what the window holds without one. */
        var none = JsonDocument.Parse(await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Sha256("SELECT 1"), 24, "2026-11-18T04:30:00Z", 50, null, ct)).RootElement;
        Assert.Equal("empty", none.GetProperty("status").GetString());
        Assert.Contains("9 execution(s)", none.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// #12050: the first fill builds one server at a time, oldest hour first. A server with no state row is read from its raw rows for the whole
    /// window, so a statement that runs on it is not missing from the answer, and the answer counts the servers not built yet.
    /// </summary>
    [Fact]
    public async Task AServerTheFirstFillHasNotReached_IsReadFromItsRawRows_AndCounted()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await WriteTextAsync(postgres, 2, [201], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        await StatAsync(store, 2, 201, 5, "tenant_b", H.AddMinutes(20), 6, 6, 60, ct);
        await StatAsync(store, 2, 201, 5, "tenant_b", H.AddHours(1).AddMinutes(20), 9, 3, 30, ct);
        /* Server 1 is built. Server 2 has no state row yet. */
        await BuildAsync(store, 1, H, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        Assert.Equal(2, answer.GetProperty("server_count").GetInt32());
        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        Assert.Equal(10, entries.Single(e => e.GetProperty("server_name").GetString() == "pg-a").GetProperty("execution_count").GetInt64());
        Assert.Equal(9, entries.Single(e => e.GetProperty("server_name").GetString() == "pg-b").GetProperty("execution_count").GetInt64());
        Assert.Equal(1, answer.GetProperty("servers_rollup_not_built").GetInt32());

        /* Once its first hour is built the count is 0 and the entry is the same. */
        await BuildAsync(store, 2, H, ct);
        var built = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);
        Assert.Equal(0, built.GetProperty("servers_rollup_not_built").GetInt32());
        Assert.Equal(9, built.GetProperty("servers").EnumerateArray().Single(e => e.GetProperty("server_name").GetString() == "pg-b").GetProperty("execution_count").GetInt64());
    }

    /// <summary>#12050: with no hour built anywhere nothing was read from the rollup, so an unknown fingerprint is not a true negative: unavailable, not empty.</summary>
    [Fact]
    public async Task AnUnknownFingerprint_WithNoHourBuiltYet_IsUnavailable_NotEmpty()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);

        var answer = await FleetAsync(postgres, Sha256("SELECT 1"), "2026-11-18T04:30:00Z", ct);

        Assert.Equal("unavailable", answer.GetProperty("status").GetString());
    }

    [Fact]
    public async Task ACounterReset_AddsOnlyTheDeltaTheCollectorStored()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 1000, 20, 200, ct);
        /* The statistics were reset: the cumulative count fell from 1000 to 12. The collector dated the reset and credited the whole accrual (delta = calls). */
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(20), 12, 12, 120, ct);
        /* An interval it could not measure is stored with a delta of 0 and adds nothing, whatever its cumulative figure says. */
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(30), 900, 0, 0, ct);
        await BuildAsync(store, 1, H, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        var entry = answer.GetProperty("servers").EnumerateArray().Single();
        Assert.Equal(32, entry.GetProperty("execution_count").GetInt64());
        Assert.Equal(320, entry.GetProperty("cpu_ms").GetInt64());
    }

    [Fact]
    public async Task ATextThatArrivesAfterTheHourWasBuilt_MovesItsRowsFromWithheldToTheFingerprint_AtTheNextTick()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* Another statement's text is stored and the stamp has run, so the server has its done key and its older hours are built on the first tick (#12181). */
        await WriteTextAsync(postgres, 1, [999], ["SELECT 1"], H, ct);
        await StampStoredTextAsync(postgres, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        var tickOne = H.AddHours(2).AddMinutes(10);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, tickOne, NullLogger.Instance, ct);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NOT NULL", ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));

        /* The hourly text fetch stores the text, and the next tick rebuilds the hours it still covers. */
        await WriteTextAsync(postgres, 1, [101], [Shared], tickOne, ct);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, tickOne.AddHours(1), NullLogger.Instance, ct);

        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint = '" + Sha256(Shared) + "'", ct));
    }

    /* The first-fill tests: server 1 has one raw row in each of the 30 hours before the tick (calls 2, 20 ms), plus one in the open hour. */
    private static readonly DateTime Now = new(2026, 11, 18, 12, 20, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Ceiling = new(2026, 11, 18, 12, 0, 0, DateTimeKind.Unspecified);
    private const string AsOf = "2026-11-18T12:20:00Z";

    private static async Task SeedThirtyHoursAsync(NpgsqlConnection store, NpgsqlDataSource postgres, CancellationToken ct)
    {
        await SeedServersAsync(store, ct);
        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await StampStoredTextAsync(postgres, ct);
        await ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
SELECT 1000000 + g, '{Ceiling:yyyy-MM-dd HH:mm:ss}'::timestamp - make_interval(hours => g) + interval '10 minutes', 1, 'pg-1', 101, 5, 10, TRUE, 2 * g, 20, 2, 2, 20, 2, 'tenant_a'
FROM generate_series(1, 30) AS g"), ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", Ceiling.AddMinutes(10), 99, 2, 20, ct);
    }

    /// <summary>A budget that lets <paramref name="batches"/> builds start: the tick asks the clock once before each.</summary>
    private static Func<TimeSpan> BudgetOf(int batches)
    {
        var asked = 0;
        return () => ++asked <= batches ? TimeSpan.Zero : PgStatementFingerprintHourlyBuilder.TickBudget;
    }

    private static async Task<(DateTime First, DateTime Through)> BlockAsync(NpgsqlConnection store, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT first_hour, built_through FROM collect.pg_statement_fingerprint_hourly_state WHERE server_id = 1", store);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the tick wrote no state row");
        return (reader.GetDateTime(0), reader.GetDateTime(1));
    }

    /// <summary>Every hour of the block holds exactly the raw calls, and no hour below the block holds a row: the watermark never claims an unbuilt hour.</summary>
    private static async Task AssertBlockIsHonestAsync(NpgsqlConnection store, DateTime first, DateTime through, CancellationToken ct)
    {
        var raw = new Dictionary<DateTime, long>();
        await using (var command = new NpgsqlCommand("SELECT date_trunc('hour', collection_time), sum(delta_calls)::bigint FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time < $1 GROUP BY 1", store))
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = through });
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                raw[reader.GetDateTime(0)] = reader.GetInt64(1);
            }
        }

        var rolled = new Dictionary<DateTime, long>();
        await using (var command = new NpgsqlCommand("SELECT hour_start, sum(calls)::bigint FROM collect.pg_statement_fingerprint_hourly WHERE server_id = 1 GROUP BY 1", store))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rolled[reader.GetDateTime(0)] = reader.GetInt64(1);
            }
        }

        for (var hour = first; hour < through; hour = hour.AddHours(1))
        {
            Assert.Equal(raw.GetValueOrDefault(hour), rolled.GetValueOrDefault(hour));
        }

        Assert.DoesNotContain(rolled.Keys, hour => hour < first || hour >= through);
    }

    /// <summary>
    /// #12050: the first fill builds the newest hours first, so a tick that ends early leaves the recent hours usable. The state row is the block
    /// [first_hour, built_through) and a restart (a new tick) extends it at its edges, so no hour the block claims is unbuilt and none is counted twice.
    /// </summary>
    [Fact]
    public async Task TheFirstFill_BuildsTheNewestHoursFirst_AndAResumedFillLeavesNoGapAndNoDoubleCount()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);

        /* Tick one stops after 6 builds: the newest closed hour, then 5 older ones. */
        var first = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, BudgetOf(6), ct);
        Assert.Equal(6, first.Built);
        Assert.True(first.Deferred > 0);
        var (firstHour, through) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling, through);
        Assert.Equal(Ceiling.AddHours(-6), firstHour);
        await AssertBlockIsHonestAsync(store, firstHour, through, ct);

        /* A restart: the next tick builds the span it rebuilds, then goes on back from the block's first hour. */
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, BudgetOf(5), ct);
        var (resumedFirst, resumedThrough) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling, resumedThrough);
        Assert.True(resumedFirst < firstHour);
        await AssertBlockIsHonestAsync(store, resumedFirst, resumedThrough, ct);

        /* The fill ends at the oldest hour with a raw row. */
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, ct);
        var (doneFirst, doneThrough) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling.AddHours(-30), doneFirst);
        Assert.Equal(Ceiling, doneThrough);
        await AssertBlockIsHonestAsync(store, doneFirst, doneThrough, ct);
        Assert.Equal(60, await CountAsync(store, "SELECT sum(calls) FROM collect.pg_statement_fingerprint_hourly", ct));
    }

    /// <summary>
    /// #12050: a server still on its first fill is read from its built hours and the raw tail only. Hours older than the built block that the tail does
    /// not reach are left out (they are not read from the raw table), and once the fill reaches them they are in the answer.
    /// </summary>
    [Fact]
    public async Task AServerMidFill_IsReadFromItsBuiltHoursAndTheRawTailOnly_UntilTheFillReachesTheWindow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);

        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, BudgetOf(6), ct);
        var midFill = await FleetAsync(postgres, Sha256(Shared), AsOf, ct);

        /* The window holds 24 closed hours and the open one (2 calls each). The block holds the newest 6 and the raw tail the open hour. */
        Assert.Equal(7 * 2, midFill.GetProperty("servers").EnumerateArray().Single().GetProperty("execution_count").GetInt64());

        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, ct);
        var filled = await FleetAsync(postgres, Sha256(Shared), AsOf, ct);
        Assert.Equal(25 * 2, filled.GetProperty("servers").EnumerateArray().Single().GetProperty("execution_count").GetInt64());
    }

    /// <summary>#12050: a server whose fill has not reached the window is counted in servers_rollup_not_built, and a server whose block covers it is not.</summary>
    [Fact]
    public async Task AServerMidFill_IsCountedAsNotBuilt_UntilItsBlockReachesTheWindowStart()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);

        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, BudgetOf(6), ct);
        var midFill = await FleetAsync(postgres, Sha256(Shared), AsOf, ct);
        Assert.Equal(1, midFill.GetProperty("servers_rollup_not_built").GetInt32());

        /* 24 builds reach the window start (24 hours back from the window end), though 6 older hours of raw rows are still unbuilt. */
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, BudgetOf(1 + 18), ct);
        var covered = await FleetAsync(postgres, Sha256(Shared), AsOf, ct);
        Assert.Equal(0, covered.GetProperty("servers_rollup_not_built").GetInt32());
    }

    /// <summary>The store right after V371: the text rows are there, none has a fingerprint and no server has its done key.</summary>
    private static async Task ClearFingerprintsAsync(NpgsqlConnection store, CancellationToken ct)
    {
        await ExecAsync(store, "UPDATE collect.pg_statement_text SET statement_fingerprint = NULL", ct);
        await ExecAsync(store, "DELETE FROM collect.collector_state WHERE collector_name = '" + PgStatementText.CollectorName + "'", ct);
    }

    /// <summary>The store after the stamp has run: every stored text row has its fingerprint and every server has its done key.</summary>
    private static Task StampStoredTextAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        PgStatementTextStamp.RunTickAsync(postgres, NullLogger.Instance, ct);

    /// <summary>Sets the time the store applied the fingerprint rung, which the builder reads against the tick's time (<see cref="PgStatementFingerprintHourlyBuilder.StampWaitHours"/>).</summary>
    private static async Task SetFingerprintRungAppliedAtAsync(NpgsqlConnection store, DateTime appliedAt, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("UPDATE collect.darling_schema_version SET applied_at = $1 WHERE version = $2", store);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = appliedAt });
        command.Parameters.AddWithValue(PgStatementFingerprint.Version);
        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }

    /// <summary>
    /// #12181: the first tick after the upgrade has no done key and the rung is recent, so it builds the newest hour only and holds the older hours
    /// (counted as held, not deferred). They are built under the fingerprint once the stamp has run.
    /// </summary>
    [Fact]
    public async Task TheOlderHours_AreHeldUntilTheStampFinishes_AndAreThenBuiltUnderTheFingerprint()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);
        await ClearFingerprintsAsync(store, ct);
        await SetFingerprintRungAppliedAtAsync(store, Now.AddHours(-1), ct);

        var held = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, ct);
        var (heldFirst, _) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling.AddHours(-1), heldFirst);
        Assert.Equal(29, held.Held);
        Assert.Equal(0, held.Deferred);

        await StampStoredTextAsync(postgres, ct);
        var filled = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now.AddHours(1), NullLogger.Instance, ct);

        var (filledFirst, _) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling.AddHours(-30), filledFirst);
        Assert.Equal(0, filled.Held);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
        Assert.Equal(62, await CountAsync(store, "SELECT sum(calls) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint = '" + Sha256(Shared) + "'", ct));
    }

    /// <summary>
    /// #12181: a server with some stamped text rows and no done key is still held while the rung is recent. A stamped row says the fetch has seen
    /// that statement again, not that the rows it never sees again are stamped.
    /// </summary>
    [Fact]
    public async Task APartlyStampedServer_WithNoDoneKey_IsHeld()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);
        await ClearFingerprintsAsync(store, ct);
        await SetFingerprintRungAppliedAtAsync(store, Now.AddHours(-1), ct);

        /* The fetch sees one statement again and stamps it, and writes its own marker. The stored row of the other statement stays NULL. */
        await WriteTextAsync(postgres, 1, [999], ["SELECT 1"], Now, ct);
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE statement_fingerprint IS NOT NULL", ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE statement_fingerprint IS NULL", ct));

        var held = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, ct);

        var (heldFirst, _) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling.AddHours(-1), heldFirst);
        Assert.Equal(29, held.Held);
    }

    /// <summary>
    /// #12181: a store that has not finished the stamp does not hold the fill for ever. The rung was applied more than the wait before the tick, so the
    /// older hours are built with no key, under the NULL fingerprint the unstamped text has.
    /// </summary>
    [Fact]
    public async Task TheOlderHours_AreBuiltWithNoDoneKey_WhenTheRungWasAppliedMoreThanTheWaitBeforeTheTick()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);
        await ClearFingerprintsAsync(store, ct);
        await SetFingerprintRungAppliedAtAsync(store, Now.AddHours(-(PgStatementFingerprintHourlyBuilder.StampWaitHours + 1)), ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, ct);

        var (filledFirst, _) = await BlockAsync(store, ct);
        Assert.Equal(Ceiling.AddHours(-30), filledFirst);
        Assert.Equal(0, tick.Held);
        Assert.Equal(60, await CountAsync(store, "SELECT sum(calls) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
    }

    /// <summary>
    /// #12181: with the rung recent and no done key, ticks once an hour until the built block spans more than the rebuild hours, and the older hours stay
    /// unbuilt however many hours the block spans. The last tick counts them as held, not deferred.
    /// </summary>
    [Fact]
    public async Task TheOlderHours_StayHeld_HoweverManyHoursTheBlockSpans_WhileTheStampHasNotFinished()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);
        await ClearFingerprintsAsync(store, ct);

        /* The rung is applied at the time of the last tick, so every tick is inside the wait and the hold does not depend on how far the clock runs. */
        var lastTickAt = Now.AddHours(PgStatementFingerprintHourlyBuilder.RebuildHours + 1);
        await SetFingerprintRungAppliedAtAsync(store, lastTickAt, ct);

        var last = default(PgStatementFingerprintHourlyBuilder.TickResult);
        for (var at = Now; at <= lastTickAt; at = at.AddHours(1))
        {
            last = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, at, NullLogger.Instance, ct);
        }

        var (heldFirst, heldThrough) = await BlockAsync(store, ct);
        Assert.True(heldThrough - heldFirst > TimeSpan.FromHours(PgStatementFingerprintHourlyBuilder.RebuildHours));
        Assert.Equal(Ceiling.AddHours(-1), heldFirst);
        Assert.Equal(29, last.Held);
        Assert.Equal(0, last.Deferred);
    }

    /* The repair tests (#12181): server 1 has one raw row in each of the SeededHours hours before the tick (calls 2, 20 ms) and one in the open hour, and the hold
       is open (no done key, the rung applied long ago), so every hour is built under the NULL fingerprint, as on a store whose hold ran out. */
    private const int SeededHours = 72;

    /// <summary>
    /// A cut of a tick by point (#12215): at most <paramref name="older"/> older hours of passes 2 and 3 and at most <paramref name="repair"/> repair steps start, and nothing else is cut.
    /// A repair step is a batch, and the NULL-row check where a repair starts (no cursor and no stored first hour) counts as one before its first batch.
    /// It counts the points the tick names, not how often the code asks the clock.
    /// </summary>
    private static Func<PgStatementFingerprintHourlyBuilder.TickStep, bool> Cut(int older = int.MaxValue, int repair = int.MaxValue)
    {
        var olderAsked = 0;
        var repairAsked = 0;
        return step => step switch
        {
            PgStatementFingerprintHourlyBuilder.TickStep.Older => ++olderAsked <= older,
            PgStatementFingerprintHourlyBuilder.TickStep.Repair => ++repairAsked <= repair,
            _ => true,
        };
    }

    /// <summary>The oldest raw row is 10 minutes into the oldest seeded hour, so the first whole hour at or after it plus the margin is one hour after the margin.</summary>
    private static readonly DateTime SeededRepairFloor = Ceiling.AddHours(-SeededHours + PgStatementFingerprintHourlyBuilder.RepairMarginHours + 1);

    private readonly record struct RollupRow(DateTime Hour, string? Fingerprint, long Calls);

    /// <summary>
    /// Seeds the hours and builds them under the NULL fingerprint. <paramref name="extraRaw"/> changes the raw rows after the seed and before the build.
    /// <paramref name="builtHours"/> is how many of the newest hours the build reaches (the older fill builds the rest in a later tick).
    /// </summary>
    private static async Task SeedHoursBuiltUnderNullAsync(
        NpgsqlConnection store, NpgsqlDataSource postgres, CancellationToken ct, Func<Task>? extraRaw = null, int builtHours = SeededHours)
    {
        await SeedServersAsync(store, ct);
        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
SELECT 1000000 + g, '{Ceiling:yyyy-MM-dd HH:mm:ss}'::timestamp - make_interval(hours => g) + interval '10 minutes', 1, 'pg-1', 101, 5, 10, TRUE, 2 * g, 20, 2, 2, 20, 2, 'tenant_a'
FROM generate_series(1, {SeededHours}) AS g"), ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", Ceiling.AddMinutes(10), 99, 2, 20, ct);
        if (extraRaw is not null)
        {
            await extraRaw();
        }

        await ClearFingerprintsAsync(store, ct);
        await SetFingerprintRungAppliedAtAsync(store, Now.AddHours(-(PgStatementFingerprintHourlyBuilder.StampWaitHours + 1)), ct);

        /* The newest hour is built by pass 1 and the rest by pass 2, one older hour at a time. */
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(older: builtHours - 1), ct);

        Assert.Equal(builtHours, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NOT NULL", ct));
    }

    private static Task<long> StateKeyCountAsync(NpgsqlConnection store, string stateKey, CancellationToken ct) =>
        CountAsync(store, "SELECT count(*) FROM collect.collector_state WHERE server_id = 1 AND collector_name = '" + PgStatementText.CollectorName + "' AND state_key = '" + stateKey + "'", ct);

    private static async Task<DateTime?> RepairCursorAsync(NpgsqlConnection store, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT state_value::timestamp FROM collect.collector_state WHERE server_id = 1 AND collector_name = '" + PgStatementText.CollectorName
            + "' AND state_key = '" + PgStatementText.RollupRepairCursorStateKey + "'", store);
        return await command.ExecuteScalarAsync(ct) as DateTime?;
    }

    private static async Task<List<RollupRow>> RollupRowsAsync(NpgsqlConnection store, CancellationToken ct)
    {
        var rows = new List<RollupRow>();
        await using var command = new NpgsqlCommand(
            "SELECT hour_start, statement_fingerprint::text, calls FROM collect.pg_statement_fingerprint_hourly WHERE server_id = 1 ORDER BY hour_start, statement_fingerprint NULLS FIRST", store);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new RollupRow(reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetInt64(2)));
        }

        return rows;
    }

    /// <summary>
    /// #12181: hours built while the server's text had no fingerprint carry the fingerprint after the stamp finishes and the builder ticks until the repair ends.
    /// The hours below the repair floor keep the grouping they have, the repaired key exists and the cursor key is gone.
    /// </summary>
    [Fact]
    public async Task TheHoursBuiltBeforeTheStamp_CarryTheFingerprintOnceTheRepairEnds_AndTheRepairLeavesItsKey()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        var belowFloor = (int)(SeededRepairFloor - Ceiling.AddHours(-SeededHours)).TotalHours;
        Assert.Equal((int)(Ceiling.AddHours(-PgStatementFingerprintHourlyBuilder.RebuildHours) - SeededRepairFloor).TotalHours, tick.Repaired);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(belowFloor, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
        Assert.Equal(SeededHours - belowFloor, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint = '" + Sha256(Shared) + "'", ct));

        var again = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
        Assert.Equal(0, again.Repaired);
    }

    /// <summary>
    /// #12181: the repair never touches an hour inside the margin of the oldest raw row or older than it (the raw retention purge took its rows). Those hours
    /// keep their rows as they are and a read over their window still returns them.
    /// </summary>
    [Fact]
    public async Task TheRepair_LeavesTheHoursNearAndBeyondTheOldestRawRowAsTheyAre_AndTheyAreStillRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);

        /* The raw rows of the oldest hours are gone: the oldest raw row is 10 minutes into the hour RawKeptHours before the tick. */
        const int RawKeptHours = 41;
        var oldestRawHour = Ceiling.AddHours(-RawKeptHours);
        await ExecAsync(store, FormattableString.Invariant($"DELETE FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time < '{oldestRawHour:yyyy-MM-dd HH:mm:ss}'"), ct);
        var repairFloor = Ceiling.AddHours(-RawKeptHours + PgStatementFingerprintHourlyBuilder.RepairMarginHours + 1);
        var kept = (await RollupRowsAsync(store, ct)).Where(r => r.Hour < repairFloor).ToList();
        Assert.Contains(kept, r => r.Hour < oldestRawHour);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal((int)(Ceiling.AddHours(-PgStatementFingerprintHourlyBuilder.RebuildHours) - repairFloor).TotalHours, tick.Repaired);
        var after = await RollupRowsAsync(store, ct);
        Assert.Equal(kept, after.Where(r => r.Hour < repairFloor).ToList());
        Assert.All(after.Where(r => r.Hour >= repairFloor), r => Assert.Equal(Sha256(Shared), r.Fingerprint));

        /* The read over the whole seeded window returns the untouched hours (under the NULL fingerprint, as withheld) and the repaired ones under the fingerprint. */
        var answer = JsonDocument.Parse(await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Sha256(Shared), SeededHours + 1, "2026-11-18T12:00:00Z", 50, null, ct)).RootElement;
        Assert.Equal(kept.Sum(r => r.Calls), answer.GetProperty("withheld").GetProperty("execution_count").GetInt64());
        Assert.Equal(after.Where(r => r.Hour >= repairFloor).Sum(r => r.Calls), answer.GetProperty("servers").EnumerateArray().Single().GetProperty("execution_count").GetInt64());
    }

    /// <summary>
    /// #12181: a repair cut by the tick budget continues from its cursor on the next tick and does not start again from the top. The newest closed hour is
    /// built in the same tick, because pass 1 runs first.
    /// </summary>
    [Fact]
    public async Task ARepairCutByTheTickBudget_ContinuesFromItsCursor_AndTheNewestHourWasBuiltFirst()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);

        /* The tick an hour later builds the new hour in pass 1 and is cut after the NULL-row check of the repair start and two repair batches. */
        var later = Now.AddHours(1);
        var first = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, later, NullLogger.Instance, Cut(repair: 3), ct);

        var batchHours = PgStatementFingerprintHourlyBuilder.RepairBatchHours;
        var top = Ceiling.AddHours(1 - PgStatementFingerprintHourlyBuilder.RebuildHours);
        var cursor = top.AddHours(-2 * batchHours);
        Assert.Equal(2 * batchHours, first.Repaired);
        Assert.Equal((int)(cursor - SeededRepairFloor).TotalHours, first.RepairLeft);
        Assert.Equal(cursor, await RepairCursorAsync(store, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(1, await CountAsync(store, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE hour_start = '{Ceiling:yyyy-MM-dd HH:mm:ss}'"), ct));
        Assert.Equal(0, await CountAsync(store, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE hour_start < '{cursor:yyyy-MM-dd HH:mm:ss}' AND statement_fingerprint IS NOT NULL"), ct));
        Assert.Equal(0, await CountAsync(store, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE hour_start >= '{cursor:yyyy-MM-dd HH:mm:ss}' AND statement_fingerprint IS NULL"), ct));

        /* The next tick rebuilds only what is below the cursor. */
        var second = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, later, NullLogger.Instance, Cut(), ct);

        Assert.Equal(first.RepairLeft, second.Repaired);
        Assert.Equal(0, second.RepairLeft);
        Assert.Null(await RepairCursorAsync(store, ct));
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
    }

    /// <summary>
    /// #12181: when the raw edge moves above the cursor between two ticks (a retention purge), the next tick ends the repair and rebuilds nothing, so no hour
    /// of the rollup loses its rows.
    /// </summary>
    [Fact]
    public async Task WhenTheRawEdgeMovesAboveTheCursor_TheRepairEndsAndNoHourLosesItsRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);

        /* The tick is cut after the NULL-row check of the repair start and two repair batches. */
        var first = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 3), ct);
        var cursor = Ceiling.AddHours(-PgStatementFingerprintHourlyBuilder.RebuildHours - 2 * PgStatementFingerprintHourlyBuilder.RepairBatchHours);
        Assert.Equal(cursor, await RepairCursorAsync(store, ct));
        Assert.True(first.RepairLeft > 0);

        /* The raw rows of every hour below the cursor are purged. The oldest raw row is then 10 minutes into the cursor's hour, so the repair floor is above the cursor. */
        await ExecAsync(store, FormattableString.Invariant($"DELETE FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time < '{cursor:yyyy-MM-dd HH:mm:ss}'"), ct);
        var before = await RollupRowsAsync(store, ct);

        var second = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(0, second.Repaired);
        Assert.Equal(0, second.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Null(await RepairCursorAsync(store, ct));
        Assert.Equal(before, await RollupRowsAsync(store, ct));
        Assert.Equal(SeededHours, before.Select(r => r.Hour).Distinct().Count());
    }

    /// <summary>
    /// #12181: a server with its done key whose block is no wider than the rebuild hours has nothing to repair. It gets the repaired key and no hour is rebuilt
    /// by the repair.
    /// </summary>
    [Fact]
    public async Task AServerWithItsDoneKey_AndABlockNoWiderThanTheRebuildHours_GetsTheRepairedKeyWithoutRebuildingAnHour()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedThirtyHoursAsync(store, postgres, ct);
        await BuildAsync(store, 1, Ceiling.AddHours(-1), ct);

        /* Pass 1 rebuilds the block's hour, and the tick is cut before any older hour is built. */
        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(older: 0), ct);

        Assert.Equal(1, tick.Built);
        Assert.Equal(0, tick.Repaired);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly", ct));
    }

    /// <summary>#12181: a repair batch whose delete removed rows of an hour that the build could not rebuild (its raw rows are gone) is rolled back whole.</summary>
    [Fact]
    public async Task ARepairBatch_ThatWouldEmptyAnHour_IsRolledBackWhole()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);

        /* The middle hour of the batch has no raw rows left, and its neighbours would take the fingerprint now that the text is stamped. */
        var middle = Ceiling.AddHours(-10);
        await ExecAsync(store, FormattableString.Invariant($"DELETE FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time >= '{middle:yyyy-MM-dd HH:mm:ss}' AND collection_time < '{middle.AddHours(1):yyyy-MM-dd HH:mm:ss}'"), ct);
        var before = await RollupRowsAsync(store, ct);

        var (outcome, inserted) = await PgStatementFingerprintHourlyBuilder.RepairHoursAsync(
            store, 1, [middle.AddHours(-1), middle, middle.AddHours(1)], Ceiling.AddHours(-SeededHours), Ceiling, ct);

        Assert.Equal(PgStatementFingerprintHourlyBuilder.RepairOutcome.Emptied, outcome);
        Assert.Equal(0, inserted);
        Assert.Equal(before, await RollupRowsAsync(store, ct));
        Assert.Null(await RepairCursorAsync(store, ct));
    }

    /// <summary>
    /// #12181: an hour whose raw rows are all statements the build leaves out (the service's own, marked after the hour was built) rebuilds to no rows and is rightly empty.
    /// It does not end the repair: the hours older than it carry the fingerprint and the repaired key exists.
    /// </summary>
    [Fact]
    public async Task AnHourThatIsRightlyEmpty_DoesNotEndTheRepair_AndTheOlderHoursCarryTheFingerprint()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* This hour holds one statement (queryid 202) that has no text row when the hour is built, so it is built under the NULL fingerprint like the rest. */
        var ownHour = Ceiling.AddHours(-20);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct, async () =>
        {
            await ExecAsync(store, FormattableString.Invariant($"DELETE FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time >= '{ownHour:yyyy-MM-dd HH:mm:ss}' AND collection_time < '{ownHour.AddHours(1):yyyy-MM-dd HH:mm:ss}'"), ct);
            await StatAsync(store, 1, 202, 5, "tenant_a", ownHour.AddMinutes(10), 99, 3, 30, ct);
        });
        Assert.Contains(await RollupRowsAsync(store, ct), r => r.Hour == ownHour && r.Fingerprint is null);

        /* Its text then arrives marked as the service's own (the user and database its stats rows carry), and the stamp runs. */
        await PgStatementText.WriteFetchAsync(postgres, 1, [202], ["SELECT b FROM t WHERE id = $1"], ["[{\"u\":10,\"d\":5}]"], new string?[1], H, 120, ct);
        await StampStoredTextAsync(postgres, ct);

        PgStatementFingerprintHourlyBuilder.TickResult tick;
        var ticks = 0;
        do
        {
            tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 2), ct);
            ticks++;
        }
        while (tick.RepairLeft > 0 && ticks < 10);

        var top = Ceiling.AddHours(-PgStatementFingerprintHourlyBuilder.RebuildHours);
        var rows = await RollupRowsAsync(store, ct);
        Assert.Equal(0, tick.RepairLeft);
        Assert.DoesNotContain(rows, r => r.Hour == ownHour);
        var repaired = rows.Where(r => r.Hour >= SeededRepairFloor && r.Hour < top).ToList();
        Assert.Equal((int)(top - SeededRepairFloor).TotalHours - 1, repaired.Count);
        Assert.All(repaired, r => Assert.Equal(Sha256(Shared), r.Fingerprint));
        Assert.All(rows.Where(r => r.Hour < SeededRepairFloor), r => Assert.Null(r.Fingerprint));
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
    }

    private static async Task<List<(DateTime Hour, long Calls)>> HourTotalsAsync(NpgsqlConnection store, CancellationToken ct) =>
        (await RollupRowsAsync(store, ct)).GroupBy(r => r.Hour).OrderBy(g => g.Key).Select(g => (g.Key, g.Sum(r => r.Calls))).ToList();

    /// <summary>
    /// #12181: a retention purge that commits inside a tick, after the tick read its server list and before a repair batch runs, cuts the oldest hour of that batch part way.
    /// The batch is rolled back, so no hour loses calls, the cursor stays and the batch does not write the repaired key. The next tick reads the new raw edge and ends the repair.
    /// </summary>
    [Fact]
    public async Task APurgeInsideTheTick_CostsNoHourItsCalls_AndTheNextTickEndsTheRepair()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Every seeded hour holds a second raw row 30 minutes after the first, so a cutoff between the two cuts that hour part way. */
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct, () => ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
SELECT 2000000 + g, '{Ceiling:yyyy-MM-dd HH:mm:ss}'::timestamp - make_interval(hours => g) + interval '40 minutes', 1, 'pg-1', 101, 5, 10, TRUE, 3 * g, 30, 3, 3, 30, 3, 'tenant_a'
FROM generate_series(1, {SeededHours}) AS g"), ct));
        await StampStoredTextAsync(postgres, ct);

        /* A first tick (the NULL-row check, then the full batches) leaves the cursor above the repair floor by less than one batch. */
        var top = Ceiling.AddHours(-PgStatementFingerprintHourlyBuilder.RebuildHours);
        var fullBatches = (int)(top - SeededRepairFloor).TotalHours / PgStatementFingerprintHourlyBuilder.RepairBatchHours;
        var cursor = top.AddHours(-fullBatches * PgStatementFingerprintHourlyBuilder.RepairBatchHours);
        Assert.True(cursor > SeededRepairFloor);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 1 + fullBatches), ct);
        Assert.Equal(cursor, await RepairCursorAsync(store, ct));
        var before = await HourTotalsAsync(store, ct);
        Assert.Equal(5, before.Single(h => h.Hour == SeededRepairFloor).Calls);

        /* The next tick asks before its first repair batch, after its server list is read: the purge runs there, once, and cuts the oldest hour of the batch that follows. */
        var cutoff = SeededRepairFloor.AddMinutes(20);
        var purged = false;
        Func<PgStatementFingerprintHourlyBuilder.TickStep, bool> purgeBeforeFirstBatch = step =>
        {
            if (step == PgStatementFingerprintHourlyBuilder.TickStep.Repair && !purged)
            {
                purged = true;
                using var purge = new NpgsqlCommand("DELETE FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time < $1", store);
                purge.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = cutoff });
                purge.ExecuteNonQuery();
            }

            return true;
        };
        var second = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, purgeBeforeFirstBatch, ct);

        Assert.True(purged);
        Assert.Equal(0, second.Repaired);
        Assert.True(second.RepairLeft > 0);
        Assert.Equal(before, await HourTotalsAsync(store, ct));
        Assert.Equal(cursor, await RepairCursorAsync(store, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));

        var ticks = 0;
        while (await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct) == 0 && ticks++ < 5)
        {
            await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
        }

        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(before, await HourTotalsAsync(store, ct));
    }

    private static async Task<DateTime?> StateTimeAsync(NpgsqlConnection store, string stateKey, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT state_value::timestamp FROM collect.collector_state WHERE server_id = 1 AND collector_name = '" + PgStatementText.CollectorName + "' AND state_key = '" + stateKey + "'", store);
        return await command.ExecuteScalarAsync(ct) as DateTime?;
    }

    private static async Task SetStateUpdatedAtAsync(NpgsqlConnection store, string stateKey, DateTime updatedAt, CancellationToken ct)
    {
        Assert.Equal(1, await StateKeyCountAsync(store, stateKey, ct));
        await ExecAsync(store, FormattableString.Invariant($"UPDATE collect.collector_state SET updated_at = '{updatedAt:yyyy-MM-dd HH:mm:ss}' WHERE server_id = 1 AND collector_name = '{PgStatementText.CollectorName}' AND state_key = '{stateKey}'"), ct);
    }

    /// <summary>Runs <paramref name="body"/> while another connection holds server 1's builder lock, the one every build and the end of a repair take.</summary>
    private static async Task WhileServerLockedAsync(NpgsqlDataSource postgres, Func<Task> body, CancellationToken ct)
    {
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var command = new NpgsqlCommand(PgStatementFingerprintHourlyBuilder.LockSql, connection, transaction))
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = 1 });
            Assert.True((bool)(await command.ExecuteScalarAsync(ct))!);
        }

        await body();
    }

    /// <summary>The block as the fill leaves it while it is going on: this many hours were built under the NULL fingerprint, the older hours are built later.</summary>
    private const int StartedHours = 31;

    /// <summary>
    /// The repair starts while the older fill is not done: <see cref="StartedHours"/> hours are built under the NULL fingerprint, the stamp finishes, and one tick builds six older hours (they carry the
    /// fingerprint) and is cut after the NULL-row check of the repair start and one repair batch. Returns the block's first hour as that tick read it, and the cursor the batch left.
    /// </summary>
    private static async Task<(DateTime Started, DateTime Cursor)> StartRepairWhileTheFillGoesOnAsync(NpgsqlConnection store, NpgsqlDataSource postgres, CancellationToken ct)
    {
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct, builtHours: StartedHours);
        await StampStoredTextAsync(postgres, ct);

        var started = Ceiling.AddHours(-StartedHours);
        Assert.Equal(started, (await BlockAsync(store, ct)).First);
        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(older: 6, repair: 2), ct);

        var cursor = Ceiling.AddHours(-PgStatementFingerprintHourlyBuilder.RebuildHours - PgStatementFingerprintHourlyBuilder.RepairBatchHours);
        Assert.Equal(PgStatementFingerprintHourlyBuilder.RepairBatchHours, tick.Repaired);
        Assert.Equal(started.AddHours(-6), (await BlockAsync(store, ct)).First);
        Assert.Equal(cursor, await RepairCursorAsync(store, ct));
        return (started, cursor);
    }

    /// <summary>
    /// #12215: the repair floors at the block's first hour as the tick read it where the repair started, which is stored with the first cursor. Hours the older fill builds after that carry the fingerprint
    /// already and are not rebuilt: a marker on one of them survives the repair, and the tick counts only the hours down to the stored hour.
    /// </summary>
    [Fact]
    public async Task TheRepair_FloorsAtTheFirstHourOfTheBlockWhereItStarted_AndDoesNotRebuildHoursTheFillBuiltAfter()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (started, cursor) = await StartRepairWhileTheFillGoesOnAsync(store, postgres, ct);
        Assert.Equal(started, await StateTimeAsync(store, PgStatementText.RollupRepairFirstHourStateKey, ct));

        /* An hour the older fill built after the repair started. A rebuild would reset its calls. */
        var builtAfter = started.AddHours(-4);
        await ExecAsync(store, FormattableString.Invariant($"UPDATE collect.pg_statement_fingerprint_hourly SET calls = 999 WHERE server_id = 1 AND hour_start = '{builtAfter:yyyy-MM-dd HH:mm:ss}'"), ct);

        /* This tick builds six more older hours before it repairs, so the block's first hour it reads at the repair is twelve hours below the start. */
        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(older: 6), ct);

        Assert.Equal(started.AddHours(-12), (await BlockAsync(store, ct)).First);
        Assert.Equal((int)(cursor - started).TotalHours, tick.Repaired);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(999, await CountAsync(store, FormattableString.Invariant($"SELECT sum(calls) FROM collect.pg_statement_fingerprint_hourly WHERE server_id = 1 AND hour_start = '{builtAfter:yyyy-MM-dd HH:mm:ss}'"), ct));
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairFirstHourStateKey, ct));
    }

    /// <summary>
    /// #12215: a repair already under way when the stored hour did not exist (it has a cursor and no stored hour) floors at the block's first hour as each tick reads it, as it did.
    /// </summary>
    [Fact]
    public async Task ARepairUnderWayWithNoStoredFirstHour_FloorsAtTheBlocksFirstHourEachTickReads()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (started, cursor) = await StartRepairWhileTheFillGoesOnAsync(store, postgres, ct);
        await ExecAsync(store, "DELETE FROM collect.collector_state WHERE server_id = 1 AND collector_name = '" + PgStatementText.CollectorName + "' AND state_key = '" + PgStatementText.RollupRepairFirstHourStateKey + "'", ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(older: 6), ct);

        var blockFirst = started.AddHours(-12);
        Assert.Equal(blockFirst, (await BlockAsync(store, ct)).First);
        Assert.Equal((int)(cursor - blockFirst).TotalHours, tick.Repaired);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
    }

    /// <summary>
    /// #12215: a repair that makes no progress (its batches find the server's lock held) is counted once its last move is a run of ticks old, and the count ends when a batch commits. The last move
    /// is the cursor's write, or the end of the stamp while there is no cursor. A repair that moved recently is not counted.
    /// </summary>
    [Fact]
    public async Task ARepairThatMakesNoProgressForARunOfTicks_IsCountedAsStalled_UntilABatchCommits()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);
        var stale = Now.AddHours(-(PgStatementFingerprintHourlyBuilder.RepairStalledHours + 1));

        /* No cursor yet: the stamp's end is the last move. An hour ago is not a run of ticks, and a stamp older than the run is. */
        await WhileServerLockedAsync(postgres, async () =>
        {
            await SetStateUpdatedAtAsync(store, PgStatementText.StoredTextStampedStateKey, Now.AddHours(-1), ct);
            var recent = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
            Assert.Equal(0, recent.Repaired);
            Assert.True(recent.RepairLeft > 0);
            Assert.Equal(0, recent.RepairStalled);

            await SetStateUpdatedAtAsync(store, PgStatementText.StoredTextStampedStateKey, stale, ct);
            var stalled = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
            Assert.Equal(0, stalled.Repaired);
            Assert.Equal(1, stalled.RepairStalled);
        }, ct);

        /* The lock is free: a batch commits and the repair is not stalled. */
        var progress = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 2), ct);
        Assert.Equal(PgStatementFingerprintHourlyBuilder.RepairBatchHours, progress.Repaired);
        Assert.Equal(0, progress.RepairStalled);

        /* With a cursor, the cursor's write is the last move, whatever the stamp's age. */
        await SetStateUpdatedAtAsync(store, PgStatementText.StoredTextStampedStateKey, Now.AddHours(-1), ct);
        await SetStateUpdatedAtAsync(store, PgStatementText.RollupRepairCursorStateKey, stale, ct);
        await WhileServerLockedAsync(postgres, async () =>
        {
            var stalled = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
            Assert.Equal(0, stalled.Repaired);
            Assert.Equal(1, stalled.RepairStalled);
        }, ct);

        var recovered = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
        Assert.True(recovered.Repaired > 0);
        Assert.Equal(0, recovered.RepairStalled);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
    }

    /// <summary>The step detail names the hours the repair rebuilt in the tick, the hours left and the servers with no progress, and says nothing when there is nothing to say (#12215).</summary>
    [Fact]
    public void TheStepDetail_NamesTheRepairedHours_TheHoursLeft_AndTheStalledServers()
    {
        var detail = PerformanceMonitor.Darling.Service.DarlingWorker.FingerprintHourlyDetail(0, 0, 123, 4567, 89);

        Assert.NotNull(detail);
        Assert.Contains("123", detail, StringComparison.Ordinal);
        Assert.Contains("4567", detail, StringComparison.Ordinal);
        Assert.Contains("89", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("123", PerformanceMonitor.Darling.Service.DarlingWorker.FingerprintHourlyDetail(0, 0, 0, 4567, 0), StringComparison.Ordinal);
        Assert.Null(PerformanceMonitor.Darling.Service.DarlingWorker.FingerprintHourlyDetail(0, 0, 0, 0, 0));
    }

    /// <summary>
    /// #12215: a stamped server with no raw row has no hour its repair could rebuild (every hour of its block has lost its raw rows), so it is not left due for ever: its repair ends and no hour changes.
    /// </summary>
    [Fact]
    public async Task AStampedServerWithNoRawRow_EndsItsRepair_AndNoHourChanges()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);
        await ExecAsync(store, "DELETE FROM collect.pg_statement_stats WHERE server_id = 1", ct);
        var before = await RollupRowsAsync(store, ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, tick.Repaired);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(before, await RollupRowsAsync(store, ct));
    }

    /// <summary>
    /// #12215: a stamped server whose only raw rows are in the open hour has no closed hour its repair could rebuild either, so its repair ends the same way and no hour changes.
    /// </summary>
    [Fact]
    public async Task AStampedServerWithRawRowsOnlyInTheOpenHour_EndsItsRepair_AndNoHourChanges()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);
        await ExecAsync(store, FormattableString.Invariant($"DELETE FROM collect.pg_statement_stats WHERE server_id = 1 AND collection_time < '{Ceiling:yyyy-MM-dd HH:mm:ss}'"), ct);
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_stats WHERE server_id = 1", ct));
        var before = await RollupRowsAsync(store, ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, tick.Repaired);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(before, await RollupRowsAsync(store, ct));
    }

    /// <summary>
    /// #12215: a repair that ended under the server's lock leaves no cursor. The end waits while another builder holds the lock, and a batch of another builder that starts after the end
    /// (it read its server list before) commits its rows and writes no cursor beside the repaired key.
    /// </summary>
    [Fact]
    public async Task TheRepairEndsUnderTheServersLock_AndABatchThatStartsAfterTheEnd_WritesNoCursor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);

        /* Every hour already carries the fingerprint, so the tick ends the repair where it starts. */
        await ExecAsync(store, "UPDATE collect.pg_statement_fingerprint_hourly SET statement_fingerprint = '" + Sha256(Shared) + "'", ct);
        await StampStoredTextAsync(postgres, ct);

        await WhileServerLockedAsync(postgres, async () =>
        {
            var held = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
            Assert.True(held.Skipped > 0);
            Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        }, ct);

        var ended = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);
        Assert.Equal(0, ended.Repaired);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));

        /* The batch another builder started before the end commits after it. */
        var batch = new List<DateTime> { Ceiling.AddHours(-20), Ceiling.AddHours(-19) };
        var (outcome, _) = await PgStatementFingerprintHourlyBuilder.RepairHoursAsync(store, 1, batch, Ceiling.AddHours(-SeededHours), Ceiling, ct);

        Assert.Equal(PgStatementFingerprintHourlyBuilder.RepairOutcome.Rebuilt, outcome);
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
    }

    /// <summary>
    /// #12215: a stored cursor that is not a time reads as none for its server and does not fail the tick: the repair of that server starts again from the top of its block and ends, and the server list
    /// still answers for every other server.
    /// </summary>
    [Fact]
    public async Task AStoredCursorThatIsNotATime_ReadsAsNone_AndDoesNotFailTheTick()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 2), ct);
        Assert.NotNull(await RepairCursorAsync(store, ct));
        await ExecAsync(store, "UPDATE collect.collector_state SET state_value = 'not a time' WHERE server_id = 1 AND collector_name = '" + PgStatementText.CollectorName + "' AND state_key = '" + PgStatementText.RollupRepairCursorStateKey + "'", ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(0, tick.Failed);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE hour_start >= '" + SeededRepairFloor.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + "' AND statement_fingerprint IS NULL", ct));
    }

    /// <summary>
    /// #12215: a stored cursor is read in the one format the repair writes it in. A date and time that a lax read also takes for a time (here without the T and the seconds) reads as none: the repair of
    /// that server starts again from the top of its block and rebuilds the hours between the top and that time, which a lax read of it would have skipped.
    /// </summary>
    [Fact]
    public async Task AStoredCursorInAnotherTimeFormat_ReadsAsNone_AndTheRepairStartsAgainFromTheTop()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await StampStoredTextAsync(postgres, ct);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 2), ct);
        Assert.NotNull(await RepairCursorAsync(store, ct));

        /* A time below the cursor the first batch left and above the repair floor: read as the cursor, it leaves the hours between it and the top under the NULL fingerprint. */
        var laxCursor = Ceiling.AddHours(-33).ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture);
        await ExecAsync(store, "UPDATE collect.collector_state SET state_value = '" + laxCursor + "' WHERE server_id = 1 AND collector_name = '" + PgStatementText.CollectorName + "' AND state_key = '" + PgStatementText.RollupRepairCursorStateKey + "'", ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(0, tick.Failed);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE hour_start >= '" + SeededRepairFloor.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + "' AND statement_fingerprint IS NULL", ct));
    }

    /// <summary>
    /// #12215: a server whose rollup has no row under the NULL fingerprint in the hours the repair would rebuild (a server added after the stamp rung, whose hours were built with the
    /// text in place) gets the repaired key at the start and no hour is rebuilt.
    /// </summary>
    [Fact]
    public async Task AServerWhoseHoursCarryNoNullFingerprintRow_GetsTheRepairedKeyWithoutRebuildingAnHour()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await ExecAsync(store, "UPDATE collect.pg_statement_fingerprint_hourly SET statement_fingerprint = '" + Sha256(Shared) + "'", ct);
        await StampStoredTextAsync(postgres, ct);
        var before = await RollupRowsAsync(store, ct);

        var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(0, tick.Repaired);
        Assert.Equal(0, tick.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(before, await RollupRowsAsync(store, ct));
    }

    /// <summary>
    /// #12215: the check for NULL-fingerprint rows where a repair starts asks the tick's budget. With the budget spent for the repair, a stamped server whose rollup has no such row is not ended and writes no key
    /// (no repaired key, no cursor, no stored first hour), and the next tick with budget gives it the repaired key.
    /// </summary>
    [Fact]
    public async Task TheNullRowCheckAtARepairStart_ObeysTheTickBudget_AndTheNextTickEndsTheRepair()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct);
        await ExecAsync(store, "UPDATE collect.pg_statement_fingerprint_hourly SET statement_fingerprint = '" + Sha256(Shared) + "'", ct);
        await StampStoredTextAsync(postgres, ct);
        var before = await RollupRowsAsync(store, ct);

        var spent = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(repair: 0), ct);

        Assert.Equal(0, spent.Repaired);
        Assert.True(spent.RepairLeft > 0);
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairFirstHourStateKey, ct));

        var next = await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(), ct);

        Assert.Equal(0, next.Repaired);
        Assert.Equal(0, next.RepairLeft);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(before, await RollupRowsAsync(store, ct));
    }

    /// <summary>
    /// #12215: a stored first hour below the block's first hour (a server enabled again after its state and rollup rows went, its collector_state keys kept) is not the repair floor: the repair floors at the block's
    /// first hour, so no batch starts below the block, and ends. The repaired key exists, both repair keys are gone and no hour of the block carries the NULL fingerprint.
    /// </summary>
    [Fact]
    public async Task AStoredFirstHourBelowTheBlock_IsNotTheRepairFloor_AndTheRepairEnds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedHoursBuiltUnderNullAsync(store, postgres, ct, builtHours: StartedHours);
        await StampStoredTextAsync(postgres, ct);
        var blockFirst = Ceiling.AddHours(-StartedHours);
        Assert.Equal(blockFirst, (await BlockAsync(store, ct)).First);

        /* The key a block that is gone left behind: an hour below the block, with no cursor. */
        var stale = Ceiling.AddHours(-SeededHours);
        await ExecAsync(store, "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, '" + PgStatementText.CollectorName + "', '" + PgStatementText.RollupRepairFirstHourStateKey
            + "', '" + stale.ToString(PgStatementText.MarkerFormat, System.Globalization.CultureInfo.InvariantCulture) + "', now() AT TIME ZONE 'UTC')", ct);

        /* The older fill is held, so the block stays where it is, above the stored hour. */
        for (var ticks = 0; ticks < 3 && await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct) == 0; ticks++)
        {
            await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, Cut(older: 0), ct);
        }

        Assert.Equal(blockFirst, (await BlockAsync(store, ct)).First);
        Assert.Equal(1, await StateKeyCountAsync(store, PgStatementText.RollupRepairedStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairCursorStateKey, ct));
        Assert.Equal(0, await StateKeyCountAsync(store, PgStatementText.RollupRepairFirstHourStateKey, ct));
        Assert.Equal(0, await CountAsync(store, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE hour_start >= '{blockFirst:yyyy-MM-dd HH:mm:ss}' AND statement_fingerprint IS NULL"), ct));
    }

    /* #12311: the fleet reads repeat the window as constant bounds on both arms. The window runs from 00:00 (a start of 00:25 rounds down to it) to 12:20, so the end hour is 12:00 and
       the raw tail floor is FleetTailHours before it. A rollup row, the raw rows of its hour and the state row are seeded straight in, and a row read from the wrong source shows in the sum.
       The bounds remove no row, so these facts also hold without them. */
    private static readonly DateTime BoundsStart = Ceiling.AddHours(-12);
    private static readonly DateTime BoundsTailFloor = Ceiling.AddHours(-PgStatementFingerprintHourly.FleetTailHours);
    private const long BoundsMs = 10;

    private static Task BoundsServersAsync(NpgsqlConnection c, int count, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT g, 'pg-' || g, 'S' || g, TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM generate_series(1, {count}) AS g"), ct);

    private static Task BoundsStateAsync(NpgsqlConnection c, int serverId, DateTime firstHour, DateTime builtThrough, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($"INSERT INTO collect.pg_statement_fingerprint_hourly_state (server_id, first_hour, built_through) VALUES ({serverId}, '{firstHour:yyyy-MM-dd HH:mm:ss}', '{builtThrough:yyyy-MM-dd HH:mm:ss}')"), ct);

    /// <summary>One built hour of database 5: <paramref name="calls"/> calls of the shared statement at <paramref name="msPerCall"/> ms each, and twice as many under the NULL fingerprint.</summary>
    private static async Task BoundsRollupAsync(NpgsqlConnection c, int serverId, DateTime hour, long calls, long msPerCall, CancellationToken ct)
    {
        foreach (var (fingerprint, count) in new[] { ($"'{Sha256(Shared)}'", calls), ("NULL", 2 * calls) })
        {
            await ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_fingerprint_hourly
    (server_id, hour_start, statement_fingerprint, database_id, database_name, calls, total_exec_time_ms, rows_returned)
VALUES ({serverId}, '{hour:yyyy-MM-dd HH:mm:ss}', {fingerprint}, 5, 'tenant_a', {count}, {count * msPerCall}, {count})"), ct);
        }
    }

    /// <summary>One raw sample of database 5: <paramref name="calls"/> calls of the shared statement (query id 100) and twice as many of a statement with no stored text (query id 900).</summary>
    private static async Task BoundsRawAsync(NpgsqlConnection c, int serverId, DateTime at, long calls, long msPerCall, CancellationToken ct)
    {
        await StatAsync(c, serverId, 100, 5, "tenant_a", at, calls, calls, calls * msPerCall, ct);
        await StatAsync(c, serverId, 900, 5, "tenant_a", at, 2 * calls, 2 * calls, 2 * calls * msPerCall, ct);
    }

    private static Task<DarlingPgFingerprintFleetReader.PgFingerprintFleetResult> ReadBoundsWindowAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        DarlingPgFingerprintFleetReader.ReadAsync(postgres, Sha256(Shared), BoundsStart.AddMinutes(25), Now, ct);

    /// <summary>#12311: the hour the window start rounds down to is read from the rollup and the hour before it is not. A raw row inside a built hour is not read.</summary>
    [Fact]
    public async Task TheRollupHourAtTheWindowStart_IsRead_AndTheHourBeforeItIsNot()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await BoundsServersAsync(store, 1, ct);
        await WriteTextAsync(postgres, 1, [100], [Shared], BoundsStart, ct);

        await BoundsStateAsync(store, 1, BoundsStart.AddHours(-3), Ceiling, ct);
        await BoundsRollupAsync(store, 1, BoundsStart.AddHours(-1), 1, BoundsMs, ct);
        await BoundsRollupAsync(store, 1, BoundsStart, 10, BoundsMs, ct);
        await BoundsRollupAsync(store, 1, BoundsStart.AddHours(1), 100, BoundsMs, ct);
        await BoundsRawAsync(store, 1, BoundsStart.AddMinutes(10), 7_000, BoundsMs, ct);

        var result = await ReadBoundsWindowAsync(postgres, ct);

        var row = Assert.Single(result.Rows);
        Assert.Equal(110, row.Calls);
        Assert.Equal(BoundsStart, row.FirstHour);
        Assert.Equal(BoundsStart.AddHours(1), row.LastHour);
        Assert.Equal(220, result.WithheldCalls);
    }

    /// <summary>
    /// #12311: a server built through the window's end hour reads its last built hour from the rollup and the end hour from the raw rows, each once, up to the window's end instant. A server whose
    /// watermark is past the end hour reads the end hour from the raw rows too, and not from its rollup row.
    /// </summary>
    [Fact]
    public async Task AServerBuiltThroughTheWindowEndHour_ReadsItsLastBuiltHourFromTheRollup_AndTheEndHourFromTheRawRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await BoundsServersAsync(store, 2, ct);
        await WriteTextAsync(postgres, 1, [100], [Shared], BoundsStart, ct);
        await WriteTextAsync(postgres, 2, [100], [Shared], BoundsStart, ct);

        await BoundsStateAsync(store, 1, BoundsStart, Ceiling, ct);
        await BoundsRollupAsync(store, 1, Ceiling.AddHours(-1), 1_000, BoundsMs, ct);
        await BoundsRawAsync(store, 1, Ceiling.AddMinutes(-30), 4_000, BoundsMs, ct);
        await BoundsRawAsync(store, 1, Ceiling.AddMinutes(5), 10, BoundsMs, ct);
        await BoundsRawAsync(store, 1, Now, 5, BoundsMs, ct);
        await BoundsRawAsync(store, 1, Now.AddMinutes(5), 9_000, BoundsMs, ct);
        await BoundsStateAsync(store, 2, BoundsStart, Ceiling.AddHours(1), ct);
        await BoundsRollupAsync(store, 2, Ceiling.AddHours(-1), 300, BoundsMs, ct);
        await BoundsRollupAsync(store, 2, Ceiling, 80_000, BoundsMs, ct);
        await BoundsRawAsync(store, 2, Ceiling.AddMinutes(5), 50, BoundsMs, ct);

        var result = await ReadBoundsWindowAsync(postgres, ct);

        var first = result.Rows.Single(r => r.ServerName == "pg-1");
        Assert.Equal(1_015, first.Calls);
        Assert.Equal(Ceiling.AddHours(-1), first.FirstHour);
        Assert.Equal(Ceiling, first.LastHour);
        var second = result.Rows.Single(r => r.ServerName == "pg-2");
        Assert.Equal(350, second.Calls);
        Assert.Equal(Ceiling.AddHours(-1), second.FirstHour);
        Assert.Equal(Ceiling, second.LastHour);
        Assert.Equal(2_730, result.WithheldCalls);
    }

    /// <summary>
    /// #12311: a server with no state row reads only its raw tail (from the tail floor, inclusive), and a server whose watermark is older than the tail has the hours between the watermark and the
    /// floor left out.
    /// </summary>
    [Fact]
    public async Task AServerWithNoStateRow_ReadsOnlyItsRawTail_AndAStaleWatermarkLeavesTheHoursBetweenOut()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await BoundsServersAsync(store, 2, ct);
        await WriteTextAsync(postgres, 1, [100], [Shared], BoundsStart, ct);
        await WriteTextAsync(postgres, 2, [100], [Shared], BoundsStart, ct);
        var floor = BoundsTailFloor;
        var watermark = floor.AddHours(-2);

        await BoundsRawAsync(store, 1, floor.AddMinutes(-30), 4_000, BoundsMs, ct);
        await BoundsRawAsync(store, 1, floor, 10, BoundsMs, ct);
        await BoundsRawAsync(store, 1, Ceiling.AddMinutes(5), 100, BoundsMs, ct);
        await BoundsStateAsync(store, 2, BoundsStart, watermark, ct);
        await BoundsRollupAsync(store, 2, watermark.AddHours(-1), 1_000, BoundsMs, ct);
        await BoundsRawAsync(store, 2, watermark.AddMinutes(30), 4_000, BoundsMs, ct);
        await BoundsRawAsync(store, 2, floor.AddMinutes(-30), 3_000, BoundsMs, ct);
        await BoundsRawAsync(store, 2, floor.AddMinutes(10), 20, BoundsMs, ct);

        var result = await ReadBoundsWindowAsync(postgres, ct);

        var first = result.Rows.Single(r => r.ServerName == "pg-1");
        Assert.Equal(110, first.Calls);
        Assert.Equal(floor, first.FirstHour);
        Assert.Equal(Ceiling, first.LastHour);
        var second = result.Rows.Single(r => r.ServerName == "pg-2");
        Assert.Equal(1_020, second.Calls);
        Assert.Equal(watermark.AddHours(-1), second.FirstHour);
        Assert.Equal(floor, second.LastHour);
        Assert.Equal(2_260, result.WithheldCalls);
    }

    /// <summary>
    /// #12311: a server whose raw rows start later than another server's keeps its raw rows before its own start out (they are in its rollup hours already), and the earlier server keeps every raw row
    /// from its own start, the ones before the later server's start included.
    /// </summary>
    [Fact]
    public async Task AServerWhoseRawFromIsLater_IsNotCountedTwice_AndTheEarlierServerKeepsAllItsRawRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await BoundsServersAsync(store, 2, ct);
        await WriteTextAsync(postgres, 1, [100], [Shared], BoundsStart, ct);
        await WriteTextAsync(postgres, 2, [100], [Shared], BoundsStart, ct);
        var floor = BoundsTailFloor;
        var later = Ceiling.AddHours(-1);

        await BoundsStateAsync(store, 1, BoundsStart, later, ct);
        await BoundsRollupAsync(store, 1, later.AddHours(-1), 100, BoundsMs, ct);
        await BoundsRawAsync(store, 1, later.AddMinutes(-90), 5_000, BoundsMs, ct);
        await BoundsRawAsync(store, 1, later.AddMinutes(10), 7, BoundsMs, ct);
        await BoundsRawAsync(store, 1, Ceiling.AddMinutes(5), 3, BoundsMs, ct);
        await BoundsRawAsync(store, 2, floor, 20, BoundsMs, ct);
        await BoundsRawAsync(store, 2, floor.AddMinutes(75), 30, BoundsMs, ct);
        await BoundsRawAsync(store, 2, later.AddMinutes(-30), 40, BoundsMs, ct);
        await BoundsRawAsync(store, 2, later.AddMinutes(10), 2, BoundsMs, ct);

        var result = await ReadBoundsWindowAsync(postgres, ct);

        var first = result.Rows.Single(r => r.ServerName == "pg-1");
        Assert.Equal(110, first.Calls);
        Assert.Equal(later.AddHours(-1), first.FirstHour);
        Assert.Equal(Ceiling, first.LastHour);
        var second = result.Rows.Single(r => r.ServerName == "pg-2");
        Assert.Equal(92, second.Calls);
        Assert.Equal(floor, second.FirstHour);
        Assert.Equal(later, second.LastHour);
        Assert.Equal(404, result.WithheldCalls);
    }

    /// <summary>
    /// #12311: the slower-database read takes the same rows at the window's edges: the target's window start hour and its end hour's raw rows make it a compared entry, and the rows outside the
    /// window or the source (priced high, so a wrongly counted one moves the median) are left out of every server's entry.
    /// </summary>
    [Fact]
    public async Task TheSlowerDatabaseRead_KeepsTheRowsAtTheWindowEdges_AndLeavesOutTheRowsOutsideThem()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await BoundsServersAsync(store, 4, ct);
        foreach (var serverId in new[] { 1, 2, 3, 4 })
        {
            await WriteTextAsync(postgres, serverId, [100], [Shared], BoundsStart, ct);
        }

        const long highMs = 1_000;
        var floor = BoundsTailFloor;
        var watermark = floor.AddHours(-2);

        /* Server 1 is the target, built through the end hour: 40 calls from the start hour and 20 from the end hour's raw rows, at 30 ms a call. */
        await BoundsStateAsync(store, 1, BoundsStart.AddHours(-3), Ceiling, ct);
        await BoundsRollupAsync(store, 1, BoundsStart.AddHours(-1), 1_000, highMs, ct);
        await BoundsRollupAsync(store, 1, BoundsStart, 40, 30, ct);
        await BoundsRawAsync(store, 1, Ceiling.AddMinutes(-30), 1_000, highMs, ct);
        await BoundsRawAsync(store, 1, Ceiling.AddMinutes(5), 20, 30, ct);
        /* Servers 2 to 4 run it at 10 ms a call: no state row, a watermark older than the tail floor, and a watermark one hour before the end hour. */
        await BoundsRawAsync(store, 2, floor.AddMinutes(-30), 1_000, highMs, ct);
        await BoundsRawAsync(store, 2, floor.AddMinutes(10), 100, 10, ct);
        await BoundsStateAsync(store, 3, BoundsStart.AddHours(-3), watermark, ct);
        await BoundsRollupAsync(store, 3, watermark.AddHours(-1), 100, 10, ct);
        await BoundsRawAsync(store, 3, watermark.AddMinutes(30), 1_000, highMs, ct);
        await BoundsStateAsync(store, 4, BoundsStart, Ceiling.AddHours(-1), ct);
        await BoundsRollupAsync(store, 4, Ceiling.AddHours(-2), 100, 10, ct);
        await BoundsRawAsync(store, 4, Ceiling.AddHours(-2).AddMinutes(-30), 1_000, highMs, ct);

        var slower = await DarlingPgFingerprintFleetReader.ReadSlowerDatabasesAsync(postgres, 1, BoundsStart.AddMinutes(25), Now, ct);

        var entry = Assert.Single(slower);
        Assert.Equal(Sha256(Shared), entry.Fingerprint);
        Assert.Equal(5, entry.DatabaseId);
        Assert.Equal(60, entry.Calls);
        Assert.Equal(30, entry.MeanExecTimeMs);
        Assert.Equal(10, entry.MedianMeanExecTimeMs);
        Assert.Equal(3, entry.SlowerThanMedianX);
        Assert.Equal(4, entry.ComparedEntries);
        Assert.Equal(BoundsStart, entry.ServerFirstHour);
    }
}
