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
}
