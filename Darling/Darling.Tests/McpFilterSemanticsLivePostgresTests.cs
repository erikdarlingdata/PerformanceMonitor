/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3541 A13 / A9 against live PostgreSQL: the properties only the SQL can prove.
///
/// <para><b>A filter is part of the query (A13).</b> <c>get_top_queries_by_cpu</c> applied
/// <c>parallel_only</c> / <c>min_dop</c> in C# over the top-N page the SQL had already cut, so a box whose
/// hottest N plans were all serial answered an EMPTY page under <c>parallel_only</c> while the window held a
/// parallel plan just past the cut. The fixture is exactly that shape: three serial groups hotter than one
/// parallel group, read at <c>top = 2</c>. The old code returned nothing; the fixed read must return the
/// parallel group, and the unfiltered read at the same cap must still return the two hottest serial ones —
/// the pair is what separates "filter in the query" from "filter the page".</para>
///
/// <para><c>get_active_queries</c> read the whole window, filtered in C#, published the pre-filter
/// <c>rows.Count</c> as <c>total_snapshots</c>, and its WAITFOR trim dropped the head blocker its victims
/// pointed at. One capture is seeded with the three blocker situations the tool now names: a victim whose
/// blocker is a WAITFOR shell in the same capture (kept, flagged), a victim whose blocker was never captured
/// (an idle open transaction), and a victim in one database whose blocker is in another (present unfiltered,
/// <c>filtered</c> under <c>database_name</c>). The count beside the page must be the FILTERED population's,
/// and truncation must be observed on it.</para>
///
/// <para><b>Retention ghosts (A9).</b> A collector run 45 days back sits inside the collection log's 60-day
/// horizon and outside the signals' 30-day one — the exact stretch that used to band Healthy on COALESCEd
/// zeros. It must come back <c>purged</c> / <c>NoData</c> with the horizon stated; today's run must stay
/// <c>collected</c> / <c>Healthy</c> beside it; the single-day read of the purged day must refuse a verdict;
/// and a fleet-wide retention override on ONE signal collector must move the horizon, because the horizon is
/// the store's effective retention rather than the shipped default.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class McpFilterSemanticsLivePostgresTests
{
    private const string ServerName = "darling-mcp-filter-semantics-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "StackOverflow";
    private const string OtherDb = "AdventureWorks";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ParallelFilter_RanksTheFilteredPopulation_NotTheFilteredPage()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live filter-semantics test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);

            /* Three serial groups, hottest first, then ONE parallel group cooler than all three. */
            await PlantQueryAsync(connection, ct, now, "0xSERIAL1", "SELECT 1", cpuUs: 900_000L, maxDop: 1);
            await PlantQueryAsync(connection, ct, now, "0xSERIAL2", "SELECT 2", cpuUs: 800_000L, maxDop: 1);
            await PlantQueryAsync(connection, ct, now, "0xSERIAL3", "SELECT 3", cpuUs: 700_000L, maxDop: 1);
            await PlantQueryAsync(connection, ct, now, "0xPARALLEL", "SELECT 4", cpuUs: 100_000L, maxDop: 8);

            /* Unfiltered at top = 2: the two hottest, both serial, and no filter stated. */
            var unfiltered = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, 2)).RootElement;
            Assert.Equal(new[] { "0xSERIAL1", "0xSERIAL2" }, Hashes(unfiltered));
            Assert.Equal(JsonValueKind.Null, unfiltered.GetProperty("filter_applied").ValueKind);

            /* parallel_only at top = 2: the OLD code cut the two serial rows and then filtered them away —
               an empty page over a window that holds a parallel plan. The fixed read ranks the parallel
               population and returns it. */
            var parallel = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, 2, parallel_only: true)).RootElement;
            Assert.Equal(new[] { "0xPARALLEL" }, Hashes(parallel));
            Assert.Contains("max_dop >= 2", parallel.GetProperty("filter_applied").GetString(), StringComparison.Ordinal);
            Assert.True(parallel.GetProperty("queries")[0].GetProperty("is_parallel").GetBoolean());

            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_stats", DateTime.UtcNow.AddHours(-3), DateTime.UtcNow, ct);
            /* min_dop above the seeded DOP: an empty FILTERED page is the window's answer, not a collection miss. */
            var tooHigh = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, 2, min_dop: 16)).RootElement;
            Assert.Equal("empty", tooHigh.GetProperty("status").GetString());
            Assert.Contains("max_dop >= 16", tooHigh.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Contains("applied in SQL over the whole window", tooHigh.GetProperty("message").GetString(), StringComparison.Ordinal);

            /* The rollup read carries the same floor. */
            var rolled = JsonDocument.Parse(await DarlingMcpDataTools.GetTopQueriesByCpu(postgres, ServerName, 1, 2, parallel_only: true, group_by: "host_object")).RootElement;
            Assert.Equal(new[] { "0xPARALLEL" }, Hashes(rolled));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// <c>get_query_store_top</c>'s <c>module_name</c> (#4057) is a filter in the query, the A13 rule above: the
    /// cheap procedure an investigation names must come back at <c>top = 1</c> even though a hotter module owns
    /// the unfiltered rank, and its re-collected interval must count ONCE (the #1841 dedup runs first). A miss
    /// over a window that holds rows is a true negative carrying the window it read; a miss over a window that
    /// holds nothing is the unfiltered read's "unavailable", because the filter is not why it came back empty.
    /// </summary>
    [Fact]
    public async Task QueryStoreModuleFilter_RanksTheFilteredPopulation_AndTellsAMissFromAnEmptyWindow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live filter-semantics test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);

            /* One hot module, then the cheap target, whose one interval was collected twice (2, then 5). The
               re-collection shares the interval's identity, first_execution_time included, as a real one does. */
            var firstExecution = now.AddMinutes(-40);
            await PlantQueryStoreAsync(connection, ct, now.AddMinutes(-20), firstExecution, 101, "dbo.usp_HighCost", intervalId: 9301, executions: 100, avgDurationUs: 50_000);
            await PlantQueryStoreAsync(connection, ct, now.AddMinutes(-30), firstExecution, 102, "dbo.usp_Target", intervalId: 9302, executions: 2, avgDurationUs: 200);
            await PlantQueryStoreAsync(connection, ct, now.AddMinutes(-10), firstExecution, 102, "dbo.usp_Target", intervalId: 9302, executions: 5, avgDurationUs: 200);

            /* Unfiltered at top = 1: the hot module owns the rank. */
            var unfiltered = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, 1)).RootElement;
            var hot = Assert.Single(unfiltered.GetProperty("queries").EnumerateArray().ToArray());
            Assert.Equal(101, hot.GetProperty("query_id").GetInt64());
            Assert.Equal("dbo.usp_HighCost", hot.GetProperty("module_name").GetString());

            /* Filtered at the same cap: the target, counted at its latest snapshot (5), not 2 + 5. */
            var filtered = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, 1, module_name: "dbo.usp_Target")).RootElement;
            var target = Assert.Single(filtered.GetProperty("queries").EnumerateArray().ToArray());
            Assert.Equal(102, target.GetProperty("query_id").GetInt64());
            Assert.Equal(5, target.GetProperty("execution_count").GetInt64());
            Assert.Equal("dbo.usp_Target", target.GetProperty("module_name").GetString());

            /* A miss over a watched window that holds rows: a true negative, carrying the window actually read. */
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_store", now.AddHours(-2), DateTime.UtcNow, ct);
            var miss = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, 1, module_name: "dbo.usp_target")).RootElement;
            Assert.Equal("empty", miss.GetProperty("status").GetString());
            Assert.Contains("case-sensitive", miss.GetProperty("message").GetString(), StringComparison.Ordinal);
            var hints = miss.GetProperty("hints");
            Assert.Equal(JsonValueKind.String, hints.GetProperty("effective_start").ValueKind);
            Assert.False(hints.GetProperty("window_truncated").GetBoolean());

            /* Beside #4060's execution_type: the module does run, but never with that outcome. Still a measured
               zero, and the message names both filters, because either could be why nothing matched. */
            var bothMiss = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, 1, execution_type: "Aborted", module_name: "dbo.usp_Target")).RootElement;
            Assert.Equal("empty", bothMiss.GetProperty("status").GetString());
            Assert.Contains("with execution_type Aborted", bothMiss.GetProperty("message").GetString(), StringComparison.Ordinal);

            /* The same filter over a window that holds nothing: not the filter's miss, so not "empty". */
            var asOf = now.AddDays(-2).ToString("yyyy-MM-ddTHH:mm:ssZ");
            var nothing = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(postgres, ServerName, 1, 1, as_of: asOf, module_name: "dbo.usp_Target")).RootElement;
            Assert.Equal("unavailable", nothing.GetProperty("status").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ActiveQueries_FiltersInTheQuery_KeepsHeadBlockers_AndNamesAbsentOnes()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live filter-semantics test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_snapshots", DateTime.UtcNow.AddHours(-3), DateTime.UtcNow, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);

            /* One capture:
                 55 (Db)      blocked by 60 — a WAITFOR shell in the same capture: the classic head blocker.
                 60 (Db)      WAITFOR DELAY, blocking 55. The old read stripped it.
                 56 (Db)      blocked by 61 — 61 never captured (idle open transaction).
                 57 (OtherDb) blocked by 62 — 62 captured, in Db.
                 62 (Db)      running, blocking 57.
                 70 (Db)      running, not involved in blocking.
               A SECOND capture two minutes earlier holds an unrelated session 60 so a cross-capture match
               would wrongly resurrect it as a head blocker: same id, different capture, must NOT be kept. */
            await PlantSnapshotAsync(connection, ct, t, 55, Db, "UPDATE Posts SET Score = 1", blockingSessionId: 60, cpuMs: 500);
            await PlantSnapshotAsync(connection, ct, t, 60, Db, "WAITFOR DELAY '00:05'", blockingSessionId: 0, cpuMs: 1);
            await PlantSnapshotAsync(connection, ct, t, 56, Db, "DELETE FROM Votes", blockingSessionId: 61, cpuMs: 400);
            await PlantSnapshotAsync(connection, ct, t, 57, OtherDb, "SELECT * FROM Sales", blockingSessionId: 62, cpuMs: 300);
            await PlantSnapshotAsync(connection, ct, t, 62, Db, "UPDATE Users SET Reputation = 0", blockingSessionId: 0, cpuMs: 900);
            await PlantSnapshotAsync(connection, ct, t, 70, Db, "SELECT COUNT(*) FROM Comments", blockingSessionId: 0, cpuMs: 200);
            await PlantSnapshotAsync(connection, ct, t.AddMinutes(-2), 60, Db, "WAITFOR DELAY '00:05'", blockingSessionId: 0, cpuMs: 1);

            /* Unfiltered: the WAITFOR head blocker is on the page, flagged; the stale WAITFOR in the other
               capture is not; the never-captured blocker is named as such; the cross-database blocker is present. */
            var all = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, limit: 50)).RootElement;
            var rows = all.GetProperty("queries").EnumerateArray().ToArray();
            Assert.Equal(6, rows.Length);
            Assert.Equal(6, all.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(6, all.GetProperty("snapshots_returned").GetInt32());
            Assert.False(all.GetProperty("truncated").GetBoolean());
            Assert.Equal("collection_time_desc", all.GetProperty("order").GetString());

            var head = Assert.Single(rows, r => r.GetProperty("session_id").GetInt32() == 60);
            Assert.True(head.GetProperty("is_head_blocker").GetBoolean());
            Assert.StartsWith("WAITFOR", head.GetProperty("query_text").GetString(), StringComparison.Ordinal);

            Assert.Equal(JsonValueKind.Null, Row(rows, 55).GetProperty("blocker_not_shown").ValueKind);
            Assert.Equal("not_captured", Row(rows, 56).GetProperty("blocker_not_shown").GetString());
            Assert.Equal(JsonValueKind.Null, Row(rows, 57).GetProperty("blocker_not_shown").ValueKind);
            Assert.Equal(JsonValueKind.Null, Row(rows, 70).GetProperty("is_head_blocker").ValueKind);

            /* database_name filter, IN the query: the population is OtherDb's one victim, its blocker is
               in Db and therefore filtered — the caller asked for that database, and the row says so. */
            var other = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, OtherDb)).RootElement;
            Assert.Equal(1, other.GetProperty("total_snapshots").GetInt64());
            Assert.Equal("filtered", Assert.Single(other.GetProperty("queries").EnumerateArray()).GetProperty("blocker_not_shown").GetString());
            Assert.Equal(OtherDb, other.GetProperty("filters_applied").GetProperty("database_name").GetString());

            /* blocking_only, IN the query: victims 55/56/57 + heads 60/62 = 5; 70 is out. The count is the
               blocking population's, not the window's. */
            var blocking = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, blocking_only: true)).RootElement;
            Assert.Equal(5, blocking.GetProperty("total_snapshots").GetInt64());
            Assert.DoesNotContain(blocking.GetProperty("queries").EnumerateArray(), r => r.GetProperty("session_id").GetInt32() == 70);

            /* Truncation is observed on the FILTERED population: limit = 4 over 5 blocking rows is truncated,
               limit = 5 is not, and the total stays the population's under both. The page is CPU-descending
               within the capture, so the WAITFOR head (1 ms) falls past a 4-row page and its victim says so. */
            var cut = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, blocking_only: true, limit: 4)).RootElement;
            Assert.True(cut.GetProperty("truncated").GetBoolean());
            Assert.Equal(4, cut.GetProperty("snapshots_returned").GetInt32());
            Assert.Equal(5, cut.GetProperty("total_snapshots").GetInt64());
            Assert.Equal("past_page", Row(cut.GetProperty("queries").EnumerateArray().ToArray(), 55).GetProperty("blocker_not_shown").GetString());
            var whole = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, blocking_only: true, limit: 5)).RootElement;
            Assert.False(whole.GetProperty("truncated").GetBoolean());

            /* A filtered miss names the filter rather than calling the window empty. */
            var miss = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, "NoSuchDb")).RootElement;
            Assert.Equal("empty", miss.GetProperty("status").GetString());
            Assert.Contains("database_name 'NoSuchDb'", miss.GetProperty("message").GetString(), StringComparison.Ordinal);

            /* A13's third item, on the same fixture: the uncapped reads refuse a negative span. */
            Assert.StartsWith("Invalid hours_back value '-24'", McpHelpers.ErrorMessageOf(await DarlingMcpDataTools.GetCollectionLog(postgres, ServerName, -24)), StringComparison.Ordinal);
            Assert.StartsWith("Invalid hours_back value '0'", McpHelpers.ErrorMessageOf(await DarlingMcpDataTools.GetCurrentWaitsTrend(postgres, ServerName, 0)), StringComparison.Ordinal);
            Assert.StartsWith("Invalid hours_back value '-1'", McpHelpers.ErrorMessageOf(await DarlingMcpDataTools.GetBlockingStats(postgres, ServerName, -1)), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #7502: in a chain of 80, blocked by 81, blocked by 82, only 82 is the head. 81 blocks 80 and stays on the page, with
    /// its own blocker named.
    /// </summary>
    [Fact]
    public async Task ActiveQueries_InABlockingChain_OnlyTheTopIsTheHeadBlocker()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live filter-semantics test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);
            await PlantSnapshotAsync(connection, ct, t, 80, Db, "UPDATE Posts SET Score = 1", blockingSessionId: 81, cpuMs: 10);
            await PlantSnapshotAsync(connection, ct, t, 81, Db, "UPDATE Users SET Reputation = 0", blockingSessionId: 82, cpuMs: 10);
            await PlantSnapshotAsync(connection, ct, t, 82, Db, "WAITFOR DELAY '00:05'", blockingSessionId: 0, cpuMs: 1);
            /* A session naming itself has nothing above it: with a victim it is the head, and alone it blocks nobody. */
            await PlantSnapshotAsync(connection, ct, t, 90, Db, "UPDATE Votes SET BountyAmount = 1", blockingSessionId: 91, cpuMs: 10);
            await PlantSnapshotAsync(connection, ct, t, 91, Db, "UPDATE Badges SET Name = N'x'", blockingSessionId: 91, cpuMs: 10);
            await PlantSnapshotAsync(connection, ct, t, 92, Db, "UPDATE Comments SET Score = 1", blockingSessionId: 92, cpuMs: 10);

            var reply = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, limit: 50)).RootElement;
            var rows = reply.GetProperty("queries").EnumerateArray().ToArray();

            Assert.True(Row(rows, 91).GetProperty("is_head_blocker").GetBoolean());
            Assert.Equal(JsonValueKind.Null, Row(rows, 90).GetProperty("is_head_blocker").ValueKind);
            Assert.Equal(JsonValueKind.Null, Row(rows, 92).GetProperty("is_head_blocker").ValueKind);
            Assert.True(Row(rows, 82).GetProperty("is_head_blocker").GetBoolean());
            Assert.Equal(JsonValueKind.Null, Row(rows, 81).GetProperty("is_head_blocker").ValueKind);
            Assert.Equal(82, Row(rows, 81).GetProperty("blocking_session_id").GetInt32());
            Assert.Equal(JsonValueKind.Null, Row(rows, 80).GetProperty("is_head_blocker").ValueKind);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #5235: the wait_type filter is IN the query, like database_name, so the count, the cap and the truncation flag all see it. One
    /// capture holds the waits the filter has to tell apart, and a capture two minutes earlier holds one more row on the same wait:
    /// <code>
    ///   55 (Db)      LCK_M_X, blocked by 60 (the default wait of a blocked row)
    ///   60 (Db)      a WAITFOR shell on the WAITFOR wait, blocking 55: the head blocker
    ///   61 (Db)      "PAGEIOLATCH_SH " with the trailing space an older collector stored
    ///   62 (Db)      PAGEIOLATCH_EX: another wait with the same prefix
    ///   63 (OtherDb) PAGEIOLATCH_SH
    ///   64 (Db)      running, no wait: a NULL wait never matches
    ///   61 (Db)      PAGEIOLATCH_SH, in the earlier capture
    /// </code>
    /// </summary>
    [Fact]
    public async Task ActiveQueries_WaitTypeFilter_IsInTheQuery_AnyCase_AndNamedInTheMiss()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live filter-semantics test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_snapshots", DateTime.UtcNow.AddHours(-3), DateTime.UtcNow, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2);

            await PlantSnapshotAsync(connection, ct, t, 55, Db, "UPDATE Posts SET Score = 1", blockingSessionId: 60, cpuMs: 500);
            await PlantSnapshotAsync(connection, ct, t, 60, Db, "WAITFOR DELAY '00:05'", blockingSessionId: 0, cpuMs: 1, waitType: "WAITFOR");
            await PlantSnapshotAsync(connection, ct, t, 61, Db, "SELECT * FROM Posts", blockingSessionId: 0, cpuMs: 300, waitType: "PAGEIOLATCH_SH ");
            await PlantSnapshotAsync(connection, ct, t, 62, Db, "SELECT * FROM Votes", blockingSessionId: 0, cpuMs: 250, waitType: "PAGEIOLATCH_EX");
            await PlantSnapshotAsync(connection, ct, t, 63, OtherDb, "SELECT * FROM Sales", blockingSessionId: 0, cpuMs: 200, waitType: "PAGEIOLATCH_SH");
            await PlantSnapshotAsync(connection, ct, t, 64, Db, "SELECT COUNT(*) FROM Comments", blockingSessionId: 0, cpuMs: 100);
            await PlantSnapshotAsync(connection, ct, t.AddMinutes(-2), 61, Db, "SELECT * FROM Posts", blockingSessionId: 0, cpuMs: 50, waitType: "PAGEIOLATCH_SH");

            async Task<JsonElement> ActiveAsync(string? database = null, bool blockingOnly = false, string? wait = null, int limit = 50) =>
                JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 1, database, blockingOnly, wait, limit)).RootElement;
            static int[] Sessions(JsonElement root) =>
                root.GetProperty("queries").EnumerateArray().Select(r => r.GetProperty("session_id").GetInt32()).ToArray();

            /* No wait filter: the seven rows (the WAITFOR shell stays as a head blocker), and the echo says there was none. */
            var all = await ActiveAsync();
            Assert.Equal(7, all.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(JsonValueKind.Null, all.GetProperty("filters_applied").GetProperty("wait_type").ValueKind);

            /* Lowercase input finds the exact name AND the trailing-space row. The page is newest capture first, highest CPU first within
               one, so 61 (space) leads 63 and the earlier capture's 61 comes last. 62 (another wait) and 64 (no wait) are out. The echo
               is the value the caller sent, not the upper-cased match key. */
            var latch = await ActiveAsync(wait: "pageiolatch_sh");
            Assert.Equal(3, latch.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(new[] { 61, 63, 61 }, Sessions(latch));
            Assert.Equal("pageiolatch_sh", latch.GetProperty("filters_applied").GetProperty("wait_type").GetString());

            /* The input is trimmed (the echo names what was applied); a blank is no filter at all. */
            var padded = await ActiveAsync(wait: "  PAGEIOLATCH_SH  ");
            Assert.Equal(3, padded.GetProperty("total_snapshots").GetInt64());
            Assert.Equal("PAGEIOLATCH_SH", padded.GetProperty("filters_applied").GetProperty("wait_type").GetString());
            var blank = await ActiveAsync(wait: "   ");
            Assert.Equal(7, blank.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(JsonValueKind.Null, blank.GetProperty("filters_applied").GetProperty("wait_type").ValueKind);

            /* A blocker on another wait leaves the page. 55 waits on LCK_M_X; its blocker 60 waits on WAITFOR, so 60 is not in the
               filtered population and the victim says why, as it does for a blocker in another database. */
            var locks = await ActiveAsync(wait: "LCK_M_X");
            Assert.Equal(1, locks.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(new[] { 55 }, Sessions(locks));
            Assert.Equal("filtered", Assert.Single(locks.GetProperty("queries").EnumerateArray()).GetProperty("blocker_not_shown").GetString());

            /* It ANDs with database_name. */
            var otherDbLatch = await ActiveAsync(database: OtherDb, wait: "PAGEIOLATCH_SH");
            Assert.Equal(1, otherDbLatch.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(new[] { 63 }, Sessions(otherDbLatch));
            var dbLatch = await ActiveAsync(database: Db, wait: "PAGEIOLATCH_SH");
            Assert.Equal(2, dbLatch.GetProperty("total_snapshots").GetInt64());
            Assert.Equal(new[] { 61, 61 }, Sessions(dbLatch));

            /* The cap and the truncation flag are measured on the filtered population: three matching rows under limit 2. */
            var cut = await ActiveAsync(wait: "PAGEIOLATCH_SH", limit: 2);
            Assert.True(cut.GetProperty("truncated").GetBoolean());
            Assert.Equal(2, cut.GetProperty("snapshots_returned").GetInt32());
            Assert.Equal(3, cut.GetProperty("total_snapshots").GetInt64());

            /* A miss names the filter instead of calling the window empty, and the three filters are named in one fixed order. */
            var miss = await ActiveAsync(wait: "NO_SUCH_WAIT");
            Assert.Equal("empty", miss.GetProperty("status").GetString());
            Assert.Contains("wait_type 'NO_SUCH_WAIT'", miss.GetProperty("message").GetString(), StringComparison.Ordinal);
            var missAll = await ActiveAsync(database: Db, blockingOnly: true, wait: "NO_SUCH_WAIT");
            Assert.Contains($"database_name '{Db}' with blocking_only with wait_type 'NO_SUCH_WAIT'", missAll.GetProperty("message").GetString(), StringComparison.Ordinal);

            /* Equality only: a % or _ in the input is literal, so no pattern reaches PAGEIOLATCH_SH. */
            foreach (var pattern in new[] { "PAGEIOLATCH_%", "PAGEIOLATCH_S_", "%" })
                Assert.Equal("empty", (await ActiveAsync(wait: pattern)).GetProperty("status").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task DailySummary_StopsPaintingPurgedDaysGreen_AndPublishesTheHorizon()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live retention-ghost test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            /* One reading of the clock (#5496), through LiveClock so a run can be placed at a day's last second: every
               seed, the expected horizon and today's row come from this instant. The reader's own horizon and default-date
               clock is pinned to the same instant, since a midnight between the two readings moves both by a day. The
               range tool ends at the real clock, so a test clock on a later day would put today's row outside it. */
            var now = LiveClock.NowNotAfterReal();
            DarlingHealthReader.ClockForTests = () => now;
            var today = now.Date;
            /* Inside the collection log's 60-day horizon, outside the signals' 30 — the ghost stretch. */
            var ghostDay = today.AddDays(-45);
            /* Inside every default horizon; becomes a ghost once ONE signal's retention is overridden to 10. */
            var nearDay = today.AddDays(-20);
            var expectedHorizon = DailySummaryRetention.HorizonFor(now, DarlingRetention.DataRetentionBaseDays);

            /* Today's run has to land on today: two minutes back crosses midnight UTC in a day's first two
               minutes, which failed CI at 00:01Z. Lite's twin carries the same guard (#3963). */
            await SeedRunAsync(connection, ct, now.AddMinutes(-2) < today ? now : now.AddMinutes(-2), "SUCCESS");
            await SeedRunAsync(connection, ct, ghostDay.AddHours(12), "SUCCESS");
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, ServerName, today, now, ct);
            await SeedRunAsync(connection, ct, nearDay.AddHours(12), "SUCCESS");

            var range = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummaryRange(postgres, ServerName, 60)).RootElement;
            Assert.Equal(expectedHorizon.ToString("yyyy-MM-dd"), range.GetProperty("retention_horizon").GetString());
            Assert.Equal(3, range.GetProperty("day_count").GetInt32());
            Assert.Equal(1, range.GetProperty("days_before_horizon").GetInt32());
            Assert.Equal(1, range.GetProperty("purged_day_count").GetInt32());
            Assert.Equal(2, range.GetProperty("collected_day_count").GetInt32());

            var days = range.GetProperty("days").EnumerateArray().ToArray();
            var ghost = Assert.Single(days, d => d.GetProperty("summary_date").GetString() == ghostDay.ToString("yyyy-MM-dd"));
            /* The day the run record kept on the spine: runs = 1, every signal a COALESCEd zero — and it is
               NOT Healthy. */
            Assert.Equal(1, ghost.GetProperty("collection_runs").GetInt64());
            Assert.Equal("purged", ghost.GetProperty("data_state").GetString());
            Assert.Equal("NoData", ghost.GetProperty("health_band").GetString());
            /* #3653: one band, one spelling \u2014 overall_health carries the same token health_band does. */
            Assert.Equal("NoData", ghost.GetProperty("overall_health").GetString());
            Assert.Contains("PURGED", ghost.GetProperty("data_note").GetString(), StringComparison.Ordinal);
            Assert.Contains(expectedHorizon.ToString("yyyy-MM-dd"), ghost.GetProperty("data_note").GetString(), StringComparison.Ordinal);

            var live = Assert.Single(days, d => d.GetProperty("summary_date").GetString() == today.ToString("yyyy-MM-dd"));
            Assert.Equal("collected", live.GetProperty("data_state").GetString());
            Assert.Equal("Healthy", live.GetProperty("overall_health").GetString());
            Assert.Equal(JsonValueKind.Null, live.GetProperty("data_note").ValueKind);

            /* The single-day read of the ghost refuses a verdict, in the miss vocabulary's own word for it. */
            var single = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummary(postgres, ServerName, ghostDay.ToString("yyyy-MM-dd"))).RootElement;
            Assert.Equal("unavailable", single.GetProperty("status").GetString());
            Assert.Contains("retention_horizon", single.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal("purged", single.GetProperty("hints").GetProperty("data_state").GetString());
            Assert.Equal(1, single.GetProperty("hints").GetProperty("collection_runs").GetInt64());

            /* And of a collected day, the verdict with its state. */
            var todayRow = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummary(postgres, ServerName)).RootElement;
            Assert.Equal("collected", todayRow.GetProperty("data_state").GetString());
            Assert.Equal(expectedHorizon.ToString("yyyy-MM-dd"), todayRow.GetProperty("retention_horizon").GetString());

            /* summary_date is exact ISO-8601: the ambiguous spelling is refused, not guessed at. */
            Assert.StartsWith("Invalid summary_date value '01/02/2026'", McpHelpers.ErrorMessageOf(await DarlingMcpHealthTools.GetDailySummary(postgres, ServerName, "01/02/2026")), StringComparison.Ordinal);

            /* A signal row surviving before the horizon (the purge has not reached it — gate-held, paused,
               or simply not yet run) turns the shell into past_horizon: the row is real, the verdict is
               still withheld, and the day is NOT called purged because that would be false. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(ghostDay.AddHours(6)), ServerId, ServerName,
                DarlingMcpTestData.Naive(ghostDay.AddHours(6)), "process1", "DELETE FROM Posts", "<deadlock/>");
            /* #4232: ghostDay is 45 days closed, well outside the cache's two-hour grace, so without this the
               range read below would serve the block the FIRST read (above) warmed and never see this insert
               -- a real backfill lands within the cache's one-hour contract, not this test's next statement. */
            DarlingHealthReader.ResetRangeCacheForTests();
            var survived = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummaryRange(postgres, ServerName, 60)).RootElement;
            Assert.Equal(1, survived.GetProperty("days_before_horizon").GetInt32());
            Assert.Equal(0, survived.GetProperty("purged_day_count").GetInt32());
            var pastHorizon = Assert.Single(survived.GetProperty("days").EnumerateArray(), d => d.GetProperty("summary_date").GetString() == ghostDay.ToString("yyyy-MM-dd"));
            Assert.Equal("past_horizon", pastHorizon.GetProperty("data_state").GetString());
            Assert.Equal("NoData", pastHorizon.GetProperty("health_band").GetString());
            Assert.Equal(1, pastHorizon.GetProperty("deadlock_count").GetInt64());
            Assert.Contains("1 of 7 signal sources", pastHorizon.GetProperty("data_note").GetString(), StringComparison.Ordinal);
            /* The single-day read of a past-horizon day is a DATA payload (the rows are there), not unavailable. */
            var singlePast = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummary(postgres, ServerName, ghostDay.ToString("yyyy-MM-dd"))).RootElement;
            Assert.Equal("past_horizon", singlePast.GetProperty("data_state").GetString());
            Assert.Equal("NoData", singlePast.GetProperty("overall_health").GetString());
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM deadlocks WHERE server_id = {ServerId}");

            /* The horizon is the store's EFFECTIVE retention: a fleet-wide override shortening one signal
               collector to 10 days moves it, and the 20-day-old run becomes a ghost too. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config_collector_schedules (server_id, collector_name, retention_days, enabled) VALUES (NULL, 'deadlocks', 10, TRUE)");
            /* #4232: the DELETE above mutated ghostDay's rows again (the same closed day the reset before
               `survived` already covered once) -- reset again so this read reflects it rather than the block
               `survived` warmed. */
            DarlingHealthReader.ResetRangeCacheForTests();
            var shortened = JsonDocument.Parse(await DarlingMcpHealthTools.GetDailySummaryRange(postgres, ServerName, 60)).RootElement;
            Assert.Equal(DailySummaryRetention.HorizonFor(now, 10).ToString("yyyy-MM-dd"), shortened.GetProperty("retention_horizon").GetString());
            Assert.Equal(2, shortened.GetProperty("days_before_horizon").GetInt32());
            var near = Assert.Single(shortened.GetProperty("days").EnumerateArray(), d => d.GetProperty("summary_date").GetString() == nearDay.ToString("yyyy-MM-dd"));
            Assert.Equal("purged", near.GetProperty("data_state").GetString());

            bodySucceeded = true;
        }
        finally
        {
            DarlingHealthReader.ClockForTests = null;
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static string[] Hashes(JsonElement root) =>
        root.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("query_hash").GetString()!).ToArray();

    private static JsonElement Row(JsonElement[] rows, int sessionId) =>
        Assert.Single(rows, r => r.GetProperty("session_id").GetInt32() == sessionId);

    private static async Task PlantQueryAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string queryHash, string queryText, long cpuUs, int maxDop)
    {
        var digest = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(queryText));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name,
                                       query_hash, query_plan_hash, sql_handle, plan_handle, query_text,
                                       query_text_digest, delta_execution_count, delta_worker_time,
                                       delta_elapsed_time, delta_logical_reads, min_dop, max_dop)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, Db,
            queryHash, "0xPLANHASH", "0xSQLH" + queryHash, "0xPLANH", queryText,
            digest, 10L, cpuUs, cpuUs, 100L, 1, maxDop);
    }

    private static Task PlantQueryStoreAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, DateTime firstExecution, long queryId, string moduleName, long intervalId, long executions, long avgDurationUs) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name,
                                             query_id, plan_id, runtime_stats_interval_id, first_execution_time,
                                             last_execution_time, execution_type_desc, query_hash, query_plan_hash,
                                             module_name, execution_count, avg_duration_us, avg_cpu_time_us, query_text)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, Db,
            queryId, queryId * 10, intervalId, firstExecution,
            at, "Regular", $"0xQS{queryId}", $"0xQSP{queryId}",
            moduleName, executions, avgDurationUs, avgDurationUs / 2, $"SELECT {queryId}");

    /// <summary>
    /// One query_snapshots row. <paramref name="waitType"/> is the row's own wait; left null it is the old default, LCK_M_X for
    /// a blocked row and no wait for the rest (#5235 lets a test name any wait, a trailing space included).
    /// </summary>
    private static Task PlantSnapshotAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, int sessionId, string database, string text, int blockingSessionId, long cpuMs,
        string? waitType = null) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, wait_type, cpu_time_ms, total_elapsed_time_ms, request_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, sessionId, database, text,
            blockingSessionId > 0 ? "suspended" : "running", blockingSessionId, waitType ?? (blockingSessionId > 0 ? "LCK_M_X" : null), cpuMs, cpuMs * 2, 0);

    private static Task SeedRunAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string status) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            CollectionIdGenerator.Next(), ServerId, ServerName, "wait_stats",
            DarlingMcpTestData.Naive(collectionTimeUtc), 100, status, null, 10, 80, 20);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var sql = string.Join(" ", new[] { "query_stats", "query_store_stats", "query_snapshots", "collection_log", "deadlocks" }
            .Select(tbl => $"DELETE FROM {tbl} WHERE server_id = {ServerId};"));
        sql += " DELETE FROM config_collector_schedules WHERE server_id IS NULL AND collector_name = 'deadlocks' AND retention_days = 10;";
        sql += $" DELETE FROM servers WHERE server_id = {ServerId};";
        sql += $" DELETE FROM config_monitored_servers WHERE server_id = {ServerId};";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
