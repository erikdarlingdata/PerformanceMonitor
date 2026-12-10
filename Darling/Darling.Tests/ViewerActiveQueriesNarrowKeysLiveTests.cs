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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10128: the Viewer's Active Queries read takes its page by narrow keys, so the page sort holds no query text. A top-N sort over the grid's wide rows keeps up to
/// twice the page's rows before it prunes, and when a heap scan or bitmap heap scan feeds it out of order and that outgrows <c>work_mem</c>, it writes the whole window
/// to temp. The read now sorts the four sort columns and <c>collection_id</c> for the page (<c>page AS MATERIALIZED</c>), then reads the grid's columns for those rows in one scan of the window:
/// the window's bounds, the population, <c>collection_time</c> at or after the page's oldest capture and <c>collection_id = ANY</c> of the page's ids. No join to the page and no per-row lookup,
/// so over compressed chunks nothing decompresses a batch per row, and the one sort over wide rows holds exactly the page's rows.
/// <para>The settings the tests depend on, each pair covered here. Planner: <c>enable_indexscan</c> and <c>enable_bitmapscan</c> on (the default feed) and both off (an unordered
/// feed that reaches the page sort in heap order). <c>max_parallel_workers_per_gather</c> is 0 in every session so no Gather Merge moves the sort. <c>work_mem</c>: 64MB (nothing
/// spills) and 3MB (the current statement's page sort of up to 2,000 rows of about 1.45 KB does not fit, and the new statement's sort of 1,000 does). <c>temp_file_limit</c>: unset and 1MB. The page cap is the statement's
/// 1,000, and the window is under it and over it. The seed is 400 captures of 10 sessions with incompressible query text, so the rows stay inline in the heap, and no two rows tie on the four sort columns.
/// The plan-shape test reads <c>EXPLAIN (ANALYZE, VERBOSE)</c> of the new statement: every Sort that outputs the query text takes in at most the rows the statement returns, and no Nested Loop has a scan of
/// the table on its inner side. The current statement's text is kept here as the expected side. Skips without <c>DARLING_TEST_PG</c>, like its siblings.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerActiveQueriesNarrowKeysLiveTests
{
    private const string ServerName = "darling-viewer-narrow-keys-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live Active Queries narrow-keys test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const int Captures = 400;
    private const int SessionsPerCapture = 10;
    private const int CaptureSpacingSeconds = 10;
    private const string Wide = "window over the cap, database filter off, include monitor off";

    private const string Columns = """
            session_id,
            database_name,
            elapsed_time_formatted,
            query_text,
            status,
            blocking_session_id,
            wait_type,
            wait_time_ms,
            wait_resource,
            cpu_time_ms,
            total_elapsed_time_ms,
            reads,
            writes,
            logical_reads,
            granted_query_memory_gb,
            transaction_isolation_level,
            dop,
            parallel_worker_count,
            query_plan IS NOT NULL AS has_query_plan,
            live_query_plan IS NOT NULL AS has_live_query_plan,
            collection_time,
            login_name,
            host_name,
            program_name,
            open_transaction_count,
            percent_complete,
            query_hash,
            requested_memory_mb,
            used_memory_mb,
            max_used_memory_mb,
            tempdb_current_mb,
            tempdb_allocations_mb,
            tran_log_used_mb,
            tran_start_time,
            request_id
        """;

    private static readonly string Population = $"""
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        AND   ($5::boolean OR {MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        AND   (query_text NOT LIKE 'WAITFOR%' OR (collection_time, session_id) IN (SELECT head_time, head_session FROM heads))
        """;

    /* The statement the read ran before it took its page by narrow keys: the count as its own aggregate, then a top-N sort over the grid's wide columns. */
    private static readonly string CurrentStatement = $"""
        WITH heads AS (
            SELECT DISTINCT collection_time AS head_time, blocking_session_id AS head_session
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
        ),
        matched_count AS (
            SELECT COUNT(*) AS total_count
            {Population}
        )
        SELECT
        {Columns},
            (SELECT total_count FROM matched_count) AS total_count
        {Population}
        ORDER BY collection_time DESC, cpu_time_ms DESC, session_id, request_id
        LIMIT 1000
        """;

    private static string NewStatement => ViewerDataService.LatestQuerySnapshotsSql;

    /// <summary>One value pair of the settings: the window, the database filter and the include-monitor switch.</summary>
    private sealed record Setting(string Label, DateTime Start, DateTime End, string[]? Databases, bool IncludeMonitor);

    private static IEnumerable<Setting> Settings(DateTime end)
    {
        /* Captures sit at end - c * 10 s for c = 1..400. The narrow window holds captures 1..80 (800 rows before any filter), the wide one all 400 (4,000). */
        var windows = new (string Name, DateTime Start)[]
        {
            ("under the cap", end.AddSeconds(-(80 * CaptureSpacingSeconds + 5))),
            ("over the cap", end.AddHours(-2)),
        };
        foreach (var (name, start) in windows)
        {
            foreach (var databases in new string[]?[] { null, new[] { "AppDb" } })
            {
                foreach (var includeMonitor in new[] { false, true })
                {
                    yield return new Setting(
                        $"window {name}, database filter {(databases is null ? "off" : "on")}, include monitor {(includeMonitor ? "on" : "off")}",
                        start, end, databases, includeMonitor);
                }
            }
        }
    }

    /// <summary>A session of the store with its planner and memory pinned: the feed, <c>work_mem</c> and <c>temp_file_limit</c>.</summary>
    private sealed record Session(string Name, string WorkMem, bool UnorderedFeed, string? TempFileLimit)
    {
        public string ConnectionString(string cs)
        {
            var options = $"-c work_mem={WorkMem} -c max_parallel_workers_per_gather=0";
            if (UnorderedFeed)
            {
                options += " -c enable_indexscan=off -c enable_bitmapscan=off";
            }

            if (TempFileLimit is not null)
            {
                options += $" -c temp_file_limit={TempFileLimit}";
            }

            return new NpgsqlConnectionStringBuilder(cs) { Options = options }.ConnectionString;
        }
    }

    private static readonly Session Reference = new("default feed, work_mem 64MB", "64MB", UnorderedFeed: false, TempFileLimit: null);
    private static readonly Session Unordered = new("unordered feed, work_mem 3MB", "3MB", UnorderedFeed: true, TempFileLimit: null);
    private static readonly Session UnorderedLowered = new("unordered feed, work_mem 3MB, temp_file_limit 1MB", "3MB", UnorderedFeed: true, TempFileLimit: "1MB");

    /* Sessions 1..10 per capture. Odd sessions are in AppDb, even in OtherDb. Session 9 is the monitor's own program, session 10 has no program name.
       Session 6 is an idle WAITFOR shell in every seventh capture and a head blocker (session 5 names it as its blocker) in captures 2 and 40. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop, parallel_worker_count, login_name, host_name, program_name, open_transaction_count, request_id)
SELECT $1::bigint + c * 100 + s,
       $4::timestamp - c * INTERVAL '10 seconds',
       $2::int, $3::text, s,
       CASE WHEN s % 2 = 1 THEN 'AppDb' ELSE 'OtherDb' END,
       '00 00:05:00.000',
       CASE WHEN s = 6 AND (c % 7 = 0 OR c IN (2, 40)) THEN 'WAITFOR DELAY ''00:10:00'''
            ELSE 'SELECT ' || (SELECT string_agg(md5(random()::text || g::text || c::text || s::text), '') FROM generate_series(1, 40) AS g) END,
       'suspended',
       CASE WHEN s = 5 AND c IN (2, 40) THEN 6 ELSE 0 END,
       NULL, 0, ((c * 7 + s * 13) % 50)::bigint, 300000, 100, 0, 2000, 0.5, 'Read Committed', 1, 0, 'sa', 'APP01',
       CASE WHEN s = 9 THEN 'PerformanceMonitor - collector' WHEN s = 10 THEN NULL ELSE 'Orders.Api' END,
       1, (s % 3)
FROM generate_series(1, $5::int) AS c, generate_series(1, $6::int) AS s",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end), Captures, SessionsPerCapture);

        /* Analyzed before any statement runs, so the planner prices every statement from the table's real row counts and every run chooses the same plan. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_snapshots");
    }

    private static async Task<NpgsqlConnection> OpenAndResetAsync(string cs, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        /* Dead rows from an earlier test are reclaimed before the next seed, so the heap does not grow with every test and move the planner's page counts. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "VACUUM collect.query_snapshots");
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return connection;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collect.query_snapshots WHERE server_id = {ServerId}; DELETE FROM collect.servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    private static void AddParameters(NpgsqlCommand command, Setting setting)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.Start) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.End) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)setting.Databases ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = setting.IncludeMonitor });
    }

    /// <summary>Every column of every row, in the order the statement returned them.</summary>
    private static async Task<List<object?[]>> RunAsync(string cs, string sql, Setting setting, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        AddParameters(command, setting);
        var rows = new List<object?[]>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object?[reader.FieldCount];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            rows.Add(values);
        }

        return rows;
    }

    /// <summary>The statement's plan as JSON from EXPLAIN, analyzed with buffers when <paramref name="analyze"/>, else verbose without running it.</summary>
    private static async Task<JsonElement> PlanAsync(string cs, string sql, Setting setting, bool analyze, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        var options = analyze ? "ANALYZE, VERBOSE, BUFFERS, FORMAT JSON" : "VERBOSE, FORMAT JSON";
        await using var command = new NpgsqlCommand($"EXPLAIN ({options}) " + sql, connection);
        AddParameters(command, setting);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        return JsonDocument.Parse(json).RootElement[0].GetProperty("Plan").Clone();
    }

    private static IEnumerable<JsonElement> Nodes(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                foreach (var below in Nodes(child))
                {
                    yield return below;
                }
            }
        }
    }

    /// <summary>Each plan node that wrote temp blocks, as "Node Type (written blocks written, read blocks read)".</summary>
    private static List<string> TempWritingNodes(JsonElement plan) =>
        Nodes(plan)
            .Where(n => n.TryGetProperty("Temp Written Blocks", out var w) && w.GetInt64() > 0)
            .Select(n => $"{n.GetProperty("Node Type").GetString()} ({n.GetProperty("Temp Written Blocks").GetInt64()} blocks written, {(n.TryGetProperty("Temp Read Blocks", out var r) ? r.GetInt64() : 0)} read)")
            .ToList();

    private static string Describe(List<object?[]> rows) =>
        $"{rows.Count} rows, total {(rows.Count == 0 ? "none" : rows[0][^1])}";

    private static void AssertSameRows(string label, List<object?[]> expected, List<object?[]> actual)
    {
        Assert.True(expected.Count == actual.Count, $"{label}: current {Describe(expected)}, new {Describe(actual)}");
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.True(expected[i].SequenceEqual(actual[i]), $"{label}: row {i} differs");
        }
    }

    private static async Task SeedStoreAsync(string cs, DateTime end, CancellationToken ct)
    {
        using var connection = await OpenAndResetAsync(cs, ct);
        await SeedAsync(connection, end, ct);
    }

    /* The new statement returns the current statement's rows in the current statement's order with its total, for every pair of settings, under the default feed and under
       an unordered feed, and under the lowered temp_file_limit. The head-blocker WAITFOR row of captures 2 and 40 is on the over-cap pages with include monitor on. */
    [Fact]
    public async Task TheNewStatement_ReturnsTheCurrentStatementsRowsOrderAndTotal_ForEveryPairOfSettings()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await SeedStoreAsync(cs!, end, ct);

            var sawOverCap = false;
            var sawUnderCap = false;
            var sawHeadWaitfor = false;
            foreach (var session in new[] { Reference, Unordered, UnorderedLowered })
            {
                foreach (var setting in Settings(end))
                {
                    var expected = await RunAsync(Reference.ConnectionString(cs!), CurrentStatement, setting, ct);
                    var actual = await RunAsync(session.ConnectionString(cs!), NewStatement, setting, ct);
                    Assert.True(expected.Count > 0, $"{setting.Label}: the current statement returned no rows, so the pair proves nothing");
                    AssertSameRows($"{setting.Label} ({session.Name})", expected, actual);

                    var total = (long)expected[0][^1]!;
                    if (total > 1000)
                    {
                        sawOverCap = true;
                        Assert.Equal(1000, expected.Count);
                    }
                    else
                    {
                        sawUnderCap = true;
                        Assert.Equal(total, expected.Count);
                    }

                    sawHeadWaitfor |= actual.Any(r => r[3] is string text && text.StartsWith("WAITFOR", StringComparison.Ordinal));
                }
            }

            Assert.True(sawOverCap && sawUnderCap, "the pairs must cover a window under the cap and one over it");
            Assert.True(sawHeadWaitfor, "the WAITFOR head blocker must be on a page");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The cause, by plan node: under an unordered feed and a work_mem the current statement's page sort of wide rows does not fit, the current statement writes temp
       blocks in a Sort node and the new statement writes none in any node, for every pair of settings. */
    [Fact]
    public async Task UnderAnUnorderedFeedAndASmallWorkMem_TheCurrentStatementWritesTemp_AndTheNewStatementWritesNone()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await SeedStoreAsync(cs!, end, ct);

            var wide = Settings(end).First(s => s.Label == Wide);
            var current = TempWritingNodes(await PlanAsync(Unordered.ConnectionString(cs!), CurrentStatement, wide, analyze: true, ct));
            TestContext.Current.TestOutputHelper?.WriteLine("current temp-writing nodes: " + string.Join(", ", current));
            Assert.Contains(current, n => n.StartsWith("Sort ", StringComparison.Ordinal));

            foreach (var setting in Settings(end))
            {
                var fix = TempWritingNodes(await PlanAsync(Unordered.ConnectionString(cs!), NewStatement, setting, analyze: true, ct));
                Assert.True(fix.Count == 0, $"{setting.Label}: the new statement wrote temp: {string.Join(", ", fix)}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* Under a lowered temp_file_limit and an unordered feed, the current statement fails with 53400 over the wide window and the new statement returns the rows. */
    [Fact]
    public async Task UnderALoweredTempFileLimit_TheCurrentStatementFailsWith53400_AndTheNewStatementReturnsRows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await SeedStoreAsync(cs!, end, ct);

            var wide = Settings(end).First(s => s.Label == Wide);
            var failure = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(UnorderedLowered.ConnectionString(cs!), CurrentStatement, wide, ct));
            Assert.Equal("53400", failure.SqlState);

            var expected = await RunAsync(Reference.ConnectionString(cs!), CurrentStatement, wide, ct);
            var actual = await RunAsync(UnorderedLowered.ConnectionString(cs!), NewStatement, wide, ct);
            AssertSameRows(wide.Label + " under the lowered limit", expected, actual);
            Assert.Equal(1000, actual.Count);

            await using var viewer = new ViewerDataService(UnorderedLowered.ConnectionString(cs!));
            var (total, rows) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, wide.Start, wide.End, cancellationToken: ct);
            Assert.Equal((long)expected[0][^1]!, total);
            Assert.Equal(expected.Select(r => (int)r[0]!).ToArray(), rows.Select(r => r.SessionId).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>A node that reads the table: a scan of <c>query_snapshots</c> or of one of its chunks (compressed or not).</summary>
    private static bool ScansTheTable(JsonElement node) =>
        node.TryGetProperty("Relation Name", out var relation)
        && relation.GetString() is { } name
        && (name == "query_snapshots" || name.StartsWith("_hyper_", StringComparison.Ordinal) || name.StartsWith("compress_hyper_", StringComparison.Ordinal));

    /// <summary>The rows a Sort takes in: its child's actual rows across its loops.</summary>
    private static double SortInputRows(JsonElement sort)
    {
        var child = sort.GetProperty("Plans").EnumerateArray().First();
        return child.GetProperty("Actual Rows").GetDouble() * child.GetProperty("Actual Loops").GetDouble();
    }

    /// <summary>What the plan shape forbids in <paramref name="plan"/>, as one line per breach: a Sort that outputs a wide column over more rows than the statement returns, and a Nested Loop whose inner side scans the table.</summary>
    private static List<string> ShapeBreaches(JsonElement plan)
    {
        var returned = plan.GetProperty("Actual Rows").GetDouble() * plan.GetProperty("Actual Loops").GetDouble();
        var breaches = new List<string>();
        foreach (var node in Nodes(plan))
        {
            var type = node.GetProperty("Node Type").GetString()!;
            if (type.EndsWith("Sort", StringComparison.Ordinal))
            {
                var output = string.Join(", ", node.GetProperty("Output").EnumerateArray().Select(o => o.GetString()));
                if (output.Contains("query_text", StringComparison.Ordinal) && SortInputRows(node) > returned)
                {
                    breaches.Add($"a {type} outputs query_text over {SortInputRows(node)} rows, the statement returns {returned}");
                }
            }
            else if (type == "Nested Loop")
            {
                foreach (var inner in node.GetProperty("Plans").EnumerateArray().Where(p => p.TryGetProperty("Parent Relationship", out var rel) && rel.GetString() == "Inner"))
                {
                    foreach (var scan in Nodes(inner).Where(ScansTheTable))
                    {
                        breaches.Add($"a Nested Loop probes the table on its inner side ({scan.GetProperty("Node Type").GetString()} of {scan.GetProperty("Relation Name").GetString()})");
                    }
                }
            }
        }

        return breaches;
    }

    /* The page's rows are read in one scan, not one probe per row: whatever feeds it, every Sort that outputs the query text takes in at most the rows the statement returns, and no
       Nested Loop has a scan of the table on its inner side (the per-row probe that decompresses one batch per row over compressed chunks). */
    [Fact]
    public async Task TheNewStatementsWideSortsHoldOnlyThePageRows_AndItNeverProbesTheTablePerRow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await SeedStoreAsync(cs!, end, ct);

            var sawWideSort = false;
            foreach (var session in new[] { Reference, Unordered })
            {
                foreach (var setting in Settings(end))
                {
                    var plan = await PlanAsync(session.ConnectionString(cs!), NewStatement, setting, analyze: true, ct);
                    var breaches = ShapeBreaches(plan);
                    Assert.True(breaches.Count == 0, $"{session.Name}, {setting.Label}: {string.Join("; ", breaches)}");
                    sawWideSort |= Nodes(plan).Any(n => n.GetProperty("Node Type").GetString()!.EndsWith("Sort", StringComparison.Ordinal)
                        && string.Join(", ", n.GetProperty("Output").EnumerateArray().Select(o => o.GetString())).Contains("query_text", StringComparison.Ordinal));
                }
            }

            Assert.True(sawWideSort, "the statement's own sort of the page's rows must be in a plan, or the row bound proves nothing");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }
}
