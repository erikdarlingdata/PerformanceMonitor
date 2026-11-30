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
/// #10110: the Viewer's Active Queries read over a wide window must not hold the window's wide rows. A statement that counts the window with
/// <c>COUNT(*) OVER ()</c> over the grid's columns, query text among them, keeps every matched row in a tuplestore before the top 1,000 can be taken, so a
/// busy server's 30 day window passes the store's <c>temp_file_limit</c> and the read fails with 53400. The read counts with its own aggregate and takes the
/// newest 1,000 rows with a plain top-N sort.
/// <para>The settings the read depends on, each pair covered here: window under the 1,000 row cap and over it, database filter on and off, include-monitor
/// on and off, a <c>WAITFOR</c> head-blocker row present, and <c>temp_file_limit</c> lowered and unset. The seed is 400 captures of 10 sessions with
/// incompressible query text, so a window's rows stay inline in the heap. The session's <c>work_mem</c> is set so the sort that takes the newest 1,000 rows fits
/// in it under any plan, while the full window does not. Skips without <c>DARLING_TEST_PG</c>, like its siblings.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerActiveQueriesTempLimitLiveTests
{
    private const string ServerName = "darling-active-queries-temp-limit-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live Active Queries temp-limit test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const int Captures = 400;
    private const int SessionsPerCapture = 10;
    private const int CaptureSpacingSeconds = 10;
    private const string WorkMem = "5MB";
    private const string LoweredTempFileLimit = "1MB";

    /* The work_mem PgLogEventsTempLimitLiveTests reads its sessions under, through SessionString. */
    private const string PgLogEventsWorkMem = "3MB";

    /* The window-aggregate form of the read, kept as the oracle: COUNT(*) OVER () over the grid's columns, then the top-N sort. */
    private static readonly string DevStatement = $"""
        SELECT
        {Columns},
            COUNT(*) OVER () AS total_count
        FROM query_snapshots
        LEFT JOIN (
            SELECT DISTINCT collection_time AS head_time, blocking_session_id AS head_session
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
        ) AS h
          ON  h.head_time = query_snapshots.collection_time
          AND h.head_session = query_snapshots.session_id
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        AND   ($5::boolean OR {MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        AND   (query_text NOT LIKE 'WAITFOR%' OR h.head_session IS NOT NULL)
        ORDER BY collection_time DESC, cpu_time_ms DESC, session_id, request_id
        LIMIT 1000
        """;

    private const string Columns = """
            session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, wait_resource,
            cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop,
            parallel_worker_count, query_plan IS NOT NULL AS has_query_plan, live_query_plan IS NOT NULL AS has_live_query_plan, collection_time,
            login_name, host_name, program_name, open_transaction_count, percent_complete, query_hash, requested_memory_mb, used_memory_mb,
            max_used_memory_mb, tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb, tran_start_time, request_id
        """;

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

    /* Sessions 1..10 per capture. Odd sessions are in AppDb, even in OtherDb. Session 9 is the monitor's own program, session 10 has no program name.
       Session 6 is an idle WAITFOR shell in every seventh capture and a head blocker (session 5 names it as its blocker) in captures 2 and 40. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await InsertAsync(connection, end, ct);

        /* The seed is analyzed before any statement runs, so the planner prices both statements from the table's real row counts and widths and every run
           chooses the same plan. A freshly inserted table has no statistics, and the frozen statement's plan then depends on whether autovacuum has analyzed it. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_snapshots");
    }

    private static async Task InsertAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct) =>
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
       1, 0
FROM generate_series(1, $5::int) AS c, generate_series(1, $6::int) AS s",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end), Captures, SessionsPerCapture);

    private static async Task<NpgsqlConnection> OpenAndResetAsync(string cs, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        /* The rows an earlier test left are dead until a vacuum reclaims them, and the next seed would extend the heap past them. The planner prices a scan by
           the table's page count, so a table that grows with every test moves both statements to different plans. */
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

    /// <summary>The store's own connection string with the session's <c>work_mem</c> pinned, and its <c>temp_file_limit</c> lowered when asked. The session <see cref="PgLogEventsTempLimitLiveTests"/> reads under.</summary>
    internal static string SessionString(string cs, bool lowered) =>
        new NpgsqlConnectionStringBuilder(cs)
        {
            Options = lowered ? $"-c work_mem={PgLogEventsWorkMem} -c temp_file_limit={LoweredTempFileLimit}" : $"-c work_mem={PgLogEventsWorkMem}",
        }.ConnectionString;

    /// <summary>
    /// The session this class runs its statements under. <c>work_mem</c> is large enough that the new statement's top-N sort of the newest 1,000 wide rows stays
    /// in memory under every plan the store can choose for it, whether an index scan feeds the sort in order or a heap scan feeds it unordered, and small
    /// enough that the dev statement's window aggregate, which holds all of the wide window's rows, still spills. A lowered <c>temp_file_limit</c> stops that spill.
    /// </summary>
    private static string ViewerSession(string cs, bool lowered) =>
        new NpgsqlConnectionStringBuilder(cs)
        {
            Options = lowered ? $"-c work_mem={WorkMem} -c temp_file_limit={LoweredTempFileLimit}" : $"-c work_mem={WorkMem}",
        }.ConnectionString;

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

    /// <summary>The plan the store chooses for the statement and setting, as text, without running it.</summary>
    private static async Task<string> PlanAsync(string cs, string sql, Setting setting, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand("EXPLAIN (COSTS OFF) " + sql, connection);
        AddParameters(command, setting);
        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            lines.Add(reader.GetString(0));
        }

        return string.Join(Environment.NewLine, lines);
    }

    private static string Describe(List<object?[]> rows) =>
        $"{rows.Count} rows, total {(rows.Count == 0 ? "none" : rows[0][^1])}";

    /* The new statement returns the dev statement's rows in the dev statement's order with the dev statement's total, for every pair of settings. */
    [Fact]
    public async Task TheNewStatement_ReturnsTheDevStatementsRowsOrderAndTotal_ForEveryPairOfSettings()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            using (var connection = await OpenAndResetAsync(cs!, ct))
            {
                await SeedAsync(connection, end, ct);
            }

            var unset = ViewerSession(cs!, lowered: false);
            var sawOverCap = false;
            var sawUnderCap = false;
            foreach (var setting in Settings(end))
            {
                var dev = await RunAsync(unset, DevStatement, setting, ct);
                var fix = await RunAsync(unset, ViewerDataService.LatestQuerySnapshotsSql, setting, ct);

                Assert.True(dev.Count > 0, $"{setting.Label}: the dev statement returned no rows, so the pair proves nothing");
                Assert.True(dev.Count == fix.Count, $"{setting.Label}: dev {Describe(dev)}, fix {Describe(fix)}");
                for (var i = 0; i < dev.Count; i++)
                {
                    Assert.True(dev[i].SequenceEqual(fix[i]), $"{setting.Label}: row {i} differs");
                }

                var total = (long)dev[0][^1]!;
                if (total > 1000)
                {
                    sawOverCap = true;
                    Assert.Equal(1000, dev.Count);
                }
                else
                {
                    sawUnderCap = true;
                    Assert.Equal(total, dev.Count);
                }
            }

            Assert.True(sawOverCap && sawUnderCap, "the pairs must cover a window under the cap and one over it");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The WAITFOR rule on the seed: the head blocker of captures 2 and 40 stays, the idle shells of every seventh capture go, and the count counts what stays. */
    [Fact]
    public async Task TheWaitforHeadBlockerStaysAndTheIdleShellGoes_AndTheTotalCountsWhatStays()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            using (var connection = await OpenAndResetAsync(cs!, ct))
            {
                await SeedAsync(connection, end, ct);
            }

            await using var viewer = new ViewerDataService(ViewerSession(cs!, lowered: false));
            var (total, rows) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, end.AddHours(-2), end, includeMonitor: true, cancellationToken: ct);

            var heads = rows.Where(r => r.SessionId == 6 && r.QueryText.StartsWith("WAITFOR", StringComparison.Ordinal)).Select(r => r.CollectionTime).OrderBy(t => t).ToArray();
            Assert.Equal(new[] { end.AddSeconds(-40 * CaptureSpacingSeconds), end.AddSeconds(-2 * CaptureSpacingSeconds) }.Select(DarlingMcpTestData.Naive).ToArray(), heads);
            /* 4,000 seeded rows less the 57 idle shells (captures 7, 14 ... 399). */
            Assert.Equal(4000 - 57, total);
            Assert.Equal(1000, rows.Count);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* Under a lowered temp_file_limit the window-aggregate statement over the wide window fails with 53400, the read returns the newest 1,000 rows with the
       window's total, and the status text a refresh failure shows names the cause and the remedy. Every pair also reads under the limit. */
    [Fact]
    public async Task UnderALoweredTempFileLimit_TheDevStatementFailsWith53400_AndTheNewStatementReturnsRows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            using (var connection = await OpenAndResetAsync(cs!, ct))
            {
                await SeedAsync(connection, end, ct);
            }

            var unset = ViewerSession(cs!, lowered: false);
            var lowered = ViewerSession(cs!, lowered: true);
            var wide = Settings(end).First(s => s.Label.StartsWith("window over the cap, database filter off, include monitor off", StringComparison.Ordinal));

            var failure = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(lowered, DevStatement, wide, ct));
            Assert.Equal("53400", failure.SqlState);
            Assert.Equal(
                "The snapshot did not load because the store's temporary file limit was reached. Try a shorter range.",
                ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read", null, failure, hasRange: true));

            await using var viewer = new ViewerDataService(lowered);
            var (total, rows) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, wide.Start, wide.End, cancellationToken: ct);
            var expected = await RunAsync(unset, DevStatement, wide, ct);
            Assert.Equal(1000, rows.Count);
            Assert.Equal((long)expected[0][^1]!, total);
            Assert.Equal(expected.Select(r => (int)r[0]!).ToArray(), rows.Select(r => r.SessionId).ToArray());

            foreach (var setting in Settings(end))
            {
                List<object?[]> fix;
                try
                {
                    fix = await RunAsync(lowered, ViewerDataService.LatestQuerySnapshotsSql, setting, ct);
                }
                catch (PostgresException refused)
                {
                    throw new Xunit.Sdk.XunitException(
                        $"{setting.Label} under the lowered limit: {refused.SqlState} {refused.MessageText}. The plan the store chose:{Environment.NewLine}{await PlanAsync(lowered, ViewerDataService.LatestQuerySnapshotsSql, setting, ct)}");
                }

                var dev = await RunAsync(unset, DevStatement, setting, ct);
                Assert.True(dev.Count == fix.Count, $"{setting.Label} under the lowered limit: dev {Describe(dev)}, fix {Describe(fix)}");
                for (var i = 0; i < dev.Count; i++)
                {
                    Assert.True(dev[i].SequenceEqual(fix[i]), $"{setting.Label} under the lowered limit: row {i} differs");
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The cause, by plan node: at the dev statement the window aggregate is the node that writes the temp files, and at the new statement no node writes any
       (the head-blocker DISTINCT and the count aggregate included). */
    [Fact]
    public async Task TheDevStatementsTempFilesAreWrittenByTheWindowAggNode_AndTheNewStatementWritesNone()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            using (var connection = await OpenAndResetAsync(cs!, ct))
            {
                await SeedAsync(connection, end, ct);
            }

            var unset = ViewerSession(cs!, lowered: false);
            var wide = Settings(end).First(s => s.Label.StartsWith("window over the cap, database filter off, include monitor off", StringComparison.Ordinal));
            var dev = await TempWritingNodesAsync(unset, DevStatement, wide, ct);
            var fix = await TempWritingNodesAsync(unset, ViewerDataService.LatestQuerySnapshotsSql, wide, ct);
            TestContext.Current.TestOutputHelper?.WriteLine("dev temp-writing nodes: " + string.Join(", ", dev));
            TestContext.Current.TestOutputHelper?.WriteLine("fix temp-writing nodes: " + string.Join(", ", fix));

            Assert.Contains(dev, n => n.StartsWith("WindowAgg ", StringComparison.Ordinal));
            Assert.Empty(fix);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Each plan node that wrote temp blocks, as "Node Type (written blocks written, read blocks read)", from EXPLAIN (ANALYZE, BUFFERS).</summary>
    private static async Task<List<string>> TempWritingNodesAsync(string cs, string sql, Setting setting, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, connection);
        AddParameters(command, setting);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(json);
        var found = new List<string>();
        Collect(document.RootElement[0].GetProperty("Plan"), found);
        return found;
    }

    internal static void Collect(JsonElement node, List<string> found)
    {
        var written = node.TryGetProperty("Temp Written Blocks", out var w) ? w.GetInt64() : 0;
        if (written > 0)
        {
            var read = node.TryGetProperty("Temp Read Blocks", out var r) ? r.GetInt64() : 0;
            found.Add($"{node.GetProperty("Node Type").GetString()} ({written} blocks written, {read} read)");
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Collect(child, found);
            }
        }
    }
}
