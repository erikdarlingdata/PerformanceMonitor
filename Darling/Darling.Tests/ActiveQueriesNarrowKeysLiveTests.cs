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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10128: the MCP and web Active Queries read takes its page by narrow keys, so the page sort holds no query text. A top-N sort over the page's wide rows keeps up to
/// twice the page's rows before it prunes, and when a heap scan or bitmap heap scan feeds it out of order and that outgrows <c>work_mem</c>, it writes the whole window
/// to temp. The read now sorts the four sort columns and <c>collection_id</c> for the page (<c>page AS MATERIALIZED</c>), then reads the page's columns in one scan of the window: the window's bounds, the population,
/// <c>collection_time</c> at or after the page's oldest capture and <c>collection_id = ANY</c> of the page's ids. No join to the page and no per-row lookup, so over compressed chunks nothing decompresses a batch
/// per row, and the one sort over wide rows holds exactly the page's rows. The plan-shape test reads <c>EXPLAIN (ANALYZE, VERBOSE)</c> of the new statement under the default and the unordered feed: every Sort that outputs
/// the query text takes in at most the rows the statement returns, and no Nested Loop has a scan of the table on its inner side.
/// <para>The settings the tests depend on, each pair covered here. Planner: <c>enable_indexscan</c> and <c>enable_bitmapscan</c> on (the default feed) and both off (an unordered
/// feed that reaches the page sort in heap order). <c>max_parallel_workers_per_gather</c> is 0 in every session so no Gather Merge moves the sort. <c>work_mem</c>: 64MB (nothing
/// spills) and 3MB (the current statement's sort of the window's rows of about 1.45 KB does not fit, and the new statement's sort of the page's 1,000 does). <c>temp_file_limit</c>: unset and 1MB. The page cap: 25 for the oracle and 1,000
/// for the spill tests, and the window is under the cap and over it. Every pair of the read's own settings (window, database filter, blocking_only, wait_type, include monitor, and the
/// tag filter on, off and untagged) is read under all three sessions. The seed is 400 captures of 10 sessions with incompressible query text, so the rows stay inline in the heap.
/// The current statement's text is kept here as the expected side. Skips without <c>DARLING_TEST_PG</c>, like its siblings.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class ActiveQueriesNarrowKeysLiveTests
{
    private const string ServerName = "darling-mcp-narrow-keys-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live Active Queries narrow-keys test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const int Captures = 400;
    private const int SessionsPerCapture = 10;
    private const int CaptureSpacingSeconds = 10;
    private const int Cap = 25;
    private const int SpillCap = 1000;
    private const string TagName = "ActiveQueriesNarrowKeysTag";
    private const string Wide = "window over the cap, database filter off, blocking_only off, wait_type off, include monitor off";

    private static string Predicate(string row, string head) => $$"""
        ({{row}}.query_text NOT LIKE 'WAITFOR%' OR {{head}}.session_id IS NOT NULL)
            {{DatabaseFilter.All.Clause(row + ".database_name", 5)}}
            /*TAG:hash:{{row}}.query_hash*/
            AND   (NOT $6::boolean OR {{row}}.blocking_session_id > 0 OR {{head}}.session_id IS NOT NULL)
            AND   ($7::text IS NULL OR upper({{row}}.wait_type) IN (upper($7), upper($7) || ' '))
            AND   ($8::boolean OR {{head}}.session_id IS NOT NULL OR {{MonitorApplicationNames.StoreNotMonitorProgramPredicate(row + ".program_name")}})
        """;

    /* The statement the read ran before it took its page by narrow keys: the count as its own aggregate, then a top-N sort over the page's wide columns. */
    private static readonly string CurrentStatement = $$"""
        WITH heads AS MATERIALIZED (
            SELECT DISTINCT collection_time, blocking_session_id AS session_id
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
        ),
        matched_count AS (
            SELECT COUNT(*) AS total_count
            FROM query_snapshots AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   {{Predicate("w", "h")}}
        )
        SELECT
            p.collection_time,
            p.session_id,
            p.database_name,
            p.status,
            p.cpu_time_ms,
            p.total_elapsed_time_ms,
            p.elapsed_time_formatted,
            p.logical_reads,
            p.reads,
            p.writes,
            p.wait_type,
            p.wait_time_ms,
            p.blocking_session_id,
            p.dop,
            p.parallel_worker_count,
            p.granted_query_memory_gb,
            p.transaction_isolation_level,
            p.open_transaction_count,
            p.login_name,
            p.host_name,
            p.program_name,
            p.query_text,
            p.is_head_blocker,
            EXISTS (
                SELECT 1
                FROM query_snapshots AS b
                WHERE b.server_id = $1
                AND   b.collection_time = p.collection_time
                AND   b.session_id = p.blocking_session_id
            ) AS blocker_in_capture,
            EXISTS (
                SELECT 1
                FROM query_snapshots AS q
                LEFT JOIN heads AS hq
                  ON  hq.collection_time = q.collection_time
                  AND hq.session_id = q.session_id
                WHERE q.server_id = $1
                AND   q.collection_time = p.collection_time
                AND   q.session_id = p.blocking_session_id
                AND   {{Predicate("q", "hq")}}
            ) AS blocker_in_population,
            (SELECT total_count FROM matched_count) AS population_count,
            p.wait_resource,
            p.percent_complete,
            p.query_hash,
            p.request_id,
            p.has_query_plan,
            p.has_live_query_plan,
            p.tempdb_current_mb,
            p.tran_log_used_mb,
            p.tran_start_time
        FROM (
            SELECT
                w.collection_time,
                w.session_id,
                w.database_name,
                w.status,
                w.cpu_time_ms,
                w.total_elapsed_time_ms,
                w.elapsed_time_formatted,
                w.logical_reads,
                w.reads,
                w.writes,
                w.wait_type,
                w.wait_time_ms,
                w.blocking_session_id,
                w.dop,
                w.parallel_worker_count,
                CAST(w.granted_query_memory_gb AS double precision) AS granted_query_memory_gb,
                w.transaction_isolation_level,
                w.open_transaction_count,
                w.login_name,
                w.host_name,
                w.program_name,
                w.query_text,
                (h.session_id IS NOT NULL) AS is_head_blocker,
                w.wait_resource,
                CAST(w.percent_complete AS double precision) AS percent_complete,
                w.query_hash,
                w.request_id,
                (w.query_plan IS NOT NULL) AS has_query_plan,
                (w.live_query_plan IS NOT NULL) AS has_live_query_plan,
                CAST(w.tempdb_current_mb AS double precision) AS tempdb_current_mb,
                CAST(w.tran_log_used_mb AS double precision) AS tran_log_used_mb,
                w.tran_start_time
            FROM query_snapshots AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   {{Predicate("w", "h")}}
            ORDER BY w.collection_time DESC, w.cpu_time_ms DESC, w.session_id, w.request_id
            LIMIT $4
        ) AS p
        ORDER BY p.collection_time DESC, p.cpu_time_ms DESC, p.session_id, p.request_id
        LIMIT $4
        """;

    private static string NewStatement => DarlingSessionReader.ActiveQueriesSql;

    private const int SessionIdColumn = 1;
    private const int PopulationCountColumn = 25;

    /// <summary>One value pair of the settings the read takes.</summary>
    private sealed record Setting(string Label, DateTime Start, DateTime End, string[]? Databases, bool BlockingOnly, string? WaitType, bool IncludeMonitor, QueryTagFilter? Tags);

    private static IEnumerable<Setting> Settings(DateTime end, int tagId)
    {
        /* Captures sit at end - c * 10 s for c = 1..400. The narrow window holds captures 1..2 (20 rows before any filter), the wide one all 400 (4,000). */
        var windows = new (string Name, DateTime Start)[]
        {
            ("under the cap", end.AddSeconds(-(2 * CaptureSpacingSeconds + 5))),
            ("over the cap", end.AddHours(-2)),
        };
        foreach (var (name, start) in windows)
        {
            foreach (var databases in new string[]?[] { null, new[] { "AppDb" } })
            {
                foreach (var blockingOnly in new[] { false, true })
                {
                    foreach (var waitType in new string?[] { null, "LCK_M_S" })
                    {
                        foreach (var includeMonitor in new[] { false, true })
                        {
                            yield return new Setting(
                                $"window {name}, database filter {(databases is null ? "off" : "on")}, blocking_only {(blockingOnly ? "on" : "off")}, wait_type {(waitType is null ? "off" : "on")}, include monitor {(includeMonitor ? "on" : "off")}",
                                start, end, databases, blockingOnly, waitType, includeMonitor, null);
                        }
                    }
                }
            }

            foreach (var databases in new string[]?[] { null, new[] { "AppDb" } })
            {
                yield return new Setting(
                    $"window {name}, database filter {(databases is null ? "off" : "on")}, tag on", start, end, databases, false, null, true,
                    new QueryTagFilter(new[] { tagId }, Untagged: false, Unknown: false, Requested: TagName));
                yield return new Setting(
                    $"window {name}, database filter {(databases is null ? "off" : "on")}, untagged", start, end, databases, false, null, true,
                    new QueryTagFilter(Array.Empty<int>(), Untagged: true, Unknown: false, Requested: null));
            }
        }
    }

    /// <summary>A session of the store with its planner and memory pinned: the feed, <c>work_mem</c> and <c>temp_file_limit</c>.</summary>
    private sealed record Session(string Name, string WorkMem, bool UnorderedFeed, string? TempFileLimit)
    {
        /// <summary>The planner and <c>work_mem</c> pins in the connection's own session string. The <c>temp_file_limit</c> joins them only when asked: with index scans off, the
        /// driver's own type-loading query at connect writes temp files too, so a lowered limit is set on the open connection by <see cref="OpenAsync"/> instead.</summary>
        public string ConnectionString(string cs, bool withTempFileLimit = false)
        {
            var options = $"-c work_mem={WorkMem} -c max_parallel_workers_per_gather=0";
            if (UnorderedFeed)
            {
                options += " -c enable_indexscan=off -c enable_bitmapscan=off";
            }

            if (withTempFileLimit && TempFileLimit is not null)
            {
                options += $" -c temp_file_limit={TempFileLimit}";
            }

            return new NpgsqlConnectionStringBuilder(cs) { Options = options }.ConnectionString;
        }

        public async Task<NpgsqlConnection> OpenAsync(string cs, CancellationToken ct)
        {
            var connection = new NpgsqlConnection(ConnectionString(cs));
            await connection.OpenAsync(ct);
            if (TempFileLimit is not null)
            {
                await using var limit = new NpgsqlCommand($"SET temp_file_limit = '{TempFileLimit}'", connection);
                await limit.ExecuteNonQueryAsync(ct);
            }

            return connection;
        }
    }

    private static readonly Session Reference = new("default feed, work_mem 64MB", "64MB", UnorderedFeed: false, TempFileLimit: null);
    private static readonly Session Unordered = new("unordered feed, work_mem 3MB", "3MB", UnorderedFeed: true, TempFileLimit: null);
    private static readonly Session UnorderedLowered = new("unordered feed, work_mem 3MB, temp_file_limit 1MB", "3MB", UnorderedFeed: true, TempFileLimit: "1MB");
    private static readonly Session ReaderLowered = new("default feed, work_mem 3MB, temp_file_limit 1MB", "3MB", UnorderedFeed: false, TempFileLimit: "1MB");

    /* Sessions 1..10 per capture. Odd sessions are in AppDb, even in OtherDb. Session 9 is the monitor's own program, session 10 has no program name.
       Session 6 is an idle WAITFOR shell in every seventh capture and a head blocker (session 5 names it as its blocker) in captures 2 and 40. Session 7
       is blocked by a session 99 that has no row in captures 3 and 41, session 3 is blocked by the monitor's session 9 in capture 4, and session 1 names
       itself in capture 5. Session 3 waits on LCK_M_S in every capture and session 7 on the same name in lower case with a trailing space in every fifth.
       Sessions 3 and 5 carry the hash the tag is mapped to. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop, parallel_worker_count, login_name, host_name, program_name, open_transaction_count, request_id, query_hash)
SELECT $1::bigint + c * 100 + s,
       $4::timestamp - c * INTERVAL '10 seconds',
       $2::int, $3::text, s,
       CASE WHEN s % 2 = 1 THEN 'AppDb' ELSE 'OtherDb' END,
       '00 00:05:00.000',
       CASE WHEN s = 6 AND (c % 7 = 0 OR c IN (2, 40)) THEN 'WAITFOR DELAY ''00:10:00'''
            ELSE 'SELECT ' || (SELECT string_agg(md5(random()::text || g::text || c::text || s::text), '') FROM generate_series(1, 40) AS g) END,
       'suspended',
       CASE WHEN s = 5 AND c IN (2, 40) THEN 6
            WHEN s = 7 AND c IN (3, 41) THEN 99
            WHEN s = 3 AND c = 4 THEN 9
            WHEN s = 1 AND c = 5 THEN 1
            ELSE 0 END,
       CASE WHEN s = 3 THEN 'LCK_M_S' WHEN s = 7 AND c % 5 = 0 THEN 'lck_m_s ' ELSE NULL END,
       0, ((c * 7 + s * 13) % 50)::bigint, 300000, 100, 0, 2000, 0.5, 'Read Committed', 1, 0, 'sa', 'APP01',
       CASE WHEN s = 9 THEN 'PerformanceMonitor - collector' WHEN s = 10 THEN NULL ELSE 'Orders.Api' END,
       1, (s % 3),
       'hash-' || s
FROM generate_series(1, $5::int) AS c, generate_series(1, $6::int) AS s",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end), Captures, SessionsPerCapture);

        /* Analyzed before any statement runs, so the planner prices every statement from the table's real row counts and every run chooses the same plan. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_snapshots");
    }

    private static async Task<int> SeedTagAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, $"INSERT INTO config.query_tags (name) VALUES ('{TagName}')");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source)
              SELECT $1, 'hash', k, id, 'rule' FROM config.query_tags, (VALUES ('hash-3'), ('hash-5')) AS v(k) WHERE name = $2",
            ServerId, TagName);
        using var command = new NpgsqlCommand($"SELECT id FROM config.query_tags WHERE name = '{TagName}'", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Migrates the store, clears the server's rows, seeds the snapshots and the tag map, and answers the tag's id.</summary>
    private static async Task<int> OpenAndSeedAsync(string cs, DateTime end, CancellationToken ct)
    {
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        /* Dead rows from an earlier test are reclaimed before the next seed, so the heap does not grow with every test and move the planner's page counts. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "VACUUM collect.query_snapshots");
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await SeedAsync(connection, end, ct);
        return await SeedTagAsync(connection, ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM config.query_tag_map WHERE server_id = {ServerId}; DELETE FROM config.query_tags WHERE name = '{TagName}'; DELETE FROM query_snapshots WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    private static void AddParameters(NpgsqlCommand command, Setting setting, int cap)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.Start) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.End) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cap });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)setting.Databases ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = setting.BlockingOnly });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)setting.WaitType ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = setting.IncludeMonitor });
    }

    /// <summary>Every column of every row, in the order the statement returned them.</summary>
    private static async Task<List<object?[]>> RunAsync(Session session, string sql, Setting setting, int cap, CancellationToken ct)
    {
        await using var connection = await session.OpenAsync(ConnectionString!, ct);
        await using var command = new NpgsqlCommand(QueryTagReadJoin.Apply(sql, ServerId, setting.Tags), connection);
        AddParameters(command, setting, cap);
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
    private static async Task<JsonElement> PlanAsync(Session session, string sql, Setting setting, int cap, bool analyze, CancellationToken ct)
    {
        await using var connection = await session.OpenAsync(ConnectionString!, ct);
        var options = analyze ? "ANALYZE, VERBOSE, BUFFERS, FORMAT JSON" : "VERBOSE, FORMAT JSON";
        await using var command = new NpgsqlCommand($"EXPLAIN ({options}) " + QueryTagReadJoin.Apply(sql, ServerId, setting.Tags), connection);
        AddParameters(command, setting, cap);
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
        $"{rows.Count} rows, population {(rows.Count == 0 ? "none" : rows[0][PopulationCountColumn])}";

    private static void AssertSameRows(string label, List<object?[]> expected, List<object?[]> actual)
    {
        Assert.True(expected.Count == actual.Count, $"{label}: current {Describe(expected)}, new {Describe(actual)}");
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.True(expected[i].Length == actual[i].Length && expected[i].SequenceEqual(actual[i]), $"{label}: row {i} differs");
        }
    }

    /* The new statement returns the current statement's rows, order, flags and population count, for every pair of settings, under the default feed, under an unordered
       feed, and under the lowered temp_file_limit. The pages carry a WAITFOR head blocker, a victim whose blocker has no row, one whose blocker is filtered, one whose
       blocker is on the page, a session that names itself, and a monitor session that heads a chain. */
    [Fact]
    public async Task TheNewStatement_ReturnsTheCurrentStatementsRowsFlagsOrderAndCount_ForEveryPairOfSettings()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var sawOverCap = false;
            var sawUnderCap = false;
            var sawHeadWaitfor = false;
            var sawBlockerOutsideCapture = false;
            var sawBlockerInCaptureButFiltered = false;
            var sawBlockerInPopulation = false;
            var sawSelfNamed = false;
            var sawMonitorHead = false;
            var runs = 0;
            foreach (var session in new[] { Reference, Unordered, UnorderedLowered })
            {
                foreach (var setting in Settings(end, tagId))
                {
                    var expected = await RunAsync(Reference, CurrentStatement, setting, Cap, ct);
                    var actual = await RunAsync(session, NewStatement, setting, Cap, ct);
                    runs++;
                    AssertSameRows($"{setting.Label} ({session.Name})", expected, actual);

                    foreach (var row in actual)
                    {
                        var head = (bool)row[22]!;
                        var inCapture = (bool)row[23]!;
                        var inPopulation = (bool)row[24]!;
                        var text = (string)row[21]!;
                        var blockedBy = Convert.ToInt32(row[12], System.Globalization.CultureInfo.InvariantCulture);
                        var sessionId = Convert.ToInt32(row[SessionIdColumn], System.Globalization.CultureInfo.InvariantCulture);
                        sawHeadWaitfor |= head && text.StartsWith("WAITFOR", StringComparison.Ordinal);
                        sawBlockerOutsideCapture |= blockedBy == 99 && !inCapture && !inPopulation;
                        sawBlockerInCaptureButFiltered |= blockedBy > 0 && inCapture && !inPopulation;
                        sawBlockerInPopulation |= blockedBy > 0 && inPopulation;
                        sawSelfNamed |= blockedBy == sessionId && blockedBy > 0;
                        sawMonitorHead |= head && (string?)row[20] is { } program && program.StartsWith("PerformanceMonitor", StringComparison.Ordinal);
                    }

                    if (expected.Count == 0)
                    {
                        continue;
                    }

                    var total = (long)expected[0][PopulationCountColumn]!;
                    if (total > Cap)
                    {
                        sawOverCap = true;
                        Assert.Equal(Cap, expected.Count);
                    }
                    else
                    {
                        sawUnderCap = true;
                        Assert.Equal(total, expected.Count);
                    }
                }
            }

            Assert.True(sawOverCap && sawUnderCap, "the pairs must cover a window under the cap and one over it");
            Assert.True(sawHeadWaitfor, "a WAITFOR head blocker must be on a page");
            Assert.True(sawBlockerOutsideCapture, "a victim whose blocker has no row in the capture must be on a page, with both flags false");
            Assert.True(sawBlockerInCaptureButFiltered, "a victim whose blocker is in the capture but out of the filtered population must be on a page");
            Assert.True(sawBlockerInPopulation, "a victim whose blocker is in the population must be on a page");
            Assert.True(sawSelfNamed, "a session that names itself as its blocker must be on a page");
            Assert.True(sawMonitorHead, "a monitor session that heads a chain must be on a page with include monitor off");
            Assert.Equal(120, runs);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The cause, by plan node: under an unordered feed and a work_mem the current statement's page sort of 200 wide rows does not fit, the current statement writes
       temp blocks in a Sort node and the new statement writes none in any node, for every pair of settings read at that cap. */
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
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var wide = Settings(end, tagId).First(s => s.Label == Wide);
            var current = TempWritingNodes(await PlanAsync(Unordered, CurrentStatement, wide, SpillCap, analyze: true, ct));
            TestContext.Current.TestOutputHelper?.WriteLine("current temp-writing nodes: " + string.Join(", ", current));
            Assert.Contains(current, n => n.StartsWith("Sort ", StringComparison.Ordinal));

            foreach (var setting in Settings(end, tagId))
            {
                var fix = TempWritingNodes(await PlanAsync(Unordered, NewStatement, setting, SpillCap, analyze: true, ct));
                Assert.True(fix.Count == 0, $"{setting.Label}: the new statement wrote temp: {string.Join(", ", fix)}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* Under a lowered temp_file_limit and an unordered feed, the current statement fails with 53400 over the wide window at the spill cap, and the new statement
       returns the rows the current statement returns with the limit unset. The production reader returns the page and the population count. */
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
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var wide = Settings(end, tagId).First(s => s.Label == Wide);
            var failure = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(UnorderedLowered, CurrentStatement, wide, SpillCap, ct));
            Assert.Equal("53400", failure.SqlState);

            var expected = await RunAsync(Reference, CurrentStatement, wide, SpillCap, ct);
            var actual = await RunAsync(UnorderedLowered, NewStatement, wide, SpillCap, ct);
            AssertSameRows(wide.Label + " under the lowered limit", expected, actual);

            await using var loweredSource = NpgsqlDataSource.Create(ReaderLowered.ConnectionString(cs!, withTempFileLimit: true));
            var page = await DarlingSessionReader.GetActiveQueriesAsync(
                loweredSource, ServerId, wide.Start, wide.End, SpillCap, DatabaseFilter.All, blockingOnly: false, waitType: null, tags: null, includeMonitor: false, ct);
            Assert.Equal(expected.Count, page.Rows.Count);
            Assert.Equal((long)expected[0][PopulationCountColumn]!, page.PopulationCount);
            Assert.Equal(expected.Select(r => (int)r[SessionIdColumn]!).ToArray(), page.Rows.Select(r => r.SessionId).ToArray());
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

    private static bool OutputsQueryText(JsonElement sort) =>
        string.Join(", ", sort.GetProperty("Output").EnumerateArray().Select(o => o.GetString())).Contains("query_text", StringComparison.Ordinal);

    /// <summary>What the plan shape forbids in <paramref name="plan"/>, as one line per breach: a Sort that outputs the query text over more rows than the statement returns, and a Nested Loop whose inner side scans the table.</summary>
    private static List<string> ShapeBreaches(JsonElement plan)
    {
        var returned = plan.GetProperty("Actual Rows").GetDouble() * plan.GetProperty("Actual Loops").GetDouble();
        var breaches = new List<string>();
        foreach (var node in Nodes(plan))
        {
            var type = node.GetProperty("Node Type").GetString()!;
            if (type.EndsWith("Sort", StringComparison.Ordinal))
            {
                if (OutputsQueryText(node) && SortInputRows(node) > returned)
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
       Nested Loop has a scan of the table on its inner side (the per-row probe that decompresses one batch per row over compressed chunks). The blocker flags are subplans, not joins. */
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
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var wide = Settings(end, tagId).First(s => s.Label == Wide);
            var sawWideSort = false;
            foreach (var session in new[] { Reference, Unordered })
            {
                var plan = await PlanAsync(session, NewStatement, wide, Cap, analyze: true, ct);
                var breaches = ShapeBreaches(plan);
                Assert.True(breaches.Count == 0, $"{session.Name}: {string.Join("; ", breaches)}");
                sawWideSort |= Nodes(plan).Any(n => n.GetProperty("Node Type").GetString()!.EndsWith("Sort", StringComparison.Ordinal) && OutputsQueryText(n));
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
