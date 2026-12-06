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
/// #10110: the MCP and web Active Queries read over a wide window must not hold the window's wide rows. A statement that counts the population with
/// <c>COUNT(*) OVER ()</c> over a materialized CTE of the window's rows, query text among them, keeps every matched row before the newest page can be taken,
/// so a busy server's window passes the store's <c>temp_file_limit</c> and the read fails with 53400. The read counts with its own aggregate, takes the
/// newest rows with a plain top-N sort over the base table, and probes the two blocker flags for the page's rows alone.
/// <para>The settings the read depends on, each pair covered here: window under the row cap and over it, database filter on and off, include-monitor on and
/// off, blocking_only on and off, a wait_type filter on and off, a query tag filter on, off and untagged, a <c>WAITFOR</c> head-blocker row present, and
/// <c>temp_file_limit</c> lowered and unset. The seed is 30 captures of 10 sessions with incompressible query text, so a window's rows stay inline in the heap.
/// The test's own session pins <c>work_mem</c> low and the page cap is 25, so the full window is more than twice the session's <c>work_mem</c> while the
/// newest 25 rows fit in it. A window of that size keeps the dev statement cheap even when the store plans its two blocker probes as plain per-row subplans
/// over the spilled window, where the work is the window's rows times its spilled blocks. Skips without <c>DARLING_TEST_PG</c>, like its siblings.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class ActiveQueriesTempLimitLiveTests
{
    private const string ServerName = "darling-mcp-active-queries-temp-limit-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live Active Queries temp-limit test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const int Captures = 30;
    private const int SessionsPerCapture = 10;
    private const int CaptureSpacingSeconds = 10;
    private const int Cap = 25;
    private const string TagName = "ActiveQueriesTempLimitTag";
    private const string WorkMem = "160kB";
    private const string LoweredTempFileLimit = "256kB";

    /// <summary>The store's own connection string with the session's <c>work_mem</c> pinned, and its <c>temp_file_limit</c> lowered when asked.</summary>
    private static string SessionString(string cs, bool lowered) =>
        new NpgsqlConnectionStringBuilder(cs)
        {
            Options = lowered ? $"-c work_mem={WorkMem} -c temp_file_limit={LoweredTempFileLimit}" : $"-c work_mem={WorkMem}",
        }.ConnectionString;

    /* The window-aggregate form of the read, kept as the oracle: window_rows and population materialized with every column, COUNT(*) OVER () beside the rows. */
    private static readonly string DevStatement = $$"""
        WITH window_rows AS MATERIALIZED (
            SELECT
                collection_time, session_id, database_name, status, cpu_time_ms, total_elapsed_time_ms, elapsed_time_formatted, logical_reads, reads, writes,
                wait_type, wait_time_ms, blocking_session_id, dop, parallel_worker_count,
                CAST(granted_query_memory_gb AS double precision) AS granted_query_memory_gb,
                transaction_isolation_level, open_transaction_count, login_name, host_name, program_name, query_text, wait_resource,
                CAST(percent_complete AS double precision) AS percent_complete,
                query_hash, request_id,
                (query_plan IS NOT NULL) AS has_query_plan,
                (live_query_plan IS NOT NULL) AS has_live_query_plan,
                CAST(tempdb_current_mb AS double precision) AS tempdb_current_mb,
                CAST(tran_log_used_mb AS double precision) AS tran_log_used_mb,
                tran_start_time
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        heads AS (
            SELECT DISTINCT collection_time, blocking_session_id AS session_id
            FROM window_rows
            WHERE blocking_session_id > 0
            AND   blocking_session_id <> session_id
        ),
        population AS (
            SELECT
                w.*,
                (h.session_id IS NOT NULL) AS is_head_blocker,
                EXISTS (
                    SELECT 1
                    FROM window_rows b
                    WHERE b.collection_time = w.collection_time
                    AND   b.session_id = w.blocking_session_id
                ) AS blocker_in_capture
            FROM window_rows AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
            WHERE (w.query_text NOT LIKE 'WAITFOR%' OR h.session_id IS NOT NULL)
            {{DatabaseFilter.All.Clause("w.database_name", 5)}}
            /*TAG:hash:w.query_hash*/
            AND   (NOT $6::boolean OR w.blocking_session_id > 0 OR h.session_id IS NOT NULL)
            AND   ($7::text IS NULL OR upper(w.wait_type) IN (upper($7), upper($7) || ' '))
            AND   ($8::boolean OR h.session_id IS NOT NULL OR {{MonitorApplicationNames.StoreNotMonitorProgramPredicate("w.program_name")}})
        )
        SELECT
            p.collection_time, p.session_id, p.database_name, p.status, p.cpu_time_ms, p.total_elapsed_time_ms, p.elapsed_time_formatted, p.logical_reads,
            p.reads, p.writes, p.wait_type, p.wait_time_ms, p.blocking_session_id, p.dop, p.parallel_worker_count, p.granted_query_memory_gb,
            p.transaction_isolation_level, p.open_transaction_count, p.login_name, p.host_name, p.program_name, p.query_text,
            p.is_head_blocker,
            p.blocker_in_capture,
            EXISTS (
                SELECT 1
                FROM population q
                WHERE q.collection_time = p.collection_time
                AND   q.session_id = p.blocking_session_id
            ) AS blocker_in_population,
            COUNT(*) OVER () AS population_count,
            p.wait_resource, p.percent_complete, p.query_hash, p.request_id, p.has_query_plan, p.has_live_query_plan,
            p.tempdb_current_mb, p.tran_log_used_mb, p.tran_start_time
        FROM population AS p
        ORDER BY p.collection_time DESC, p.cpu_time_ms DESC
        LIMIT $4
        """;

    /* Result columns the oracle compares beside the whole row. */
    private const int SessionIdColumn = 1;
    private const int QueryTextColumn = 21;
    private const int IsHeadBlockerColumn = 22;
    private const int BlockerInCaptureColumn = 23;
    private const int BlockerInPopulationColumn = 24;
    private const int PopulationCountColumn = 25;

    /// <summary>One value pair of the settings the read takes.</summary>
    private sealed record Setting(string Label, DateTime Start, DateTime End, string[]? Databases, bool BlockingOnly, string? WaitType, bool IncludeMonitor, QueryTagFilter? Tags);

    private static IEnumerable<Setting> Settings(DateTime end, int tagId)
    {
        /* Captures sit at end - c * 10 s for c = 1..30. The narrow window holds captures 1..2 (20 rows before any filter), the wide one all 30 (300). */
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

    /* Sessions 1..10 per capture. Odd sessions are in AppDb, even in OtherDb. Session 9 is the monitor's own program, session 10 has no program name.
       Session 6 is an idle WAITFOR shell in every seventh capture and a head blocker (session 5 names it as its blocker) in captures 2 and 40. Session 7
       is blocked by a session 99 that has no row in captures 3 and 41, session 3 is blocked by the monitor's session 9 in capture 4, and session 1 names
       itself in capture 5. Session 3 waits on LCK_M_S in every capture and session 7 on the same name in lower case with a trailing space in every fifth.
       Sessions 3 and 5 carry the hash the tag is mapped to. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct) =>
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
       1, 0,
       'hash-' || s
FROM generate_series(1, $5::int) AS c, generate_series(1, $6::int) AS s",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end), Captures, SessionsPerCapture);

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

    private static void AddParameters(NpgsqlCommand command, Setting setting)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.Start) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.End) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Cap });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)setting.Databases ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = setting.BlockingOnly });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)setting.WaitType ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = setting.IncludeMonitor });
    }

    /// <summary>Every column of every row, in the order the statement returned them.</summary>
    private static async Task<List<object?[]>> RunAsync(string cs, string sql, Setting setting, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(QueryTagReadJoin.Apply(sql, ServerId, setting.Tags), connection);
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

    private static string Describe(List<object?[]> rows) =>
        $"{rows.Count} rows, population {(rows.Count == 0 ? "none" : rows[0][PopulationCountColumn])}";

    private static void AssertSameRows(string label, List<object?[]> dev, List<object?[]> fix)
    {
        Assert.True(dev.Count == fix.Count, $"{label}: dev {Describe(dev)}, fix {Describe(fix)}");
        for (var i = 0; i < dev.Count; i++)
        {
            Assert.True(dev[i].Length == fix[i].Length && dev[i].SequenceEqual(fix[i]), $"{label}: row {i} differs");
        }
    }

    /* The new statement returns the dev statement's rows, order, flags and population count, for every pair of settings. */
    [Fact]
    public async Task TheNewStatement_ReturnsTheDevStatementsRowsFlagsOrderAndCount_ForEveryPairOfSettings()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var unset = SessionString(cs!, lowered: false);
            var sawOverCap = false;
            var sawUnderCap = false;
            var sawHeadWaitfor = false;
            var sawBlockerOutsideCapture = false;
            var sawBlockerInCaptureButFiltered = false;
            var sawBlockerInPopulation = false;
            var sawSelfNamed = false;
            var sawMonitorHead = false;
            var runs = 0;
            foreach (var setting in Settings(end, tagId))
            {
                var dev = await RunAsync(unset, DevStatement, setting, ct);
                var fix = await RunAsync(unset, DarlingSessionReader.ActiveQueriesSql, setting, ct);
                runs++;

                AssertSameRows(setting.Label, dev, fix);
                foreach (var row in fix)
                {
                    var head = (bool)row[IsHeadBlockerColumn]!;
                    var inCapture = (bool)row[BlockerInCaptureColumn]!;
                    var inPopulation = (bool)row[BlockerInPopulationColumn]!;
                    var text = (string)row[QueryTextColumn]!;
                    var blockedBy = Convert.ToInt32(row[12], System.Globalization.CultureInfo.InvariantCulture);
                    var session = Convert.ToInt32(row[SessionIdColumn], System.Globalization.CultureInfo.InvariantCulture);
                    sawHeadWaitfor |= head && text.StartsWith("WAITFOR", StringComparison.Ordinal);
                    sawBlockerOutsideCapture |= blockedBy == 99 && !inCapture && !inPopulation;
                    sawBlockerInCaptureButFiltered |= blockedBy > 0 && inCapture && !inPopulation;
                    sawBlockerInPopulation |= blockedBy > 0 && inPopulation;
                    sawSelfNamed |= blockedBy == session && blockedBy > 0;
                    sawMonitorHead |= head && (string?)row[20] is { } program && program.StartsWith("PerformanceMonitor", StringComparison.Ordinal);
                }

                if (dev.Count == 0)
                {
                    continue;
                }

                var total = (long)dev[0][PopulationCountColumn]!;
                if (total > Cap)
                {
                    sawOverCap = true;
                    Assert.Equal(Cap, dev.Count);
                }
                else
                {
                    sawUnderCap = true;
                    Assert.Equal(total, dev.Count);
                }
            }

            Assert.True(sawOverCap && sawUnderCap, "the pairs must cover a window under the cap and one over it");
            Assert.True(sawHeadWaitfor, "a WAITFOR head blocker must be on a page");
            Assert.True(sawBlockerOutsideCapture, "a victim whose blocker has no row in the capture must be on a page, with both flags false");
            Assert.True(sawBlockerInCaptureButFiltered, "a victim whose blocker is in the capture but out of the filtered population must be on a page");
            Assert.True(sawBlockerInPopulation, "a victim whose blocker is in the population must be on a page");
            Assert.True(sawSelfNamed, "a session that names itself as its blocker must be on a page");
            Assert.True(sawMonitorHead, "a monitor session that heads a chain must be on a page with include monitor off");
            Assert.Equal(40, runs);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* Under a lowered temp_file_limit the window-aggregate statement over the wide window fails with 53400 and the new statement returns the same rows
       the dev statement returns with the limit unset. The production reader returns the page and the population count. Every pair also reads under the limit. */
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
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var unset = SessionString(cs!, lowered: false);
            var lowered = SessionString(cs!, lowered: true);
            var wide = Settings(end, tagId).First(s => s.Label == "window over the cap, database filter off, blocking_only off, wait_type off, include monitor off");

            var failure = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(lowered, DevStatement, wide, ct));
            Assert.Equal("53400", failure.SqlState);

            var expected = await RunAsync(unset, DevStatement, wide, ct);
            await using var loweredSource = NpgsqlDataSource.Create(lowered);
            var page = await DarlingSessionReader.GetActiveQueriesAsync(
                loweredSource, ServerId, wide.Start, wide.End, Cap, DatabaseFilter.All, blockingOnly: false, waitType: null, tags: null, includeMonitor: false, ct);
            Assert.Equal(Cap, page.Rows.Count);
            Assert.Equal((long)expected[0][PopulationCountColumn]!, page.PopulationCount);
            Assert.Equal(expected.Select(r => (int)r[SessionIdColumn]!).ToArray(), page.Rows.Select(r => r.SessionId).ToArray());

            foreach (var setting in Settings(end, tagId))
            {
                var fix = await RunAsync(lowered, DarlingSessionReader.ActiveQueriesSql, setting, ct);
                var dev = await RunAsync(unset, DevStatement, setting, ct);
                AssertSameRows(setting.Label + " under the lowered limit", dev, fix);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* A query tag filter reaches every place the population is read (the count, the page and the blocker probe), and the three reads agree: a tag-on read has the
       tagged population only, a tagged victim whose blocker is outside the tag reads as in the capture and not in the population, and an untagged read keeps a
       head blocker whose victim the filter removed (the head set is not narrowed by the filter). */
    [Fact]
    public async Task ATagFilter_IsAppliedAtEveryMarker_AndTheCountThePageAndTheBlockerProbeAllHonorIt()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var tagId = await OpenAndSeedAsync(cs!, end, ct);
            var start = end.AddHours(-2);

            var tagged = new QueryTagFilter(new[] { tagId }, Untagged: false, Unknown: false, Requested: TagName);

            await using var source = NpgsqlDataSource.Create(cs!);
            var on = await DarlingSessionReader.GetActiveQueriesAsync(
                source, ServerId, start, end, 26, DatabaseFilter.All, blockingOnly: false, waitType: null, tags: tagged, includeMonitor: true, ct);
            Assert.Equal(2L * Captures, on.PopulationCount);
            Assert.NotEmpty(on.Rows);
            Assert.All(on.Rows, r => Assert.Contains(r.QueryHash, new[] { "hash-3", "hash-5" }));

            var victim = on.Rows.Single(r => r.SessionId == 5 && r.BlockingSessionId == 6);
            Assert.True(victim.BlockerInCapture);
            Assert.False(victim.BlockerInPopulation);
            var monitorVictim = on.Rows.Single(r => r.SessionId == 3 && r.BlockingSessionId == 9);
            Assert.True(monitorVictim.BlockerInCapture);
            Assert.False(monitorVictim.BlockerInPopulation);

            var off = await DarlingSessionReader.GetActiveQueriesAsync(
                source, ServerId, start, end, 26, DatabaseFilter.All, blockingOnly: false, waitType: null, tags: null, includeMonitor: true, ct);
            var offVictim = off.Rows.Single(r => r.SessionId == 5 && r.BlockingSessionId == 6);
            Assert.True(offVictim.BlockerInCapture);
            Assert.True(offVictim.BlockerInPopulation);

            var untaggedFilter = new QueryTagFilter(Array.Empty<int>(), Untagged: true, Unknown: false, Requested: null);
            var un = await DarlingSessionReader.GetActiveQueriesAsync(
                source, ServerId, start, end, 26, DatabaseFilter.All, blockingOnly: false, waitType: null, tags: untaggedFilter, includeMonitor: true, ct);
            Assert.All(un.Rows, r => Assert.DoesNotContain(r.QueryHash, new[] { "hash-3", "hash-5" }));
            Assert.Contains(un.Rows, r => r.SessionId == 6 && r.IsHeadBlocker);
            var unsetSession = SessionString(cs!, lowered: false);
            var expected = await RunAsync(unsetSession, DevStatement, new Setting("untagged", start, end, null, false, null, true, untaggedFilter), ct);
            Assert.Equal((long)expected[0][PopulationCountColumn]!, un.PopulationCount);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The cause, by plan node: at the dev statement the nodes that hold the wide rows write the temp files, and at the new statement no node writes any
       (the head-blocker DISTINCT, the count aggregate and the blocker probes included). */
    [Fact]
    public async Task TheDevStatementsTempFilesAreWrittenWhereTheWideRowsAreHeld_AndTheNewStatementWritesNone()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var tagId = await OpenAndSeedAsync(cs!, end, ct);

            var unset = SessionString(cs!, lowered: false);
            var wide = Settings(end, tagId).First(s => s.Label == "window over the cap, database filter off, blocking_only off, wait_type off, include monitor off");
            var dev = await TempWritingNodesAsync(unset, DevStatement, wide, ct);
            var fix = await TempWritingNodesAsync(unset, DarlingSessionReader.ActiveQueriesSql, wide, ct);
            TestContext.Current.TestOutputHelper?.WriteLine("dev temp-writing nodes: " + string.Join(", ", dev));
            TestContext.Current.TestOutputHelper?.WriteLine("fix temp-writing nodes: " + string.Join(", ", fix));

            Assert.NotEmpty(dev);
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
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + QueryTagReadJoin.Apply(sql, ServerId, setting.Tags), connection);
        AddParameters(command, setting);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(json);
        var found = new List<string>();
        ViewerActiveQueriesTempLimitLiveTests.Collect(document.RootElement[0].GetProperty("Plan"), found);
        return found;
    }
}
