/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the Postgres alert-read adapter (Phase-5 slice B). Ungated: every feed query is
/// dialect-safe PG — no bare <c>now()</c> anywhere (timestamptz vs the naive-UTC timestamp
/// columns; the long-running-query read binds a parameterized naive-UTC $4 instead, per the
/// Phase-5 review constraint), no <c>N''</c> literals, raw collector tables (never Lite's
/// <c>v_</c> views), and Lite's window/cap/filter shape preserved per feed. Gated on
/// DARLING_TEST_PG: all seven feeds end-to-end against a dev Postgres — including the XE→DMV
/// blocking fallback: a DMV snapshot row appears exactly when no blocked-process report covers
/// the same SPID pair in the same minute.
/// </summary>
/* Live-fixture tests share one Postgres store; the collection serializes them so
   cross-test row churn (inserts/purges/deletes) cannot race another class's assertions. */
[Collection("live-postgres")]
public sealed class DarlingAlertReadAdapterTests
{
    /// <summary>Distinctive fake id — a real server_id is a storage-name hash, never this.</summary>
    private const int TestServerId = -717171;
    private static readonly string TestServerKey = TestServerId.ToString(CultureInfo.InvariantCulture);
    private const string TestServerName = "alert-adapter-e2e";

    /// <summary>
    /// Regression guard: the sp_server_diagnostics exclusion must match on BOTH the wait type and the query text.
    /// A field session (multi39, 2026-07-22) fired a false Long-Running Query alert because sp_server_diagnostics
    /// was captured in a PREEMPTIVE_XE_GETTARGETSTATE wait (it also does Extended Events work), which the
    /// wait-type-only match missed. The query-text match (case-insensitive, NULL-safe) catches it regardless of
    /// the wait it is in at capture time. Ungated (a pure SQL-fragment pin).
    /// </summary>
    [Fact]
    public void SpServerDiagnosticsFilter_AlsoMatchesQueryText_NotJustWaitType_AndIsNullSafe()
    {
        var filter = DarlingAlertReadAdapter.SpServerDiagnosticsFilter;
        Assert.Contains("wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'", filter, StringComparison.Ordinal);
        Assert.Contains("query_text NOT ILIKE '%sp_server_diagnostics%'", filter, StringComparison.Ordinal);
        /* NULL-safe: a legitimate long-running query with a NULL query_text must NOT be dropped by this filter. */
        Assert.Contains("r.query_text IS NULL OR", filter, StringComparison.Ordinal);
    }

    private static readonly string[] AllFeedSql =
    {
        DarlingAlertReadAdapter.BlockedProcessReportsSql,
        DarlingAlertReadAdapter.DmvBlockingSnapshotsSql,
        DarlingAlertReadAdapter.DeadlocksSql,
        DarlingAlertReadAdapter.PoisonWaitsSql,
        DarlingAlertReadAdapter.RunnableQueueSql,
        DarlingAlertReadAdapter.LongRunningQueriesSqlTemplate,
        DarlingAlertReadAdapter.SpServerDiagnosticsFilter,
        DarlingAlertReadAdapter.WaitForFilter,
        DarlingAlertReadAdapter.BackupsFilter,
        DarlingAlertReadAdapter.MiscWaitsFilter,
        DarlingAlertReadAdapter.CdcFilter,
        DarlingAlertReadAdapter.VolumeFreeSpaceSql,
        DarlingAlertReadAdapter.TempDbSpaceSql,
        DarlingAlertReadAdapter.AnomalousJobsSql
    };

    /* ---------------- ungated dialect pins ---------------- */

    [Fact]
    public void NoFeedQuery_UsesBareNow_OrNPrefixedLiterals()
    {
        foreach (var sql in AllFeedSql)
        {
            /* Bare now() is timestamptz — the naive-UTC columns would compare in the server's
               time zone. Every "now" must arrive as a bound Kind-Unspecified parameter. */
            Assert.DoesNotContain("now(", sql.ToLowerInvariant());
            /* Postgres has no N'' literal syntax (that's the one DuckDB/T-SQL-ism in Lite's LRQ read). */
            Assert.DoesNotContain("N'", sql);
        }
    }

    [Fact]
    public void FeedQueries_TargetRawCollectorTables_NeverLiteViews()
    {
        foreach (var sql in AllFeedSql)
        {
            /* Lite's reads go FROM v_<table>; the PG twin must hit the raw tables (the "v_" in
               dmv_blocking_snapshots is the table's own name, so match the FROM/JOIN usage). */
            Assert.DoesNotContain("FROM v_", sql);
            Assert.DoesNotContain("JOIN v_", sql);
        }

        Assert.Contains("FROM blocked_process_reports", DarlingAlertReadAdapter.BlockedProcessReportsSql);
        Assert.Contains("FROM dmv_blocking_snapshots", DarlingAlertReadAdapter.DmvBlockingSnapshotsSql);
        Assert.Contains("FROM deadlocks", DarlingAlertReadAdapter.DeadlocksSql);
        Assert.Contains("FROM wait_stats", DarlingAlertReadAdapter.PoisonWaitsSql);
        Assert.Contains("FROM query_snapshots", DarlingAlertReadAdapter.LongRunningQueriesSqlTemplate);
        Assert.Contains("FROM database_size_stats", DarlingAlertReadAdapter.VolumeFreeSpaceSql);
        Assert.Contains("FROM tempdb_stats", DarlingAlertReadAdapter.TempDbSpaceSql);
        Assert.Contains("FROM running_jobs", DarlingAlertReadAdapter.AnomalousJobsSql);
    }

    /// <summary>
    /// #3539 A4: the poison read SUMs every row in the window per wait type. Three things the retired text
    /// had must be ABSENT — the <c>delta_waiting_tasks &gt; 0</c> filter (a task waiting across the interval
    /// boundary accrues time with zero completed tasks, and the measured fleet holds such rows), the
    /// <c>LIMIT 3</c> (a limit on a sum is an undercount) and any threshold — and the shape must be the sums,
    /// the row count and the newest collection_time, grouped by wait type. The Lite twin's DuckDB text is
    /// pinned to the same clauses in Lite.Tests so the two SKUs cannot drift.
    /// </summary>
    [Fact]
    public void PoisonWaitsSql_IsAWindowAccumulation_NotTheNewestDeltas()
    {
        var sql = DarlingAlertReadAdapter.PoisonWaitsSql;

        Assert.DoesNotContain("LIMIT", sql);
        Assert.DoesNotContain("avg_ms_per_wait", sql);

        Assert.Contains("SUM(delta_wait_time_ms)::bigint AS accumulated_wait_ms", sql);
        Assert.Contains("SUM(delta_waiting_tasks)::bigint AS accumulated_waits", sql);
        Assert.Contains("COUNT(*)::bigint AS observed_intervals", sql);
        Assert.Contains("AS newest_collection_time", sql);
        Assert.Contains("GROUP BY wait_type", sql);
        /* No interval handling: the V128 lane owns sample_interval_seconds and rebases onto this text. */
        Assert.DoesNotContain("sample_interval", sql);

        /* The read-side wait-type list IS the evaluator's, spelled once each and equal. */
        foreach (var waitType in PoisonWaitEvaluator.SqlServerWaitTypes)
        {
            Assert.Contains($"'{waitType}'", sql, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #9338: the freshness marker the engine's same-evidence guard compares is the newest row that added wait. The collector keeps
    /// writing (0, 0) rows after a spike, and the marker used to follow them, so one spike re-fired at every cooldown. Live: a spike
    /// then two zero rows leaves the marker on the spike while the interval count still grows (the clear arm needs it), and a later row
    /// with a new delta moves the marker.
    /// </summary>
    [Fact]
    public async Task PoisonWaitsRead_NewestCollectionTime_IgnoresZeroRows_AndFollowsANewDelta_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live poison wait marker test.");

        var ct = TestContext.Current.CancellationToken;
        const int serverId = -717172;
        var serverKey = serverId.ToString(CultureInfo.InvariantCulture);
        const string insertSql = "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)";

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        using (var clean = new NpgsqlCommand($"DELETE FROM wait_stats WHERE server_id = {serverId}", connection))
        {
            await clean.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        try
        {
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var spike = now.AddMinutes(-4);

            await InsertAsync(connection, insertSql, 1L, spike, serverId, "poison-marker", "THREADPOOL", 12L, 8_131_000L);
            await InsertAsync(connection, insertSql, 2L, now.AddMinutes(-3), serverId, "poison-marker", "THREADPOOL", 0L, 0L);
            await InsertAsync(connection, insertSql, 3L, now.AddMinutes(-2), serverId, "poison-marker", "THREADPOOL", 0L, 0L);

            var afterZeroRows = Assert.Single(await adapter.GetPoisonWaitAccumulationAsync(serverKey, PoisonWaitEvaluator.WindowMinutes, ct));
            Assert.Equal(8_131_000L, afterZeroRows.AccumulatedWaitMs);
            Assert.Equal(3L, afterZeroRows.ObservedIntervals);
            Assert.Equal(spike.Ticks / 10, afterZeroRows.NewestCollectionTime.Ticks / 10);

            var newDelta = now.AddMinutes(-1);
            await InsertAsync(connection, insertSql, 4L, newDelta, serverId, "poison-marker", "THREADPOOL", 0L, 250L);

            var afterNewDelta = Assert.Single(await adapter.GetPoisonWaitAccumulationAsync(serverKey, PoisonWaitEvaluator.WindowMinutes, ct));
            Assert.Equal(4L, afterNewDelta.ObservedIntervals);
            Assert.Equal(newDelta.Ticks / 10, afterNewDelta.NewestCollectionTime.Ticks / 10);
        }
        finally
        {
            using var clean = new NpgsqlCommand($"DELETE FROM wait_stats WHERE server_id = {serverId}", connection);
            await clean.ExecuteNonQueryAsync(System.Threading.CancellationToken.None);
        }
    }

    [Fact]
    public void Adapter_ImplementsTheSharedReadSeam()
    {
        Assert.True(typeof(IAlertReadAdapter).IsAssignableFrom(typeof(DarlingAlertReadAdapter)));
    }

    /* ---------------- database states: "no verdict" is never the Darling store's answer ---------------- */

    [Fact]
    public void GetDatabaseStates_IsDeclaredNonNullable_AndOnlyTheInterfaceMemberIsNullable()
    {
        /* The compile-time half of "the Darling store never returns null": the public method's declared result
           is a list that cannot be null, while the IAlertReadAdapter member the engine calls may be null (null
           means "no verdict" there, and Darling has no way to say it). */
        var context = new System.Reflection.NullabilityInfoContext();

        var adapterResult = context.Create(typeof(DarlingAlertReadAdapter).GetMethod("GetDatabaseStatesAsync")!.ReturnParameter);
        var interfaceResult = context.Create(typeof(IAlertReadAdapter).GetMethod("GetDatabaseStatesAsync")!.ReturnParameter);

        Assert.Equal(System.Reflection.NullabilityState.NotNull, adapterResult.GenericTypeArguments[0].ReadState);
        Assert.Equal(System.Reflection.NullabilityState.Nullable, interfaceResult.GenericTypeArguments[0].ReadState);
    }

    [Fact]
    public async Task GetDatabaseStates_ForAServerWithNoRows_ReturnsAnEmptyList_NeverNull()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        /* A server key no collector uses, so it has no database_states rows. */
        var serverKey = (-717172).ToString(CultureInfo.InvariantCulture);
        var states = await adapter.GetDatabaseStatesAsync(serverKey, ct);

        Assert.NotNull(states);
        Assert.Empty(states);
    }

    /* ---------------- gated live E2E ---------------- */

    private const string DeadlockGraphXml = @"<deadlock><victim-list><victimProcess id=""process1""/></victim-list><process-list><process id=""process1"" spid=""55"" currentdbname=""StackOverflow""><inputbuf>UPDATE Users SET Reputation = 1</inputbuf></process><process id=""process2"" spid=""60"" currentdbname=""StackOverflow""><inputbuf>UPDATE Badges SET Name = 'x'</inputbuf></process></process-list><resource-list><keylock objectname=""StackOverflow.dbo.Users""><owner id=""process2"" mode=""X""/><waiter id=""process1"" mode=""U""/></keylock></resource-list></deadlock>";

    [Fact]
    public async Task EndToEnd_AllSevenFeeds_IncludingDmvBlockingFallback_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* Clear leftovers from an earlier aborted run so the assertions below are deterministic. */
        await DeleteTestRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        var bodySucceeded = false;
        try
        {
            /* All timestamps Kind-Unspecified — naive-UTC storage, see PgCollectorRowWriter.
               Event times floored to a minute so the merge's same-minute dedup is deterministic. */
            var utcNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var minuteFloor = new DateTime(utcNow.Year, utcNow.Month, utcNow.Day, utcNow.Hour, utcNow.Minute, 0);
            var collectionTime = utcNow.AddMinutes(-1);

            /* --- blocking: one BPR + one same-minute DMV duplicate + one distinct DMV row --- */
            var bprEventTime = minuteFloor.AddMinutes(-5).AddSeconds(10);
            var dmvOverlapTime = minuteFloor.AddMinutes(-5).AddSeconds(40); /* same minute + SPIDs as the BPR */
            var dmvFallbackTime = minuteFloor.AddMinutes(-3).AddSeconds(20);

            await InsertAsync(connection,
                "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, blocked_process_report_xml, contentious_object) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
                1L, collectionTime, TestServerId, TestServerName, bprEventTime, "StackOverflow",
                55, 66, 12000L, "X", "UPDATE Users SET x = 1", "BEGIN TRAN UPDATE Users",
                "<blocked-process-report/>", "StackOverflow.dbo.Users");

            await InsertAsync(connection,
                "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, contentious_object) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                1L, collectionTime, TestServerId, TestServerName, dmvOverlapTime, "StackOverflow",
                55, 66, 9000L, "X", "UPDATE Users SET x = 1", "BEGIN TRAN UPDATE Users", "StackOverflow.dbo.Users");

            await InsertAsync(connection,
                "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, contentious_object) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                2L, collectionTime, TestServerId, TestServerName, dmvFallbackTime, "StackOverflow",
                77, 88, 4000L, "U", "DELETE FROM Badges", "UPDATE Badges SET x = 2", "StackOverflow.dbo.Badges");

            /* --- deadlocks --- */
            await InsertAsync(connection,
                "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                1L, collectionTime, TestServerId, TestServerName, utcNow.AddMinutes(-4),
                "process1", "UPDATE Users SET Reputation = 1", DeadlockGraphXml);

            /* --- poison waits (#3539 A4): four THREADPOOL rows inside the window that the retired read
                   judged wrongly or not at all — a 703-task 8 ms storm row, a time-with-no-completed-task
                   row (the old tasks > 0 filter dropped it), a (0, 0) calculator marker, and one more storm
                   row; plus one RESOURCE_SEMAPHORE row, and a THREADPOOL row OUTSIDE the window that must
                   not be summed. Expected THREADPOOL: 5,779 + 304 + 0 + 594,000 = 600,083 ms across
                   703 + 0 + 0 + 29,700 waits over 4 observed intervals. --- */
            await InsertAsync(connection,
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                1L, collectionTime.AddMinutes(-3), TestServerId, TestServerName, "THREADPOOL", 703L, 5779L);
            await InsertAsync(connection,
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                2L, collectionTime.AddMinutes(-2), TestServerId, TestServerName, "THREADPOOL", 0L, 304L);
            await InsertAsync(connection,
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                3L, collectionTime.AddMinutes(-1), TestServerId, TestServerName, "THREADPOOL", 0L, 0L);
            await InsertAsync(connection,
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                4L, collectionTime, TestServerId, TestServerName, "THREADPOOL", 29700L, 594000L);
            await InsertAsync(connection,
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                4L, collectionTime, TestServerId, TestServerName, "RESOURCE_SEMAPHORE", 8L, 3154L);
            await InsertAsync(connection,
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                0L, collectionTime.AddMinutes(-30), TestServerId, TestServerName, "THREADPOOL", 1000L, 999999L);

            /* --- long-running queries: one 10-minute query + one in an excluded database --- */
            await InsertAsync(connection,
                "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, total_elapsed_time_ms, cpu_time_ms, reads, writes, wait_type, blocking_session_id, query_hash, program_name) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
                1L, collectionTime, TestServerId, TestServerName, 71, "StackOverflow",
                "SELECT COUNT(*) FROM Users", 600000L, 1234L, 10L, 2L, "CXPACKET", 0, "0x9AAF0129E4E9AD07", "HammerDB");

            await InsertAsync(connection,
                "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, total_elapsed_time_ms, cpu_time_ms, reads, writes, wait_type, blocking_session_id, query_hash, program_name) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
                2L, collectionTime, TestServerId, TestServerName, 72, "ExcludedDb",
                "SELECT 1", 720000L, 1L, 1L, 0L, "CXPACKET", 0, "0x1111111111111111", "HammerDB");

            /* --- long-running queries, the #3653 (A5, Q5) opt-out knob's four classes in one snapshot, so the
                   SEEDED knob can be exercised against real PostgreSQL ILIKE … ESCAPE and real COUNT(DISTINCT):
                   74 a job step under the admin login (prefix arm); 75 a job step running as SYSTEM (BOTH arms —
                   must count ONCE, under the prefix); 76 the multi-day background under NETWORK SERVICE, spelled
                   in lower case and carrying TWO request rows (one session, not two — the counts are sessions);
                   71 above is the named human's ad-hoc query that stays. --- */
            const string lrqInsert = "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, total_elapsed_time_ms, cpu_time_ms, reads, writes, wait_type, blocking_session_id, query_hash, program_name, login_name) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";
            await InsertAsync(connection, lrqInsert,
                3L, collectionTime, TestServerId, TestServerName, 74, "StackOverflow",
                "EXEC dbo.NightlyRebuild", 3_600_000L, 5L, 5L, 5L, "PAGEIOLATCH_SH", 0, "0x2222222222222222",
                "SQLAgent - TSQL JobStep (Job 0x1D6B0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 2)", "app_admin");
            await InsertAsync(connection, lrqInsert,
                4L, collectionTime, TestServerId, TestServerName, 75, "StackOverflow",
                "EXEC dbo.CdcCapture", 2_400_000L, 5L, 5L, 5L, "SLEEP_TASK", 0, "0x3333333333333333",
                "SQLAgent - TSQL JobStep (Job 0x2A3B0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 1)", @"NT AUTHORITY\SYSTEM");
            await InsertAsync(connection, lrqInsert,
                5L, collectionTime, TestServerId, TestServerName, 76, "StackOverflow",
                "sp_replcmds", 500_000_000L, 5L, 5L, 5L, "PREEMPTIVE_OS_WAITFORSINGLEOBJECT", 0, "0x4444444444444444",
                ".Net SqlClient Data Provider", @"nt authority\network service");
            await InsertAsync(connection, lrqInsert,
                5L, collectionTime, TestServerId, TestServerName, 76, "StackOverflow",
                "sp_replcmds (second request, MARS)", 499_000_000L, 5L, 5L, 5L, "PREEMPTIVE_OS_WAITFORSINGLEOBJECT", 0, "0x4444444444444444",
                ".Net SqlClient Data Provider", @"nt authority\network service");

            /* --- long-running queries, #3742's lie in one snapshot: SIX sessions in the excluded database, every one
                   LONGER than every real session (81–86, 600M ms and up — the reporting ETL that always runs long),
                   plus 87, a job step ALSO in the excluded database (the knob's prefix arm and the database arm both
                   match — it must count ONCE, under the prefix, the database arm being last). Under the retired
                   shape a cap of 5 read 81–85, dropped all five in C#, and returned an EMPTY page while 76, 74, 75 and
                   71 ran on; the read now removes them ahead of LIMIT and counts them. The database is spelled
                   "ExcludedDb" in the rows and "excludeddb" in the list below — the match is case-insensitive. --- */
            for (var i = 0; i < 6; i++)
            {
                await InsertAsync(connection, lrqInsert,
                    6L + i, collectionTime, TestServerId, TestServerName, 81 + i, "ExcludedDb",
                    "INSERT INTO dbo.FactSales SELECT …", 600_000_000L + i, 5L, 5L, 5L, "PAGEIOLATCH_SH", 0, "0x" + (81 + i).ToString("X16", CultureInfo.InvariantCulture),
                    ".Net SqlClient Data Provider", "svc_etl");
            }
            await InsertAsync(connection, lrqInsert,
                12L, collectionTime, TestServerId, TestServerName, 87, "ExcludedDb",
                "EXEC dbo.RebuildReportingIndexes", 550_000_000L, 5L, 5L, 5L, "PAGEIOLATCH_SH", 0, "0x8787878787878787",
                "SQLAgent - TSQL JobStep (Job 0x3C4D0D2E7FB2A24C9B4E9A5E0B53F5C1 : Step 1)", "app_admin");

            /* --- volumes: two files on C:\ (MAX total / MIN free), one on healthy D:\ --- */
            await InsertAsync(connection,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, volume_mount_point, volume_total_mb, volume_free_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                1L, collectionTime, TestServerId, TestServerName, "StackOverflow", "C:\\", 102400m, 8192m);
            await InsertAsync(connection,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, volume_mount_point, volume_total_mb, volume_free_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                2L, collectionTime, TestServerId, TestServerName, "msdb", "C:\\", 102400m, 9000m);
            await InsertAsync(connection,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, volume_mount_point, volume_total_mb, volume_free_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                3L, collectionTime, TestServerId, TestServerName, "tempdb", "D:\\", 204800m, 102400m);

            /* --- tempdb: 800 reserved / 200 unallocated -> 80% used --- */
            await InsertAsync(connection,
                "INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb, total_reserved_mb, unallocated_mb, top_session_id, top_session_tempdb_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                1L, collectionTime, TestServerId, TestServerName, 500m, 250m, 50m, 800m, 200m, 55, 123.4m);

            /* --- the server's UTC offset, so the anomalous-jobs read can state its server-local
                   start_time in UTC (#3421). Non-zero on purpose: at 0 the conversion asserted below
                   would pass whether or not the offset was read at all. --- */
            await InsertAsync(connection,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
                1L, collectionTime, TestServerId, TestServerName, -240);

            /* --- running jobs: one anomalous, one under the 60-second average noise floor --- */
            await InsertAsync(connection,
                "INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, percent_of_average) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                collectionTime, TestServerId, TestServerName, "Nightly ETL", "job-guid-1",
                utcNow.AddHours(-1), 3661L, 90L, 120L, 350.0m);
            await InsertAsync(connection,
                "INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, percent_of_average) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                collectionTime, TestServerId, TestServerName, "Fast Job", "job-guid-2",
                utcNow.AddMinutes(-2), 90L, 30L, 40L, 999.0m);

            /* --- blocking: BPR preferred, same-minute DMV duplicate dropped, distinct DMV appended --- */
            var blocking = await adapter.GetRecentBlockedProcessReportsAsync(TestServerKey, hoursBack: 1, ct);
            Assert.Equal(2, blocking.Count);
            /* Newest first: the 3-minutes-ago DMV fallback row, then the 5-minutes-ago BPR row. */
            Assert.Equal(BlockedProcessAlertRow.DmvSnapshotSource, blocking[0].Source);
            Assert.Equal(77, blocking[0].BlockedSpid);
            Assert.False(blocking[0].HasReportXml);
            Assert.Equal(BlockedProcessAlertRow.XeReportSource, blocking[1].Source);
            Assert.Equal(55, blocking[1].BlockedSpid);
            Assert.True(blocking[1].HasReportXml);
            Assert.Equal("StackOverflow.dbo.Users", blocking[1].ContentiousObject);
            /* The overlapping DMV row (same SPID pair, same minute as the BPR) must NOT appear. */
            Assert.DoesNotContain(blocking, b =>
                b.Source == BlockedProcessAlertRow.DmvSnapshotSource && b.BlockedSpid == 55);

            /* --- deadlocks: shape + the shared XML process-summary parse --- */
            var deadlocks = await adapter.GetRecentDeadlocksAsync(TestServerKey, hoursBack: 1, ct);
            var deadlock = Assert.Single(deadlocks);
            Assert.True(deadlock.HasDeadlockXml);
            Assert.Equal("UPDATE Users SET Reputation = 1", deadlock.VictimSqlText);
            Assert.Equal("SPID 55 (victim) vs SPID 60", deadlock.ProcessSummary);

            /* --- poison waits: the window sum per type, no threshold, worst first; the out-of-window row
                   is excluded and the sub-bar RESOURCE_SEMAPHORE row comes back too (observed-and-quiet is
                   an answer the engine needs) --- */
            var poison = await adapter.GetPoisonWaitAccumulationAsync(TestServerKey, PoisonWaitEvaluator.WindowMinutes, ct);
            Assert.Equal(2, poison.Count);
            Assert.Equal("THREADPOOL", poison[0].WaitType);
            Assert.Equal(600_083L, poison[0].AccumulatedWaitMs);
            Assert.Equal(30_403L, poison[0].AccumulatedWaits);
            Assert.Equal(4L, poison[0].ObservedIntervals);
            /* PostgreSQL's timestamp is microsecond-precision and .NET's DateTime carries 100 ns ticks, so
               the seeded instant round-trips truncated to the microsecond (CI: 15:39:48.9353066 stored as
               .9353060). Compare at the store's precision; the point of the pin is that the NEWEST in-window
               row's clock came back, not the out-of-window one's — asserted separately below. */
            Assert.Equal(collectionTime.Ticks / 10, poison[0].NewestCollectionTime.Ticks / 10);
            Assert.True(poison[0].NewestCollectionTime > collectionTime.AddMinutes(-2),
                "the newest collection_time must be the in-window row's, not the -30 minute row's");
            Assert.Equal("RESOURCE_SEMAPHORE", poison[1].WaitType);
            Assert.Equal(3_154L, poison[1].AccumulatedWaitMs);
            Assert.Equal(1L, poison[1].ObservedIntervals);
            /* And the evaluator reads that window as the storm it is: Warning, where the retired shape saw
               a 20 ms average on the biggest row and slept. */
            var graded = PoisonWaitEvaluator.EvaluateSqlServer(poison);
            var storm = Assert.Single(graded);
            Assert.Equal("THREADPOOL", storm.WaitType);
            Assert.Equal(AlertSeverityLevel.Warning, storm.Severity);

            /* --- long-running queries: threshold + the excluded-database arm, with an EMPTY knob — every session
                   the knob could name is evaluated, both knob counts 0, the two knob arms' FALSE literals leave the
                   pre-knob rows intact, and the database arm (#3742) removes the EIGHT ExcludedDb sessions (72,
                   81–86, 87) IN the read and counts them: with the knob empty, 87's job step is the database
                   list's. A cap of 10 shows the whole kept set. --- */
            var lrqRead = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 10,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string> { "excludeddb" }, LongRunningQueryExclusions.None, cancellationToken: ct);
            Assert.Equal(0, lrqRead.ExcludedByProgramPrefix);
            Assert.Equal(0, lrqRead.ExcludedByLogin);
            Assert.Equal(0, lrqRead.ExcludedCount);
            Assert.Equal(8, lrqRead.ExcludedByDatabase);
            Assert.Equal(new[] { 76, 76, 74, 75, 71 }, lrqRead.Sessions.Select(q => q.SessionId).ToArray()); /* longest first; no ExcludedDb row */
            var query = Assert.Single(lrqRead.Sessions, q => q.SessionId == 71);
            Assert.Equal(600L, query.ElapsedSeconds);
            Assert.Equal("HammerDB", query.ProgramName);
            Assert.Equal("", query.LoginName);                                    /* NULL login_name reads as empty */
            Assert.Equal("0x9AAF0129E4E9AD07", query.QueryHash);
            Assert.Equal(@"nt authority\network service", lrqRead.Sessions[0].LoginName);

            /* --- #3742, THE LIE, at the shipped cap: five real rows exist and eight excluded-database sessions
                   run longer than or between them. The retired post-read filter would have read 81–85, dropped all
                   five, and returned NOTHING — the alert switched off for every other database by a setting
                   about one. The page is now a page of MATCHES: N = 5 rows, every one a match, the interleaved
                   excluded rows gone ahead of LIMIT and counted. --- */
            var pageOfFive = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 5,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string> { "excludeddb" }, LongRunningQueryExclusions.None, cancellationToken: ct);
            Assert.Equal(new[] { 76, 76, 74, 75, 71 }, pageOfFive.Sessions.Select(q => q.SessionId).ToArray());
            Assert.DoesNotContain(pageOfFive.Sessions, q => string.Equals(q.DatabaseName, "ExcludedDb", StringComparison.OrdinalIgnoreCase));
            Assert.Equal(8, pageOfFive.ExcludedByDatabase);

            /* --- and WITHOUT the list, the same cap holds exactly the excluded database's longest five: the row set
                   the retired shape read and threw away. The control that makes the assertion above mean something
                   — the six ETL sessions really are the longest on this server. --- */
            var unfiltered = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 5,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string>(), LongRunningQueryExclusions.None, cancellationToken: ct);
            Assert.Equal(new[] { 86, 85, 84, 83, 82 }, unfiltered.Sessions.Select(q => q.SessionId).ToArray());
            Assert.Equal(0, unfiltered.ExcludedByDatabase);

            /* --- the SEEDED knob against real PostgreSQL, at a cap of ONE: the three background sessions and the
                   eight excluded-database sessions are all gone BEFORE the cap, so the single row is the human's
                   query. The counts are SESSIONS by arm — 74, 75 and 87 under the prefix (75 also runs as SYSTEM:
                   once, here; 87 also sits in the excluded database: once, HERE, the knob being the earlier arm),
                   76 under login despite its two request rows, and the SEVEN ExcludedDb sessions the knob does
                   not name (72, 81–86) under the database list. 3 + 1 + 7 = the eleven sessions the page does
                   not show. Before #3742 this cap had to be 2, because 72 was dropped after the cap and a cap of
                   1 held 72 alone. --- */
            var seededRead = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 1,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string> { "excludeddb" }, LongRunningQueryExclusions.Defaults, cancellationToken: ct);
            Assert.Equal(71, Assert.Single(seededRead.Sessions).SessionId);
            Assert.Equal(3, seededRead.ExcludedByProgramPrefix);
            Assert.Equal(1, seededRead.ExcludedByLogin);
            Assert.Equal(4, seededRead.ExcludedCount);
            Assert.Equal(7, seededRead.ExcludedByDatabase);

            /* --- an operator who CLEARED the login default: the prefix arm alone, so the NETWORK SERVICE session
                   is evaluated again and is the longest. Present-and-empty means empty, not re-seeded. --- */
            var prefixOnlyRead = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 2,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string> { "excludeddb" },
                LongRunningQueryExclusions.From(LongRunningQueryExclusions.DefaultProgramNamePrefixes, null), cancellationToken: ct);
            Assert.Equal(new[] { 76, 76 }, prefixOnlyRead.Sessions.Select(q => q.SessionId).ToArray()); /* its two request rows fill the cap of 2 */
            Assert.Equal(3, prefixOnlyRead.ExcludedByProgramPrefix);
            Assert.Equal(0, prefixOnlyRead.ExcludedByLogin);
            Assert.Equal(7, prefixOnlyRead.ExcludedByDatabase);

            /* --- a row with NO database name is never on an excluded database (the rule since the list existed):
                   plant one over the threshold with database_name NULL, and it stays under a list that names
                   everything else. Planted late so the reads above keep their arithmetic. --- */
            await InsertAsync(connection,
                "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, total_elapsed_time_ms, cpu_time_ms, reads, writes, wait_type, blocking_session_id, query_hash, program_name) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
                13L, collectionTime, TestServerId, TestServerName, 88, DBNull.Value,
                "DBCC CHECKDB", 900_000L, 1L, 1L, 0L, "CXPACKET", 0, "0x8888888888888888", "HammerDB");
            var noDatabaseRead = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 10,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string> { "excludeddb", "StackOverflow" }, LongRunningQueryExclusions.None, cancellationToken: ct);
            Assert.Equal(88, Assert.Single(noDatabaseRead.Sessions).SessionId);
            Assert.Equal("", noDatabaseRead.Sessions[0].DatabaseName);
            Assert.Equal(12, noDatabaseRead.ExcludedByDatabase);   /* 8 ExcludedDb + 71, 74, 75, 76 in StackOverflow */

            /* --- volumes: per-volume rollup, worst free-ratio first --- */
            var volumes = await adapter.GetVolumeFreeSpaceAsync(TestServerKey, ct);
            Assert.Equal(2, volumes.Count);
            Assert.Equal("C:\\", volumes[0].MountPoint);
            Assert.Equal(102400d, volumes[0].TotalMb, precision: 3);
            Assert.Equal(8192d, volumes[0].FreeMb, precision: 3); /* MIN of the two C:\ rows */
            Assert.Equal("D:\\", volumes[1].MountPoint);

            /* --- tempdb --- */
            var tempDb = await adapter.GetTempDbSpaceAsync(TestServerKey, ct);
            Assert.NotNull(tempDb);
            Assert.Equal(80d, tempDb!.ReservedPercent, precision: 3);
            Assert.Equal(55, tempDb.TopConsumerSessionId);

            /* --- anomalous jobs: threshold + the 60-second average noise floor --- */
            var jobs = await adapter.GetAnomalousJobsAsync(TestServerKey, multiplier: 3, cancellationToken: ct);
            Assert.True(jobs.SnapshotIsFresh);
            var job = Assert.Single(jobs.Jobs);
            Assert.Equal("Nightly ETL", job.JobName);
            Assert.Equal(3661L, job.CurrentDurationSeconds);
            Assert.Equal(350.0m, job.PercentOfAverage);

            /* #3421: start_time is the monitored server's own clock, so this read carries the server's
               collected offset beside it and the row states the same instant in UTC. Asserted as
               INSTANTS, not as formatted strings — a pinned string passes under a sign error as readily
               as under the right sign. The offset assertion is what proves the projection resolves
               against a live store at all rather than compiling.

               The round trip is asserted to POSTGRES's resolution, not .NET's: a timestamp column is
               microsecond-precision and a planted DateTime carries 100 ns ticks, so the value comes back
               truncated by up to 9 ticks. Comparing the converted value against the locally-computed
               plant instead of against what the store returned asserts that truncation, which fails on a
               plant whose sub-microsecond digits happen to be non-zero and passes on one where they are
               not - measured, at 4 ticks. */
            Assert.Equal(-240, job.UtcOffsetMinutes);
            Assert.True(
                (utcNow.AddHours(-1) - job.StartTime).Duration() < TimeSpan.FromMicroseconds(1),
                $"start_time round-tripped as {job.StartTime:O}, further than a microsecond from the planted {utcNow.AddHours(-1):O}");
            Assert.Equal(job.StartTime.AddMinutes(240), job.StartTimeUtc);

            /* #1812: age the SAME snapshot past the freshness bound (default 2-minute cadence → 10
               minutes) — the read becomes no evidence: not fresh, rows skipped, exactly the state that
               used to re-alert a historical run every cooldown forever.

               Aged by DELETE + re-INSERT at the old timestamp, NOT by UPDATE: collection_time is the
               hypertable's partition key, and TimescaleDB never re-routes a row on UPDATE — moving the
               key across a chunk boundary violates the chunk's slice CHECK constraint (23514). now-2h
               crosses the UTC-midnight boundary between 00:00 and 02:00 UTC, so the UPDATE form is a
               nightly two-hour time bomb; a fresh INSERT routes to the right chunk at any hour. */
            var agedTime = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified);
            await InsertAsync(connection, $"DELETE FROM running_jobs WHERE server_id = {TestServerId}");
            await InsertAsync(connection,
                "INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, percent_of_average) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                agedTime, TestServerId, TestServerName, "Nightly ETL", "job-guid-1",
                utcNow.AddHours(-1), 3661L, 90L, 120L, 350.0m);
            await InsertAsync(connection,
                "INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, percent_of_average) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                agedTime, TestServerId, TestServerName, "Fast Job", "job-guid-2",
                utcNow.AddMinutes(-2), 90L, 30L, 40L, 999.0m);
            var stale = await adapter.GetAnomalousJobsAsync(TestServerKey, multiplier: 3, cancellationToken: ct);
            Assert.False(stale.SnapshotIsFresh);
            Assert.Empty(stale.Jobs);

            /* And the cadence hook genuinely widens the bound: a relaxed profile's 60-minute cadence
               makes the same 2-hour-old snapshot CURRENT (bound 180 minutes). */
            var relaxed = new DarlingAlertReadAdapter(postgres, _ => 60);
            var slowProfile = await relaxed.GetAnomalousJobsAsync(TestServerKey, multiplier: 3, cancellationToken: ct);
            Assert.True(slowProfile.SnapshotIsFresh);
            Assert.Single(slowProfile.Jobs);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteTestRowsAsync(cleanup, cleanupCt));
        }
    }

    /* ---------------- long-running read: NULL columns under the exclusions (#9081) ---------------- */

    private const string LongRunningRowInsert = "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, total_elapsed_time_ms, cpu_time_ms, reads, writes, wait_type, blocking_session_id, query_hash, program_name, login_name) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";

    /// <summary>One request row 15 minutes into its run. A null argument is stored as NULL.</summary>
    private static Task InsertLongRunningRowAsync(
        NpgsqlConnection connection, DateTime collectionTime, int sessionId, string? waitType,
        string? queryText = "SELECT COUNT(*) FROM Posts", string? database = "StackOverflow",
        string? program = "HammerDB", string? login = "app_user") =>
        InsertAsync(connection, LongRunningRowInsert,
            (long)sessionId, collectionTime, TestServerId, TestServerName, sessionId, (object?)database ?? DBNull.Value,
            (object?)queryText ?? DBNull.Value, 900_000L + sessionId, 5L, 5L, 5L, (object?)waitType ?? DBNull.Value, 0,
            "0x" + sessionId.ToString("X16", CultureInfo.InvariantCulture), (object?)program ?? DBNull.Value, (object?)login ?? DBNull.Value);

    /// <summary>
    /// A request that is running and not waiting is stored with a NULL wait_type. Each wait-type opt-out drops the waits it
    /// names and keeps that request, so it is returned with every opt-out on and with each one on alone. The rows in a
    /// named wait, and the sp_server_diagnostics statement with no wait, show each opt-out still drops what it names.
    /// </summary>
    [Fact]
    public async Task LongRunningRead_KeepsARequestWithNoCurrentWait_UnderEveryWaitTypeOptOut()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteTestRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        var bodySucceeded = false;
        try
        {
            var collectionTime = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified).AddMinutes(-1);
            await InsertLongRunningRowAsync(connection, collectionTime, 91, waitType: null);
            await InsertLongRunningRowAsync(connection, collectionTime, 92, "SP_SERVER_DIAGNOSTICS_SLEEP");
            await InsertLongRunningRowAsync(connection, collectionTime, 93, "WAITFOR");
            await InsertLongRunningRowAsync(connection, collectionTime, 94, "BACKUPTHREAD");
            await InsertLongRunningRowAsync(connection, collectionTime, 95, "XE_LIVE_TARGET_TVF");
            await InsertLongRunningRowAsync(connection, collectionTime, 96, waitType: null, queryText: "EXEC sys.sp_server_diagnostics 5");

            async Task<int[]> ReadAsync(bool diagnostics, bool waitFor, bool backups, bool misc)
            {
                var read = await adapter.GetLongRunningQueriesAsync(
                    TestServerKey, thresholdMinutes: 5, maxResults: 10,
                    excludeSpServerDiagnostics: diagnostics, excludeWaitFor: waitFor, excludeBackups: backups,
                    excludeMiscWaits: misc, excludeCdc: true,
                    excludedDatabases: new List<string>(), LongRunningQueryExclusions.None, cancellationToken: ct);
                return read.Sessions.Select(q => q.SessionId).OrderBy(id => id).ToArray();
            }

            Assert.Equal(new[] { 91 }, await ReadAsync(diagnostics: true, waitFor: true, backups: true, misc: true));
            Assert.Equal(new[] { 91, 93, 94, 95 }, await ReadAsync(diagnostics: true, waitFor: false, backups: false, misc: false));
            Assert.Equal(new[] { 91, 92, 94, 95, 96 }, await ReadAsync(diagnostics: false, waitFor: true, backups: false, misc: false));
            Assert.Equal(new[] { 91, 92, 93, 95, 96 }, await ReadAsync(diagnostics: false, waitFor: false, backups: true, misc: false));
            Assert.Equal(new[] { 91, 92, 93, 94, 96 }, await ReadAsync(diagnostics: false, waitFor: false, backups: false, misc: true));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteTestRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #13779: an open alert whose query left the 10 minute reach stays open while its database was not read, or while no run is in reach, and
    /// clears on the next run that read it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnOpenLongRunningAlert_StaysOpen_UntilARunReadsTheDatabase(bool runsMissBilling)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var serverId = runsMissBilling ? 13779001 : 13779002;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var h = new AlertEngineTests.Harness { LiveAdapter = new DarlingAlertReadAdapter(postgres), Now = now };
        h.Settings.LongRunningQueryEnabled = true;
        h.Settings.LongRunningQueryExcludedProgramNamePrefixesList.Add("NightlyLoad");
        h.Settings.LongRunningQueryExcludedLoginsList.Add("svc_etl");
        var engine = h.Build();
        var server = AlertEngineTests.Harness.Snapshot() with { ServerKey = serverId.ToString(CultureInfo.InvariantCulture) };

        async Task PassAsync(double minutesAgo, bool readsBilling, bool longQuery)
        {
            /* Finer than the store keeps, as a collector's clock is. */
            var run = now.AddMinutes(-minutesAgo).AddTicks(7);
            if (longQuery)
            {
                await InsertAsync(connection, LongRunningRowInsert, 1L, DarlingMcpTestData.Naive(run), serverId, "made-up", 71, "Billing", "EXEC dbo.usp_Calc",
                    3_600_000L, 5L, 5L, 5L, "CXPACKET", 0, "0xAA", "BillingService", "app_user");
            }

            if (runsMissBilling)
            {
                PerformanceMonitor.Collectors.SnapshotPassReach.Shared.PassEnded(serverId, ["Billing", "Crm"], readsBilling ? ["Billing", "Crm"] : ["Crm"], run, longQuery);
            }

            /* The run ends 40 seconds after its capture, and its logged duration leaves most of that out. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, 'made-up', 'query_snapshots', $3, 5, 'SUCCESS', 0)",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), serverId, DarlingMcpTestData.Naive(run.AddSeconds(40)));
        }

        /* The adapter reads on the real clock, so the alert opens on a capture in reach that then moves out of it. */
        h.Now = now.AddMinutes(-13);
        await PassAsync(1, readsBilling: true, longQuery: true);
        await engine.EvaluateServerAsync(server, ct);
        Assert.Single(h.Deliverer.Outcomes);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_snapshots WHERE server_id = $1", serverId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", serverId);
        h.Now = now;
        await PassAsync(12, readsBilling: true, longQuery: true);
        if (runsMissBilling)
        {
            await PassAsync(1, readsBilling: false, longQuery: false);
        }

        await engine.EvaluateServerAsync(server, ct);
        Assert.Empty(h.Resolutions);

        await PassAsync(0.5, readsBilling: true, longQuery: false);
        await engine.EvaluateServerAsync(server, ct);
        Assert.Contains("No queries over threshold", Assert.Single(h.Resolutions).Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10169: the backups switch drops a BACKUP or RESTORE statement whatever wait it is in at capture time, as well as the two
    /// backup waits, and is off when the switch is off. A SELECT that only mentions a backup column, a statement with no text and a
    /// statement in no wait stay in the read.
    /// </summary>
    [Fact]
    public async Task LongRunningRead_BackupsSwitch_DropsBackupAndRestoreStatementsInAnyWait()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteTestRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        var bodySucceeded = false;
        try
        {
            var collectionTime = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified).AddMinutes(-1);
            await InsertLongRunningRowAsync(connection, collectionTime, 101, "ASYNC_IO_COMPLETION", queryText: "BACKUP DATABASE StackOverflow TO DISK = 'NUL'");
            await InsertLongRunningRowAsync(connection, collectionTime, 102, "ASYNC_IO_COMPLETION", queryText: "\r\n\t restore database StackOverflow from disk = 'x'");
            await InsertLongRunningRowAsync(connection, collectionTime, 103, "CXPACKET", queryText: "SELECT backup_finish_date FROM msdb.dbo.backupset");
            await InsertLongRunningRowAsync(connection, collectionTime, 104, "BACKUPIO");
            await InsertLongRunningRowAsync(connection, collectionTime, 105, "BACKUPTHREAD");
            await InsertLongRunningRowAsync(connection, collectionTime, 106, waitType: null, queryText: "BACKUP LOG StackOverflow TO DISK = 'NUL'");
            await InsertLongRunningRowAsync(connection, collectionTime, 107, "CXPACKET", queryText: null);

            async Task<int[]> ReadAsync(bool backups)
            {
                var read = await adapter.GetLongRunningQueriesAsync(
                    TestServerKey, thresholdMinutes: 5, maxResults: 10,
                    excludeSpServerDiagnostics: false, excludeWaitFor: false, excludeBackups: backups,
                    excludeMiscWaits: false, excludeCdc: true,
                    excludedDatabases: new List<string>(), LongRunningQueryExclusions.None, cancellationToken: ct);
                return read.Sessions.Select(q => q.SessionId).OrderBy(id => id).ToArray();
            }

            Assert.Equal(new[] { 103, 107 }, await ReadAsync(backups: true));
            Assert.Equal(new[] { 101, 102, 103, 104, 105, 106, 107 }, await ReadAsync(backups: false));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteTestRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #10165: the backups switch drops a request by its command (sys.dm_exec_requests.command), not only by its wait or its statement
    /// text. A BACKUP DATABASE request sampled in ASYNC_IO_COMPLETION with no statement text is dropped with the switch on and kept with it
    /// off, and a RESTORE VERIFYONLY request in BACKUPTHREAD is dropped too. A SELECT, and a row from before the column (NULL command, no text
    /// naming a backup, a non-backup wait), stay in the read.
    /// </summary>
    [Fact]
    public async Task LongRunningRead_BackupsSwitch_DropsABackupRequestByItsCommand_WhateverItsWaitOrText()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteTestRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        var bodySucceeded = false;
        try
        {
            var collectionTime = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified).AddMinutes(-1);
            /* The text of each backup row names no backup, so only the command can identify it. */
            await InsertLongRunningRowAsync(connection, collectionTime, 201, "ASYNC_IO_COMPLETION", queryText: "EXEC dbo.NightlyJob");
            await InsertLongRunningRowAsync(connection, collectionTime, 202, "BACKUPTHREAD", queryText: null);
            await InsertLongRunningRowAsync(connection, collectionTime, 203, "ASYNC_IO_COMPLETION", queryText: "EXEC dbo.NightlyJob");
            await InsertLongRunningRowAsync(connection, collectionTime, 204, "ASYNC_IO_COMPLETION", queryText: "EXEC dbo.NightlyJob");
            await InsertLongRunningRowAsync(connection, collectionTime, 205, "ASYNC_IO_COMPLETION", queryText: "EXEC dbo.NightlyJob");
            await SetCommandAsync(connection, 201, "BACKUP DATABASE");
            await SetCommandAsync(connection, 202, "RESTORE VERIFYONLY");
            await SetCommandAsync(connection, 203, "SELECT");
            await SetCommandAsync(connection, 204, "BACKUP LOG");
            /* 205 keeps a NULL command: a row stored before the column. */

            async Task<int[]> ReadAsync(bool backups)
            {
                var read = await adapter.GetLongRunningQueriesAsync(
                    TestServerKey, thresholdMinutes: 5, maxResults: 10,
                    excludeSpServerDiagnostics: false, excludeWaitFor: false, excludeBackups: backups,
                    excludeMiscWaits: false, excludeCdc: true,
                    excludedDatabases: new List<string>(), LongRunningQueryExclusions.None, cancellationToken: ct);
                return read.Sessions.Select(q => q.SessionId).OrderBy(id => id).ToArray();
            }

            Assert.Equal(new[] { 203, 205 }, await ReadAsync(backups: true));
            Assert.Equal(new[] { 201, 202, 203, 204, 205 }, await ReadAsync(backups: false));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteTestRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Stores the request's command on a row <see cref="InsertLongRunningRowAsync"/> wrote (#10165).</summary>
    private static Task SetCommandAsync(NpgsqlConnection connection, int sessionId, string command) =>
        InsertAsync(connection, $"UPDATE query_snapshots SET command = $1 WHERE server_id = {TestServerId} AND session_id = {sessionId}", command);

    /// <summary>
    /// The program-prefix, login and database exclusions, the CDC opt-out, the monitor-session filter and the statement-text
    /// half of the sp_server_diagnostics opt-out each keep a row whose column is NULL: a session with no program name, login,
    /// database or statement text is on no excluded list. The three named rows show each exclusion is on and counted.
    /// </summary>
    [Fact]
    public async Task LongRunningRead_KeepsARowWithNoProgramLoginDatabaseOrText_UnderEveryExclusion()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live alert-read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteTestRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(postgres);

        var bodySucceeded = false;
        try
        {
            var collectionTime = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified).AddMinutes(-1);
            await InsertLongRunningRowAsync(connection, collectionTime, 97, "CXPACKET", queryText: null, database: null, program: null, login: null);
            await InsertLongRunningRowAsync(connection, collectionTime, 98, "CXPACKET", database: "ExcludedDb");
            await InsertLongRunningRowAsync(connection, collectionTime, 99, "CXPACKET", database: "Other", program: "SQLAgent - TSQL JobStep (Job 0x01 : Step 1)");
            await InsertLongRunningRowAsync(connection, collectionTime, 100, "CXPACKET", database: "Other", login: @"NT AUTHORITY\SYSTEM");

            var read = await adapter.GetLongRunningQueriesAsync(
                TestServerKey, thresholdMinutes: 5, maxResults: 10,
                excludeSpServerDiagnostics: true, excludeWaitFor: true, excludeBackups: true,
                excludeMiscWaits: true, excludeCdc: true,
                excludedDatabases: new List<string> { "excludeddb" }, LongRunningQueryExclusions.Defaults, cancellationToken: ct);

            Assert.Equal(97, Assert.Single(read.Sessions).SessionId);
            Assert.Equal(1, read.ExcludedByProgramPrefix);
            Assert.Equal(1, read.ExcludedByLogin);
            Assert.Equal(1, read.ExcludedByDatabase);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteTestRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task InsertAsync(NpgsqlConnection connection, string sql, params object[] values)
    {
        using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task DeleteTestRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM blocked_process_reports WHERE server_id = {TestServerId};" +
            $"DELETE FROM dmv_blocking_snapshots WHERE server_id = {TestServerId};" +
            $"DELETE FROM deadlocks WHERE server_id = {TestServerId};" +
            $"DELETE FROM wait_stats WHERE server_id = {TestServerId};" +
            $"DELETE FROM query_snapshots WHERE server_id = {TestServerId};" +
            $"DELETE FROM database_size_stats WHERE server_id = {TestServerId};" +
            $"DELETE FROM tempdb_stats WHERE server_id = {TestServerId};" +
            $"DELETE FROM running_jobs WHERE server_id = {TestServerId};" +
            $"DELETE FROM server_properties WHERE server_id = {TestServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    /* ---------------- #4606 database-state maintenance deadlock retry ---------------- */

    private static PostgresException Deadlock() =>
        new("deadlock detected", "ERROR", "ERROR", PostgresErrorCodes.DeadlockDetected);

    [Fact]
    public async Task DatabaseStateMaintenanceRetry_OneDeadlock_RetriesOnce_AndSucceeds()
    {
        /* The field case (#4606): a drop_chunks holding or waiting for an AccessExclusiveLock picks the
           seed's AccessShareLock as the deadlock victim — the retry completes the maintenance sequence
           instead of surfacing the failure to the alert pass. Same shape as DarlingRetentionTests'
           DropChunksRetry_OneDeadlock_RetriesOnce_AndSucceeds. */
        var calls = 0;
        await DarlingAlertReadAdapter.ExecuteDatabaseStateMaintenanceWithDeadlockRetryAsync(
            () => { calls++; if (calls == 1) throw Deadlock(); return Task.CompletedTask; },
            TestServerId, logger: null);

        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task DatabaseStateMaintenanceRetry_TwoDeadlocks_GivesUpAndSurfaces()
    {
        /* A second deadlock in a row is STANDING contention — the same posture as the purge's retry:
           exactly two attempts, then the failure propagates to the caller (this method has no
           DELETE-fallback path to fall back to; the read fails and the caller's existing catch arm
           records it). */
        var calls = 0;
        await Assert.ThrowsAsync<PostgresException>(() =>
            DarlingAlertReadAdapter.ExecuteDatabaseStateMaintenanceWithDeadlockRetryAsync(
                () => { calls++; throw Deadlock(); },
                TestServerId, logger: null));

        Assert.Equal(2, calls);
    }

    [Fact]
    public async Task DatabaseStateMaintenanceRetry_NonDeadlockPostgresException_DoesNotRetry()
    {
        /* Only 40P01 earns a retry — any other PostgresException (a missing relation, a permission
           error) keeps the original single-shot posture, exactly like DarlingRetentionTests'
           DropChunksRetry_NonDeadlockFailure_DoesNotRetry. */
        var calls = 0;
        var notADeadlock = new PostgresException("relation does not exist", "ERROR", "ERROR", "42P01");
        await Assert.ThrowsAsync<PostgresException>(() =>
            DarlingAlertReadAdapter.ExecuteDatabaseStateMaintenanceWithDeadlockRetryAsync(
                () => { calls++; throw notADeadlock; },
                TestServerId, logger: null));

        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task DatabaseStateMaintenanceRetry_CleanRun_IsSingleShot()
    {
        var calls = 0;
        await DarlingAlertReadAdapter.ExecuteDatabaseStateMaintenanceWithDeadlockRetryAsync(
            () => { calls++; return Task.CompletedTask; },
            TestServerId, logger: null);

        Assert.Equal(1, calls);
    }
}
