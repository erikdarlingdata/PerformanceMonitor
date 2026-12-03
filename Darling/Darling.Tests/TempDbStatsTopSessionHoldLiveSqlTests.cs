/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8080: tempdb_stats' top session is the session holding the most tempdb pages now, and its figure is what it holds.
/// <c>sys.dm_db_session_space_usage</c> counts for the life of the session: the <c>*_alloc_page_count</c> columns every
/// page it has allocated since it connected, the <c>*_dealloc_page_count</c> columns every page it has released, so the
/// pages it holds are the difference. Two sessions are staged on a live SQL Server, in order. First a session fills and
/// drops a 7.5 MB temp table twenty-four times over, so its lifetime allocation is large while it holds nothing, and the
/// collector runs with only that staged: the stored top session is a session holding pages at a figure above zero, or
/// nothing at all (session 0, 0.00 MB, 0 sessions) when no session on the server holds pages, never a session at
/// 0.00 MB. Then a second session fills a 16 MB temp table and keeps it, and the collector runs again: the top session
/// must be the one keeping its table, its figure that table's size, and <c>total_sessions_using_tempdb</c> the sessions
/// holding pages now, which leaves the churning session out. The collector's own
/// <see cref="TempDbStatsCollector.BuildQuery"/> and <see cref="TempDbStatsCollector.ReadAsync"/> run on a third
/// connection both times.
///
/// <para>Gated on <c>DARLING_TEST_SQL</c> (the SQL Server host; optional <c>DARLING_TEST_SQL_USER</c> and
/// <c>DARLING_TEST_SQL_PASSWORD</c> for SQL auth), so it skips where the runner has no SQL Server. It creates only
/// temp tables, which go when the connections close.</para>
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class TempDbStatsTopSessionHoldLiveSqlTests
{
    /* One row per page. The kept table is 2,048 pages, 16 MB. Each churned table is 960 pages, 7.5 MB, under the
       128-extent (8 MB) line above which SQL Server defers a drop to a background task; below it the drop releases the
       pages on the session itself, so the session's dealloc counters carry the release. */
    private const int HoldPages = 2048;
    private const int ChurnPages = 960;
    private const int ChurnFills = 24;

    private const string FillAndKeepSql = @"
SELECT TOP (@pages) pad = CONVERT(char(8000), N'h')
INTO #held
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
SELECT @@SPID;";

    private const string FillAndDropRepeatedlySql = @"
DECLARE @i integer = 0;
WHILE @i < @fills
BEGIN
    SELECT TOP (@pages) pad = CONVERT(char(8000), N'c')
    INTO #churn
    FROM sys.all_objects AS a
    CROSS JOIN sys.all_objects AS b;
    DROP TABLE #churn;
    SET @i += 1;
END;
SELECT @@SPID;";

    private const string SessionFiguresSql = @"
SELECT
    held_mb = CONVERT(decimal(18,2),
        (
            (ssu.user_objects_alloc_page_count - ssu.user_objects_dealloc_page_count - ssu.user_objects_deferred_dealloc_page_count)
            + (ssu.internal_objects_alloc_page_count - ssu.internal_objects_dealloc_page_count)
            + ISNULL((SELECT SUM((tsu.user_objects_alloc_page_count - tsu.user_objects_dealloc_page_count) + (tsu.internal_objects_alloc_page_count - tsu.internal_objects_dealloc_page_count)) FROM sys.dm_db_task_space_usage AS tsu WHERE tsu.session_id = ssu.session_id), 0)
        ) * 8 / 1024.0),
    lifetime_mb = CONVERT(decimal(18,2), (ssu.user_objects_alloc_page_count + ssu.internal_objects_alloc_page_count) * 8 / 1024.0)
FROM sys.dm_db_session_space_usage AS ssu
WHERE ssu.session_id = @session_id;";

    private const string SessionsHoldingPagesSql = @"
SELECT COUNT_BIG(*)
FROM
(
    SELECT x.session_id
    FROM
    (
        SELECT
            ssu.session_id,
            page_count =
                (ssu.user_objects_alloc_page_count - ssu.user_objects_dealloc_page_count - ssu.user_objects_deferred_dealloc_page_count)
                + (ssu.internal_objects_alloc_page_count - ssu.internal_objects_dealloc_page_count)
        FROM sys.dm_db_session_space_usage AS ssu

        UNION ALL

        SELECT
            tsu.session_id,
            page_count =
                (tsu.user_objects_alloc_page_count - tsu.user_objects_dealloc_page_count)
                + (tsu.internal_objects_alloc_page_count - tsu.internal_objects_dealloc_page_count)
        FROM sys.dm_db_task_space_usage AS tsu
    ) AS x
    GROUP BY x.session_id
    HAVING SUM(x.page_count) > 0
) AS h;";

    private static string? ConnectionString(string applicationName)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host))
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = applicationName,
            IntegratedSecurity = string.IsNullOrEmpty(user),
            /* Each connection is its own session for the whole test, so its temp table and its counters stay put. */
            Pooling = false,
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD") ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private static CollectorContext MakeContext()
        => new()
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = DateTime.UtcNow,
            Deltas = null!,
            Target = new CollectorTargetInfo(),
            State = new Dictionary<string, string>(StringComparer.Ordinal),
            HasCollectedBefore = false,
        };

    [Fact]
    public async Task TopSession_IsNoneWhileNothingIsHeld_ThenTheSessionHoldingPages_AtItsHold_AndTheChurnerIsNeitherTopNorCounted()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb top session test.");
        var ct = TestContext.Current.CancellationToken;

        await using var churner = new SqlConnection(ConnectionString("pm-8080-tempdb-churner"));
        await using var holder = new SqlConnection(ConnectionString("pm-8080-tempdb-holder"));
        await using var collector = new SqlConnection(ConnectionString("pm-8080-tempdb-collector"));
        await churner.OpenAsync(ct);
        await holder.OpenAsync(ct);
        await collector.OpenAsync(ct);

        /* Phase 1: only the churner is staged. It allocated a lot and released all of it. */
        int churnerSpid;
        await using (var churn = new SqlCommand(FillAndDropRepeatedlySql, churner) { CommandTimeout = 300 })
        {
            churn.Parameters.AddWithValue("@pages", ChurnPages);
            churn.Parameters.AddWithValue("@fills", ChurnFills);
            churnerSpid = Convert.ToInt32(await churn.ExecuteScalarAsync(ct));
        }

        var idle = await RunCollectorAsync(collector, ct);
        var (churnerHeldMb, churnerLifetimeMb) = await ReadSessionFiguresAsync(collector, churnerSpid, ct);
        var holdingWhileIdle = await ReadSessionsHoldingPagesAsync(collector, ct);

        Assert.True(churnerLifetimeMb >= ChurnFills * ChurnPages * 8m / 1024m * 0.9m, $"the churner allocated {churnerLifetimeMb} MB over its life; the fills did not land");
        Assert.True(churnerHeldMb < 1m, $"the churner still holds {churnerHeldMb} MB; its drops did not release the pages");

        Assert.True(
            idle.TopSessionId == 0 || idle.TopSessionMb > 0m,
            $"session {idle.TopSessionId} is stored as the top consumer at {idle.TopSessionMb} MB; a stored top session holds pages, and a server where none does stores no top session");
        Assert.True(
            idle.TotalSessions == holdingWhileIdle,
            $"total_sessions_using_tempdb is {idle.TotalSessions}; {holdingWhileIdle} sessions hold tempdb pages now");
        if (holdingWhileIdle == 0)
        {
            Assert.True(
                idle.TopSessionId == 0 && idle.TopSessionMb == 0m,
                $"no session holds tempdb pages, yet session {idle.TopSessionId} is stored as the top consumer at {idle.TopSessionMb} MB (the churner is {churnerSpid}, lifetime {churnerLifetimeMb} MB, holding {churnerHeldMb} MB)");
        }

        /* Phase 2: the holder fills a table and keeps it. */
        int holderSpid;
        await using (var fill = new SqlCommand(FillAndKeepSql, holder) { CommandTimeout = 120 })
        {
            fill.Parameters.AddWithValue("@pages", HoldPages);
            holderSpid = Convert.ToInt32(await fill.ExecuteScalarAsync(ct));
        }

        var row = await RunCollectorAsync(collector, ct);
        var (holderHeldMb, holderLifetimeMb) = await ReadSessionFiguresAsync(collector, holderSpid, ct);
        (churnerHeldMb, churnerLifetimeMb) = await ReadSessionFiguresAsync(collector, churnerSpid, ct);
        var sessionsHoldingPages = await ReadSessionsHoldingPagesAsync(collector, ct);

        /* The stage is set as intended: the churner allocated far more over its life than the holder keeps, and keeps
           next to nothing of it, so the two readings of "top" disagree. */
        Assert.True(holderHeldMb >= HoldPages * 8m / 1024m * 0.9m, $"the holder keeps {holderHeldMb} MB; the fill did not land");
        Assert.True(churnerLifetimeMb >= holderHeldMb * 4m, $"the churner's lifetime allocation {churnerLifetimeMb} MB is not well above the holder's {holderHeldMb} MB hold");
        Assert.True(churnerHeldMb < holderHeldMb * 0.1m, $"the churner still holds {churnerHeldMb} MB; its drops did not release the pages");

        Assert.True(
            row.TopSessionId == holderSpid,
            $"top_session_id is {row.TopSessionId} (the churner is {churnerSpid}, lifetime {churnerLifetimeMb} MB, holding {churnerHeldMb} MB); the session holding the most pages is {holderSpid} with {holderHeldMb} MB");
        Assert.True(
            Math.Abs(row.TopSessionMb - holderHeldMb) <= Math.Max(1m, holderHeldMb * 0.15m),
            $"top_session_tempdb_mb {row.TopSessionMb} is not the top session's hold of {holderHeldMb} MB (its lifetime allocation is {holderLifetimeMb} MB)");
        Assert.True(
            row.TotalSessions == sessionsHoldingPages,
            $"total_sessions_using_tempdb is {row.TotalSessions}; {sessionsHoldingPages} sessions hold tempdb pages now, and the churner (lifetime {churnerLifetimeMb} MB, holding {churnerHeldMb} MB) is not one of them");
    }

    /// <summary>
    /// #10349: dropping a temp table above the 128-extent (8 MB) deferred-drop line records its released pages in
    /// <c>user_objects_deferred_dealloc_page_count</c> rather than <c>user_objects_dealloc_page_count</c>. Both
    /// <see cref="TempDbStatsCollector"/> and <see cref="QuerySnapshotsCollector"/> must subtract deferred-dealloc
    /// pages so the session does not read as permanently holding the dropped 16 MB table.
    /// </summary>
    [Fact]
    public async Task DeferredDropAbove8Mb_IsNotReportedAsHeld_ByTempDbStatsOrQuerySnapshots()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb deferred-drop test.");
        var ct = TestContext.Current.CancellationToken;
        var lockResource = $"pm_10349_deferred_{Guid.NewGuid():N}";

        await using var dropper = new SqlConnection(ConnectionString("pm-10349-deferred-dropper"));
        await using var locker = new SqlConnection(ConnectionString("pm-10349-deferred-locker"));
        await using var collector = new SqlConnection(ConnectionString("pm-10349-deferred-collector"));
        await dropper.OpenAsync(ct);
        await locker.OpenAsync(ct);
        await collector.OpenAsync(ct);

        int dropperSpid;
        await using (var cmd = new SqlCommand(@"
SELECT TOP (@pages) pad = CONVERT(char(8000), N'd')
INTO #big_deferred
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
DROP TABLE #big_deferred;
SELECT @@SPID;", dropper) { CommandTimeout = 120 })
        {
            cmd.Parameters.AddWithValue("@pages", HoldPages);
            dropperSpid = Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
        }

        /* Confirm SQL Server recorded deferred dealloc pages on the session. */
        long deferredPages;
        await using (var chk = new SqlCommand(
            "SELECT user_objects_deferred_dealloc_page_count FROM sys.dm_db_session_space_usage WHERE session_id = @spid;",
            collector))
        {
            chk.Parameters.AddWithValue("@spid", (short)dropperSpid);
            deferredPages = Convert.ToInt64(await chk.ExecuteScalarAsync(ct));
        }

        var minDeferredPages = (long)(HoldPages * 0.9);
        Assert.True(deferredPages >= minDeferredPages, $"expected deferred dealloc pages >= {minDeferredPages} after dropping 16 MB temp table, got {deferredPages}");

        /* Runs on a dedicated live-SQL CI instance where no other session holds a 16 MB temp table.
           Check dropperSpid's own held figure directly as well so the deferred-drop accounting is
           verified even if another session happens to hold tempdb pages and take the top slot. */
        var (dropperHeldMb, dropperLifetimeMb) = await ReadSessionFiguresAsync(collector, dropperSpid, ct);
        Assert.True(
            dropperLifetimeMb >= HoldPages * 8m / 1024m * 0.9m,
            $"expected dropper session {dropperSpid} lifetime allocation >= {HoldPages * 8m / 1024m * 0.9m} MB, got {dropperLifetimeMb} MB");
        Assert.True(
            dropperHeldMb < 1m,
            $"session {dropperSpid} dropped its 16 MB temp table (deferred_dealloc={deferredPages} pages) yet still reads as holding {dropperHeldMb} MB");

        var tempDbRow = await RunCollectorAsync(collector, ct);
        if (dropperHeldMb <= 0m)
        {
            Assert.NotEqual(dropperSpid, tempDbRow.TopSessionId);
        }
        else
        {
            Assert.False(
                tempDbRow.TopSessionId == dropperSpid && tempDbRow.TopSessionMb >= 1m,
                $"session {dropperSpid} dropped its 16 MB temp table (deferred_dealloc={deferredPages} pages) yet TempDbStatsCollector still reports it as holding {tempDbRow.TopSessionMb} MB");
        }

        /* Hold an applock so the dropper sits in an active request for QuerySnapshotsCollector without any fixed sleep. */
        await AcquireSessionAppLockAsync(locker, lockResource, ct);
        try
        {
            var blockedRequest = Task.Run(async () =>
            {
                await using var waitCmd = new SqlCommand(@"
EXEC sys.sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 30000;
EXEC sys.sp_releaseapplock @Resource = @res, @LockOwner = 'Session';", dropper) { CommandTimeout = 60 };
                waitCmd.Parameters.AddWithValue("@res", lockResource);
                await waitCmd.ExecuteNonQueryAsync(ct);
            }, ct);

            await TestWait.UntilAsync(
                () => IsSessionWaitingOnLockAsync(collector, dropperSpid, ct),
                $"session {dropperSpid} to block on applock {lockResource}",
                TimeSpan.FromSeconds(15),
                ct);

            var snapshotRows = await RunQuerySnapshotsCollectorAsync(collector, ct);
            var dropperSnapshot = Assert.Single(snapshotRows, r => r.SessionId == dropperSpid);
            Assert.True(
                (dropperSnapshot.TempdbCurrentMb ?? 0d) < 1.0,
                $"QuerySnapshotsCollector reported tempdb_current_mb={dropperSnapshot.TempdbCurrentMb} MB for session {dropperSpid} after its 16 MB temp table was deferred-dropped");

            await ReleaseSessionAppLockAsync(locker, lockResource, ct);
            await blockedRequest;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
        }
    }

    /// <summary>
    /// #10349: allocations made by an active task live in <c>sys.dm_db_task_space_usage</c> until the task completes
    /// and rolls them into <c>sys.dm_db_session_space_usage</c>. <see cref="TempDbStatsCollector"/> must include
    /// <c>dm_db_task_space_usage</c> so an active request holding tempdb pages is attributed while it runs.
    /// </summary>
    [Fact]
    public async Task ActiveTaskAllocation_IsAttributedByTempDbStats_BeforeTaskCompletes()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb task-space test.");
        var ct = TestContext.Current.CancellationToken;
        var lockResource = $"pm_10349_task_{Guid.NewGuid():N}";

        await using var locker = new SqlConnection(ConnectionString("pm-10349-task-locker"));
        await using var worker = new SqlConnection(ConnectionString("pm-10349-task-worker"));
        await using var collector = new SqlConnection(ConnectionString("pm-10349-task-collector"));
        await locker.OpenAsync(ct);
        await worker.OpenAsync(ct);
        await collector.OpenAsync(ct);

        int workerSpid;
        await using (var scmd = new SqlCommand("SELECT @@SPID;", worker))
        {
            workerSpid = Convert.ToInt32(await scmd.ExecuteScalarAsync(ct));
        }

        await AcquireSessionAppLockAsync(locker, lockResource, ct);
        try
        {
            var workerTask = Task.Run(async () =>
            {
                await using var cmd = new SqlCommand(@"
SELECT TOP (@pages) pad = CONVERT(char(8000), N't')
INTO #active_task_hold
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
EXEC sys.sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 30000;
EXEC sys.sp_releaseapplock @Resource = @res, @LockOwner = 'Session';", worker) { CommandTimeout = 120 };
                cmd.Parameters.AddWithValue("@pages", HoldPages);
                cmd.Parameters.AddWithValue("@res", lockResource);
                await cmd.ExecuteNonQueryAsync(ct);
            }, ct);

            await TestWait.UntilAsync(
                () => IsSessionWaitingOnLockAsync(collector, workerSpid, ct),
                $"worker session {workerSpid} to allocate #active_task_hold and block on applock {lockResource}",
                TimeSpan.FromSeconds(30),
                ct);

            var row = await RunCollectorAsync(collector, ct);
            var expectedMb = HoldPages * 8m / 1024m;

            Assert.True(
                row.TopSessionId == workerSpid,
                $"expected active task session {workerSpid} as top_session_id, got {row.TopSessionId} ({row.TopSessionMb} MB)");
            Assert.True(
                Math.Abs(row.TopSessionMb - expectedMb) <= Math.Max(1m, expectedMb * 0.15m),
                $"expected top_session_tempdb_mb near {expectedMb} MB for active task session {workerSpid}, got {row.TopSessionMb} MB");
            Assert.True(row.TotalSessions >= 1, $"expected total_sessions_using_tempdb >= 1, got {row.TotalSessions}");

            await ReleaseSessionAppLockAsync(locker, lockResource, ct);
            await workerTask;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
        }
    }

    private static async Task<List<QuerySnapshotsCollector.Row>> RunQuerySnapshotsCollectorAsync(SqlConnection connection, CancellationToken ct)
    {
        var context = MakeContext();
        var query = QuerySnapshotsCollector.Instance.BuildQuery(context);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await QuerySnapshotsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static async Task AcquireSessionAppLockAsync(SqlConnection connection, string resource, CancellationToken ct)
    {
        await using var cmd = new SqlCommand(
            "EXEC sys.sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 10000;",
            connection);
        cmd.Parameters.AddWithValue("@res", resource);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task ReleaseSessionAppLockAsync(SqlConnection connection, string resource, CancellationToken ct)
    {
        await using var cmd = new SqlCommand(
            "EXEC sys.sp_releaseapplock @Resource = @res, @LockOwner = 'Session';",
            connection);
        cmd.Parameters.AddWithValue("@res", resource);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task TryReleaseSessionAppLockAsync(SqlConnection connection, string resource, CancellationToken ct)
    {
        try
        {
            await ReleaseSessionAppLockAsync(connection, resource, ct);
        }
        catch (SqlException)
        {
            /* Already released on the normal path. */
        }
    }

    private static async Task<bool> IsSessionWaitingOnLockAsync(SqlConnection connection, int sessionId, CancellationToken ct)
    {
        await using var cmd = new SqlCommand(
            "SELECT wait_type FROM sys.dm_exec_requests WHERE session_id = @spid;",
            connection);
        cmd.Parameters.AddWithValue("@spid", (short)sessionId);
        var waitType = await cmd.ExecuteScalarAsync(ct) as string;
        return waitType is not null && waitType.StartsWith("LCK_", StringComparison.Ordinal);
    }

    private static async Task<TempDbStatsCollector.Row> RunCollectorAsync(SqlConnection connection, CancellationToken ct)
    {
        var context = MakeContext();
        var query = TempDbStatsCollector.Instance.BuildQuery(context);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return Assert.Single(await TempDbStatsCollector.Instance.ReadAsync(reader, context, ct));
    }

    private static async Task<(decimal HeldMb, decimal LifetimeMb)> ReadSessionFiguresAsync(SqlConnection connection, int sessionId, CancellationToken ct)
    {
        await using var command = new SqlCommand(SessionFiguresSql, connection);
        command.Parameters.AddWithValue("@session_id", (short)sessionId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"session {sessionId} has no row in sys.dm_db_session_space_usage");
        return (reader.GetDecimal(0), reader.GetDecimal(1));
    }

    private static async Task<long> ReadSessionsHoldingPagesAsync(SqlConnection connection, CancellationToken ct)
    {
        await using var command = new SqlCommand(SessionsHoldingPagesSql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }
}
