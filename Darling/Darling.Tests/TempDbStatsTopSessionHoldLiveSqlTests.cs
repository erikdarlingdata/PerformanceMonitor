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

    /* Interpolate HoldPages rather than passing @pages as a SqlParameter: SqlClient executes
       parameterized commands via sp_executesql, which drops #held as soon as the batch returns
       (the pre-fix collector masked this because deferred-drop pages were not subtracted). */
    private static readonly string FillAndKeepSql = $@"
SELECT TOP ({HoldPages}) pad = CONVERT(char(8000), N'h')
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

    /* The user-object and internal-object nets are the product's own expressions (TempDbStatsCollector.UserObjectsNetWithDeferred
       and InternalObjectsNet, each clamped at zero, #10370), and the held total is clamped at zero over user + internal + task
       as QuerySnapshotsCollector does, so these figures follow the collectors rather than a copy of them. */
    private const string SessionFiguresSql = $@"
SELECT
    held_mb = CONVERT(decimal(18,2), CASE WHEN p.pages < 0 THEN 0 ELSE p.pages END * 8 / 1024.0),
    lifetime_mb = CONVERT(decimal(18,2), (ssu.user_objects_alloc_page_count + ssu.internal_objects_alloc_page_count) * 8 / 1024.0)
FROM sys.dm_db_session_space_usage AS ssu
CROSS APPLY
(
    SELECT
        task_pages = ISNULL((SELECT SUM((tsu.user_objects_alloc_page_count - tsu.user_objects_dealloc_page_count) + (tsu.internal_objects_alloc_page_count - tsu.internal_objects_dealloc_page_count)) FROM sys.dm_db_task_space_usage AS tsu WHERE tsu.session_id = ssu.session_id), 0)
) AS t
CROSS APPLY
(
    SELECT
        pages =
            {TempDbStatsCollector.UserObjectsNetWithDeferred}
            + {TempDbStatsCollector.InternalObjectsNet}
            + t.task_pages
) AS p
WHERE ssu.session_id = @session_id;";

    /* The pieces of the held figure the failure message names, so a later failure shows which counter moved. */
    private const string SessionInternalAndTaskPagesSql = @"
SELECT
    ssu.internal_objects_alloc_page_count,
    ssu.internal_objects_dealloc_page_count,
    task_pages = ISNULL((SELECT SUM((tsu.user_objects_alloc_page_count - tsu.user_objects_dealloc_page_count) + (tsu.internal_objects_alloc_page_count - tsu.internal_objects_dealloc_page_count)) FROM sys.dm_db_task_space_usage AS tsu WHERE tsu.session_id = ssu.session_id), 0)
FROM sys.dm_db_session_space_usage AS ssu
WHERE ssu.session_id = @session_id;";

    private const string SessionsHoldingPagesSql = $@"
SELECT COUNT_BIG(*)
FROM
(
    SELECT x.session_id
    FROM
    (
        SELECT
            ssu.session_id,
            page_count =
                {TempDbStatsCollector.UserObjectsNetWithDeferred}
                + {TempDbStatsCollector.InternalObjectsNet}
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

        /* Interpolate HoldPages rather than passing @pages as a SqlParameter: SqlClient executes
           parameterized commands via sp_executesql, which drops #big_deferred on return before DROP TABLE runs. */
        int dropperSpid;
        await using (var cmd = new SqlCommand($@"
SELECT TOP ({HoldPages}) pad = CONVERT(char(8000), N'd')
INTO #big_deferred
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
SELECT @@SPID;", dropper) { CommandTimeout = 120 })
        {
            dropperSpid = Convert.ToInt32(await cmd.ExecuteScalarAsync(ct));
        }

        /* Baseline session dealloc and file-level user-object reserved pages before the deferred drop so
           any pages released during SELECT INTO are separated from what DROP TABLE itself does. */
        var (_, deallocBeforeDrop) = await ReadSessionUserDeallocPagesAsync(collector, dropperSpid, ct);
        var userReservedWhileHeld = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);

        await using (var dropCmd = new SqlCommand("DROP TABLE #big_deferred;", dropper) { CommandTimeout = 120 })
        {
            await dropCmd.ExecuteNonQueryAsync(ct);
        }

        /* Confirm SQL Server recorded deferred dealloc pages on the session and did NOT also credit them
           into user_objects_dealloc_page_count (which would cause double-subtraction). */
        var (deferredPages, deallocAfterDrop) = await ReadSessionUserDeallocPagesAsync(collector, dropperSpid, ct);

        var minDeferredPages = (long)(HoldPages * 0.9);
        var maxUnexpectedDeallocPages = (long)(HoldPages * 0.1);
        Assert.True(deferredPages >= minDeferredPages, $"expected deferred dealloc pages >= {minDeferredPages} after dropping 16 MB temp table, got {deferredPages}");
        Assert.True(
            deallocAfterDrop - deallocBeforeDrop < maxUnexpectedDeallocPages,
            $"DROP TABLE added {deallocAfterDrop - deallocBeforeDrop} pages to user_objects_dealloc_page_count (expected < {maxUnexpectedDeallocPages}); SQL Server may be double-counting deferred-drop pages");

        /* Runs on a dedicated live-SQL CI instance where no other session holds a 16 MB temp table.
           Check dropperSpid's own held figure directly as well so the deferred-drop accounting is
           verified even if another session happens to hold tempdb pages and take the top slot. */
        var (dropperHeldMb, dropperLifetimeMb) = await ReadSessionFiguresAsync(collector, dropperSpid, ct);
        Assert.True(
            dropperLifetimeMb >= HoldPages * 8m / 1024m * 0.9m,
            $"expected dropper session {dropperSpid} lifetime allocation >= {HoldPages * 8m / 1024m * 0.9m} MB, got {dropperLifetimeMb} MB");
        Assert.True(
            dropperHeldMb > -1m,
            $"session {dropperSpid} dropped its 16 MB temp table (deferred_dealloc={deferredPages} pages) and reads as {dropperHeldMb} MB (possible double-subtraction)");
        Assert.True(
            dropperHeldMb < 1m,
            $"session {dropperSpid} dropped its 16 MB temp table (deferred_dealloc={deferredPages} pages) yet still reads as holding {dropperHeldMb} MB");

        /* Wait for background deferred-drop cleanup to reclaim the pages at the file level, then confirm
           user_objects_dealloc_page_count still did not catch up later (ruling out delayed double-subtraction). */
        var expectedReclaimedPages = (long)(HoldPages * 0.8);
        await TestWait.UntilAsync(
            async () =>
            {
                var currentUserReserved = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);
                return userReservedWhileHeld - currentUserReserved >= expectedReclaimedPages;
            },
            $"tempdb dm_db_file_space_usage.user_object_reserved_page_count to drop by at least {expectedReclaimedPages} pages from {userReservedWhileHeld} after deferred drop cleanup",
            TimeSpan.FromSeconds(30),
            ct);

        var (_, deallocAfterCleanup) = await ReadSessionUserDeallocPagesAsync(collector, dropperSpid, ct);
        Assert.True(
            deallocAfterCleanup - deallocBeforeDrop < maxUnexpectedDeallocPages,
            $"after background deferred-drop cleanup finished, user_objects_dealloc_page_count increased by {deallocAfterCleanup - deallocBeforeDrop} pages (expected < {maxUnexpectedDeallocPages}); deferred pages caught up later");

        (dropperHeldMb, _) = await ReadSessionFiguresAsync(collector, dropperSpid, ct);
        Assert.True(
            dropperHeldMb > -1m && dropperHeldMb < 1m,
            $"after background deferred-drop cleanup finished, session {dropperSpid} held MB is {dropperHeldMb} (expected between -1 and 1 MB)");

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
        Task? blockedRequest = null;
        try
        {
            blockedRequest = Task.Run(async () =>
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
            blockedRequest = null;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
            if (blockedRequest is not null)
            {
                try
                {
                    await blockedRequest;
                }
                catch (Exception)
                {
                    /* Observed so the background task completes before dropper is disposed. */
                }
            }
        }
    }

    /// <summary>
    /// #10370: a session that keeps dropping temp tables over 8 MB must not read as holding more than it keeps, or a
    /// negative amount. Measured: on Windows the deferred count carries one IAM page per tempdb data file the table
    /// spans, so the net alloc - dealloc - deferred reads a few pages low per drop. On Linux the dealloc count is also
    /// credited a timing-dependent share of the deferred pages, which the deferred count has too, so the unclamped net
    /// goes far below zero (about -538 MB after 50 drops of 16 MB, SQL Server 2022 on Linux). The session's internal-object
    /// dealloc also runs past its alloc there (about 2 pages per drop), so that net is clamped at zero too. No formula over
    /// these counters tells the credited share from the immediate frees, so no figure is exact there and the rule that holds everywhere is a
    /// bound: the pages kept are at least max(0, alloc - dealloc - deferred) and at most alloc - dealloc. One session
    /// drops a 16 MB temp table fifty times, waits for the deferred drops to finish, then keeps a 4 MB temp table. The
    /// session-counter figure (the collectors' own clamped net expressions), <see cref="TempDbStatsCollector"/> and
    /// <see cref="QuerySnapshotsCollector"/> must each read at least 0 and at most the kept 4 MB plus 0.25 MB. The
    /// pre-#10349 alloc - dealloc reads about 263 MB here on SQL Server 2022 on Linux, and the unclamped net reads below zero.
    /// </summary>
    [Fact]
    public async Task RepeatedDeferredDrops_DoNotBuildUpAnOffset_InTheHeldFigure_OfTempDbStatsOrQuerySnapshots()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb repeated deferred-drop test.");
        var ct = TestContext.Current.CancellationToken;
        var lockResource = $"pm_10370_repeat_{Guid.NewGuid():N}";
        const int dropCount = 50;
        const int keepPages = 512;
        var expectedMb = keepPages * 8m / 1024m;

        await using var session = new SqlConnection(ConnectionString("pm-10370-repeat-session"));
        await using var locker = new SqlConnection(ConnectionString("pm-10370-repeat-locker"));
        await using var collector = new SqlConnection(ConnectionString("pm-10370-repeat-collector"));
        await session.OpenAsync(ct);
        await locker.OpenAsync(ct);
        await collector.OpenAsync(ct);

        int sessionSpid;
        await using (var scmd = new SqlCommand("SELECT @@SPID;", session))
        {
            sessionSpid = Convert.ToInt32(await scmd.ExecuteScalarAsync(ct));
        }

        var userReservedBefore = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);

        /* The pages and the count are interpolated rather than passed as SqlParameters: SqlClient executes
           parameterized commands via sp_executesql, which drops #keep as soon as the batch returns. */
        await using (var dropCmd = new SqlCommand($@"
DECLARE @i integer = 0;
WHILE @i < {dropCount}
BEGIN
    SELECT TOP ({HoldPages}) pad = CONVERT(char(8000), N'd')
    INTO #deferred
    FROM sys.all_objects AS a
    CROSS JOIN sys.all_objects AS b;
    DROP TABLE #deferred;
    SET @i += 1;
END;", session) { CommandTimeout = 300 })
        {
            await dropCmd.ExecuteNonQueryAsync(ct);
        }

        await using (var keepCmd = new SqlCommand($@"
SELECT TOP ({keepPages}) pad = CONVERT(char(8000), N'k')
INTO #keep
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;", session) { CommandTimeout = 120 })
        {
            await keepCmd.ExecuteNonQueryAsync(ct);
        }

        /* Fifty 16 MB drops leave about 100,000 pages for the background task to reclaim. Wait until the file-level
           reserved user pages are back to the kept table plus less than half of one dropped table, so no drop is
           still pending. */
        var pendingLimit = userReservedBefore + keepPages + (HoldPages / 2);
        await TestWait.UntilAsync(
            async () => await ReadTempDbUserObjectReservedPagesAsync(collector, ct) <= pendingLimit,
            $"tempdb dm_db_file_space_usage.user_object_reserved_page_count to fall to {pendingLimit} pages or fewer (from {userReservedBefore} before the drops) once the deferred drops of session {sessionSpid} finish",
            TimeSpan.FromSeconds(120),
            ct);

        var (deferredPages, deallocPages) = await ReadSessionUserDeallocPagesAsync(collector, sessionSpid, ct);
        var (internalAllocPages, internalDeallocPages, taskPages) = await ReadSessionInternalAndTaskPagesAsync(collector, sessionSpid, ct);
        var (heldMb, lifetimeMb) = await ReadSessionFiguresAsync(collector, sessionSpid, ct);
        Assert.True(
            lifetimeMb >= dropCount * HoldPages * 8m / 1024m * 0.9m,
            $"session {sessionSpid} allocated {lifetimeMb} MB over its life; the {dropCount} fills did not land");
        var upperBoundMb = expectedMb + 0.25m;

        /* A session whose clamped hold is 0 is not a consumer (the collector keeps only sessions above zero), so the
           collector may then name no session (session 0, 0.00 MB) or another one. Nothing else in this class uses
           tempdb, so whichever session it names, its figure is bounded the same way: 0 to the kept MB plus 0.25. */
        var tempDbRow = await RunCollectorAsync(collector, ct);

        /* Hold an applock so the session sits in an active request for QuerySnapshotsCollector without any fixed sleep. */
        await AcquireSessionAppLockAsync(locker, lockResource, ct);
        Task? blockedRequest = null;
        try
        {
            blockedRequest = Task.Run(async () =>
            {
                await using var waitCmd = new SqlCommand(@"
EXEC sys.sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 30000;
EXEC sys.sp_releaseapplock @Resource = @res, @LockOwner = 'Session';", session) { CommandTimeout = 60 };
                waitCmd.Parameters.AddWithValue("@res", lockResource);
                await waitCmd.ExecuteNonQueryAsync(ct);
            }, ct);

            await TestWait.UntilAsync(
                () => IsSessionWaitingOnLockAsync(collector, sessionSpid, ct),
                $"session {sessionSpid} to block on applock {lockResource}",
                TimeSpan.FromSeconds(15),
                ct);

            var snapshotRows = await RunQuerySnapshotsCollectorAsync(collector, ct);
            var snapshot = Assert.Single(snapshotRows, r => r.SessionId == sessionSpid);
            var snapshotMb = snapshot.TempdbCurrentMb ?? 0d;

            /* All three figures are read before any assert, so one failure reports every reading. */
            var heldInRange = heldMb >= 0m && heldMb <= upperBoundMb;
            var tempDbInRange = tempDbRow.TopSessionMb >= 0m && tempDbRow.TopSessionMb <= upperBoundMb;
            var snapshotInRange = snapshotMb >= 0d && snapshotMb <= (double)upperBoundMb;
            Assert.True(
                heldInRange && tempDbInRange && snapshotInRange,
                $"session {sessionSpid} keeps {expectedMb} MB after {dropCount} deferred drops of 16 MB, so each figure must read 0 to {upperBoundMb} MB. "
                + $"Session counters read {heldMb} MB (user deferred_dealloc={deferredPages} pages, user dealloc={deallocPages} pages, internal alloc={internalAllocPages} pages, internal dealloc={internalDeallocPages} pages, task net={taskPages} pages). "
                + $"TempDbStatsCollector names session {tempDbRow.TopSessionId} at {tempDbRow.TopSessionMb} MB. "
                + $"QuerySnapshotsCollector reported tempdb_current_mb={snapshot.TempdbCurrentMb} MB for the session.");

            await ReleaseSessionAppLockAsync(locker, lockResource, ct);
            await blockedRequest;
            blockedRequest = null;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
            if (blockedRequest is not null)
            {
                try
                {
                    await blockedRequest;
                }
                catch (Exception)
                {
                    /* Observed so the background task completes before session is disposed. */
                }
            }
        }
    }

    /// <summary>
    /// #10370: the clamps on the session row's user-object and internal-object nets matter only when a negative net would
    /// cancel a positive term, so this test gives the session a positive term. One session runs fifty deferred drops of a
    /// 16 MB temp table and keeps nothing, which leaves its user net below zero (about -500 MB on Linux, about -3 MB on
    /// Windows with 8 tempdb files) and its internal net slightly below zero on Linux. Then the same session starts a
    /// request that fills a 16 MB temp table and blocks on an applock, so those pages sit in
    /// <c>sys.dm_db_task_space_usage</c>. Unclamped, the session's negative nets cancel the 16 MB task hold, and both
    /// collectors read well under it (0 on Linux, about 13 MB on Windows). Clamped, each reads the task hold.
    /// </summary>
    [Fact]
    public async Task RepeatedDeferredDrops_DoNotCancel_ARunningRequestsTempTable_InEitherCollector()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb deferred-drop clamp test.");
        var ct = TestContext.Current.CancellationToken;
        var lockResource = $"pm_10370_clamp_{Guid.NewGuid():N}";
        const int dropCount = 50;
        var taskMb = HoldPages * 8m / 1024m;

        await using var session = new SqlConnection(ConnectionString("pm-10370-clamp-session"));
        await using var locker = new SqlConnection(ConnectionString("pm-10370-clamp-locker"));
        await using var collector = new SqlConnection(ConnectionString("pm-10370-clamp-collector"));
        await session.OpenAsync(ct);
        await locker.OpenAsync(ct);
        await collector.OpenAsync(ct);

        int sessionSpid;
        await using (var scmd = new SqlCommand("SELECT @@SPID;", session))
        {
            sessionSpid = Convert.ToInt32(await scmd.ExecuteScalarAsync(ct));
        }

        var userReservedBefore = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);

        /* The count is interpolated rather than passed as a SqlParameter, as in the repeated-drop test above. */
        await using (var dropCmd = new SqlCommand($@"
DECLARE @i integer = 0;
WHILE @i < {dropCount}
BEGIN
    SELECT TOP ({HoldPages}) pad = CONVERT(char(8000), N'd')
    INTO #deferred
    FROM sys.all_objects AS a
    CROSS JOIN sys.all_objects AS b;
    DROP TABLE #deferred;
    SET @i += 1;
END;", session) { CommandTimeout = 300 })
        {
            await dropCmd.ExecuteNonQueryAsync(ct);
        }

        /* The session keeps nothing, so wait until the file-level reserved user pages are back to less than half of
           one dropped table above where they started, which means no drop is still pending. */
        var pendingLimit = userReservedBefore + (HoldPages / 2);
        await TestWait.UntilAsync(
            async () => await ReadTempDbUserObjectReservedPagesAsync(collector, ct) <= pendingLimit,
            $"tempdb dm_db_file_space_usage.user_object_reserved_page_count to fall to {pendingLimit} pages or fewer (from {userReservedBefore} before the drops) once the deferred drops of session {sessionSpid} finish",
            TimeSpan.FromSeconds(120),
            ct);

        await AcquireSessionAppLockAsync(locker, lockResource, ct);
        Task? blockedRequest = null;
        try
        {
            /* The fill is inside this batch, so #task_hold's pages are task pages until the batch ends. */
            blockedRequest = Task.Run(async () =>
            {
                await using var taskCmd = new SqlCommand(@"
SELECT TOP (@pages) pad = CONVERT(char(8000), N't')
INTO #task_hold
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
EXEC sys.sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 30000;
EXEC sys.sp_releaseapplock @Resource = @res, @LockOwner = 'Session';", session) { CommandTimeout = 120 };
                taskCmd.Parameters.AddWithValue("@pages", HoldPages);
                taskCmd.Parameters.AddWithValue("@res", lockResource);
                await taskCmd.ExecuteNonQueryAsync(ct);
            }, ct);

            await TestWait.UntilAsync(
                () => IsSessionWaitingOnLockAsync(collector, sessionSpid, ct),
                $"session {sessionSpid} to fill #task_hold and block on applock {lockResource}",
                TimeSpan.FromSeconds(30),
                ct);

            var counters = await ReadSessionCountersAsync(collector, sessionSpid, ct);
            var tempDbRow = await RunCollectorAsync(collector, ct);
            var snapshotRows = await RunQuerySnapshotsCollectorAsync(collector, ct);
            var snapshot = Assert.Single(snapshotRows, r => r.SessionId == sessionSpid);
            var snapshotMb = snapshot.TempdbCurrentMb ?? 0d;

            /* Both figures are read before any assert, so one failure reports both. */
            var lowerMb = taskMb - 0.5m;
            var upperMb = taskMb + 0.25m;
            var tempDbInRange = tempDbRow.TopSessionId == sessionSpid && tempDbRow.TopSessionMb >= lowerMb && tempDbRow.TopSessionMb <= upperMb;
            var snapshotInRange = snapshotMb >= (double)lowerMb && snapshotMb <= (double)upperMb;
            Assert.True(
                tempDbInRange && snapshotInRange,
                $"session {sessionSpid} holds {taskMb} MB in a running request after {dropCount} deferred drops of 16 MB, so each figure must read {lowerMb} to {upperMb} MB. "
                + $"TempDbStatsCollector names session {tempDbRow.TopSessionId} at {tempDbRow.TopSessionMb} MB. "
                + $"QuerySnapshotsCollector reported tempdb_current_mb={snapshot.TempdbCurrentMb} MB for the session. "
                + $"Session counters: {counters}.");

            await ReleaseSessionAppLockAsync(locker, lockResource, ct);
            await blockedRequest;
            blockedRequest = null;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
            if (blockedRequest is not null)
            {
                try
                {
                    await blockedRequest;
                }
                catch (Exception)
                {
                    /* Observed so the background task completes before session is disposed. */
                }
            }
        }
    }

    /// <summary>
    /// #10383: a running request keeps every temp table it dropped in <c>sys.dm_db_task_space_usage</c> until the request
    /// ends, because that view has no deferred-deallocation column (+2048 pages per 16 MB table dropped, measured on SQL
    /// Server 2022). One batch here creates and drops ten 16 MB temp tables, fills a kept 16 MB <c>#kept</c> table, and
    /// blocks on an applock, so its task row reads 11 x 16 MB = 176 MB while it holds 16 MB. Both collectors cap the
    /// user-object part of the figure at tempdb's file-level <c>user_object_reserved_page_count</c>, which still counts the
    /// kept table and every pending deferred drop. Each must read the kept table (16 MB less 0.5) up to the file-level
    /// figure (plus 0.25), and no more than 16.5 MB when nothing but this session holds user objects in tempdb.
    /// </summary>
    [Fact]
    public async Task DroppedTables_InARunningRequest_AreCappedAtTheFileLevelUserObjects_InEitherCollector()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb task-row cap test.");
        var ct = TestContext.Current.CancellationToken;
        var lockResource = $"pm_10383_cap_{Guid.NewGuid():N}";
        const int dropCount = 10;
        var keptMb = HoldPages * 8m / 1024m;

        await using var session = new SqlConnection(ConnectionString("pm-10383-cap-session"));
        await using var locker = new SqlConnection(ConnectionString("pm-10383-cap-locker"));
        await using var collector = new SqlConnection(ConnectionString("pm-10383-cap-collector"));
        await session.OpenAsync(ct);
        await locker.OpenAsync(ct);
        await collector.OpenAsync(ct);

        int sessionSpid;
        await using (var scmd = new SqlCommand("SELECT @@SPID;", session))
        {
            sessionSpid = Convert.ToInt32(await scmd.ExecuteScalarAsync(ct));
        }

        var userReservedBefore = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);

        await AcquireSessionAppLockAsync(locker, lockResource, ct);
        Task? blockedRequest = null;
        try
        {
            /* Every table is created and dropped inside this one batch, so all of their pages are task pages until it ends.
               The counts are interpolated rather than passed as SqlParameters, as in the tests above. */
            blockedRequest = Task.Run(async () =>
            {
                await using var batchCmd = new SqlCommand($@"
DECLARE @i integer = 0;
WHILE @i < {dropCount}
BEGIN
    SELECT TOP ({HoldPages}) pad = CONVERT(char(8000), N'd')
    INTO #dropped
    FROM sys.all_objects AS a
    CROSS JOIN sys.all_objects AS b;
    DROP TABLE #dropped;
    SET @i += 1;
END;
SELECT TOP ({HoldPages}) pad = CONVERT(char(8000), N'k')
INTO #kept
FROM sys.all_objects AS a
CROSS JOIN sys.all_objects AS b;
EXEC sys.sp_getapplock @Resource = @res, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 30000;
EXEC sys.sp_releaseapplock @Resource = @res, @LockOwner = 'Session';", session) { CommandTimeout = 300 };
                batchCmd.Parameters.AddWithValue("@res", lockResource);
                await batchCmd.ExecuteNonQueryAsync(ct);
            }, ct);

            await TestWait.UntilAsync(
                () => IsSessionWaitingOnLockAsync(collector, sessionSpid, ct),
                $"session {sessionSpid} to drop {dropCount} temp tables, fill #kept and block on applock {lockResource}",
                TimeSpan.FromSeconds(120),
                ct);

            /* The session keeps one table, so wait until the file-level reserved user pages are back to less than half of
               one dropped table above where they started plus that table, which means no drop is still pending. */
            var pendingLimit = userReservedBefore + HoldPages + (HoldPages / 2);
            await TestWait.UntilAsync(
                async () => await ReadTempDbUserObjectReservedPagesAsync(collector, ct) <= pendingLimit,
                $"tempdb dm_db_file_space_usage.user_object_reserved_page_count to fall to {pendingLimit} pages or fewer (from {userReservedBefore} before the batch, plus the kept table) once the deferred drops of session {sessionSpid} finish",
                TimeSpan.FromSeconds(120),
                ct);

            /* The file level is read on both sides of the collectors, so the bound is the larger of the two. */
            var fileLevelPagesBefore = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);
            var counters = await ReadSessionCountersAsync(collector, sessionSpid, ct);
            var tempDbRow = await RunCollectorAsync(collector, ct);
            var snapshotRows = await RunQuerySnapshotsCollectorAsync(collector, ct);
            var snapshot = Assert.Single(snapshotRows, r => r.SessionId == sessionSpid);
            var snapshotMb = snapshot.TempdbCurrentMb ?? 0d;
            var fileLevelPagesAfter = await ReadTempDbUserObjectReservedPagesAsync(collector, ct);

            var fileLevelPages = Math.Max(fileLevelPagesBefore, fileLevelPagesAfter);
            var fileLevelMb = fileLevelPages * 8m / 1024m;
            var lowerMb = keptMb - 0.5m;
            var upperMb = fileLevelMb + 0.25m;
            var nothingElseHolds = fileLevelPages <= HoldPages + 64;
            if (nothingElseHolds)
            {
                upperMb = Math.Min(upperMb, keptMb + 0.5m);
            }

            var tempDbInRange = tempDbRow.TopSessionId == sessionSpid && tempDbRow.TopSessionMb >= lowerMb && tempDbRow.TopSessionMb <= upperMb;
            var snapshotInRange = snapshotMb >= (double)lowerMb && snapshotMb <= (double)upperMb;
            Assert.True(
                tempDbInRange && snapshotInRange,
                $"session {sessionSpid} keeps {keptMb} MB after {dropCount} drops of 16 MB in one running request, so each figure must read {lowerMb} to {upperMb} MB. "
                + $"TempDbStatsCollector names session {tempDbRow.TopSessionId} at {tempDbRow.TopSessionMb} MB. "
                + $"QuerySnapshotsCollector reported tempdb_current_mb={snapshot.TempdbCurrentMb} MB for the session. "
                + $"File-level user_object_reserved_page_count: {fileLevelPagesBefore} pages before and {fileLevelPagesAfter} after the collectors ({userReservedBefore} before the batch). "
                + $"Session counters: {counters}.");

            await ReleaseSessionAppLockAsync(locker, lockResource, ct);
            await blockedRequest;
            blockedRequest = null;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
            if (blockedRequest is not null)
            {
                try
                {
                    await blockedRequest;
                }
                catch (Exception)
                {
                    /* Observed so the background task completes before session is disposed. */
                }
            }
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
        Task? workerTask = null;
        try
        {
            workerTask = Task.Run(async () =>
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
            var sessionsHoldingPages = await ReadSessionsHoldingPagesAsync(collector, ct);
            var expectedMb = HoldPages * 8m / 1024m;

            Assert.True(
                row.TopSessionId == workerSpid,
                $"expected active task session {workerSpid} as top_session_id, got {row.TopSessionId} ({row.TopSessionMb} MB)");
            Assert.True(
                Math.Abs(row.TopSessionMb - expectedMb) <= Math.Max(1m, expectedMb * 0.15m),
                $"expected top_session_tempdb_mb near {expectedMb} MB for active task session {workerSpid}, got {row.TopSessionMb} MB");
            Assert.True(
                row.TotalSessions >= 1 && row.TotalSessions <= sessionsHoldingPages,
                $"expected total_sessions_using_tempdb between 1 and {sessionsHoldingPages}, got {row.TotalSessions}");

            await ReleaseSessionAppLockAsync(locker, lockResource, ct);
            await workerTask;
            workerTask = null;
        }
        finally
        {
            await TryReleaseSessionAppLockAsync(locker, lockResource, ct);
            if (workerTask is not null)
            {
                try
                {
                    await workerTask;
                }
                catch (Exception)
                {
                    /* Observed so the background task completes before worker is disposed. */
                }
            }
        }
    }

    /// <summary>
    /// #10349: the tempdb log-holder query must filter out transactions with <c>database_transaction_begin_lsn IS NULL</c>
    /// and order by <c>database_transaction_begin_lsn ASC</c>. A transaction with no begin LSN has written no tempdb log
    /// records, so it cannot be the log-truncation holder, and the LSN gives an exact order of the log writers where
    /// <c>database_transaction_begin_time</c> ties or crosses a clock tick.
    /// </summary>
    [Fact]
    public async Task LogHolder_PicksRealTempDbLogWriter_OverZeroByteTransactionWithNullLsn()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb log-holder test.");
        var ct = TestContext.Current.CancellationToken;

        await using var reader = new SqlConnection(ConnectionString("pm-10349-log-reader"));
        await using var writer = new SqlConnection(ConnectionString("pm-10349-log-writer"));
        await using var collector = new SqlConnection(ConnectionString("pm-10349-log-collector"));
        await reader.OpenAsync(ct);
        await writer.OpenAsync(ct);
        await collector.OpenAsync(ct);

        try
        {
            /* Session A opens an explicit transaction FIRST and touches tempdb read-only so it enlists
               in sys.dm_tran_database_transactions for database_id = 2 with begin_lsn IS NULL and 0 log bytes. */
            int readerSpid;
            await using (var rcmd = new SqlCommand(@"
BEGIN TRANSACTION;
SELECT TOP (1) object_id FROM tempdb.sys.objects WITH (HOLDLOCK);
SELECT @@SPID;", reader))
            {
                await using var rdr = await rcmd.ExecuteReaderAsync(ct);
                Assert.True(await rdr.NextResultAsync(ct), "expected @@SPID result set from reader session");
                Assert.True(await rdr.ReadAsync(ct), "expected @@SPID row from reader session");
                readerSpid = Convert.ToInt32(rdr.GetValue(0));
            }

            var (readerHasRow, readerBeginTimeIsNull, readerBeginLsnIsNull, readerLogBytes) = await ReadTempDbTranStateAsync(collector, readerSpid, ct);
            Assert.True(readerHasRow, $"expected reader session {readerSpid} to have a tempdb row in sys.dm_tran_database_transactions");
            Assert.True(readerBeginTimeIsNull, $"expected read-only state-3 reader session {readerSpid} to have database_transaction_begin_time IS NULL");
            Assert.True(readerBeginLsnIsNull, $"expected reader session {readerSpid} to have database_transaction_begin_lsn IS NULL");
            Assert.Equal(0L, readerLogBytes);

            /* Session B opens an explicit transaction SECOND and writes to a #temp table so it generates
               tempdb log records (database_transaction_begin_lsn IS NOT NULL). */
            int writerSpid;
            await using (var wcmd = new SqlCommand(@"
BEGIN TRANSACTION;
CREATE TABLE #log_writer (id int NOT NULL, pad char(4000) NOT NULL);
INSERT INTO #log_writer (id, pad)
SELECT TOP (64) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), REPLICATE('x', 4000)
FROM sys.all_objects;
SELECT @@SPID;", writer))
            {
                writerSpid = Convert.ToInt32(await wcmd.ExecuteScalarAsync(ct));
            }

            var (writerHasRow, writerBeginTimeIsNull, writerBeginLsnIsNull, writerLogBytes) = await ReadTempDbTranStateAsync(collector, writerSpid, ct);
            Assert.True(writerHasRow, $"expected writer session {writerSpid} to have a tempdb row in sys.dm_tran_database_transactions");
            Assert.False(writerBeginTimeIsNull, $"expected writer session {writerSpid} to have a non-NULL database_transaction_begin_time");
            Assert.False(writerBeginLsnIsNull, $"expected writer session {writerSpid} to have a non-NULL database_transaction_begin_lsn");
            Assert.True(writerLogBytes > 0L, $"expected writer session {writerSpid} to have database_transaction_log_bytes_used > 0, got {writerLogBytes}");

            /* Runs on a dedicated live-SQL CI instance where no other session holds an older active tempdb log transaction.
               Run TempDbStatsCollector's own query with the log-used-percent gate lowered to 0 so the
               log-holder branch executes even when tempdb's log file is mostly empty on the test server. */
            var row = await RunCollectorWithZeroLogHolderThresholdAsync(collector, ct);
            Assert.Equal(writerSpid, row.HolderSessionId);
            Assert.NotEqual(readerSpid, row.HolderSessionId);
            Assert.True((row.HolderLogBytesUsed ?? 0L) > 0L, $"expected holder_log_bytes_used > 0, got {row.HolderLogBytesUsed}");
            Assert.NotNull(row.HolderBeginTimeUtc);
        }
        finally
        {
            await TryRollbackTransactionAsync(writer, ct);
            await TryRollbackTransactionAsync(reader, ct);
        }
    }

    /// <summary>
    /// #10349: live SQL Server negative-control proof for the log-holder predicate. On SQL Server 2025, a normal
    /// user session in state 3 leaves both <c>database_transaction_begin_time</c> and
    /// <c>database_transaction_begin_lsn</c> NULL, so the pre-fix <c>begin_time IS NOT NULL</c> predicate also
    /// skips a state-3 reader. Pointing <see cref="TempDbStatsCollector"/>'s exact log-holder query at temp-table
    /// mirrors of <c>sys.dm_tran_database_transactions</c> proves two cases where the pre-fix predicate picks the
    /// wrong session while the collector's query picks the real log-truncation blocker:
    /// (1) an older 0-byte transaction with non-NULL <c>begin_time</c> and NULL <c>begin_lsn</c>, and
    /// (2) two log writers whose <c>begin_time</c> order differs from their <c>begin_lsn</c> order.
    /// </summary>
    [Fact]
    public async Task LogHolder_CollectorPredicate_RejectsNullLsnAndOrdersByBeginLsn_WhereOldBeginTimeQueryPicksWrongSession()
    {
        Assert.SkipWhen(ConnectionString("probe") is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live tempdb log-holder negative-control test.");
        var ct = TestContext.Current.CancellationToken;

        await using var conn = new SqlConnection(ConnectionString("pm-10349-log-mirror"));
        await conn.OpenAsync(ct);

        await using (var createCmd = new SqlCommand(@"
CREATE TABLE #dm_tran_database_transactions
(
    transaction_id bigint NOT NULL,
    database_id int NOT NULL,
    database_transaction_begin_time datetime NULL,
    database_transaction_begin_lsn numeric(25,0) NULL,
    database_transaction_log_bytes_used bigint NOT NULL,
    database_transaction_log_bytes_reserved bigint NOT NULL
);
CREATE TABLE #dm_tran_session_transactions
(
    transaction_id bigint NOT NULL,
    session_id int NOT NULL
);
CREATE TABLE #dm_exec_sessions
(
    session_id int NOT NULL,
    login_name nvarchar(128) NULL,
    program_name nvarchar(128) NULL
);", conn))
        {
            await createCmd.ExecuteNonQueryAsync(ct);
        }

        const string oldLogHolderQuery = @"
SELECT TOP (1) st.session_id
FROM #dm_tran_database_transactions AS dt
LEFT JOIN #dm_tran_session_transactions AS st
  ON st.transaction_id = dt.transaction_id
WHERE dt.database_id = 2
AND   dt.database_transaction_begin_time IS NOT NULL
ORDER BY dt.database_transaction_begin_time ASC;";

        /* Case 1: older 0-byte row with non-NULL begin_time and NULL begin_lsn (session 101) vs newer real log writer (session 102). */
        await using (var seed1 = new SqlCommand(@"
TRUNCATE TABLE #dm_tran_database_transactions;
TRUNCATE TABLE #dm_tran_session_transactions;
TRUNCATE TABLE #dm_exec_sessions;

INSERT INTO #dm_tran_database_transactions VALUES
    (1, 2, '2026-01-01T00:00:00.000', NULL, 0, 0),
    (2, 2, '2026-01-01T00:00:05.000', 100000000010000001, 4096, 8192);
INSERT INTO #dm_tran_session_transactions VALUES (1, 101), (2, 102);
INSERT INTO #dm_exec_sessions VALUES (101, N'decoy', N'app'), (102, N'writer', N'app');", conn))
        {
            await seed1.ExecuteNonQueryAsync(ct);
        }

        int oldCase1SessionId;
        await using (var oldCmd1 = new SqlCommand(oldLogHolderQuery, conn))
        {
            oldCase1SessionId = Convert.ToInt32(await oldCmd1.ExecuteScalarAsync(ct));
        }

        var newCase1Row = await RunCollectorAgainstMirroredTranTablesAsync(conn, ct);
        Assert.Equal(101, oldCase1SessionId);
        Assert.Equal(102, newCase1Row.HolderSessionId);
        Assert.Equal(4096L, newCase1Row.HolderLogBytesUsed);

        /* Case 2: two log writers where begin_time order (201 earlier) differs from begin_lsn order (202 lower LSN). */
        await using (var seed2 = new SqlCommand(@"
TRUNCATE TABLE #dm_tran_database_transactions;
TRUNCATE TABLE #dm_tran_session_transactions;
TRUNCATE TABLE #dm_exec_sessions;

INSERT INTO #dm_tran_database_transactions VALUES
    (11, 2, '2026-01-01T00:00:00.000', 200000000020000001, 2048, 4096),
    (12, 2, '2026-01-01T00:00:00.003', 200000000010000001, 8192, 16384);
INSERT INTO #dm_tran_session_transactions VALUES (11, 201), (12, 202);
INSERT INTO #dm_exec_sessions VALUES (201, N'later_lsn', N'app'), (202, N'earlier_lsn', N'app');", conn))
        {
            await seed2.ExecuteNonQueryAsync(ct);
        }

        int oldCase2SessionId;
        await using (var oldCmd2 = new SqlCommand(oldLogHolderQuery, conn))
        {
            oldCase2SessionId = Convert.ToInt32(await oldCmd2.ExecuteScalarAsync(ct));
        }

        var newCase2Row = await RunCollectorAgainstMirroredTranTablesAsync(conn, ct);
        Assert.Equal(201, oldCase2SessionId);
        Assert.Equal(202, newCase2Row.HolderSessionId);
        Assert.Equal(8192L, newCase2Row.HolderLogBytesUsed);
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

    private static async Task<TempDbStatsCollector.Row> RunCollectorWithZeroLogHolderThresholdAsync(SqlConnection connection, CancellationToken ct)
    {
        var context = MakeContext();
        var original = TempDbStatsCollector.Instance.BuildQuery(context);
        var gate = $"IF @log_used_percent >= {PerformanceMonitor.Common.TempDbLogHolderLine.MinLogUsedPercent.ToString(System.Globalization.CultureInfo.InvariantCulture)}";
        Assert.Contains(gate, original.Text, StringComparison.Ordinal);
        var overridden = new CollectorQuery(original.Text.Replace(gate, "IF @log_used_percent >= 0", StringComparison.Ordinal), original.Parameters);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(overridden, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return Assert.Single(await TempDbStatsCollector.Instance.ReadAsync(reader, context, ct));
    }

    private static async Task<TempDbStatsCollector.Row> RunCollectorAgainstMirroredTranTablesAsync(SqlConnection connection, CancellationToken ct)
    {
        var context = MakeContext();
        var original = TempDbStatsCollector.Instance.BuildQuery(context);
        var gate = $"IF @log_used_percent >= {PerformanceMonitor.Common.TempDbLogHolderLine.MinLogUsedPercent.ToString(System.Globalization.CultureInfo.InvariantCulture)}";
        Assert.Contains(gate, original.Text, StringComparison.Ordinal);
        Assert.Contains("FROM sys.dm_tran_database_transactions AS dt", original.Text, StringComparison.Ordinal);
        Assert.Contains("LEFT JOIN sys.dm_tran_session_transactions AS st", original.Text, StringComparison.Ordinal);
        Assert.Contains("LEFT JOIN sys.dm_exec_sessions AS es", original.Text, StringComparison.Ordinal);

        var rewritten = original.Text
            .Replace(gate, "IF @log_used_percent >= 0", StringComparison.Ordinal)
            .Replace("FROM sys.dm_tran_database_transactions AS dt", "FROM #dm_tran_database_transactions AS dt", StringComparison.Ordinal)
            .Replace("LEFT JOIN sys.dm_tran_session_transactions AS st", "LEFT JOIN #dm_tran_session_transactions AS st", StringComparison.Ordinal)
            .Replace("LEFT JOIN sys.dm_exec_sessions AS es", "LEFT JOIN #dm_exec_sessions AS es", StringComparison.Ordinal);

        var overridden = new CollectorQuery(rewritten, original.Parameters);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(overridden, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return Assert.Single(await TempDbStatsCollector.Instance.ReadAsync(reader, context, ct));
    }

    private static async Task<(long DeferredDeallocPages, long DeallocPages)> ReadSessionUserDeallocPagesAsync(
        SqlConnection connection,
        int sessionId,
        CancellationToken ct)
    {
        await using var cmd = new SqlCommand(
            "SELECT user_objects_deferred_dealloc_page_count, user_objects_dealloc_page_count FROM sys.dm_db_session_space_usage WHERE session_id = @spid;",
            connection);
        cmd.Parameters.AddWithValue("@spid", (short)sessionId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"session {sessionId} has no row in sys.dm_db_session_space_usage");
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task<long> ReadTempDbUserObjectReservedPagesAsync(SqlConnection connection, CancellationToken ct)
    {
        await using var cmd = new SqlCommand(
            "SELECT SUM(user_object_reserved_page_count) FROM tempdb.sys.dm_db_file_space_usage;",
            connection);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task<(bool HasRow, bool BeginTimeIsNull, bool BeginLsnIsNull, long LogBytesUsed)> ReadTempDbTranStateAsync(
        SqlConnection connection,
        int sessionId,
        CancellationToken ct)
    {
        await using var cmd = new SqlCommand(@"
SELECT
    dt.database_transaction_begin_time,
    dt.database_transaction_begin_lsn,
    dt.database_transaction_log_bytes_used
FROM sys.dm_tran_database_transactions AS dt
INNER JOIN sys.dm_tran_session_transactions AS st
  ON st.transaction_id = dt.transaction_id
WHERE dt.database_id = 2
AND   st.session_id = @spid;", connection);
        cmd.Parameters.AddWithValue("@spid", (short)sessionId);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return (false, true, true, 0L);
        }

        return (true, reader.IsDBNull(0), reader.IsDBNull(1), reader.IsDBNull(2) ? 0L : reader.GetInt64(2));
    }

    private static async Task TryRollbackTransactionAsync(SqlConnection connection, CancellationToken ct)
    {
        try
        {
            await using var cmd = new SqlCommand("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;", connection);
            await cmd.ExecuteNonQueryAsync(ct);
        }
        catch (SqlException)
        {
            /* Connection already closed or rolled back. */
        }
    }

    private static async Task<(decimal HeldMb, decimal LifetimeMb)> ReadSessionFiguresAsync(SqlConnection connection, int sessionId, CancellationToken ct)
    {
        await using var command = new SqlCommand(SessionFiguresSql, connection);
        command.Parameters.AddWithValue("@session_id", (short)sessionId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"session {sessionId} has no row in sys.dm_db_session_space_usage");
        return (reader.GetDecimal(0), reader.GetDecimal(1));
    }

    private static async Task<(long InternalAllocPages, long InternalDeallocPages, long TaskPages)> ReadSessionInternalAndTaskPagesAsync(SqlConnection connection, int sessionId, CancellationToken ct)
    {
        await using var command = new SqlCommand(SessionInternalAndTaskPagesSql, connection);
        command.Parameters.AddWithValue("@session_id", (short)sessionId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"session {sessionId} has no row in sys.dm_db_session_space_usage");
        return (reader.GetInt64(0), reader.GetInt64(1), Convert.ToInt64(reader.GetValue(2)));
    }

    /* Every counter behind the held figure, for a failure message: the session's user and internal pages and the task net. */
    private static async Task<string> ReadSessionCountersAsync(SqlConnection connection, int sessionId, CancellationToken ct)
    {
        await using var command = new SqlCommand(@"
SELECT
    ssu.user_objects_alloc_page_count,
    ssu.user_objects_dealloc_page_count,
    ssu.user_objects_deferred_dealloc_page_count,
    ssu.internal_objects_alloc_page_count,
    ssu.internal_objects_dealloc_page_count,
    task_pages = ISNULL((SELECT SUM((tsu.user_objects_alloc_page_count - tsu.user_objects_dealloc_page_count) + (tsu.internal_objects_alloc_page_count - tsu.internal_objects_dealloc_page_count)) FROM sys.dm_db_task_space_usage AS tsu WHERE tsu.session_id = ssu.session_id), 0)
FROM sys.dm_db_session_space_usage AS ssu
WHERE ssu.session_id = @session_id;", connection);
        command.Parameters.AddWithValue("@session_id", (short)sessionId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"session {sessionId} has no row in sys.dm_db_session_space_usage");
        return $"user alloc={reader.GetInt64(0)}, user dealloc={reader.GetInt64(1)}, user deferred={reader.GetInt64(2)}, "
            + $"internal alloc={reader.GetInt64(3)}, internal dealloc={reader.GetInt64(4)} pages, task net={Convert.ToInt64(reader.GetValue(5))} pages";
    }

    private static async Task<long> ReadSessionsHoldingPagesAsync(SqlConnection connection, CancellationToken ct)
    {
        await using var command = new SqlCommand(SessionsHoldingPagesSql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }
}
