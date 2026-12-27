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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7573, review round 3. Three behaviours of the Monitor statements switch that the first live class does not cover:
/// the Viewer's Latest Snapshot anchors on the newest capture that has rows the grid shows (so a newest capture holding only the monitor's statements does
/// not empty the read); a monitor session that heads a blocking chain stays on the default page, so its victim's blocker is named; and an empty answer
/// under a filter says the monitor's statements were left out. Skips without <c>DARLING_TEST_PG</c>, like its siblings.
/// </summary>
[Collection("live-postgres")]
public sealed class ActiveQueryMonitorStatementsReviewLiveTests
{
    private const string ServerName = "darling-active-queries-monitor-review-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live active-query monitor-statement review test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task InsertAsync(NpgsqlConnection connection, DateTime at, int session, string? app, int blockedBy, string text, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop, parallel_worker_count, login_name, host_name, program_name, open_transaction_count, request_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, session, "AppDb", "00 00:00:05.000",
            text, "running", blockedBy, null, 0L, 1000L, 1000L, 100L, 0L, 2000L, 0.5m, "Read Committed", 1, 0, "sa", "APP01", (object?)app ?? DBNull.Value, 1, 0);

    private static async Task<NpgsqlConnection> OpenAndResetAsync(string cs, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return connection;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collect.query_snapshots WHERE server_id = {ServerId}; DELETE FROM collect.collection_log WHERE server_id = {ServerId}; DELETE FROM collect.servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    /* An older capture with application rows and a newer one holding only the monitor's statements: the store really does look like this on a
       quiet server, now that the collector keeps the monitor's rows. The old anchor took the newest capture over every row and the program filter then
       emptied it, so the Latest Snapshot button said nothing was stored. */
    [Fact]
    public async Task LatestSnapshot_AnchorsOnTheNewestCaptureThatHasRowsTheGridShows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var older = end.AddMinutes(-10);
            var newer = end.AddMinutes(-2);
            await InsertAsync(connection, older, 61, "Orders.Api", 0, "SELECT app", ct);
            await InsertAsync(connection, newer, 62, "PerformanceMonitorDarling", 0, "SELECT monitor", ct);

            await using var viewer = new ViewerDataService(cs!);
            var (batchTime, batch) = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct);
            Assert.Equal(DarlingMcpTestData.Naive(older), batchTime);
            Assert.Equal(61, Assert.Single(batch).SessionId);

            var (allTime, all) = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct, includeMonitor: true);
            Assert.Equal(DarlingMcpTestData.Naive(newer), allTime);
            Assert.Equal(62, Assert.Single(all).SessionId);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The wait drill-down's chain view walks the Viewer's snapshot read to find each waiter's head blocker. The monitor's session 50 heads the chain and the
       application's session 60 waits on it. The grid read leaves 50 out, so the walk cannot see its request; the chain walk passes includeMonitor and reaches 50. */
    [Fact]
    public async Task TheWaitDrillDownChainWalk_ReachesAHeadBlockerThatIsAMonitorSession()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var at = end.AddMinutes(-2);
            await InsertAsync(connection, at, 50, "PerformanceMonitorDarling", 0, "SELECT head", ct);
            await InsertAsync(connection, at, 60, "Orders.Api", 50, "SELECT victim", ct);

            await using var viewer = new ViewerDataService(cs!);
            static PerformanceMonitor.Common.WaitDrillDownHelper.SnapshotInfo Info(ViewerQuerySnapshotRow r) => new()
            {
                SessionId = r.SessionId,
                BlockingSessionId = r.BlockingSessionId,
                CollectionTime = r.CollectionTime,
            };

            var (_, grid) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct);
            var waiters = grid.Select(Info).ToList();
            Assert.Equal(60, Assert.Single(waiters).SessionId);
            /* Without the monitor's rows the head looks like a session that runs nothing (#13459). */
            Assert.Contains("no running request", Assert.Single(PerformanceMonitor.Common.WaitDrillDownHelper.WalkBlockingChains(waiters, waiters)).BlockingPath, StringComparison.Ordinal);

            var (_, all) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct, includeMonitor: true);
            var head = Assert.Single(PerformanceMonitor.Common.WaitDrillDownHelper.WalkBlockingChains(waiters, all.Select(Info)));
            Assert.Equal(50, head.SessionId);
            Assert.Equal(1, head.BlockedSessionCount);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #13459: 1,100 cheap requests, one a second, over the newest 20 minutes, and one snapshot 30 minutes ago. In it session 60 has two requests
    /// with a grant of their own and the highest CPU, 61 waits for 62, and 62 waits for 63, which has no request there.
    /// </summary>
    private static async Task SeedBusyRangeAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        await using var seed = postgres.CreateCommand($"""
            INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, wait_type, cpu_time_ms, request_id, requested_memory_mb, program_name)
            SELECT 134590000 + n, date_trunc('second', now() AT TIME ZONE 'UTC') - make_interval(secs => 60 + n), {ServerId}, '{ServerName}', 1000 + n, 'AppDb', 'SELECT 1', 'running', 0, NULL, 10, 0, 1, 'Orders.Api'
            FROM generate_series(1, 1100) AS n
            UNION ALL
            SELECT 134595000 + v.id, date_trunc('second', now() AT TIME ZONE 'UTC') - INTERVAL '30 minutes', {ServerId}, '{ServerName}', v.session_id, 'AppDb', 'SELECT 1', 'running', v.blocker, v.wait, v.cpu, v.request_id, v.grant_mb, 'Orders.Api'
            FROM (VALUES (1, 60, 0, NULL, 90000, 0, 10), (2, 60, 0, NULL, 80000, 1, 20), (3, 61, 62, 'LCK_M_X', 5, 0, 0), (4, 62, 63, 'LCK_M_S', 5, 0, 0)) AS v (id, session_id, blocker, wait, cpu, request_id, grant_mb)
            """);
        await seed.ExecuteNonQueryAsync(ct);
    }

    /// <summary>#13459: the Viewer's drill-down over the same range as the MCP answer's test.</summary>
    [Fact]
    public async Task TheWaitDrillDown_ReadsTwoRequestsOfASession_AHeadWithoutARequest_AndTheHighestRowsPastTheCap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);
            await SeedBusyRangeAsync(postgres, ct);
            /* Two snapshots after it, session 70 has a request that waits for 71 and one that does not, and 71 runs. */
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await InsertAsync(connection, end.AddMinutes(-25), 71, "Orders.Api", 0, "SELECT head", ct);
            await InsertAsync(connection, end.AddMinutes(-25), 70, "Orders.Api", 71, "SELECT victim", ct);
            await InsertAsync(connection, end.AddMinutes(-25), 70, "Orders.Api", 0, "SELECT other", ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE query_snapshots SET wait_type = 'LCK_M_X' WHERE server_id = $1 AND query_text = 'SELECT victim'", ServerId);

            await using var viewer = new ViewerDataService(cs!);
            var (total, rows) = await viewer.GetRankedQuerySnapshotsAsync(ServerId, end.AddHours(-1), end, "CpuTimeMs", ct);
            Assert.Equal(1107, total);
            Assert.Equal(1000, rows.Count);
            Assert.Equal(new[] { (60, 0), (60, 1) }, rows.Take(2).Select(r => (r.SessionId, r.RequestId)));

            var (_, heads) = await viewer.GetHeadBlockersAsync(ServerId, "LCK_M_X", end.AddHours(-1), end, ct);
            Assert.Equal(new[] { (71, "running", 1), (63, "no running request", 1) }, heads.Select(h => (h.SessionId, h.Status, h.BlockedSessionCount)));
            Assert.Equal("SELECT head", heads[0].QueryText);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* A monitor query that holds a lock is the thing someone is looking for when an application session is stuck behind it. One capture: the monitor's
       session 50 heads the chain, the application's session 60 waits on it, and the monitor's session 70 is idle noise that blocks nobody. */
    [Fact]
    public async Task AMonitorSessionThatHeadsABlockingChain_StaysOnTheDefaultPage_AndItsVictimNamesIt()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var at = end.AddMinutes(-2);
            await InsertAsync(connection, at, 50, "PerformanceMonitorDarling", 0, "SELECT head", ct);
            await InsertAsync(connection, at, 60, "Orders.Api", 50, "SELECT victim", ct);
            await InsertAsync(connection, at, 70, "PerformanceMonitorLite", 0, "SELECT noise", ct);

            var page = await DarlingSessionReader.GetActiveQueriesAsync(postgres, ServerId, end.AddHours(-1), end, 100, DatabaseFilter.All, cancellationToken: ct);
            Assert.Equal(new[] { 50, 60 }, page.Rows.Select(r => r.SessionId).OrderBy(s => s).ToArray());

            using var tool = JsonDocument.Parse(await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 24, cancellationToken: ct));
            var queries = tool.RootElement.GetProperty("queries").EnumerateArray().ToList();
            var victim = queries.Single(q => q.GetProperty("session_id").GetInt32() == 60);
            Assert.Equal(JsonValueKind.Null, victim.GetProperty("blocker_not_shown").ValueKind);
            Assert.True(queries.Single(q => q.GetProperty("session_id").GetInt32() == 50).GetProperty("is_head_blocker").GetBoolean());

            /* The strip counts the same page. */
            var list = await DarlingSessionReader.GetActiveQuerySnapshotsAsync(postgres, ServerId, end.AddHours(-1), end, 100, DatabaseFilter.All, cancellationToken: ct);
            Assert.Equal(2, Assert.Single(list.Snapshots).RowCount);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* A filter that matches nothing is not a verdict on the monitor's rows: when the switch is off the answer says they were left out too. */
    [Fact]
    public async Task AnEmptyAnswerUnderAFilter_SaysTheMonitorsStatementsWereLeftOut_WhenTheSwitchIsOff()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var at = end.AddMinutes(-2);
            await InsertAsync(connection, at, 50, "PerformanceMonitorDarling", 0, "SELECT head", ct);
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_snapshots", end.AddHours(-24), at, ct);
            const string LeftOut = "monitor's own statements are left out";

            static string Message(string json) => JsonDocument.Parse(json).RootElement.GetProperty("message").GetString()!;

            var rows = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 24, database_name: "NoSuchDb", cancellationToken: ct);
            Assert.Contains(LeftOut, Message(rows), StringComparison.Ordinal);
            var snapshots = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 24, database_name: "NoSuchDb", snapshots_only: true, cancellationToken: ct);
            Assert.Contains(LeftOut, Message(snapshots), StringComparison.Ordinal);
            var one = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 24, database_name: "NoSuchDb", collection_time: at.ToString("o"), cancellationToken: ct);
            Assert.Contains(LeftOut, Message(one), StringComparison.Ordinal);
            /* #10250: an empty waits answer means the collector ran, so the store holds one logged run of it (a store with no run answers unavailable). */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,'waiting_tasks',$4,12,'SUCCESS',0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at));
            var waits = await DarlingMcpSessionTools.GetWaitingTasks(postgres, ServerName, 24, database_name: "NoSuchDb", cancellationToken: ct);
            Assert.Contains(LeftOut, Message(waits), StringComparison.Ordinal);

            /* With the switch on there is nothing left out to say. */
            var asked = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, 24, database_name: "NoSuchDb", include_monitor: true, cancellationToken: ct);
            Assert.DoesNotContain(LeftOut, Message(asked), StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }
}
