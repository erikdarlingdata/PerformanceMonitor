/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Viewer's Active Queries screen against the store. The grid read keeps a head blocker whose statement is a <c>WAITFOR</c> when a row of
/// the same capture names it as its blocker, and still drops an idle <c>WAITFOR</c> shell; the strip over a one-hour window buckets by the
/// minute, so its line reaches the window's end instead of stopping at the last whole hour. Skips without <c>DARLING_TEST_PG</c>, like its siblings.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerActiveQueriesShortWindowLiveTests
{
    private const string ServerName = "darling-active-queries-short-window-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live Active Queries short-window test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task InsertAsync(NpgsqlConnection connection, DateTime at, int session, int blockedBy, string text, CancellationToken ct,
        string database = "AppDb", string program = "Orders.Api", string? wait = null) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop, parallel_worker_count, login_name, host_name, program_name, open_transaction_count, request_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, session, database, "00 00:05:00.000",
            text, "suspended", blockedBy, wait ?? (blockedBy > 0 ? "LCK_M_S" : null), 0L, 10L, 300000L, 100L, 0L, 2000L, 0.5m, "Read Committed", 1, 0, "sa", "APP01", program, 1, 0);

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

    private static DateTime MinuteFloor(DateTime at) => new(at.Ticks - at.Ticks % TimeSpan.TicksPerMinute, at.Kind);

    /* One capture: session 60 sits in WAITFOR holding the lock 61 waits on, 62 is a WAITFOR shell nothing waits on, 63 is a plain reader. An older
       capture holds 60's WAITFOR with no victim, so a head is judged in its own capture, not across the window. */
    [Fact]
    public async Task TheGridRead_KeepsTheWaitforHeadBlocker_AndDropsTheIdleShell()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var at = end.AddMinutes(-5);
            await InsertAsync(connection, at, 60, 0, "WAITFOR DELAY '00:10:00'", ct);
            await InsertAsync(connection, at, 61, 60, "SELECT [v] FROM [dbo].[walk_rows] WHERE [id]=@1", ct);
            await InsertAsync(connection, at, 62, 0, "WAITFOR DELAY '00:10:00'", ct);
            await InsertAsync(connection, at, 63, 0, "SELECT 1", ct);
            await InsertAsync(connection, at.AddMinutes(-1), 60, 0, "WAITFOR DELAY '00:10:00'", ct);

            await using var viewer = new ViewerDataService(cs!);
            var (total, rows) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct);

            Assert.Equal(new[] { 60, 61, 63 }, rows.Where(r => r.CollectionTime == DarlingMcpTestData.Naive(at)).Select(r => r.SessionId).OrderBy(s => s).ToArray());
            Assert.Equal(3, total);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The Latest Snapshot button reads the newest capture alone, and feeds the same grid: the head stays and the idle shell is dropped there too. */
    [Fact]
    public async Task TheLatestSnapshotRead_KeepsTheWaitforHeadBlocker_AndDropsTheIdleShell()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var at = end.AddMinutes(-5);
            await InsertAsync(connection, at, 60, 0, "WAITFOR DELAY '00:10:00'", ct);
            await InsertAsync(connection, at, 61, 60, "SELECT [v] FROM [dbo].[walk_rows] WHERE [id]=@1", ct);
            await InsertAsync(connection, at, 62, 0, "WAITFOR DELAY '00:10:00'", ct);
            await InsertAsync(connection, at, 63, 0, "SELECT 1", ct);
            await InsertAsync(connection, at.AddMinutes(-1), 60, 0, "WAITFOR DELAY '00:10:00'", ct);

            await using var viewer = new ViewerDataService(cs!);
            var (batchTime, rows) = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct);

            Assert.Equal(DarlingMcpTestData.Naive(at), batchTime);
            Assert.Equal(new[] { 60, 61, 63 }, rows.Select(r => r.SessionId).OrderBy(s => s).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#13804: the strip's sums are the grid's rows, whatever the picked databases and the monitor switch, and the wait drill-down takes those sessions too.</summary>
    [Fact]
    public Task TheStripAndTheWaitDrillDown_TakeTheGridsSessions() => WithViewerAsync(async (connection, viewer, at, ct) =>
    {
        await InsertAsync(connection, at, 60, 0, "waitfor delay '00:10:00'", ct, wait: "WAITFOR");
        await InsertAsync(connection, at, 61, 60, "SELECT 1", ct, database: "OtherDb");
        await InsertAsync(connection, at, 62, 0, "WAITFOR DELAY '00:10:00'", ct, wait: "WAITFOR");
        await InsertAsync(connection, at, 63, 0, "SELECT 2", ct);
        await InsertAsync(connection, at, 64, 0, "waitfor delay '00:10:00'", ct, database: "OtherDb", wait: "WAITFOR");
        await InsertAsync(connection, at, 65, 0, "SELECT 3", ct, program: MonitorApplicationNames.Darling);
        await InsertAsync(connection, at.AddMinutes(-1), 60, 0, "WAITFOR DELAY '00:10:00'", ct, wait: "WAITFOR");
        var (start, end) = (at.AddMinutes(-30), at.AddMinutes(1));

        foreach (var (databases, includeMonitor, expected) in new (string[]?, bool, int[])[]
        {
            (null, false, [60, 61, 63]),
            (null, true, [60, 61, 63, 65]),
            (["AppDb"], false, [60, 63]),
        })
        {
            var (total, grid) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, start, end, databases, ct, includeMonitor);
            var strip = await viewer.GetActiveQuerySlicerDataAsync(ServerId, start, end, databases, ct, includeMonitor);
            Assert.Equal(expected, grid.Select(r => r.SessionId).Order());
            Assert.Equal(total, strip.Sum(b => b.SessionCount));
            Assert.Equal(grid.Sum(r => r.TotalElapsedTimeMs), strip.Sum(b => b.TotalElapsed));
            Assert.Equal(grid.Sum(r => r.LogicalReads), strip.Sum(b => b.TotalLogicalReads));
        }

        Assert.Equal(60, Assert.Single(await viewer.GetQuerySnapshotsByWaitTypeAsync(ServerId, "WAITFOR", start, end, cancellationToken: ct)).SessionId);
    });

    /// <summary>#13797: the WAITFOR rule reads any letter case, in the grid read and the latest-snapshot read.</summary>
    [Fact]
    public Task WaitforInAnyCase_DropsTheIdleShells_AndKeepsTheHead() => WithViewerAsync(async (connection, viewer, at, ct) =>
    {
        await InsertAsync(connection, at, 60, 0, "waitfor delay '00:10:00'", ct);
        await InsertAsync(connection, at, 61, 60, "SELECT 1", ct);
        await InsertAsync(connection, at, 62, 0, "waitfor delay '00:10:00'", ct);
        await InsertAsync(connection, at, 63, 0, "SELECT 2", ct);
        await InsertAsync(connection, at, 64, 0, "WaitFor Delay '00:10:00'", ct);
        await InsertAsync(connection, at, 65, 0, "WAITFOR DELAY '00:10:00'", ct);

        var (_, rows) = await viewer.GetLatestQuerySnapshotsAsync(ServerId, at.AddHours(-1), at.AddMinutes(1), cancellationToken: ct);
        var (_, batch) = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct);

        Assert.Equal(new[] { 60, 61, 63 }, rows.Select(r => r.SessionId).Order());
        Assert.Equal(new[] { 60, 61, 63 }, batch.Select(r => r.SessionId).Order());
    });

    private static async Task WithViewerAsync(Func<NpgsqlConnection, ViewerDataService, DateTime, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            await using var viewer = new ViewerDataService(cs!);
            await body(connection, viewer, DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#13682: the newest capture has its time also when the picked database is only in an older one, or when it holds a WAITFOR alone.</summary>
    [Fact]
    public Task TheLatestSnapshotRead_KeepsTheTimeOfACaptureWithNoRowToShow() => WithViewerAsync(async (connection, viewer, at, ct) =>
    {
        await InsertAsync(connection, at, 60, 0, "SELECT 1", ct, database: "PickedDb");
        await InsertAsync(connection, at.AddMinutes(1), 61, 0, "SELECT 2", ct);

        var (pickedTime, picked) = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, ["PickedDb"], ct);
        Assert.Empty(picked);
        Assert.Equal(DarlingMcpTestData.Naive(at.AddMinutes(1)), pickedTime);

        await InsertAsync(connection, at.AddMinutes(2), 62, 0, "WAITFOR DELAY '00:10:00'", ct);
        var (waitforTime, waitfor) = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct);
        Assert.Empty(waitfor);
        Assert.Equal(DarlingMcpTestData.Naive(at.AddMinutes(2)), waitforTime);
    });

    /// <summary>#13682: a server with no capture has no time, and one whose captures hold only the monitor's own statements says so.</summary>
    [Fact]
    public Task TheLatestSnapshotRead_TellsNoCaptureFromTheMonitorsOwn() => WithViewerAsync(async (connection, viewer, at, ct) =>
    {
        var none = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct);
        Assert.Null(none.BatchTime);
        Assert.False(none.OnlyMonitorCaptures);

        await InsertAsync(connection, at, 60, 0, "SELECT 1", ct, program: MonitorApplicationNames.Darling);
        var monitorOnly = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, cancellationToken: ct);
        Assert.Null(monitorOnly.BatchTime);
        Assert.True(monitorOnly.OnlyMonitorCaptures);

        var included = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, ["PickedDb"], ct, includeMonitor: true);
        Assert.Equal(DarlingMcpTestData.Naive(at), included.BatchTime);
        Assert.False(included.OnlyMonitorCaptures);
    });

    /// <summary>#13682: only the run that wrote the capture says how far it came, never a newer run, and no run does once its log row is gone.</summary>
    [Fact]
    public Task ACapturesStop_ComesFromTheRunThatWroteIt() => WithViewerAsync(async (connection, viewer, at, ct) =>
    {
        Task LogAsync(int secondsAfter, int rows, string? note) => DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message) VALUES ($1, $2, $3, 'query_snapshots', $4, 40000, 'SUCCESS', $5, $6)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at.AddSeconds(secondsAfter)), rows, (object?)note ?? DBNull.Value);

        await InsertAsync(connection, at, 60, 0, "SELECT 1", ct);
        await InsertAsync(connection, at, 61, 0, "SELECT 2", ct, program: MonitorApplicationNames.Darling);
        await LogAsync(-5, 2, PassBudget.StopNote(40, 7, 1200));
        await LogAsync(100, 0, PassBudget.StopNote(40, 5, 1200));
        Assert.Null((await viewer.GetSnapshotRunReachAsync(ServerId, at, ct))?.Stop);

        await LogAsync(45, 2, "1 of 3 database(s) failed: timeout; " + PassBudget.StopNote(40, 3, 1200));
        Assert.Equal((3, 1200), (await viewer.GetSnapshotRunReachAsync(ServerId, at, ct))?.Stop);

        /* A second capture whose run wrote the same number of rows, and no log row for the first one. */
        await InsertAsync(connection, at.AddSeconds(46), 62, 0, "SELECT 3", ct);
        await InsertAsync(connection, at.AddSeconds(46), 63, 0, "SELECT 4", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM collect.collection_log WHERE server_id = {ServerId}");
        await LogAsync(90, 2, PassBudget.StopNote(40, 9, 1200));
        Assert.Null((await viewer.GetSnapshotRunReachAsync(ServerId, at, ct))?.Stop);
        Assert.Equal((9, 1200), (await viewer.GetSnapshotRunReachAsync(ServerId, at.AddSeconds(46), ct))?.Stop);

        await DarlingMcpTestData.ExecAsync(connection, ct, $"UPDATE collect.collection_log SET error_message = NULL WHERE server_id = {ServerId}");
        Assert.Null((await viewer.GetSnapshotRunReachAsync(ServerId, at.AddSeconds(46), ct))?.Stop);
    });

    /// <summary>#13703: a picked database that failed in the run behind the newest capture was not read, whatever else that capture holds.</summary>
    [Fact]
    public Task ALatestSnapshotOfAPickedDatabaseThatFailed_KnowsItWasNotRead() => WithViewerAsync(async (connection, viewer, at, ct) =>
    {
        await InsertAsync(connection, at, 60, 0, "SELECT 1", ct, database: "ReadDb");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message) VALUES ($1, $2, $3, 'query_snapshots', $4, 40000, 'SUCCESS', 1, $5)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at.AddSeconds(20)),
            EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, ["PickedDb"], "timeout")!);

        var batch = await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, ["PickedDb"], ct);
        Assert.Empty(batch.Rows);
        var reach = await viewer.GetSnapshotRunReachAsync(ServerId, batch.BatchTime!.Value, ct);
        Assert.Contains("PickedDb", ViewerActiveQueriesText.LatestSnapshotEmptyText(true, false, ["PickedDb"], false, reach), StringComparison.Ordinal);
        Assert.Null(reach!.MissingText(["ReadDb"]));

        /* #13720: the range's empty grid, too. The run started 20 seconds before the capture, and the range holds that run alone. */
        async Task<SnapshotRangeReach> RangeAsync(DateTime end, params string[] picked) =>
            await viewer.GetSnapshotRangeReachAsync(ServerId, DarlingMcpTestData.Naive(at.AddMinutes(-5)), DarlingMcpTestData.Naive(end), picked, ct);
        var range = await RangeAsync(at, "PickedDb");
        Assert.True(range.EveryRunMissed);
        Assert.DoesNotContain("OWN", range.EmptyText(null, "OWN"), StringComparison.Ordinal);
        Assert.Contains("PickedDb", range.EmptyText(null, "OWN"), StringComparison.Ordinal);
        Assert.Equal("OWN", (await RangeAsync(at, "ReadDb")).EmptyText(null, "OWN"));
        Assert.Equal(SnapshotRangeReach.Complete, await RangeAsync(at.AddMinutes(-2), "PickedDb"));
    });

    [Fact]
    public async Task TheStrip_BucketsAOneHourWindowByTheMinute()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = await OpenAndResetAsync(cs!, ct);
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var newer = MinuteFloor(end).AddMinutes(-3).AddSeconds(7);
            var older = MinuteFloor(end).AddMinutes(-6).AddSeconds(7);
            await InsertAsync(connection, older, 51, 0, "SELECT 1", ct);
            await InsertAsync(connection, newer, 52, 0, "SELECT 2", ct);
            await InsertAsync(connection, newer, 53, 0, "SELECT 3", ct);

            await using var viewer = new ViewerDataService(cs!);
            var buckets = await viewer.GetActiveQuerySlicerDataAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct);

            Assert.Equal(new[] { DarlingMcpTestData.Naive(MinuteFloor(older)), DarlingMcpTestData.Naive(MinuteFloor(newer)) }, buckets.Select(b => b.BucketTime).ToArray());
            Assert.Equal(new long[] { 1, 2 }, buckets.Select(b => b.SessionCount).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }
}
