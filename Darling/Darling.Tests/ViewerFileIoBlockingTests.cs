/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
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
/// Gated (DARLING_TEST_PG) live round-trips for the seven new W1c reads: the two File I/O reads
/// (per-file latency with the queued overlay; LAG-derived MB/s dropping the first NULL-interval row),
/// the three Blocking-Trends reads (XE-preferred blocking with the DMV fallback exclusion; deadlock
/// bucketing on deadlock_time; LCK%-only lock waits), and the two Current-Waits reads (the bigint-SUM
/// duration read via GetInt64; the blocked-session count filtered to blocking rows). Shares the
/// serialized "live-postgres" collection so the row churn can't race another class; uses negative
/// sentinel server_ids and cleans up in finally.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerFileIoBlockingLivePostgresTests
{
    private const int FileIoServerId = -971001;
    private const int ThroughputServerId = -971002;
    private const int BlockingServerId = -971003;
    private const int DeadlockServerId = -971004;
    private const int LockWaitServerId = -971005;
    private const int WaitingTaskServerId = -971006;
    private const int BlockedSessionServerId = -971007;
    private const int FileIoBudgetServerId = -971008;
    private const int FileIoSingletonServerId = -971009;
    private const int FileIoTopFilesServerId = -971010;
    private const int FileIoRankOrderServerId = -971011;

    private const string ServerName = "viewer-w1c-e2e";

    /// <summary>#4234 ruling items 2/6: a 7-day window at the real 1-minute file_io_stats cadence used to
    /// return every collection (85,010 rows for one production store, per #4234's body) — now capped to
    /// <see cref="TrendBudget.Chart"/>'s point budget PER SERIES (file). Bulk-seeded server-side
    /// (generate_series) rather than one round trip per minute.</summary>
    [Fact]
    public async Task FileIoLatencyAndThroughput_SevenDayWindow_ReturnAtMostBudgetTimesSeriesRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live File I/O budget-cap test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "file_io_stats", FileIoBudgetServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var end = new DateTime(2026, 3, 10, 0, 0, 0);
            var start = end.AddDays(-7);
            var files = new[] { "f1", "f2" };
            var baseId = CollectionIdGenerator.Next() * 1_000_000L;
            foreach (var file in files)
            {
                await BulkSeedFileIoAsync(connection, TestContext.Current.CancellationToken, baseId, FileIoBudgetServerId, start, end, "db1", file);
                baseId += 20_000;
            }

            var latency = await viewer.GetFileIoLatencyTrendAsync(FileIoBudgetServerId, start, end);
            var throughput = await viewer.GetFileIoThroughputTrendAsync(FileIoBudgetServerId, start, end);
            var budget = TrendBudget.Chart.AutoPoints * files.Length;

            Assert.True(latency.Count > 0 && latency.Count <= budget, $"latency: {latency.Count} rows over a {files.Length}-series budget of {budget}");
            Assert.True(throughput.Count > 0 && throughput.Count <= budget, $"throughput: {throughput.Count} rows over a {files.Length}-series budget of {budget}");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", FileIoBudgetServerId, cleanupCt));
        }
    }

    /// <summary>#4234 ruling item 3/6: when the budget covers every collection in the window, both File I/O
    /// reads return the raw points unchanged, stamped at their own raw collection time — proven off the
    /// minute grid (:37 seconds), which the pre-#4234 date_bin-always-floors code would have lost.</summary>
    [Fact]
    public async Task FileIoLatencyAndThroughput_BudgetCoversEveryCollection_ReturnsRawTimestampsUnchanged()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live File I/O singleton-bucket test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "file_io_stats", FileIoSingletonServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var baseTime = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-30));
            var t1 = baseTime.AddSeconds(37 - baseTime.Second);
            var t2 = t1.AddMinutes(5);
            var t3 = t2.AddMinutes(5);

            /* t1..t3 are 5 minutes apart, so 1.0 MB/s needs bytes calibrated to a 300-second interval
               (unlike the 60-second-spaced throughput test above). */
            const long oneMbPerSecOverFiveMinutes = 1048576L * 300L;
            foreach (var t in new[] { t1, t2, t3 })
            {
                await InsertFileIoAsync(connection, FileIoSingletonServerId, t, "db1", "f1",
                    deltaReads: 10, deltaWrites: 4, deltaReadBytes: oneMbPerSecOverFiveMinutes, deltaWriteBytes: oneMbPerSecOverFiveMinutes,
                    deltaStallReadMs: 100, deltaStallWriteMs: 20, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            }

            var latency = await viewer.GetFileIoLatencyTrendAsync(FileIoSingletonServerId, t1.AddMinutes(-1), t3.AddMinutes(1));
            Assert.Equal(new[] { t1, t2, t3 }, latency.Select(p => p.CollectionTime).ToArray());
            Assert.All(latency, p => Assert.Equal(10.0, p.AvgReadLatencyMs));

            /* Throughput drops the first collection (no prior LAG interval), leaving t2/t3. */
            var throughput = await viewer.GetFileIoThroughputTrendAsync(FileIoSingletonServerId, t1.AddMinutes(-1), t3.AddMinutes(1));
            Assert.Equal(new[] { t2, t3 }, throughput.Select(p => p.CollectionTime).ToArray());
            Assert.All(throughput, p => Assert.Equal(1.0, p.ReadMbPerSec, precision: 3));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", FileIoSingletonServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task FileIoLatency_PerFileAverage_WithQueuedOverlay_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live File I/O latency test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "file_io_stats", FileIoServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));

            /* Two files in one collection. tempdb_data has queued stall; a zero-activity file is excluded
               from top_files by the (delta_reads > 0 OR delta_writes > 0) guard. */
            await InsertFileIoAsync(connection, FileIoServerId, t1, "tempdb", "tempdb_data",
                deltaReads: 10, deltaWrites: 4, deltaReadBytes: 0, deltaWriteBytes: 0,
                deltaStallReadMs: 100, deltaStallWriteMs: 20, deltaStallQueuedReadMs: 30, deltaStallQueuedWriteMs: 8);
            await InsertFileIoAsync(connection, FileIoServerId, t1, "StackOverflow", "so_data",
                deltaReads: 5, deltaWrites: 0, deltaReadBytes: 0, deltaWriteBytes: 0,
                deltaStallReadMs: 50, deltaStallWriteMs: 0, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            await InsertFileIoAsync(connection, FileIoServerId, t1, "Idle", "idle_data",
                deltaReads: 0, deltaWrites: 0, deltaReadBytes: 0, deltaWriteBytes: 0,
                deltaStallReadMs: 0, deltaStallWriteMs: 0, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);

            var rows = await viewer.GetFileIoLatencyTrendAsync(FileIoServerId, t1.AddMinutes(-1), t1.AddMinutes(1));

            /* Idle file excluded (no ops); the two active files survive, ordered by database.file. */
            Assert.Equal(2, rows.Count);
            Assert.Equal(new[] { "StackOverflow", "tempdb" }, rows.Select(r => r.DatabaseName));

            var tempdb = rows.Single(r => r.DatabaseName == "tempdb");
            /* 100 stall / 10 reads = 10 ms read; 20 stall / 4 writes = 5 ms write. */
            Assert.Equal(10.0, tempdb.AvgReadLatencyMs);
            Assert.Equal(5.0, tempdb.AvgWriteLatencyMs);
            /* Queued: 30 / 10 = 3 ms read; 8 / 4 = 2 ms write. */
            Assert.Equal(3.0, tempdb.AvgQueuedReadLatencyMs);
            Assert.Equal(2.0, tempdb.AvgQueuedWriteLatencyMs);

            var so = rows.Single(r => r.DatabaseName == "StackOverflow");
            /* 50 stall / 5 reads = 10 ms read; 0 writes, so no write latency (#13745). */
            Assert.Equal(10.0, so.AvgReadLatencyMs);
            Assert.Null((double?)so.AvgWriteLatencyMs);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", FileIoServerId, cleanupCt));
        }
    }

    /// <summary>
    /// Release walk V9, Viewer side: twelve log files write far more than any data file and never read, so the old
    /// reads + writes ranking kept only log files and the read chart (and the Overview I/O Latency lane) was blank. The
    /// ten busiest files by reads are charted for the read chart and the ten busiest by writes for the write chart.
    /// </summary>
    [Fact]
    public async Task FileIoLatency_LogFilesWithTheLargestTotalsAndNoReads_DoNotCrowdOutTheDataFiles_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live File I/O top-files test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "file_io_stats", FileIoTopFilesServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));

            for (var i = 0; i < 12; i++)
            {
                await InsertFileIoAsync(connection, FileIoTopFilesServerId, t1, $"Db{i}", $"Db{i}_log",
                    deltaReads: 0, deltaWrites: 100_000, deltaReadBytes: 0, deltaWriteBytes: 0,
                    deltaStallReadMs: 0, deltaStallWriteMs: 200_000, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            }

            await InsertFileIoAsync(connection, FileIoTopFilesServerId, t1, "Db0", "Db0_data",
                deltaReads: 500, deltaWrites: 20, deltaReadBytes: 0, deltaWriteBytes: 0,
                deltaStallReadMs: 4_000, deltaStallWriteMs: 60, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);

            var rows = await viewer.GetFileIoLatencyTrendAsync(FileIoTopFilesServerId, t1.AddMinutes(-1), t1.AddMinutes(1));

            /* 4,000 ms of stall over 500 reads. */
            var data = Assert.Single(rows, r => r.FileName == "Db0_data");
            Assert.Equal(8.0, data.AvgReadLatencyMs);

            /* Release walk V9b: the points carry their read counts, so the Overview lane's figure is total stall over total
               reads across the files that had reads (8.0 ms), not the average over the log files' zero-read points too. */
            Assert.Equal(500, data.Reads);
            Assert.All(rows.Where(r => r.FileName.EndsWith("_log", StringComparison.Ordinal)), r => Assert.Equal(0, r.Reads));
            Assert.Equal(8.0, PerformanceMonitor.Ui.IoLatencyWeighting.Weighted(rows.Select(r => ((double?)r.AvgReadLatencyMs ?? 0, r.Reads))), precision: 3);

            /* The write ranking still keeps ten of the twelve log files, at their 2 ms writes. */
            var logs = rows.Where(r => r.FileName.EndsWith("_log", StringComparison.Ordinal)).ToList();
            Assert.Equal(10, logs.Count);
            Assert.All(logs, r => Assert.Equal(2.0, r.AvgWriteLatencyMs));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", FileIoTopFilesServerId, cleanupCt));
        }
    }

    /// <summary>
    /// File I/O ranking, NULL and tie order (the DuckDB twin is in Lite.Tests' FileIoLatencyTopFilesTests): PostgreSQL sorts a
    /// NULL first under DESC, so a file whose reads were all NULL (writes only) took read rank 1 here alone and pushed the tenth
    /// data file out of the read list. The sums are COALESCEd to 0, every key is NULLS LAST, and tied files break on the
    /// database and file name in byte order (COLLATE "C"), the order DuckDB uses.
    /// </summary>
    [Fact]
    public async Task FileIoLatency_NullReadsAndTiedFiles_KeepTheSameTenAsDuckDb_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live File I/O ranking-order test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "file_io_stats", FileIoRankOrderServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));

            /* Eleven data files tied on reads and writes. Byte order puts "C_data" first and "a9" last, so "a9" is the one dropped;
               a locale-aware order would drop "C_data" instead. */
            foreach (var name in new[] { "C_data", "a0", "a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9" })
            {
                await InsertFileIoAsync(connection, FileIoRankOrderServerId, t1, "Db", name,
                    deltaReads: 100, deltaWrites: 5, deltaReadBytes: 0, deltaWriteBytes: 0,
                    deltaStallReadMs: 500, deltaStallWriteMs: 10, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            }

            /* A writes-only file whose delta_reads is NULL, not 0. */
            using (var command = new NpgsqlCommand(@"
INSERT INTO file_io_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_name,
     delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms)
VALUES (1, $1, $2, $3, 'Db', 'nullreads_log', NULL, 7, NULL, 7, NULL, 7)", connection))
            {
                command.Parameters.AddWithValue(DateTime.SpecifyKind(t1, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(FileIoRankOrderServerId);
                command.Parameters.AddWithValue(ServerName);
                await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }

            var rows = await viewer.GetFileIoLatencyTrendAsync(FileIoRankOrderServerId, t1.AddMinutes(-1), t1.AddMinutes(1));
            var read = rows.Where(r => r.Reads > 0).Select(r => r.FileName).Distinct().ToList();

            Assert.Equal(10, read.Count);
            Assert.Contains("C_data", read);
            Assert.DoesNotContain("a9", read);
            Assert.DoesNotContain("nullreads_log", read);

            /* Round 2, L4: the chart's ten are the read's ten (its flag columns), tie at rank 10 included: "a9" is out of both. */
            var chartRead = PerformanceMonitor.Ui.FileIoChartFiles.ReadChartFiles(rows, p => p.FileName, p => p.InReadTen).Select(g => g.Key).ToList();
            Assert.Equal(read.OrderBy(n => n, StringComparer.Ordinal), chartRead.OrderBy(n => n, StringComparer.Ordinal));
            var chartWrite = PerformanceMonitor.Ui.FileIoChartFiles.WriteChartFiles(rows, p => p.FileName, p => p.InWriteTen).Select(g => g.Key).ToList();
            Assert.Equal(rows.Where(p => p.InWriteTen).Select(p => p.FileName).Distinct().OrderBy(n => n, StringComparer.Ordinal), chartWrite.OrderBy(n => n, StringComparer.Ordinal));
            Assert.DoesNotContain("a9", chartWrite);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", FileIoRankOrderServerId, cleanupCt));
        }
    }

    /// <summary>#13745: nothing read is no read latency, and reads that took under a millisecond are a real 0. The file and the tempdb read share the rule.</summary>
    [Fact]
    public async Task FileIoLatencyTrends_ABucketWithoutReads_HasNoReadLatency_AndASubMillisecondOneIsZero_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live idle-bucket File I/O test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, "file_io_stats", FileIoServerId, ct);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = new DateTime(2026, 3, 11, 13, 0, 37);
            foreach (var (minute, reads, writes, stallRead, stallWrite) in new[] { (0, 10L, 5L, 100L, 25L), (5, 0L, 0L, 0L, 0L), (10, 5L, 5L, 0L, 0L), (15, 10L, 0L, 200L, 0L) })
            {
                await InsertFileIoAsync(connection, FileIoServerId, t1.AddMinutes(minute), "tempdb", "tempdev",
                    deltaReads: reads, deltaWrites: writes, deltaReadBytes: 0, deltaWriteBytes: 0,
                    deltaStallReadMs: stallRead, deltaStallWriteMs: stallWrite, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            }

            var points = await viewer.GetFileIoLatencyTrendAsync(FileIoServerId, t1.AddMinutes(-1), t1.AddMinutes(16), cancellationToken: ct);
            var tempdb = await viewer.GetTempDbFileIoTrendAsync(FileIoServerId, t1.AddMinutes(-1), t1.AddMinutes(16), ct);

            double?[] readMs = [10, null, 0, 20], writeMs = [5, null, 0, null], queuedReadMs = [0, null, 0, 0], queuedWriteMs = [0, null, 0, null];
            Assert.Equal(readMs, points.Select(p => (double?)p.AvgReadLatencyMs).ToArray());
            Assert.Equal(writeMs, points.Select(p => (double?)p.AvgWriteLatencyMs).ToArray());
            Assert.Equal(queuedReadMs, points.Select(p => (double?)p.AvgQueuedReadLatencyMs).ToArray());
            Assert.Equal(queuedWriteMs, points.Select(p => (double?)p.AvgQueuedWriteLatencyMs).ToArray());
            Assert.Equal(readMs, tempdb.Select(p => (double?)p.AvgReadLatencyMs).ToArray());
            Assert.Equal(writeMs, tempdb.Select(p => (double?)p.AvgWriteLatencyMs).ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", FileIoServerId, cleanupCt));
        }
    }

    /// <summary>The Viewer's chart picks its files the same way Lite's does: each chart on its own count (the shared helper, its cases in Lite.Tests).</summary>
    [Fact]
    public void FileIoChartFiles_ReadChartKeepsTheDataFilesWhenTwelveLogsOutweighThem()
    {
        var t = DateTime.UtcNow;
        var points = new System.Collections.Generic.List<FileIoLatencyPoint>();
        for (var i = 0; i < 12; i++)
        {
            points.Add(new FileIoLatencyPoint(t, $"Db{i:00}", "log", 0, 3.0, 0, 0, Reads: 0, Writes: 1000 + i, InWriteTen: i >= 2));
        }

        points.Add(new FileIoLatencyPoint(t, "DbA", "data", 1.0, 0, 0, 0, Reads: 50, Writes: 1, InReadTen: true));
        points.Add(new FileIoLatencyPoint(t, "DbB", "data", 1.0, 0, 0, 0, Reads: 40, Writes: 1, InReadTen: true));
        /* In the read's ten although its reads sit on interval-0 rows (no rated reads in the points): the chart keeps it. */
        points.Add(new FileIoLatencyPoint(t, "DbC", "data", 1.0, 0, 0, 0, Reads: 0, Writes: 0, InReadTen: true));

        var read = PerformanceMonitor.Ui.FileIoChartFiles.ReadChartFiles(points, p => $"{p.DatabaseName}.{p.FileName}", p => p.InReadTen);
        var write = PerformanceMonitor.Ui.FileIoChartFiles.WriteChartFiles(points, p => $"{p.DatabaseName}.{p.FileName}", p => p.InWriteTen);

        Assert.Equal(new[] { "DbA.data", "DbB.data", "DbC.data" }, read.Select(g => g.Key));
        Assert.Equal(10, write.Count);
        Assert.DoesNotContain(write, g => g.Key is "Db00.log" or "Db01.log");
        Assert.All(write, g => Assert.EndsWith(".log", g.Key, StringComparison.Ordinal));
    }

    [Fact]
    public async Task FileIoThroughput_LagInterval_DropsFirstNullInterval_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live File I/O throughput test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "file_io_stats", ThroughputServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            var t2 = t1.AddSeconds(60);
            var t3 = t2.AddSeconds(60);

            /* One file across three collections 60s apart. 62914560 bytes / 60s / 1 MiB = 1.0 MB/s. */
            const long oneMbPerSecOverMinute = 1048576L * 60L;
            await InsertFileIoAsync(connection, ThroughputServerId, t1, "db1", "f1",
                deltaReads: 1, deltaWrites: 1, deltaReadBytes: oneMbPerSecOverMinute, deltaWriteBytes: oneMbPerSecOverMinute * 2,
                deltaStallReadMs: 0, deltaStallWriteMs: 0, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            await InsertFileIoAsync(connection, ThroughputServerId, t2, "db1", "f1",
                deltaReads: 1, deltaWrites: 1, deltaReadBytes: oneMbPerSecOverMinute, deltaWriteBytes: oneMbPerSecOverMinute * 2,
                deltaStallReadMs: 0, deltaStallWriteMs: 0, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);
            await InsertFileIoAsync(connection, ThroughputServerId, t3, "db1", "f1",
                deltaReads: 1, deltaWrites: 1, deltaReadBytes: oneMbPerSecOverMinute, deltaWriteBytes: oneMbPerSecOverMinute * 2,
                deltaStallReadMs: 0, deltaStallWriteMs: 0, deltaStallQueuedReadMs: 0, deltaStallQueuedWriteMs: 0);

            var rows = await viewer.GetFileIoThroughputTrendAsync(ThroughputServerId, t1.AddMinutes(-1), t3.AddMinutes(1));

            /* First collection has no prior sample (NULL interval) and is dropped; two rows remain. */
            Assert.Equal(2, rows.Count);
            Assert.All(rows, r => Assert.Equal("db1.f1", r.FileLabel));
            Assert.All(rows, r => Assert.Equal(1.0, r.ReadMbPerSec, precision: 3));
            /* Write bytes are double the read bytes → 2.0 MB/s. */
            Assert.All(rows, r => Assert.Equal(2.0, r.WriteMbPerSec, precision: 3));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "file_io_stats", ThroughputServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task BlockingTrend_XePreferred_DmvFallbackWhenNoXe_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live blocking-trend test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "blocked_process_reports", BlockingServerId, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "dmv_blocking_snapshots", BlockingServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var baseTime = TruncateToMinute(DateTime.UtcNow.AddMinutes(-10));
            var minuteA = baseTime;
            var minuteB = baseTime.AddMinutes(3);

            /* Two XE reports in minute A + one in minute B, plus DMV rows in minute A, which its reports leave out. */
            await InsertBlockedProcessReportAsync(connection, BlockingServerId, minuteA, minuteA.AddSeconds(5));
            await InsertBlockedProcessReportAsync(connection, BlockingServerId, minuteA, minuteA.AddSeconds(40));
            await InsertBlockedProcessReportAsync(connection, BlockingServerId, minuteB, minuteB.AddSeconds(10));
            await InsertDmvBlockingSnapshotAsync(connection, BlockingServerId, minuteA, minuteA.AddSeconds(20));
            await InsertDmvBlockingSnapshotAsync(connection, BlockingServerId, minuteA, minuteA.AddSeconds(50));

            var withXe = await viewer.GetBlockingTrendAsync(BlockingServerId, baseTime.AddMinutes(-1), baseTime.AddMinutes(10));

            /* Only the XE buckets appear (a minute with a report takes no DMV row): minute A = 2, minute B = 1. */
            Assert.Equal(2, withXe.Count);
            Assert.Equal(2, withXe[0].Count);
            Assert.Equal(1, withXe[1].Count);
            Assert.True(withXe[0].Time < withXe[1].Time);

            /* Remove the XE rows: now the DMV fallback contributes its two minute-A rows. */
            await DeleteRowsAsync(connection, "blocked_process_reports", BlockingServerId, TestContext.Current.CancellationToken);
            var dmvOnly = await viewer.GetBlockingTrendAsync(BlockingServerId, baseTime.AddMinutes(-1), baseTime.AddMinutes(10));
            Assert.Single(dmvOnly);
            Assert.Equal(2, dmvOnly[0].Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteRowsAsync(cleanup, "blocked_process_reports", BlockingServerId, cleanupCt);
                await DeleteRowsAsync(cleanup, "dmv_blocking_snapshots", BlockingServerId, cleanupCt);
            });
        }
    }

    [Fact]
    public async Task DeadlockTrend_BucketsOnDeadlockTime_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock-trend test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "deadlocks", DeadlockServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var collectionTime = TruncateToMinute(DateTime.UtcNow.AddMinutes(-10));
            var minuteA = collectionTime;
            var minuteB = collectionTime.AddMinutes(2);

            /* Two deadlocks in minute A, one in minute B — all collected at the same collection_time. */
            await InsertDeadlockAsync(connection, DeadlockServerId, collectionTime, minuteA.AddSeconds(3));
            await InsertDeadlockAsync(connection, DeadlockServerId, collectionTime, minuteA.AddSeconds(45));
            await InsertDeadlockAsync(connection, DeadlockServerId, collectionTime, minuteB.AddSeconds(15));

            var rows = await viewer.GetDeadlockTrendAsync(DeadlockServerId, collectionTime.AddMinutes(-1), collectionTime.AddMinutes(4));

            Assert.Equal(2, rows.Count);
            Assert.Equal(2, rows[0].Count);
            Assert.Equal(1, rows[1].Count);
            Assert.True(rows[0].Time < rows[1].Time);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "deadlocks", DeadlockServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task LockWaitTrend_FiltersLckPrefix_PerSecondRate_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live lock-wait-trend test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "wait_stats", LockWaitServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            var t2 = t1.AddSeconds(60);
            var t3 = t2.AddSeconds(60);

            /* Three collections of LCK_M_S 60s apart + a non-LCK wait that must be filtered out. t1/t2 are
               pre-V127 rows (NULL interval); t3 stores the unknowable marker (#3540). */
            await InsertWaitStatAsync(connection, LockWaitServerId, t1, "LCK_M_S", deltaWaitTimeMs: 3000);
            await InsertWaitStatAsync(connection, LockWaitServerId, t2, "LCK_M_S", deltaWaitTimeMs: 6000);
            await InsertWaitStatAsync(connection, LockWaitServerId, t2, "SOS_SCHEDULER_YIELD", deltaWaitTimeMs: 99999);
            await InsertWaitStatAsync(connection, LockWaitServerId, t3, "LCK_M_S", deltaWaitTimeMs: 0, sampleIntervalSeconds: 0);

            var rows = await viewer.GetLockWaitTrendAsync(LockWaitServerId, t1.AddMinutes(-1), t3.AddMinutes(1));

            /* One row: t1 has no prior sample and no stored interval (it used to plot as 0.00), t3 is a
               restart's unknowable marker (absent, never 0.00), and SOS_SCHEDULER_YIELD fails LIKE 'LCK%'. */
            var row = Assert.Single(rows);
            Assert.Equal("LCK_M_S", row.WaitType);
            Assert.Equal(t2.Ticks, row.CollectionTime.Ticks);
            /* 6000 ms / 60 s = 100 ms/sec. */
            Assert.Equal(100.0, row.WaitTimeMsPerSecond, precision: 3);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "wait_stats", LockWaitServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task WaitingTaskTrend_SumBigintCastToBigint_GroupedByWaitType_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live waiting-task-trend test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "waiting_tasks", WaitingTaskServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var collectionTime = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));

            /* Two LCK_M_X waiters summing past int.MaxValue (proves the numeric SUM → bigint read),
               plus a NULL-wait_type row that must be excluded. */
            await InsertWaitingTaskAsync(connection, WaitingTaskServerId, collectionTime,
                sessionId: 55, waitType: "LCK_M_X", waitDurationMs: 3_000_000_000L, blockingSessionId: 60, databaseName: "AppDb");
            await InsertWaitingTaskAsync(connection, WaitingTaskServerId, collectionTime,
                sessionId: 56, waitType: "LCK_M_X", waitDurationMs: 3_000_000_000L, blockingSessionId: 60, databaseName: "AppDb");
            await InsertWaitingTaskAsync(connection, WaitingTaskServerId, collectionTime,
                sessionId: 57, waitType: null, waitDurationMs: 123, blockingSessionId: 0, databaseName: "AppDb");

            var rows = await viewer.GetWaitingTaskTrendAsync(WaitingTaskServerId, collectionTime.AddMinutes(-1), collectionTime.AddMinutes(1));

            /* One group (LCK_M_X); the NULL-wait_type row is excluded. */
            Assert.Single(rows);
            Assert.Equal("LCK_M_X", rows[0].WaitType);
            Assert.Equal(6_000_000_000L, rows[0].TotalWaitMs);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "waiting_tasks", WaitingTaskServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task BlockedSessionTrend_OnlyBlockedRows_CountByDatabase_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live blocked-session-trend test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "waiting_tasks", BlockedSessionServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var collectionTime = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));

            /* Two blocked sessions in AppDb, one in ReportDb, one without a database name (#13802). The unblocked row
               (blocking_session_id 0) is left out. */
            await InsertWaitingTaskAsync(connection, BlockedSessionServerId, collectionTime,
                sessionId: 71, waitType: "LCK_M_X", waitDurationMs: 100, blockingSessionId: 90, databaseName: "AppDb");
            await InsertWaitingTaskAsync(connection, BlockedSessionServerId, collectionTime,
                sessionId: 72, waitType: "LCK_M_X", waitDurationMs: 100, blockingSessionId: 90, databaseName: "AppDb");
            await InsertWaitingTaskAsync(connection, BlockedSessionServerId, collectionTime,
                sessionId: 73, waitType: "LCK_M_S", waitDurationMs: 100, blockingSessionId: 91, databaseName: "ReportDb");
            await InsertWaitingTaskAsync(connection, BlockedSessionServerId, collectionTime,
                sessionId: 74, waitType: "CXPACKET", waitDurationMs: 100, blockingSessionId: 0, databaseName: "AppDb");
            await InsertWaitingTaskAsync(connection, BlockedSessionServerId, collectionTime,
                sessionId: 75, waitType: "LCK_M_X", waitDurationMs: 100, blockingSessionId: 92, databaseName: null);

            var rows = await viewer.GetBlockedSessionTrendAsync(BlockedSessionServerId, collectionTime.AddMinutes(-1), collectionTime.AddMinutes(1));

            /* Ordered by database_name, the session without one last, under a name the legend can show. */
            Assert.Equal(new[] { 2.0, 1.0, 1.0 }, rows.Select(r => r.BlockedCount).ToArray());
            Assert.Equal(new[] { "AppDb", "ReportDb" }, rows.Take(2).Select(r => r.DatabaseName).ToArray());
            Assert.False(string.IsNullOrWhiteSpace(rows[2].DatabaseName));

            var picked = await viewer.GetBlockedSessionTrendAsync(BlockedSessionServerId, collectionTime.AddMinutes(-1), collectionTime.AddMinutes(1), new[] { "ReportDb" });
            Assert.Equal("ReportDb", Assert.Single(picked).DatabaseName);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "waiting_tasks", BlockedSessionServerId, cleanupCt));
        }
    }

    private static async Task InsertFileIoAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, string databaseName, string fileName,
        long deltaReads, long deltaWrites, long deltaReadBytes, long deltaWriteBytes,
        long deltaStallReadMs, long deltaStallWriteMs, long deltaStallQueuedReadMs, long deltaStallQueuedWriteMs)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO file_io_stats
    (collection_id, collection_time, server_id, server_name,
     database_name, file_name, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes,
     delta_stall_read_ms, delta_stall_write_ms, delta_stall_queued_read_ms, delta_stall_queued_write_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(databaseName);
        command.Parameters.AddWithValue(fileName);
        command.Parameters.AddWithValue(deltaReads);
        command.Parameters.AddWithValue(deltaWrites);
        command.Parameters.AddWithValue(deltaReadBytes);
        command.Parameters.AddWithValue(deltaWriteBytes);
        command.Parameters.AddWithValue(deltaStallReadMs);
        command.Parameters.AddWithValue(deltaStallWriteMs);
        command.Parameters.AddWithValue(deltaStallQueuedReadMs);
        command.Parameters.AddWithValue(deltaStallQueuedWriteMs);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>One row per minute from <paramref name="start"/> to <paramref name="end"/> inclusive,
    /// generated server-side (the real file_io_stats cadence) — the #4234 budget-cap live test's seed,
    /// avoiding a round trip per minute over a 7-day window. Mirrors
    /// <c>ViewerTrendBucketingReviewTests.BulkSeedWaitAsync</c>.</summary>
    private static async Task BulkSeedFileIoAsync(
        NpgsqlConnection connection, System.Threading.CancellationToken ct, long baseId, int serverId,
        DateTime start, DateTime end, string databaseName, string fileName)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO file_io_stats
    (collection_id, collection_time, server_id, server_name,
     database_name, file_name, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes,
     delta_stall_read_ms, delta_stall_write_ms, delta_stall_queued_read_ms, delta_stall_queued_write_ms)
SELECT $1 + row_number() OVER (), g, $2, $3, $4, $5, 10, 4, 655360, 262144, 100, 20, 0, 0
FROM generate_series($6::timestamp, $7::timestamp, interval '1 minute') AS g", connection);
        command.Parameters.AddWithValue(baseId);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(databaseName);
        command.Parameters.AddWithValue(fileName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertBlockedProcessReportAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, DateTime eventTimeUtc)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, database_name,
     blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text,
     blocked_process_report_xml, contentious_object)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(eventTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("AppDb");
        command.Parameters.AddWithValue(55);
        command.Parameters.AddWithValue(60);
        command.Parameters.AddWithValue(1200L);
        command.Parameters.AddWithValue("X");
        command.Parameters.AddWithValue("SELECT 1");
        command.Parameters.AddWithValue("UPDATE t SET c = 1");
        command.Parameters.AddWithValue("<blocked/>");
        command.Parameters.AddWithValue("dbo.t");
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertDmvBlockingSnapshotAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, DateTime eventTimeUtc)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO dmv_blocking_snapshots
    (collection_id, collection_time, server_id, server_name, event_time, database_name,
     blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, contentious_object)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(eventTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("AppDb");
        command.Parameters.AddWithValue(155);
        command.Parameters.AddWithValue(160);
        command.Parameters.AddWithValue(900L);
        command.Parameters.AddWithValue("S");
        command.Parameters.AddWithValue("SELECT 2");
        command.Parameters.AddWithValue("UPDATE t SET c = 2");
        command.Parameters.AddWithValue("dbo.t");
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertDeadlockAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, DateTime deadlockTimeUtc)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO deadlocks
    (deadlock_id, collection_time, server_id, server_name, deadlock_time,
     victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(deadlockTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("process123");
        command.Parameters.AddWithValue("UPDATE t SET c = 1");
        command.Parameters.AddWithValue("<deadlock/>");
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertWaitStatAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, string waitType, long deltaWaitTimeMs,
        int? sampleIntervalSeconds = null)
    {
        /* sample_interval_seconds NULL by default — a pre-V127 row; 0 is the unknowable marker (#3540). */
        using var command = new NpgsqlCommand(@"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(waitType);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(deltaWaitTimeMs);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)sampleIntervalSeconds ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertWaitingTaskAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc,
        int sessionId, string? waitType, long waitDurationMs, int blockingSessionId, string? databaseName)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO waiting_tasks
    (collection_id, collection_time, server_id, server_name,
     session_id, wait_type, wait_duration_ms, blocking_session_id, resource_description, database_name)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(sessionId);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)waitType ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.AddWithValue(waitDurationMs);
        command.Parameters.AddWithValue(blockingSessionId);
        command.Parameters.AddWithValue("keylock");
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)databaseName ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    /* The blocking/deadlock trends bucket by DATE_TRUNC('minute', ...), so the tests anchor on a minute
       boundary — otherwise added seconds could spill into the next minute and split a bucket. */
    private static DateTime TruncateToMinute(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, string table, int serverId, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {serverId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
