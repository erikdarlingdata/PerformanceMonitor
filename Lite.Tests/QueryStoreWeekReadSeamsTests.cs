/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11695: the two seams the Query Store by Duration reads stand on. The relation of a read over the archive files is the hot table and the kept
/// files, and an archive pass that lands between the file list and the read sends the read to the view. The tab's reads go one at a time.
/// </summary>
public sealed class QueryStoreWeekReadSeamsTests : IDisposable
{
    private const int ServerId = 11695;
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsWeekSeams_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private void Exec(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>Writes one archive file of one row stamped <paramref name="collected"/>. The hot table is left empty.</summary>
    private void WriteFile(string name, long id, DateTime collected)
    {
        var stamp = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{collected:yyyy-MM-dd HH:mm:ss}'");
        Exec("DELETE FROM query_store_stats");
        Exec("INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
             "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
             "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES " +
             string.Create(CultureInfo.InvariantCulture, $"({id}, {stamp}, {ServerId}, 'S', 'Sales', {id}, {id}, 'Regular', {stamp}, {stamp}, {stamp}, 1, 'q', '0xH', 10, 1000, 2000, 10, '0xP', false, 0)"));
        var path = Path.Combine(_duckDb!.ArchivePath, name + "_query_store_stats.parquet").Replace('\\', '/');
        Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{path}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec("DELETE FROM query_store_stats");
    }

    [Fact]
    public async Task AReadOverTheArchiveFiles_GetsTheKeptFiles_AndReadsTheViewWhenAnArchivePassMovedTheGeneration()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        var store = _duckDb;
        await store.InitializeFromTemplateAsync();
        Directory.CreateDirectory(store.ArchivePath);
        WriteFile("20261101_2300", 1, new DateTime(2026, 11, 2, 10, 0, 0));
        WriteFile("20261110_2300", 2, new DateTime(2026, 11, 10, 10, 0, 0));
        await store.CreateArchiveViewsAsync();
        var service = new LocalDataService(store);
        var floor = new DateTime(2026, 11, 7, 0, 0, 0, DateTimeKind.Utc);

        var steady = new List<string>();
        await service.ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", floor, relation =>
        {
            steady.Add(relation);
            return Task.FromResult(0);
        }, CancellationToken.None);

        /* The files the name rule keeps: the 10th's, not the 1st's. The generation did not move, so the read ran once. */
        var cut = Assert.Single(steady);
        Assert.Contains("20261110_2300_query_store_stats.parquet", cut, StringComparison.Ordinal);
        Assert.DoesNotContain("20261101_2300_query_store_stats.parquet", cut, StringComparison.Ordinal);

        var moved = new List<string>();
        await service.ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", floor, async relation =>
        {
            moved.Add(relation);
            if (moved.Count == 1)
            {
                /* An archive pass finishes while the read runs: the file list the first read took can lack its new file. */
                await store.CreateArchiveViewsAsync();
            }

            return 0;
        }, CancellationToken.None);

        Assert.Equal(new[] { cut, "v_query_store_stats" }, moved);
    }

    [Fact]
    public async Task AReadWhoseListedFileAnArchivePassRemovedFirst_ReturnsTheViewsAnswer_NotTheMissingPathsError()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        var store = _duckDb;
        await store.InitializeFromTemplateAsync();
        Directory.CreateDirectory(store.ArchivePath);
        WriteFile("20261108_2300", 1, new DateTime(2026, 11, 8, 10, 0, 0));
        WriteFile("20261110_2300", 2, new DateTime(2026, 11, 10, 10, 0, 0));
        await store.CreateArchiveViewsAsync();
        var merged = new FileInfo(Path.Combine(store.ArchivePath, "20261110_2300_query_store_stats.parquet"));
        var listed = new ArchiveFileStamp(merged.Name, merged.FullName.Replace('\\', '/'), merged.Length, merged.LastWriteTimeUtc.Ticks);
        /* The listing names the file an archive pass is about to merge away. The other file stays, so the view still has a file to read. */
        store.ArchiveListingForTests = _ => [listed];
        var service = new LocalDataService(store);
        var floor = new DateTime(2026, 11, 7, 0, 0, 0, DateTimeKind.Utc);

        long CountRows(string relation)
        {
            using var readLock = store.AcquireReadLock();
            using var connection = store.CreateConnection();
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"SELECT COUNT(*) FROM {relation}";
            return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        var relations = new List<string>();
        var rows = await service.ReadWindowOverArchiveFilesAsync("query_store_stats", "collection_time", floor, relation =>
        {
            relations.Add(relation);
            if (relations.Count == 1)
            {
                /* An archive pass merged the listed file away under its write lock, and the generation moved, before the read opened it. */
                File.Delete(merged.FullName);
                store.BumpArchiveViewGeneration();
            }

            return Task.FromResult(CountRows(relation));
        }, CancellationToken.None);

        Assert.Equal(2, relations.Count);
        Assert.Contains("20261110_2300_query_store_stats.parquet", relations[0], StringComparison.Ordinal);
        Assert.Equal("v_query_store_stats", relations[1]);
        Assert.Equal(1, rows);
    }

    [Fact]
    public async Task TheTabsQueryStoreReads_RunOneAtATime_InArrivalOrder_AndAFailedReadDoesNotBlockTheNext()
    {
        var gate = new QueryStoreReadGate();
        var started = 0;
        var running = 0;
        var mostRunning = 0;
        var order = new List<int>();
        var firstRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<int> Read(int n, bool hold, bool fail)
        {
            Interlocked.Increment(ref started);
            var now = Interlocked.Increment(ref running);
            lock (order)
            {
                mostRunning = Math.Max(mostRunning, now);
                order.Add(n);
            }

            try
            {
                if (hold)
                {
                    firstRunning.SetResult();
                    await releaseFirst.Task;
                }

                if (fail)
                {
                    throw new InvalidOperationException("the read failed");
                }

                return n;
            }
            finally
            {
                Interlocked.Decrement(ref running);
            }
        }

        var first = gate.RunAsync(() => Read(1, hold: true, fail: false));
        await firstRunning.Task;
        var strip = gate.RunAsync(() => Read(2, hold: false, fail: true));
        var rangePick = gate.RunAsync(() => Read(3, hold: false, fail: false));

        /* The two reads that arrived during the first have not started: a gate that lets one through has started it by now, synchronously. */
        Assert.Equal(1, Volatile.Read(ref started));

        releaseFirst.SetResult();
        Assert.Equal(1, await first);
        await Assert.ThrowsAsync<InvalidOperationException>(() => strip);
        Assert.Equal(3, await rangePick);

        Assert.Equal(3, Volatile.Read(ref started));
        Assert.Equal(1, mostRunning);
        Assert.Equal(new[] { 1, 2, 3 }, order);
    }

    [Fact]
    public async Task AWaitingRead_LeavesTheGateWhenItsTokenFires_NeverRuns_AndTheHeldReadKeepsItsSlot()
    {
        /* #11757: a superseded pass's strip read holds the gate; the next pass's grid read waits behind it. The grid read of a pass that is itself
           superseded while it waits leaves the queue, and the read that holds the slot is not touched. */
        var gate = new QueryStoreReadGate();
        var firstRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondRan = 0;

        var first = gate.RunAsync(async () =>
        {
            firstRunning.SetResult();
            await releaseFirst.Task;
            return 1;
        });
        await firstRunning.Task;

        using var superseded = new CancellationTokenSource();
        var second = gate.RunAsync(() =>
        {
            Interlocked.Increment(ref secondRan);
            return Task.FromResult(2);
        }, superseded.Token);
        Assert.False(second.IsCompleted);

        await superseded.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        Assert.Equal(0, Volatile.Read(ref secondRan));
        Assert.False(first.IsCompleted);

        releaseFirst.SetResult();
        Assert.Equal(1, await first.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        Assert.Equal(0, Volatile.Read(ref secondRan));
    }

    [Fact]
    public async Task ARunningRead_KeepsTheSlotWhenItsTokenFires_AndTheReadQueuedBehindACancelledOneRunsOnceItIsFree()
    {
        var gate = new QueryStoreReadGate();
        var firstRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondRan = 0;
        var thirdRan = 0;

        using var holder = new CancellationTokenSource();
        var first = gate.RunAsync(async () =>
        {
            firstRunning.SetResult();
            await releaseFirst.Task;
            return 1;
        }, holder.Token);
        await firstRunning.Task;

        using var superseded = new CancellationTokenSource();
        var second = gate.RunAsync(() =>
        {
            Interlocked.Increment(ref secondRan);
            return Task.FromResult(2);
        }, superseded.Token);
        var third = gate.RunAsync(() =>
        {
            Interlocked.Increment(ref thirdRan);
            return Task.FromResult(3);
        });

        /* The token of the read that holds the slot fires while it runs: the read keeps the slot, so neither queued read starts. */
        await holder.CancelAsync();
        await superseded.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        Assert.False(first.IsCompleted);
        Assert.False(third.IsCompleted);
        Assert.Equal(0, Volatile.Read(ref thirdRan));

        releaseFirst.SetResult();
        Assert.Equal(1, await first.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        Assert.Equal(3, await third.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        Assert.Equal(1, Volatile.Read(ref thirdRan));
        Assert.Equal(0, Volatile.Read(ref secondRan));
    }
}
