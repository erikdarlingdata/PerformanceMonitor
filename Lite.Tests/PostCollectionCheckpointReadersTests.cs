/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11264: the CHECKPOINT after a collection round used to hold the store's write lock for the whole statement, so every UI read that started
/// inside it waited it out (field hold: about 1.4 s typical, up to 7.3 s). It now holds the checkpoint lock, which keeps every writer out and lets
/// reads run beside it. These tests hold the CHECKPOINT open at a gate inside its hold, so the order of events is the test's, not the machine's.
///
/// <para>In the reset-gate collection because the write lock is one per process: a test that takes it with a timeout should not run beside the
/// tests that hold a read lock for a moment.</para>
/// </summary>
[Collection("CollectionResetGate")]
public sealed class PostCollectionCheckpointReadersTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-checkpoint-readers-tests-").FullName;
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private async Task<RemoteCollectorService> OpenAsync()
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        return new RemoteCollectorService(_duckDb, new ServerManager(_dir), new ScheduleManager(_dir));
    }

    /// <summary>
    /// Starts the CHECKPOINT on its own thread and holds it at the gate inside its hold. The gate blocks the thread, which is the thread that took
    /// the lock, because the lock is thread-affine and a gate that awaited could resume somewhere else.
    /// </summary>
    private async Task<(Task<bool> Checkpoint, ManualResetEventSlim Gate)> CheckpointHeldOpenAsync(RemoteCollectorService collector)
    {
        var inside = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        collector.InsideCheckpointHoldForTests = () => { inside.Set(); gate.Wait(); };
        var checkpoint = Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(60), CancellationToken.None));
        await Task.Run(() => Assert.True(inside.Wait(TimeSpan.FromSeconds(30)), "the CHECKPOINT never took its lock"));
        return (checkpoint, gate);
    }

    [Fact]
    public async Task AReadStartedInsideTheCheckpointHold_FinishesBeforeTheHoldEnds()
    {
        var collector = await OpenAsync();
        var data = new LocalDataService(_duckDb!);
        var (checkpoint, gate) = await CheckpointHeldOpenAsync(collector);
        try
        {
            var read = Task.Run(() => data.ReadRunningJobsAsync(serverId: 1));

            /* The CHECKPOINT is held at the gate, so the read finishing at all means it did not wait for the hold. On a build whose CHECKPOINT holds
               the write lock, the read waits for a gate that opens only after this wait, so the wait times out and the test fails. */
            var finished = await Task.WhenAny(read, Task.Delay(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
            Assert.True(ReferenceEquals(finished, read), "a read that started inside the CHECKPOINT's hold was still waiting 30 seconds later");
            await read;
        }
        finally
        {
            gate.Set();
        }

        Assert.True(await checkpoint);
    }

    [Fact]
    public async Task AStoreWriterStartedInsideTheCheckpointHold_WaitsForTheHold()
    {
        var collector = await OpenAsync();
        var (checkpoint, gate) = await CheckpointHeldOpenAsync(collector);
        try
        {
            /* A writer in the same position as the read above is refused for as long as the gate is shut, however fast the machine is. */
            await Task.Run(() => Assert.Throws<StoreLockTimeoutException>(() => _duckDb!.AcquireWriteLock(TimeSpan.FromMilliseconds(250))));
        }
        finally
        {
            gate.Set();
        }

        Assert.True(await checkpoint);

        /* The lock is thread-affine, so the writer takes it and lets it go on the one thread. */
        await Task.Run(() => { using var writeLock = _duckDb!.AcquireWriteLock(TimeSpan.FromSeconds(30)); });
    }

    /// <summary>
    /// The write lock came off this statement because the engine's checkpoint does not need the readers gone. This runs reads through checkpoints
    /// that follow appends and DELETEs (the archive's shape: the write lock covers the DELETE, the next CHECKPOINT writes it out), with a second
    /// table taking appends beside them, and fails on any read that errors or sees a torn snapshot. It passes on the write lock as well, because
    /// it guards the new overlap: it goes red if a DuckDB bump brings back the "Reached the end of the file" failure #218 feared.
    /// </summary>
    [Fact]
    public async Task ReadsRunningThroughCheckpoints_AfterAppendsAndDeletes_NeverFailOrSeeATornSnapshot()
    {
        const int Blocks = 12;
        const int BlockRows = 20_000;
        const int PadLength = 200;
        var collector = await OpenAsync();
        using (var setupLock = _duckDb!.AcquireWriteLock(TimeSpan.FromSeconds(30)))
        using (var setup = _duckDb.CreateConnection())
        {
            await setup.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var sql in new[] { "CREATE TABLE ckpt_probe (id BIGINT, pad VARCHAR)", "CREATE TABLE ckpt_side (n BIGINT)" })
            {
                using var create = setup.CreateCommand();
                create.CommandText = sql;
                await create.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        var done = new CancellationTokenSource();
        var failures = new ConcurrentQueue<string>();
        long reads = 0;
        long sideAppends = 0;

        Task Reader() => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                try
                {
                    using var readLock = _duckDb!.AcquireReadLock();
                    using var conn = _duckDb.CreateConnection();
                    await conn.OpenAsync();
                    using var cmd = conn.CreateCommand();
                    cmd.CommandText = "SELECT count(*), min(id), max(id), sum(id), sum(length(pad)) FROM ckpt_probe";
                    using var reader = await cmd.ExecuteReaderAsync();
                    Assert.True(await reader.ReadAsync());
                    var count = reader.GetInt64(0);
                    if (count > 0)
                    {
                        var lo = reader.GetInt64(1);
                        var hi = reader.GetInt64(2);
                        var expectedSum = (lo + hi) * count / 2;
                        if (hi - lo + 1 != count || count % BlockRows != 0 || reader.GetInt64(3) != expectedSum || reader.GetInt64(4) != count * PadLength)
                        {
                            failures.Enqueue($"a torn snapshot: {count} rows, ids {lo} to {hi}, sum {reader.GetInt64(3)}, pad total {reader.GetInt64(4)}");
                        }
                    }

                    Interlocked.Increment(ref reads);
                }
                catch (Exception ex)
                {
                    failures.Enqueue("a read failed: " + ex.Message);
                }
            }
        });

        var appender = Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                try
                {
                    using var readLock = _duckDb!.AcquireReadLock();
                    using var conn = _duckDb.CreateConnection();
                    await conn.OpenAsync();
                    using var cmd = conn.CreateCommand();
                    cmd.CommandText = "INSERT INTO ckpt_side SELECT range FROM range(100)";
                    await cmd.ExecuteNonQueryAsync();
                    Interlocked.Increment(ref sideAppends);
                }
                catch (Exception ex)
                {
                    failures.Enqueue("a side append failed: " + ex.Message);
                }
            }
        });

        var readers = new[] { Reader(), Reader(), Reader() };
        try
        {
            for (var block = 0; block < Blocks; block++)
            {
                using (var readLock = _duckDb!.AcquireReadLock())
                using (var conn = _duckDb.CreateConnection())
                {
                    await conn.OpenAsync(TestContext.Current.CancellationToken);
                    using var insert = conn.CreateCommand();
                    insert.CommandText = $"INSERT INTO ckpt_probe SELECT {block} * {BlockRows} + range, repeat('p', {PadLength}) FROM range({BlockRows})";
                    await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
                }

                if (block % 3 == 2)
                {
                    using var writeLock = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(60));
                    using var conn = _duckDb.CreateConnection();
                    await conn.OpenAsync(TestContext.Current.CancellationToken);
                    using var delete = conn.CreateCommand();
                    delete.CommandText = $"DELETE FROM ckpt_probe WHERE id < {(block - 1) * BlockRows}";
                    await delete.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
                }

                Assert.True(await collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(60), CancellationToken.None), "a CHECKPOINT beside readers did not run");
            }
        }
        finally
        {
            done.Cancel();
            await Task.WhenAll(readers.Append(appender));
        }

        Assert.Empty(failures);
        Assert.True(Interlocked.Read(ref reads) > 0, "no read ran beside the checkpoints");
        using var finalLock = _duckDb!.AcquireReadLock();
        using var finalConn = _duckDb.CreateConnection();
        await finalConn.OpenAsync(TestContext.Current.CancellationToken);
        using var side = finalConn.CreateCommand();
        side.CommandText = "SELECT count(*) FROM ckpt_side";
        Assert.Equal(Interlocked.Read(ref sideAppends) * 100, Convert.ToInt64(await side.ExecuteScalarAsync(TestContext.Current.CancellationToken)));
    }
}
