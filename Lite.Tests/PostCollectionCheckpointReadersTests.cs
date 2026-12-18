/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12041: DuckDB 1.5.6 on Windows can cut the database file short when a read runs beside the truncate that ends a CHECKPOINT (duckdb#29206).
/// #11264 let reads run beside the post-collection CHECKPOINT, and a field store was cut that way and lost. The CHECKPOINT holds the write lock
/// again, so no read starts inside it. These tests hold the CHECKPOINT open at a gate inside its hold, so the order of events is the test's,
/// not the machine's.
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
    public async Task AReadStartedInsideTheCheckpointHold_WaitsForTheHoldAndDoesNotRunBesideIt()
    {
        var collector = await OpenAsync();
        var data = new LocalDataService(_duckDb!);
        var (checkpoint, gate) = await CheckpointHeldOpenAsync(collector);
        Task read;
        try
        {
            /* The Running Jobs read says the store is busy when its read lock is refused for 150 ms, then goes on waiting for it. The CHECKPOINT
               is held at the gate, which opens only after the notice, so a read that finishes first was let in beside the statement: that is
               the #11264 behaviour, and a read on an empty store finishes in milliseconds on it. */
            var busy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            read = Task.Run(() => data.ReadRunningJobsAsync(serverId: 1, onStoreBusy: () => busy.TrySetResult()));
            var first = await Task.WhenAny(read, busy.Task, Task.Delay(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
            Assert.True(ReferenceEquals(first, busy.Task), "a read started inside the CHECKPOINT's hold was not made to wait for it");
            Assert.False(read.IsCompleted, "a read finished inside the CHECKPOINT's hold");
        }
        finally
        {
            gate.Set();
        }

        /* The hold ended, so the read gets its lock and finishes. */
        await read.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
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
}
