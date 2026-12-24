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
/// #11264: the Running Jobs first load waited behind a store write for the whole hold and showed nothing meanwhile. The store's read lock
/// cannot be skipped (a write-lock holder reorganizes the file the read scans), so the read says it is waiting, and the tab shows that at
/// once. The hold is a gate the test opens, so no step depends on a sleep.
///
/// <para>In the reset-gate collection because the write lock is one per process.</para>
/// </summary>
[Collection("CollectionResetGate")]
public sealed class RunningJobsStoreBusyNoticeTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-jobs-busy-tests-").FullName;
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    /// <summary>Holds the write lock on its own thread, which is the thread that took it, until the returned gate opens.</summary>
    private async Task<(Task Hold, ManualResetEventSlim Gate)> HoldWriteLockAsync()
    {
        var held = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        var hold = Task.Run(() =>
        {
            using var writeLock = _duckDb!.AcquireWriteLock(TimeSpan.FromSeconds(30));
            held.Set();
            gate.Wait();
        });
        await Task.Run(() => Assert.True(held.Wait(TimeSpan.FromSeconds(30)), "the hold never took the write lock"));
        return (hold, gate);
    }

    [Fact]
    public async Task TheFirstLoad_SaysTheStoreIsBusyWhileAWriteHoldsIt_AndAnswersWhenTheHoldEnds()
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        var data = new LocalDataService(_duckDb);
        var (hold, gate) = await HoldWriteLockAsync();
        var busy = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var read = Task.Run(() => data.ReadRunningJobsAsync(1, onStoreBusy: () => busy.TrySetResult()));

            /* The notice arrives while the hold is still open: the first load does not sit silent for the whole hold. The wait is a guard
               against a hung test, not a step the test relies on. */
            await busy.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
            Assert.False(read.IsCompleted, "the read answered inside the hold");
            Assert.False(hold.IsCompleted);

            gate.Set();
            await hold;
            var answer = await read.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
            Assert.Empty(answer.Jobs);
        }
        finally
        {
            gate.Set();
        }
    }

    [Fact]
    public async Task TheFirstLoad_OnAFreeStore_SaysNothing()
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        var data = new LocalDataService(_duckDb);
        var said = 0;

        var answer = await Task.Run(() => data.ReadRunningJobsAsync(1, onStoreBusy: () => Interlocked.Increment(ref said)));

        Assert.Empty(answer.Jobs);
        Assert.Equal(0, said);
    }
}
