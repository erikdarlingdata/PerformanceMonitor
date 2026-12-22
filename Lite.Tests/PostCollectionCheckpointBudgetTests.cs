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
/// #5371: the CHECKPOINT after a collection round waits for the process-wide lock, and a waiting writer on a
/// <see cref="ReaderWriterLockSlim"/> makes every NEW reader wait too. With no timeout, one slow writer parked the
/// CHECKPOINT, and the CHECKPOINT parked the UI reads and the next collector behind it. The wait is bounded by
/// the write-lock budget: on a timeout this round's CHECKPOINT is skipped and the next round retries.
///
/// <para>#12041: the CHECKPOINT holds the write lock again (DuckDB can cut the file short when a read runs beside its truncate,
/// duckdb#29206), so a read in flight makes it wait within the same budget, and skip the round when the budget runs out, as a writer does.</para>
///
/// <para>In the reset-gate collection because the write lock is one per process: a test that holds a lock for a
/// moment should not run beside the tests that take the write lock with a timeout.</para>
/// </summary>
[Collection("CollectionResetGate")]
public sealed class PostCollectionCheckpointBudgetTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-checkpoint-budget-tests-").FullName;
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

    /* A holder of the read lock or the write lock until released. The lock is thread-affine, so it is taken and released on
       one dedicated thread. */
    private static (Thread Thread, ManualResetEventSlim Release) HoldLock(DuckDbInitializer duckDb, bool write)
    {
        var held = new ManualResetEventSlim();
        var release = new ManualResetEventSlim();
        var thread = new Thread(() =>
        {
            using var heldLock = write ? duckDb.AcquireWriteLock(TimeSpan.FromSeconds(30)) : duckDb.AcquireReadLock();
            held.Set();
            release.Wait();
        })
        { IsBackground = true };
        thread.Start();
        Assert.True(held.Wait(TimeSpan.FromSeconds(10)), "the holder never took the lock");
        return (thread, release);
    }

    [Fact]
    public async Task ASlowWriter_MakesTheCheckpointGiveUpWithinTheBudget_NotWaitForTheWriter()
    {
        var service = await OpenAsync();
        var budget = TimeSpan.FromMilliseconds(300);
        var (writer, release) = HoldLock(_duckDb!, write: true);
        try
        {
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            /* On the pool, because the lock wait is synchronous: a method that blocks on it never returns a task to
               time out, so a wait with no bound would hang this test instead of failing it. */
            var ran = await Task.Run(() => service.RunPostCollectionCheckpointAsync(budget, CancellationToken.None))
                .WaitAsync(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);
            stopwatch.Stop();

            Assert.False(ran, "the CHECKPOINT ran under a write lock it could not have had");
            Assert.True(stopwatch.Elapsed >= budget - TimeSpan.FromMilliseconds(50), $"gave up after {stopwatch.ElapsedMilliseconds} ms, before the budget");
            Assert.True(stopwatch.Elapsed < budget + TimeSpan.FromSeconds(5), $"waited {stopwatch.ElapsedMilliseconds} ms for a {budget.TotalMilliseconds} ms budget");
        }
        finally
        {
            release.Set();
            writer.Join(TimeSpan.FromSeconds(10));
        }
    }

    [Fact]
    public async Task AReadInFlight_MakesTheCheckpointGiveUpWithinTheBudget_NotRunBesideTheRead()
    {
        var service = await OpenAsync();
        var (reader, release) = HoldLock(_duckDb!, write: false);
        try
        {
            var ran = await Task.Run(() => service.RunPostCollectionCheckpointAsync(TimeSpan.FromMilliseconds(300), CancellationToken.None))
                .WaitAsync(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);

            Assert.False(ran, "the CHECKPOINT ran beside a read in flight");
        }
        finally
        {
            release.Set();
            reader.Join(TimeSpan.FromSeconds(10));
        }
    }

    [Fact]
    public async Task WithNothingReading_TheCheckpointRuns()
    {
        var service = await OpenAsync();

        Assert.True(await service.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
    }
}
