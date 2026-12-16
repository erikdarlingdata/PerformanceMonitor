/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11847: a refresh pass's token reaches the store reads it starts without a token parameter on each of them
/// (<see cref="ReadScope"/>). The reads here run against a real DuckDB through the real read, with only the statement's text swapped
/// for one that cannot finish (the same seam #5371's tests use), so a read that was not interrupted would sit in the statement for
/// minutes and the bounds below would fail.
/// </summary>
[Collection("timing")]
public sealed class ReadScopeTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 11847;

    /// <summary>A statement that runs for minutes: 1e12 pairs. It takes the read's two parameters, so the read binds it unchanged.</summary>
    private const string NeverFinishesSql = @"
SELECT sum(a.range * b.range) + CAST($1 AS BIGINT) + CAST(EXTRACT(epoch FROM CAST($2 AS TIMESTAMP)) AS BIGINT)
FROM range(1000000) a, range(1000000) b";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    private readonly DuckDbInitializer _duckDb;

    public ReadScopeTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    /// <summary>
    /// The superseded pass's running statement is interrupted, so the replay starts at once. On the old code the first pass's read
    /// took no token, ran to the end of its statement, and the coordinator awaited it before it started the replay.
    /// </summary>
    [Fact]
    public async Task ASupersededPass_InterruptsItsRunningRead_AndTheReplayStartsWithoutWaitingForIt()
    {
        var slow = new LocalDataService(_duckDb) { CollectionHealthSqlOverride = NeverFinishesSql };
        var fast = new LocalDataService(_duckDb);
        var passes = 0;
        var secondPassRead = Stopwatch.StartNew();
        var faults = new List<Exception>();
        var firstReadStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var coordinator = new RefreshCoordinator(
            async (_, ct) =>
            {
                ReadScope.Enter(ct);
                if (Interlocked.Increment(ref passes) == 1)
                {
                    /* The read blocks its caller until the engine answers, as the tab's does, so it runs on the pool like the tab's. */
                    var read = Task.Run(() => slow.GetCollectionHealthAsync(ServerId));
                    firstReadStarted.SetResult();
                    await read;
                }
                else
                {
                    secondPassRead.Restart();
                    await Task.Run(() => fast.GetCollectionHealthAsync(ServerId));
                    secondPassRead.Stop();
                }
            },
            faults.Add);

        var run = coordinator.RequestAsync(RefreshScope.Full);
        await firstReadStarted.Task.WaitAsync(Bound);
        await Task.Delay(750);
        Assert.False(run.IsCompleted, "the first pass's statement must still be running when the newer request arrives");

        var sw = Stopwatch.StartNew();
        var replay = coordinator.RequestAsync(RefreshScope.VisibleTab);
        await Task.WhenAll(run, replay).WaitAsync(TimeSpan.FromSeconds(60));
        sw.Stop();

        Assert.Equal(2, passes);
        Assert.True(sw.Elapsed < Bound, $"the replay finished {sw.ElapsedMilliseconds} ms after the request");
        Assert.Empty(faults);
        AssertLockIsFree();
    }

    /// <summary>A lock wait the scope cancels leaves the lock as it was: no waiting reader is left counted and a writer is granted.</summary>
    [Fact]
    public async Task ACancelledLockWait_LeavesTheLockExactlyAsItWas()
    {
        var service = new LocalDataService(_duckDb);
        var release = new ManualResetEventSlim();
        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = Task.Factory.StartNew(() =>
        {
            using var writeLock = _duckDb.AcquireWriteLock(TimeSpan.FromMinutes(2));
            signal.SetResult();
            release.Wait(TimeSpan.FromMinutes(2));
        }, TaskCreationOptions.LongRunning);
        try
        {
            await signal.Task.WaitAsync(TimeSpan.FromSeconds(30));

            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
            var sw = Stopwatch.StartNew();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Task.Run(async () =>
            {
                ReadScope.Enter(cts.Token);
                await service.GetCollectionHealthAsync(ServerId);
            }).WaitAsync(TimeSpan.FromSeconds(60)));
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"cancel took {sw.ElapsedMilliseconds} ms");
        }
        finally
        {
            release.Set();
            await held;
        }

        Assert.Equal(0, _duckDb.WaitingReaderCountForTests);
        AssertLockIsFree();
        /* The store still answers a read that has no scope. */
        Assert.NotNull(await service.GetCollectionHealthAsync(ServerId));
    }

    /// <summary>A read that has no scope, or a read that passes its own token, is not touched by another flow's scope.</summary>
    [Fact]
    public async Task ARead_OutsideAnyScope_IsNotInterruptedByAnotherFlowsScope()
    {
        var service = new LocalDataService(_duckDb);
        using var cts = new CancellationTokenSource();
        await Task.Run(() => ReadScope.Enter(cts.Token));
        await cts.CancelAsync();

        Assert.NotNull(await service.GetCollectionHealthAsync(ServerId));
    }

    /// <summary>
    /// The Collection Health memo: a read that fills it takes only the token it was handed, so a cancelled pass scope does not stop it
    /// and the second caller is answered from the memo.
    /// </summary>
    [Fact]
    public async Task TheCollectionHealthMemoRead_RunsOutsideACancelledScope_AndAnswersASecondCaller()
    {
        var service = new LocalDataService(_duckDb);
        var statements = 0;
        service.CommandCreated = () => Interlocked.Increment(ref statements);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Task.Run(async () =>
        {
            ReadScope.Enter(cts.Token);
            Assert.NotNull(await service.GetCollectionHealthAsync(ServerId, allowMemo: true));
        });
        var afterFirst = Volatile.Read(ref statements);
        Assert.True(afterFirst > 0, "the first caller read the store");

        Assert.NotNull(await service.GetCollectionHealthAsync(ServerId, allowMemo: true));
        Assert.Equal(afterFirst, Volatile.Read(ref statements));
    }

    /// <summary>
    /// The archive watermark single flight: the leader's read serves every joiner, so a scope that is cancelled while it runs does not
    /// stop it, and a joiner receives the leader's answer.
    /// </summary>
    [Fact]
    public async Task TheArchiveWatermarkSingleFlight_StartedInAScopeThatIsCancelled_StillCompletesForAJoiner()
    {
        var cache = new ArchiveWatermarkCache();
        var service = new LocalDataService(_duckDb);
        using var cts = new CancellationTokenSource();
        var leaderRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var leader = Task.Run(async () =>
        {
            ReadScope.Enter(cts.Token);
            return await cache.GetOrReadAsync("k", generation: 1, async () =>
            {
                leaderRunning.SetResult();
                await release.Task;
                using var connection = await service.OpenConnectionAsync();
                using var command = connection.CreateCommand();
                command.CommandText = "SELECT 42";
                return await command.ExecuteScalarAsync();
            });
        });
        await leaderRunning.Task.WaitAsync(Bound);
        var joiner = cache.GetOrReadAsync("k", generation: 1, () => Task.FromResult<object?>("the joiner never reads"));

        await cts.CancelAsync();
        release.SetResult();

        Assert.Equal(42, Convert.ToInt32(await leader.WaitAsync(Bound)));
        Assert.Equal(42, Convert.ToInt32(await joiner.WaitAsync(Bound)));
    }

    /// <summary>A sweep asked for from inside a pass's flow runs with no scope, so the pass being superseded does not interrupt its checks.</summary>
    [Fact]
    public async Task AnAlertSweep_RequestedFromAPassesFlow_RunsWithNoScope()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var seen = new List<bool>();
        var runner = new AlertSweepRunner(summary =>
        {
            lock (seen)
            {
                seen.Add(ReadScope.Current.CanBeCanceled || ReadScope.IsCancelled);
            }

            return Task.CompletedTask;
        });

        await Task.Run(async () =>
        {
            ReadScope.Enter(cts.Token);
            await runner.RequestAsync(new[] { new PerformanceMonitorLite.Models.ServerSummaryItem(), new PerformanceMonitorLite.Models.ServerSummaryItem() });
            /* The caller's own scope is untouched: the sweep's clear stayed inside the sweep. */
            Assert.True(ReadScope.IsCancelled);
        });

        Assert.Equal(2, seen.Count);
        Assert.All(seen, scoped => Assert.False(scoped));
    }

    /// <summary>A read a cancelled scope stopped is not logged as a failed trend query, and the stop reaches the caller.</summary>
    [Fact]
    public async Task ACancelledLoader_LogsNoFailedLine_AndALoaderThatFailedForARealReasonStillDoes()
    {
        using var cts = new CancellationTokenSource();
        AppLogger.DrainBufferedLines();

        await cts.CancelAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.Run(async () =>
        {
            ReadScope.Enter(cts.Token);
            await PerformanceMonitorLite.Controls.ServerTab.SafeQueryAsync<int>(
                () => throw new InvalidOperationException("INTERRUPT Error: Interrupted!"));
        }));
        Assert.DoesNotContain(AppLogger.DrainBufferedLines(), l => l.Contains("Trend query failed", StringComparison.Ordinal));

        var empty = await Task.Run(() => PerformanceMonitorLite.Controls.ServerTab.SafeQueryAsync<int>(
            () => throw new InvalidOperationException("a real failure")));
        Assert.Empty(empty);
        Assert.Contains(AppLogger.DrainBufferedLines(), l => l.Contains("Trend query failed", StringComparison.Ordinal));
    }

    private void AssertLockIsFree()
    {
        /* A write lock is only granted when no reader holds the lock, so getting one proves the read gave its lock back. */
        using var writeLock = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(10));
    }
}
