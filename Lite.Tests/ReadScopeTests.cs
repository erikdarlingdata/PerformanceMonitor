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
using DuckDB.NET.Data;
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

        var run = coordinator.RequestAsync(RefreshScope.VisibleTab);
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

    /// <summary>#13834: a tab the user left has its watched-range read cancelled. The cancel reaches the caller, and is no failed read with a verdict and a warning.</summary>
    [Fact]
    public async Task ACancelledWatchedRangeRead_IsPassedOn()
    {
        using var left = new CancellationTokenSource();
        left.Cancel();
        ReadScope.Enter(left.Token);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            new LocalDataService(_duckDb).JudgeWatchedRangeAsync(ServerId, "wait_stats", DateTime.UtcNow.AddHours(-1), DateTime.UtcNow));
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
            await runner.RequestAsync(new[] { new ServerSummaryItem(), new ServerSummaryItem() });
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
        Assert.Null(empty);
        Assert.Contains(AppLogger.DrainBufferedLines(), l => l.Contains("Trend query failed", StringComparison.Ordinal));
    }

    /// <summary>
    /// A read that passes a token of its own keeps only that one: the scope it runs in is not what interrupts its statement. On the
    /// first review round's code the statement took the scope as well, so cancelling the pass's scope stopped a read that had its own
    /// token and had not been cancelled.
    /// </summary>
    [Fact]
    public async Task ARead_WithItsOwnToken_InACancelledScope_IsNotInterrupted_ButItsOwnTokenStillStopsIt()
    {
        var slow = new LocalDataService(_duckDb) { CollectionHealthSqlOverride = NeverFinishesSql };
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        slow.CommandCreated = () => started.TrySetResult();
        using var scope = new CancellationTokenSource();
        using var own = new CancellationTokenSource();

        var read = Task.Run(async () =>
        {
            ReadScope.Enter(scope.Token);
            return await slow.GetCollectionHealthAsync(ServerId, cancellationToken: own.Token);
        });
        await started.Task.WaitAsync(Bound);
        await Task.Delay(500);

        await scope.CancelAsync();
        await Task.Delay(1000);
        Assert.False(read.IsCompleted, "the scope's cancel must not interrupt a read that passed its own token");

        await own.CancelAsync();
        var finished = await Task.WhenAny(read, Task.Delay(Bound));
        Assert.Same(read, finished);
        Assert.NotNull(await Record.ExceptionAsync(() => read));
        AssertLockIsFree();
    }

    /// <summary>
    /// An <c>async void</c> handler a pass raises synchronously (the slicer strip's carried selection) starts in the pass's scope. When
    /// the pass is superseded its read is cancelled, and that cancel must not leave the handler: an exception out of an
    /// <c>async void</c> method is posted to the dispatcher, which shows the app's error dialog. The handlers here have the shape of
    /// the tab's, a posted exception is recorded by the context the handler started on, and nothing may be posted.
    /// </summary>
    [Fact]
    public async Task AnAsyncVoidHandler_StartedInAScope_WhoseReadIsCancelled_PostsNothingToTheDispatcher()
    {
        using var scope = new CancellationTokenSource();
        var context = new RecordingContext();
        var handlerDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var logged = new List<Exception>();

        async void Handler()
        {
            await ReadScope.RunHandlerAsync(async () =>
            {
                try
                {
                    await Task.Delay(Timeout.Infinite, ReadScope.Current);
                }
                finally
                {
                    handlerDone.TrySetResult();
                }
            }, logged.Add);
        }

        await Task.Run(() =>
        {
            var previous = SynchronizationContext.Current;
            SynchronizationContext.SetSynchronizationContext(context);
            try
            {
                ReadScope.Enter(scope.Token);
                Handler();
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(previous);
            }
        });
        await scope.CancelAsync();
        await handlerDone.Task.WaitAsync(Bound);
        await Task.Delay(200);

        Assert.Empty(context.Posted);
        Assert.Empty(logged);
    }

    /// <summary>The harness above sees an escape: a handler that lets the cancel through the old filtered catch posts it to the context.</summary>
    [Fact]
    public async Task AnAsyncVoidHandler_WithTheFilteredCatchOnly_PostsTheCancelToTheDispatcher()
    {
        using var scope = new CancellationTokenSource();
        var context = new RecordingContext();
        var handlerDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async void Handler()
        {
            try
            {
                await Task.Delay(Timeout.Infinite, ReadScope.Current);
            }
            catch (Exception) when (!ReadScope.IsCancelled)
            {
            }
            finally
            {
                handlerDone.TrySetResult();
            }
        }

        await Task.Run(() =>
        {
            var previous = SynchronizationContext.Current;
            SynchronizationContext.SetSynchronizationContext(context);
            try
            {
                ReadScope.Enter(scope.Token);
                Handler();
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(previous);
            }
        });
        await scope.CancelAsync();
        await handlerDone.Task.WaitAsync(Bound);
        await Task.Delay(200);

        Assert.Single(context.Posted);
        Assert.IsAssignableFrom<OperationCanceledException>(context.Posted[0]);
    }

    /// <summary>A context that records what an <c>async void</c> method posts instead of running it.</summary>
    private sealed class RecordingContext : SynchronizationContext
    {
        private readonly object _gate = new();
        private readonly List<Exception> _posted = new();

        public IReadOnlyList<Exception> Posted
        {
            get { lock (_gate) { return _posted.ToList(); } }
        }

        public override void Post(SendOrPostCallback d, object? state)
        {
            try
            {
                d(state);
            }
            catch (Exception ex)
            {
                lock (_gate) { _posted.Add(ex); }
            }
        }
    }

    /// <summary>#13933: a scope stopped between two statements of a read creates no second command, so the second statement never runs.</summary>
    [Fact]
    public async Task AStopBetweenTwoStatements_CreatesNoSecondCommand()
    {
        using var scope = new CancellationTokenSource();
        using (var connection = await OpenOwnAsync(scope.Token))
        {
            using (var first = connection.CreateCommand())
            {
                first.CommandText = "SELECT 1";
                Assert.Equal(1, Convert.ToInt32(first.ExecuteScalar()));
            }

            await scope.CancelAsync();
            Assert.ThrowsAny<OperationCanceledException>(() => { using var second = connection.CreateCommand(); });
        }
    }

    /// <summary>
    /// #13933: a stop that arrives before the command's statement starts still ends the statement, and nothing on the connection is
    /// interrupted once the command is disposed. The stop comes well before the start, as when the statement waits for something first.
    /// </summary>
    [Fact]
    public async Task AStopBeforeTheStatementStarts_EndsIt_AndTheDisposedCommandInterruptsNothingLater()
    {
        using var scope = new CancellationTokenSource();
        using (var connection = await OpenOwnAsync(scope.Token))
        {
            using (var command = connection.CreateCommand())
            {
                command.CommandText = "SELECT sum(a.range * b.range) FROM range(1000000) a, range(1000000) b";
                await scope.CancelAsync();
                await Task.Delay(300);

                var statement = Task.Run(() => command.ExecuteScalar());
                var ended = await Task.WhenAny(statement, Task.Delay(Bound)) == statement;
                if (!ended)
                {
                    command.Cancel();
                }

                Assert.NotNull(await Record.ExceptionAsync(() => statement.WaitAsync(Bound)));
                Assert.True(ended, "the statement ran on after the stop");
            }

            using var later = connection.Connection.CreateCommand();
            later.CommandText = "SELECT count(*) FROM range(15000) a, range(15000) b WHERE a.range <> b.range";
            Assert.Equal(15000L * 14999L, Convert.ToInt64(await Task.Run(() => later.ExecuteScalar())));
        }
    }

    /// <summary>#13933: the Query Store trend read creates its large command first and runs small statements before it. A stop at the last of
    /// them reaches the caller, not an answer.</summary>
    [Fact]
    public async Task AStopAtTheQueryStoreTrendsLastSmallStatement_ReachesTheCaller()
    {
        var service = new LocalDataService(_duckDb);
        Task<List<QueryTrendPoint>> ReadAsync() => service.GetQueryStoreDurationTrendAsync(ServerId, hoursBack: 24);

        /* The first read fills the caches, so the second one counts the commands the third will create. */
        await ReadAsync();
        var commands = 0;
        service.CommandCreated = () => commands++;
        await ReadAsync();
        var last = commands;
        Assert.True(last > 1, $"the read creates {last} commands");

        using var scope = new CancellationTokenSource();
        commands = 0;
        service.CommandCreated = () =>
        {
            if (++commands == last)
            {
                scope.Cancel();
            }
        };
        var failure = await Record.ExceptionAsync(() => Task.Run(async () =>
        {
            ReadScope.Enter(scope.Token);
            await ReadAsync();
        }));

        Assert.True(scope.IsCancellationRequested, "the read reached its last command");
        Assert.IsAssignableFrom<OperationCanceledException>(failure);
        AssertLockIsFree();
    }

    /// <summary>A connection with no store lock: the lock belongs to the thread that took it, and these tests await while the connection is open.</summary>
    private static async Task<LockedConnection> OpenOwnAsync(CancellationToken scope)
    {
        var connection = new DuckDBConnection("Data Source=:memory:");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return new LockedConnection(connection, new NoLock(), scope: scope);
    }

    private sealed class NoLock : IDisposable
    {
        public void Dispose()
        {
        }
    }

    private void AssertLockIsFree()
    {
        /* A write lock is only granted when no reader holds the lock, so getting one proves the read gave its lock back. */
        using var writeLock = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(10));
    }
}
