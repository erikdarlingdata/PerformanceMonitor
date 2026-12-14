using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10673: a budgeted writer that polls for the store lock and the split read's gap between two holds. The split read lets go of its read
/// lock and asks for the next hold's well under a millisecond later, and a polling writer asks once every 50 ms and is not a waiting writer
/// as far as the lock knows, so it almost never lands in the gap. It then parks behind the next hold. The read yields to a polling writer
/// before each hold: the writer asks for the lock at once and the read waits until the writer holds it or parks.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static readonly TimeSpan PollingWriterBudget = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan PollingWriterHang = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The clock a writer's budget runs on, advanced only by the test. The writer's wait ends when this clock has moved its duration, or
    /// when the read raises the writer's wake. <see cref="Advance"/> moves it to each point the waiting writer is due, and waits for
    /// the writer to ask and wait again before it goes on, so the writer's asks fall at the same points of a hold on every run.
    /// </summary>
    private sealed class VirtualPollClock(Func<bool> writerPolling) : IWritePollClock
    {
        private readonly object _gate = new();
        private long _now;
        private long? _due;

        public long NowTicks()
        {
            lock (_gate) return _now;
        }

        public TimeSpan Since(long from) => Stopwatch.GetElapsedTime(from, NowTicks());

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
            lock (_gate)
            {
                _due = _now + (long)(duration.TotalSeconds * Stopwatch.Frequency);
                Monitor.PulseAll(_gate);
            }

            _ = wake.ContinueWith(_ => { lock (_gate) Monitor.PulseAll(_gate); }, TaskScheduler.Default);
            lock (_gate)
            {
                while (_now < _due && !wake.IsCompleted)
                {
                    if (!Monitor.Wait(_gate, PollingWriterHang)) throw new TimeoutException("the virtual clock was never advanced");
                }

                _due = null;
                Monitor.PulseAll(_gate);
            }
        }

        public bool IsWaiting
        {
            get { lock (_gate) return _due is not null; }
        }

        public void Advance(TimeSpan span)
        {
            var guard = Stopwatch.StartNew();
            lock (_gate)
            {
                var target = _now + (long)(span.TotalSeconds * Stopwatch.Frequency);
                while (_now < target)
                {
                    if (guard.Elapsed > PollingWriterHang) throw new TimeoutException("the writer neither waited nor left its poll");
                    if (_due is long due)
                    {
                        if (_now >= due)
                        {
                            /* The writer is waking: let it ask and wait again. */
                            Monitor.Wait(_gate, 1);
                            continue;
                        }

                        _now = Math.Min(target, due);
                        Monitor.PulseAll(_gate);
                        continue;
                    }

                    if (writerPolling())
                    {
                        /* Between two waits: the writer is asking. */
                        Monitor.Wait(_gate, 1);
                        continue;
                    }

                    _now = target;
                }
            }
        }
    }

    private sealed record PollingWriterOutcome(Exception? Failure, TimeSpan Waited, int ReadsWhenItHeldTheLock);

    /// <summary>
    /// The modelled case on a virtual clock. Three databases read in a hold each, 0.65 s, 2.33 s and 3.37 s. A writer with the 5 s
    /// budget starts polling just after the second hold starts. Returns what the writer saw, with the clock it waited on.
    /// </summary>
    private async Task<(PollingWriterOutcome? Writer, int Reads, DuckDbInitializer Store)> ReadThreeHoldsWithAWriterAsync(bool writerArrives)
    {
        var token = TestContext.Current.CancellationToken;
        var store = await NewStoreAsync();
        /* The shipped tail: the host starts every other initializer parked (#8490). */
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        /* The park tail is set by the shipped floor alone: a hold's wall-clock length, which a CI stall can stretch, is not noted, so it
           cannot lengthen the adaptive tail the virtual clock's writer parks for (#10673). */
        store.NotesNoMeasuredReadHoldForTests = true;
        var clock = new VirtualPollClock(() => store.PollingWriterCountForTests > 0);
        store.WritePollClockForTests = clock;
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", Scan(Now).ScanStart, token);

        var reads = 0;
        Func<PollingWriterOutcome>? writerResult = null;
        Thread? writer = null;
        /* The writer runs on the virtual clock, which does not move real time, so a thread-pool or GC stall of over 100 ms before it takes
           the lock would end the yield's real-time wait and let the read take another hold. The wait ends the moment the writer leaves its
           poll, so a bound of seconds costs nothing when it arrives (#10673). */
        var shippedYieldBound = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromSeconds(5);
        try
        {
            await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
                store, Context(Now), plan,
                (_, _) =>
                {
                    var hold = Interlocked.Increment(ref reads);
                    if (hold == 2 && writerArrives)
                    {
                        Exception? failure = null;
                        var waited = TimeSpan.Zero;
                        var readsWhenHeld = -1;
                        writer = new Thread(() =>
                        {
                            try
                            {
                                var started = clock.NowTicks();
                                using (store.AcquireWriteLock(PollingWriterBudget))
                                {
                                    waited = clock.Since(started);
                                    readsWhenHeld = Volatile.Read(ref reads);
                                }
                            }
                            catch (Exception ex)
                            {
                                failure = ex;
                            }
                        }) { IsBackground = true };
                        writer.Start();
                        TestWait.WaitUntil(
                            () => store.PollingWriterCountForTests > 0 && clock.IsWaiting, PollingWriterHang, TimeSpan.FromMilliseconds(1),
                            "the writer polling for the lock, waiting on its clock");
                        writerResult = () => new PollingWriterOutcome(failure, waited, readsWhenHeld);
                        clock.Advance(TimeSpan.FromMilliseconds(2_330));
                    }
                    else
                    {
                        clock.Advance(TimeSpan.FromMilliseconds(hold == 1 ? 650 : 3_370));
                    }

                    return Task.FromResult(new List<int>());
                },
                betweenReads: null, onlyDatabases: null, holdTarget: TimeSpan.Zero);
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shippedYieldBound;
            if (writer is not null) Assert.True(writer.Join(PollingWriterHang), "the writer neither got the lock nor gave up");
        }

        return (writerResult?.Invoke(), reads, store);
    }

    /// <summary>
    /// A writer that starts polling just after a short hold starts takes the lock before the next hold, inside its budget (the
    /// modelled case of #10673). Without the read's yield the writer polls through the short hold, finds the next hold's lock taken, parks
    /// behind it and gets the lock when that hold of 3.37 s ends, 5.70 s after it asked, past its 5 s budget.
    /// </summary>
    [Fact]
    public async Task APollingWriterThatArrivesJustAfterAShortHoldStarts_TakesTheLockBeforeTheNextHold_InsideItsBudget()
    {
        var (writer, reads, store) = await ReadThreeHoldsWithAWriterAsync(writerArrives: true);

        Assert.Equal(3, reads);
        Assert.NotNull(writer);
        Assert.True(writer.Failure is null, $"the writer did not get the lock within its budget: {writer.Failure}");
        Assert.True(
            writer.Waited <= PollingWriterBudget,
            $"the writer waited {writer.Waited.TotalMilliseconds:F0} ms for the lock, past its {PollingWriterBudget.TotalMilliseconds:F0} ms budget");
        Assert.True(writer.ReadsWhenItHeldTheLock == 2, $"the writer got the lock after {writer.ReadsWhenItHeldTheLock} holds started, not between the second and the third");
        Assert.Equal(1, store.PollingWriterYieldCountForTests);
    }

    /// <summary>With no writer polling the read waits for nothing between its holds.</summary>
    [Fact]
    public async Task ASplitReadWithNoPollingWriter_TakesItsHoldsWithNoWait()
    {
        var (writer, reads, store) = await ReadThreeHoldsWithAWriterAsync(writerArrives: false);

        Assert.Null(writer);
        Assert.Equal(3, reads);
        Assert.Equal(0, store.PollingWriterYieldCountForTests);
    }

    /// <summary>
    /// A budgeted writer held off by another reader's hold, polling for the lock with a long budget, and the other reader's hold: returns a
    /// function that lets the hold go, waits for the writer to finish and returns its failure. The writer is on a thread of its own, and so
    /// is the hold, because a read lock is exited by the thread that entered it.
    /// </summary>
    private static Func<Exception?> StartAPollingWriterBehindAnotherReader(DuckDbInitializer store)
    {
        var held = new ManualResetEventSlim(false);
        var release = new ManualResetEventSlim(false);
        var otherReader = new Thread(() =>
        {
            using (store.AcquireReadLock())
            {
                held.Set();
                release.Wait(PollingWriterHang);
            }
        }) { IsBackground = true };
        otherReader.Start();
        Assert.True(held.Wait(PollingWriterHang), "the other reader never took the read lock");
        Exception? failure = null;
        var writer = new Thread(() =>
        {
            try
            {
                using (store.AcquireWriteLock(TimeSpan.FromSeconds(30)))
                {
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        }) { IsBackground = true };
        writer.Start();
        TestWait.WaitUntil(() => store.PollingWriterCountForTests > 0, PollingWriterHang, TimeSpan.FromMilliseconds(1), "the writer polling for the lock");
        return () =>
        {
            release.Set();
            otherReader.Join(PollingWriterHang);
            Assert.True(writer.Join(PollingWriterHang), "the writer neither got the lock nor gave up");
            return failure;
        };
    }

    /// <summary>
    /// A writer held off by another reader's hold does not keep the read waiting for good: the wait ends at its cap, while the writer is
    /// still polling. The cap is set short for this test so it does not depend on the shipped 100 ms.
    /// </summary>
    [Fact]
    public async Task TheYield_EndsAtItsCap_WhileAnotherReaderHoldsTheLock_AndTheWriterStillPolls()
    {
        var store = await NewStoreAsync();
        /* The shipped tail: the host starts every other initializer parked (#8490), and a parked writer is not polling. */
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        var token = TestContext.Current.CancellationToken;
        var finish = StartAPollingWriterBehindAnotherReader(store);
        var shipped = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromMilliseconds(200);
        try
        {
            await store.YieldToPollingWriterAsync(token).WaitAsync(PollingWriterHang, token);
            Assert.Equal(1, store.PollingWriterYieldCountForTests);
            Assert.Equal(1, store.PollingWriterCountForTests);
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shipped;
            Assert.Null(finish());
        }
    }

    /// <summary>
    /// A cancelled token ends the wait at once, with the cap far off: the yield is waiting on a writer that another reader's hold keeps
    /// polling, and the token's cancellation is what ends it.
    /// </summary>
    [Fact]
    public async Task TheYield_EndsAtOnce_WhenItsTokenIsCancelled()
    {
        var store = await NewStoreAsync();
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        var finish = StartAPollingWriterBehindAnotherReader(store);
        var shipped = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromSeconds(30);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        try
        {
            var yielding = store.YieldToPollingWriterAsync(cts.Token);
            Assert.False(yielding.IsCompleted, "the yield returned with a writer polling and its cap 30 s off");
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => yielding.WaitAsync(PollingWriterHang));
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shipped;
            Assert.Null(finish());
        }
    }

    private sealed class FrozenPollClock : IWritePollClock
    {
        public long NowTicks() => 0;

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
        }
    }

    /// <summary>
    /// The writer's poll has ended and it has not yet queued for the lock, held there by the test: a read that yields then waits for the
    /// writer and does not return to take its next hold ahead of it. Before the park was counted from the poll's end, the yield saw no
    /// writer at that instant and returned at once (#10673).
    /// </summary>
    [Fact]
    public async Task TheYield_WaitsForAWriterBetweenItsPollAndItsQueue_AndEndsWhenTheWriterHoldsTheLock()
    {
        var store = await NewStoreAsync();
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        /* A clock that never moves: a budget no longer than the tail parks at its first failed ask, with no timing in the test. */
        store.WritePollClockForTests = new FrozenPollClock();
        var inHook = new ManualResetEventSlim(false);
        var leaveHook = new ManualResetEventSlim(false);
        store.WriterParkedForTests = () =>
        {
            inHook.Set();
            leaveHook.Wait(PollingWriterHang);
        };
        var held = new ManualResetEventSlim(false);
        var release = new ManualResetEventSlim(false);
        var otherReader = new Thread(() =>
        {
            using (store.AcquireReadLock())
            {
                held.Set();
                release.Wait(PollingWriterHang);
            }
        }) { IsBackground = true };
        otherReader.Start();
        Assert.True(held.Wait(PollingWriterHang), "the other reader never took the read lock");
        Exception? failure = null;
        var writer = new Thread(() =>
        {
            try
            {
                using (store.AcquireWriteLock(DuckDbInitializer.DefaultWriteLockParkTail))
                {
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        }) { IsBackground = true };
        writer.Start();
        var shipped = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromSeconds(30);
        try
        {
            Assert.True(inHook.Wait(PollingWriterHang), "the writer never reached its park");
            Assert.Equal(0, store.PollingWriterCountForTests);
            Assert.Equal(1, store.ParkedWriterCountForTests);

            var yielding = store.YieldToPollingWriterAsync(TestContext.Current.CancellationToken);
            Assert.False(yielding.IsCompleted, "the yield returned with a writer between its poll and its queue, and the read would take its next hold ahead of it");

            /* The lock is free before the writer queues, so it holds it as soon as it leaves the hook, and that ends the wait with the cap far off. */
            release.Set();
            Assert.True(otherReader.Join(PollingWriterHang), "the other reader never let go");
            leaveHook.Set();
            await yielding.WaitAsync(PollingWriterHang, TestContext.Current.CancellationToken);
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shipped;
            release.Set();
            leaveHook.Set();
            Assert.True(writer.Join(PollingWriterHang), "the writer neither got the lock nor gave up");
        }

        Assert.Null(failure);
    }
}
