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
    private sealed class VirtualPollClock(Func<bool> writerPolling) : DuckDbInitializer.IWritePollClock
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
    /// A writer held off by another reader's hold does not keep the read waiting for good: the wait ends after the poll's two
    /// intervals, while the writer is still polling.
    /// </summary>
    [Fact]
    public async Task TheYield_EndsWhileAnotherReaderHoldsTheLock_AndTheWriterStillPolls()
    {
        var store = await NewStoreAsync();
        /* The shipped tail: the host starts every other initializer parked (#8490), and a parked writer is not polling. */
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        var token = TestContext.Current.CancellationToken;
        /* Held on a thread of its own: a read lock is exited by the thread that entered it. */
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
        try
        {
            TestWait.WaitUntil(() => store.PollingWriterCountForTests > 0, PollingWriterHang, TimeSpan.FromMilliseconds(1), "the writer polling for the lock");

            await store.YieldToPollingWriterAsync(token).WaitAsync(PollingWriterHang, token);
            Assert.Equal(1, store.PollingWriterYieldCountForTests);
            Assert.Equal(1, store.PollingWriterCountForTests);
        }
        finally
        {
            release.Set();
            otherReader.Join(PollingWriterHang);
            Assert.True(writer.Join(PollingWriterHang), "the writer neither got the lock nor gave up");
        }

        Assert.Null(failure);
    }
}
