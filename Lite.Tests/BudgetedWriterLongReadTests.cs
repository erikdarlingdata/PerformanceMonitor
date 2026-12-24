/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9196: a budgeted writer gets the store lock within its budget against readers that follow each other and hold the lock for
/// seconds, as one MCP client reading tool after tool does. The writer polls and never finds a gap, then parks for the tail of
/// its budget, and a parked writer waits out the read in flight. A tail shorter than that read timed the writer out. The tail now
/// follows the longest read hold the initializer has seen, and stays inside the #7256 rule that a writer polls first so a tab read
/// is not held at the door for the writer's whole budget. The times here are the issue's, at about a seventh of its scale.
/// </summary>
[Collection("timing")]
public sealed class BudgetedWriterLongReadTests : IDisposable
{
    /* The issue's reads held 1.3 to 2.6 s against a 5 s budget: here 400 ms reads against a 1 s budget. */
    private static readonly TimeSpan ReadHold = TimeSpan.FromMilliseconds(400);
    private static readonly TimeSpan WriterBudget = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan ShortTail = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan HangBackstop = TimeSpan.FromSeconds(10);

    private readonly string _tempDir;

    public BudgetedWriterLongReadTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private DuckDbInitializer NewInitializer(TimeSpan tail) =>
        new(Path.Combine(_tempDir, "test.duckdb")) { WriteLockParkTail = tail };

    private static void AssertNear(TimeSpan expected, TimeSpan actual) =>
        Assert.True((expected - actual).Duration() < TimeSpan.FromMilliseconds(1), $"expected {expected.TotalSeconds:0.###} s, got {actual.TotalSeconds:0.###} s");

    private static Thread StartThread(Action body)
    {
        var thread = new Thread(() => body()) { IsBackground = true };
        thread.Start();
        return thread;
    }

    [Fact]
    public void AWriterGetsTheLockWithinItsBudget_AgainstReadsThatFollowEachOtherAndEachHoldLongerThanTheTail()
    {
        using var initializer = NewInitializer(ShortTail);
        using var stop = new CancellationTokenSource();
        long started = 0;
        long finished = 0;

        /* One client reading back to back: each read takes the lock the moment the last one lets go. */
        var reader = StartThread(() =>
        {
            while (!stop.IsCancellationRequested)
            {
                using (initializer.AcquireReadLock())
                {
                    Interlocked.Increment(ref started);
                    TestWait.Elapse(ReadHold);
                }

                Interlocked.Increment(ref finished);
            }
        });

        TimeSpan waited = TimeSpan.Zero;
        Exception? failure = null;
        try
        {
            /* The reads before the writer asks are what the lock has to learn the read length from. */
            TestWait.WaitUntil(() => Volatile.Read(ref finished) >= 2, HangBackstop, TimeSpan.FromMilliseconds(5), "two reads finished");

            /* Ask at the start of a read: the park then falls in the middle of one that outlasts the writer's budget. */
            var seen = Volatile.Read(ref started);
            TestWait.WaitUntil(() => Volatile.Read(ref started) > seen, HangBackstop, TimeSpan.FromMilliseconds(1), "a read started");

            var writerStarted = Stopwatch.GetTimestamp();
            try
            {
                using (initializer.AcquireWriteLock(WriterBudget))
                {
                    waited = Stopwatch.GetElapsedTime(writerStarted);
                }
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        }
        finally
        {
            stop.Cancel();
            reader.Join(HangBackstop);
        }

        Assert.True(failure is null, $"the writer did not get the lock within its {WriterBudget.TotalMilliseconds:0} ms budget against back-to-back {ReadHold.TotalMilliseconds:0} ms reads: {failure}");
        Assert.True(waited < WriterBudget, $"the writer waited {waited.TotalMilliseconds:F0} ms");
    }

    [Fact]
    public void AWriterStillPollsFirst_AfterLongReadsHaveLengthenedItsTail_SoANewReaderIsNotHeldAtTheDoor()
    {
        using var initializer = NewInitializer(ShortTail);
        /* A read just inside the cap on the writer's budget was seen: the tail grows to its cap and no further. */
        initializer.RecordReadHold(TimeSpan.FromMilliseconds(700));

        var longReadHeld = new ManualResetEventSlim(false);
        var releaseLongRead = new ManualResetEventSlim(false);
        var longRead = StartThread(() =>
        {
            using (initializer.AcquireReadLock())
            {
                longReadHeld.Set();
                releaseLongRead.Wait(HangBackstop);
            }
        });

        Exception? writerFailure = null;
        Thread? writer = null;
        try
        {
            Assert.True(longReadHeld.Wait(HangBackstop), "the long read never took the read lock");
            writer = StartThread(() =>
            {
                try
                {
                    using (initializer.AcquireWriteLock(WriterBudget))
                    {
                    }
                }
                catch (Exception ex)
                {
                    writerFailure = ex;
                }
            });
            TestWait.WaitUntil(
                () => initializer.PollingWriterCountForTests + initializer.ParkedWriterCountForTests > 0,
                HangBackstop,
                TimeSpan.FromMilliseconds(1),
                "the writer reached the lock wait");

            Assert.Equal(0, initializer.ParkedWriterCountForTests);
            using var newRead = initializer.TryAcquireReadLock(TimeSpan.FromMilliseconds(100));
            Assert.True(newRead is not null, "a new reader was held at the door while the writer was still inside the polling part of its budget");
        }
        finally
        {
            releaseLongRead.Set();
            longRead.Join(HangBackstop);
        }

        Assert.True(writer!.Join(HangBackstop), "the writer neither got the lock nor gave up");
        Assert.True(writerFailure is null, $"the writer did not get the lock once the long read ended: {writerFailure}");
    }

    [Fact]
    public void TheTailFollowsTheLongestReadSeen_BetweenTheConfiguredTailAndTheShareOfTheBudgetItMayTake()
    {
        var budget = TimeSpan.FromSeconds(5);
        using var initializer = NewInitializer(TimeSpan.FromSeconds(1));

        AssertNear(TimeSpan.FromSeconds(1), initializer.EffectiveWriteLockParkTail(budget));

        initializer.RecordReadHold(TimeSpan.FromMilliseconds(300));
        AssertNear(TimeSpan.FromSeconds(1), initializer.EffectiveWriteLockParkTail(budget));

        initializer.RecordReadHold(TimeSpan.FromSeconds(2));
        AssertNear(TimeSpan.FromSeconds(2.5), initializer.EffectiveWriteLockParkTail(budget));

        initializer.RecordReadHold(TimeSpan.FromSeconds(1));
        AssertNear(TimeSpan.FromSeconds(2.5), initializer.EffectiveWriteLockParkTail(budget));

        /* A read longer than the cap (4 s of a 5 s budget) cannot be outwaited, so it leaves the tail where the 2 s read put it. */
        initializer.RecordReadHold(TimeSpan.FromSeconds(30));
        AssertNear(TimeSpan.FromSeconds(2.5), initializer.EffectiveWriteLockParkTail(budget));

        initializer.RecordReadHold(TimeSpan.FromSeconds(3.9));
        AssertNear(TimeSpan.FromSeconds(4), initializer.EffectiveWriteLockParkTail(budget));

        /* A tail no shorter than the budget parks at once, whatever was seen. */
        initializer.WriteLockParkTail = TimeSpan.FromMinutes(2);
        AssertNear(budget, initializer.EffectiveWriteLockParkTail(budget));
    }

    [Fact]
    public void AReadLongerThanTheMemoryIsForgotten_AndARealReadHoldIsWhatTheLockLearns()
    {
        using var initializer = NewInitializer(ShortTail);
        initializer.ReadHoldMemory = TimeSpan.FromMilliseconds(300);

        using (initializer.AcquireReadLock())
        {
            TestWait.Elapse(ReadHold);
        }

        Assert.True(
            initializer.EffectiveWriteLockParkTail(TimeSpan.FromSeconds(5)) >= ReadHold,
            "a read held for the length of the memory did not lengthen the tail");

        TestWait.Elapse(ReadHold);
        AssertNear(ShortTail, initializer.EffectiveWriteLockParkTail(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public void AReadLongerThanTheCapIsIgnored_SoShortReadsAfterItSizeTheTail()
    {
        var budget = TimeSpan.FromSeconds(5);
        using var initializer = NewInitializer(TimeSpan.FromSeconds(1));

        initializer.RecordReadHold(TimeSpan.FromMinutes(3));
        initializer.RecordReadHold(TimeSpan.FromSeconds(2));
        initializer.RecordReadHold(TimeSpan.FromSeconds(1.5));

        AssertNear(TimeSpan.FromSeconds(2.5), initializer.EffectiveWriteLockParkTail(budget));
        /* The cap is the writer's: against a 5 minute budget the 3 minute read fits inside it and counts. */
        AssertNear(TimeSpan.FromMinutes(3.75), initializer.EffectiveWriteLockParkTail(TimeSpan.FromMinutes(5)));
    }

    /// <summary>
    /// #9994: a budgeted writer that arrives at the start of a read hold longer than the part of its budget it polls for (more than
    /// 0.8 of the budget with the writers' default tail, as a 4.6 s hold is against the writers' 5 s) takes the lock when the hold
    /// ends, if the hold ends inside the budget. The writer polls until its tail and parks, and a parked writer takes the lock the moment
    /// the read lets go, whatever the tail was. The hold here ends once the writer has parked, so no clock decides the order: the
    /// writer raises <see cref="DuckDbInitializer.WriterParkedForTests"/> as it parks and the test waits on that, never on a sample of
    /// the park, which lasts only as long as the tail. The tail is the most of the writers' 5 s budget the adaptive tail may take (0.8
    /// of it), so the hold's release after the signal falls inside it however late the test thread runs, and the test waits for the
    /// polling part of the budget and never for the budget itself.
    /// </summary>
    [Fact]
    public void AWriterThatArrivesAtTheStartOfAHoldLongerThanItsPollingPart_TakesTheLockWhenTheHoldEndsInsideItsBudget()
    {
        var budget = TimeSpan.FromSeconds(5);
        using var initializer = NewInitializer(TimeSpan.FromSeconds(4));
        var parked = new ManualResetEventSlim(false);
        var writerEnded = new ManualResetEventSlim(false);
        initializer.WriterParkedForTests = parked.Set;

        var held = new ManualResetEventSlim(false);
        var release = new ManualResetEventSlim(false);
        var hold = StartThread(() =>
        {
            using (initializer.AcquireReadLock())
            {
                held.Set();
                release.Wait(HangBackstop);
            }
        });

        Exception? writerFailure = null;
        Thread? writer = null;
        var parkedBeforeTheHoldEnded = false;
        try
        {
            Assert.True(held.Wait(HangBackstop), "the hold never took the read lock");
            writer = StartThread(() =>
            {
                try
                {
                    using (initializer.AcquireWriteLock(budget))
                    {
                    }
                }
                catch (Exception ex)
                {
                    writerFailure = ex;
                }
                finally
                {
                    writerEnded.Set();
                }
            });
            parkedBeforeTheHoldEnded = parked.Wait(HangBackstop);

            /* The hold ends once the writer waits in the lock, or has given up: a writer that cannot take the lock after its park has
               tried, and failed, before the hold lets go. The class runs in the timing collection, which runs alone, so the lock's
               own count of waiting writers is this writer's. */
            TestWait.TryWaitUntil(() => DuckDbInitializer.WaitingWriteCountForTests > 0 || writerEnded.IsSet, HangBackstop, TimeSpan.FromMilliseconds(1));
        }
        finally
        {
            release.Set();
            hold.Join(HangBackstop);
        }

        Assert.True(parkedBeforeTheHoldEnded, "the writer never parked: the hold ended inside the part of the budget it polls for, which is not the case this pins");
        Assert.True(writer!.Join(HangBackstop), "the writer neither got the lock nor gave up");
        Assert.True(writerFailure is null, $"a writer that arrived at the start of a hold that outlasted its polling part did not get the lock when the hold ended inside its budget: {writerFailure}");
    }

    [Fact]
    public void AReadLongerThanTheCapAlone_LeavesTheConfiguredTail()
    {
        var budget = TimeSpan.FromSeconds(5);
        using var initializer = NewInitializer(TimeSpan.FromSeconds(1));

        initializer.RecordReadHold(TimeSpan.FromMinutes(3));

        AssertNear(TimeSpan.FromSeconds(1), initializer.EffectiveWriteLockParkTail(budget));
    }

    /* ── #13023: what a timed-out writer names, and the tail it parks for, on a clock that moves only when the writer waits ── */

    /// <summary>Moves by what the writer waits for, then runs the test's step on the writer's thread.</summary>
    private sealed class SteppedPollClock(Action? onWait = null) : IWritePollClock
    {
        private long _now;

        public TimeSpan Elapsed => Stopwatch.GetElapsedTime(0, _now);

        public long NowTicks() => _now;

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
            /* Rounded up, so the last wait before the park reaches it. */
            _now += (long)Math.Ceiling(duration.TotalSeconds * Stopwatch.Frequency) + 1;
            onWait?.Invoke();
        }
    }

    private static readonly TimeSpan VirtualBudget = TimeSpan.FromSeconds(5);

    /// <summary>A read hold that began <paramref name="ago"/> ago, in the registry only: the reader thread below is what keeps the writer out.</summary>
    private static long RegisterRead(string name, TimeSpan ago) => StoreLockHolders.Register(
        name, "HoldRow.cs", write: false, Stopwatch.GetTimestamp() - (long)(ago.TotalSeconds * Stopwatch.Frequency));

    /// <summary>Asks for the write lock behind a reader that holds it throughout, on the stepped clock, and returns the timeout.</summary>
    private static StoreLockTimeoutException TimeOutBehindAReader(DuckDbInitializer initializer, SteppedPollClock clock)
    {
        initializer.WritePollClockForTests = clock;
        using var held = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        var reader = StartThread(() =>
        {
            using (initializer.AcquireReadLock(holderMember: "Holding", holderFile: "HoldRow.cs"))
            {
                held.Set();
                release.Wait(HangBackstop);
            }
        });
        try
        {
            Assert.True(held.Wait(HangBackstop), "the reader never took the read lock");
            return Assert.Throws<StoreLockTimeoutException>(() => initializer.AcquireWriteLock(VirtualBudget));
        }
        finally
        {
            release.Set();
            reader.Join(HangBackstop);
        }
    }

    [Fact]
    public void ATimedOutWriter_NamesAHoldThatEndedDuringItsWait_BesideTheOneThatStillHolds_AndNoHoldFromOutsideTheWait()
    {
        using var initializer = NewInitializer(TimeSpan.Zero);
        StoreLockHolders.Unregister(RegisterRead("EndedBefore", TimeSpan.FromSeconds(40)));
        var gone = RegisterRead("EndedDuring", TimeSpan.FromSeconds(30));
        /* Stands for a reader the park kept out and the timeout let in: it begins after the wait is over. */
        var after = RegisterRead("BeganAfter", TimeSpan.FromHours(-1));
        StoreLockTimeoutException ex;
        try
        {
            ex = TimeOutBehindAReader(initializer, new SteppedPollClock(() => StoreLockHolders.Unregister(gone)));
        }
        finally
        {
            StoreLockHolders.Unregister(gone);
            StoreLockHolders.Unregister(after);
        }

        var ended = Assert.Single(ex.Holders, h => h.Name == "HoldRow.EndedDuring");
        Assert.True(ended.Held >= TimeSpan.FromSeconds(30), $"the ended hold was given {ended.Held}");
        var holding = Assert.Single(ex.Holders, h => h.Name == "HoldRow.Holding");
        Assert.DoesNotContain(ex.Holders, h => h.Name is "HoldRow.EndedBefore" or "HoldRow.BeganAfter");

        /* With the name and the figure taken out, the text still tells the one that let go from the one that holds. */
        static string State(StoreLockHolder h) =>
            Regex.Replace(StoreLockTimeoutException.FormatHolders([h]).Replace(h.Name, "", StringComparison.Ordinal), @"[\d.]+", "");
        Assert.NotEqual(State(holding), State(ended));
        Assert.Contains("HoldRow.EndedDuring", ex.Message, StringComparison.Ordinal);
        Assert.Contains("HoldRow.Holding", ex.Message, StringComparison.Ordinal);
    }

    /// <summary>The first holder is the one the dialogs blame, so it is the one that kept the writer out, not a longer one that let go at once.</summary>
    [Fact]
    public void ATimedOutWriter_NamesTheHoldThatCoveredItsWait_AheadOfALongerOneThatEndedAsItBegan()
    {
        using var initializer = NewInitializer(TimeSpan.Zero);
        var gone = RegisterRead("EndedAtOnce", TimeSpan.FromSeconds(60));
        StoreLockTimeoutException ex;
        try
        {
            ex = TimeOutBehindAReader(initializer, new SteppedPollClock(() => StoreLockHolders.Unregister(gone)));
        }
        finally
        {
            StoreLockHolders.Unregister(gone);
        }

        var mine = ex.Holders.Where(h => h.Name.StartsWith("HoldRow.", StringComparison.Ordinal)).ToList();
        Assert.Equal(["HoldRow.Holding", "HoldRow.EndedAtOnce"], mine.Select(h => h.Name));
        Assert.True(mine[1].Held >= TimeSpan.FromSeconds(60), $"the ended hold was given {mine[1].Held}, not its whole length");
    }

    [Fact]
    public void ATimedOutWriterBehindManyHolds_NamesTheLongest_AndCountsTheRest()
    {
        using var initializer = NewInitializer(TimeSpan.Zero);
        /* Released in this order, so the longest also covers most of the wait. */
        var seconds = new[] { 10, 20, 30, 40, 50, 60 };
        var ids = seconds.Select(s => RegisterRead($"Row{s}", TimeSpan.FromSeconds(s))).ToArray();
        StoreLockTimeoutException ex;
        try
        {
            ex = TimeOutBehindAReader(initializer, new SteppedPollClock(() => Array.ForEach(ids, StoreLockHolders.Unregister)));
        }
        finally
        {
            Array.ForEach(ids, StoreLockHolders.Unregister);
        }

        var longestFirst = seconds.OrderByDescending(s => s).Select(s => $"HoldRow.Row{s}").ToList();
        Assert.Equal(longestFirst, ex.Holders.Select(h => h.Name).Where(n => n.StartsWith("HoldRow.Row", StringComparison.Ordinal)));

        var named = longestFirst.Where(n => ex.Message.Contains(n, StringComparison.Ordinal)).ToList();
        Assert.InRange(named.Count, 1, longestFirst.Count - 1);
        Assert.Equal(longestFirst.Take(named.Count), named);
        var unnamed = ex.Holders.Count(h => !ex.Message.Contains(h.Name, StringComparison.Ordinal));
        Assert.Matches($@"\b{unnamed} more", ex.Message);
    }

    /// <summary>
    /// The row of holds that runs a 5 s budget out: a read that begins just before the park and outlasts the tail. A writer that has seen a
    /// 2 s read parks early enough to outwait the next one, however many short reads ended since.
    /// </summary>
    [Fact]
    public void AWriterParksInTimeToOutwaitALongReadItHasSeen_AfterABurstOfShortReads()
    {
        var longRead = TimeSpan.FromSeconds(2);
        using var initializer = NewInitializer(DuckDbInitializer.DefaultWriteLockParkTail);
        initializer.NotesNoMeasuredReadHoldForTests = true;
        initializer.RecordReadHold(longRead);
        for (var i = 0; i < 1_000; i++) initializer.RecordReadHold(TimeSpan.FromMilliseconds(5));

        var clock = new SteppedPollClock();
        TimeSpan? parkedAt = null;
        /* Ends the budget at the park, so the test does not wait out the tail. */
        initializer.WriterParkedForTests = () =>
        {
            parkedAt = clock.Elapsed;
            throw new OperationCanceledException();
        };
        initializer.WritePollClockForTests = clock;
        using var held = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        var reader = StartThread(() =>
        {
            using (initializer.AcquireReadLock())
            {
                held.Set();
                release.Wait(HangBackstop);
            }
        });
        try
        {
            Assert.True(held.Wait(HangBackstop), "the reader never took the read lock");
            Assert.Throws<OperationCanceledException>(() => initializer.AcquireWriteLock(VirtualBudget));
        }
        finally
        {
            release.Set();
            reader.Join(HangBackstop);
        }

        Assert.NotNull(parkedAt);
        Assert.True(parkedAt > TimeSpan.Zero, "the writer parked without polling first");
        Assert.True(VirtualBudget - parkedAt >= longRead, $"the writer parked {parkedAt.Value.TotalSeconds:0.##} s into its 5 s budget, too late to outwait a {longRead.TotalSeconds:0} s read that began just before");
    }
}
