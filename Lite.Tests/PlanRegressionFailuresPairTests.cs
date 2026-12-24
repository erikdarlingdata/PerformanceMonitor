/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;
using Xunit.v3;

namespace Lite.Tests;

/// <summary>
/// #9994: the failures of a compare's two windows are read in one scan, beside the cost read. Each window's rows are the
/// rows its own read returns, whatever the other window holds: a failure in both windows, in only one of them, in neither, an
/// interval whose newest snapshot was collected after the first window's end, a query whose baseline exists only in the second
/// window, and a secondary-replica scope.
///
/// <para>The class runs alone (<see cref="StoreLockRendezvousCollection"/>): one of its tests keeps the cost read's hold and the failures
/// read's hold of the process-wide store lock open at once, each waiting for the other, and a writer another class queues between the
/// two acquisitions would keep the second hold from ever opening.</para>
/// </summary>
[Collection(StoreLockRendezvousCollection.Name)]
public sealed class PlanRegressionFailuresPairTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 99942;
    private const string ServerName = "FailPairSrv";

    private static readonly DateTime SecondEnd =
        DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static readonly DateTime FirstEnd = SecondEnd.AddHours(-3);

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;
    private long _nextInterval = 1;

    public PlanRegressionFailuresPairTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    /// <summary>
    /// The runner's own record of this test's collection says it runs alone (no attribute is read), so a class that leaves
    /// <see cref="StoreLockRendezvousCollection"/> fails here whatever else stays in the collection.
    /// </summary>
    [Fact]
    public void TheClass_RunsInACollectionThatRunsAlone()
    {
        var test = Assert.IsAssignableFrom<IXunitTest>(TestContext.Current.Test);

        Assert.True(test.TestCase.TestCollection.DisableParallelization, "the class runs beside other classes: a foreign writer can be queued between the two holds a test keeps open");
    }

    private static AnalysisContext Window(DateTime end, IReadOnlySet<string>? secondaries = null) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-1),
        TimeRangeEnd = end,
        SecondaryReplicaDatabases = secondaries,
    };

    /// <summary>The two windows' rows from their own reads, and from the one read of both.</summary>
    private async Task<(
        List<PlanRegressionFailureRule.Failure> FirstOwn, List<PlanRegressionFailureRule.Failure> SecondOwn,
        List<PlanRegressionFailureRule.Failure> FirstMerged, List<PlanRegressionFailureRule.Failure> SecondMerged)> ReadAsync(IReadOnlySet<string>? secondaries = null)
    {
        var token = TestContext.Current.CancellationToken;
        var first = Window(FirstEnd, secondaries);
        var second = Window(SecondEnd, secondaries);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", FirstEnd.AddHours(-1).AddDays(-14), token);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var firstOwn = await DuckDbFactCollector.ReadPlanRegressionFailuresAsync(connection, first, plan);
        var secondOwn = await DuckDbFactCollector.ReadPlanRegressionFailuresAsync(connection, second, plan);
        var (firstMerged, secondMerged) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan);
        return (firstOwn, secondOwn, firstMerged, secondMerged);
    }

    [Fact]
    public async Task TheOneReadOfBothWindows_ReturnsEachWindowsOwnRows_ForFailuresInOneWindowOrBothOrNeither()
    {
        /* Both windows: Q1 times out in the recent day of each, with a newer snapshot of another interval that only the second window holds. */
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 1, 7, lastExecution: FirstEnd.AddHours(-1), collected: FirstEnd.AddHours(1));
        /* Only the second window: Q2's errors were collected after the first window's end. */
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        /* Only the first window: Q3 has no baseline there, and a heavy one in the second window, collected after the first's end. */
        await SeedAsync("Aborted", "FailDb1", 3, 10, lastExecution: FirstEnd.AddHours(-5), collected: FirstEnd.AddHours(-4));
        await SeedAsync("Aborted", "FailDb1", 3, 5000, lastExecution: SecondEnd.AddDays(-5), collected: FirstEnd.AddHours(1));
        /* The same interval in two snapshots: the first window holds the older, the second the newer. */
        var interval = _nextInterval++;
        await SeedAsync("Exception", "FailDb2", 4, 4, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2), interval: interval);
        await SeedAsync("Exception", "FailDb2", 4, 9, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(1), interval: interval);
        /* Below the minimum in both windows, and a Regular run that is no failure at all. */
        await SeedAsync("Aborted", "FailDb2", 5, 2, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Regular", "FailDb2", 6, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();

        /* Not vacuous: the windows differ, and each holds rows. */
        Assert.NotEmpty(firstOwn);
        Assert.NotEmpty(secondOwn);
        Assert.NotEqual(firstOwn, secondOwn);
        Assert.Equal([1L, 3L, 4L], firstOwn.Select(f => f.QueryId).Order());
        Assert.Equal([1L, 2L, 4L], secondOwn.Select(f => f.QueryId).Order());
        Assert.Equal(firstOwn, firstMerged);
        Assert.Equal(secondOwn, secondMerged);
    }

    [Fact]
    public async Task TheOneReadOfBothWindows_ReturnsNothing_WhenNeitherWindowHasAFailure()
    {
        await SeedAsync("Regular", "FailDb1", 1, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 2, 2, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();

        Assert.Empty(firstOwn);
        Assert.Empty(secondOwn);
        Assert.Empty(firstMerged);
        Assert.Empty(secondMerged);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheOneReadOfBothWindows_ReturnsTheRowsOfTheOneWindowThatHasAFailure(bool inTheFirstWindow)
    {
        await SeedAsync("Aborted", "FailDb1", 1, 8,
            lastExecution: inTheFirstWindow ? FirstEnd.AddHours(-2) : SecondEnd.AddHours(-2),
            collected: inTheFirstWindow ? FirstEnd.AddHours(-2) : SecondEnd.AddHours(-1));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();

        /* A failure of the first window is collected before its end, so the second window holds it too. */
        Assert.Equal(inTheFirstWindow, firstOwn.Count == 1);
        Assert.Single(secondOwn);
        Assert.Equal(firstOwn, firstMerged);
        Assert.Equal(secondOwn, secondMerged);
    }

    [Fact]
    public async Task TheOneReadOfBothWindows_SkipsTheSecondaryReplicaDatabases_AsTheOwnReadsDo()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb2", 2, 10, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Exception", "FailDb3", 3, 10, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));

        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync(new HashSet<string> { "FailDb2", "FailDb3" });

        Assert.Equal([1L], firstOwn.Select(f => f.QueryId));
        Assert.Equal([1L], secondOwn.Select(f => f.QueryId));
        Assert.Equal(firstOwn, firstMerged);
        Assert.Equal(secondOwn, secondMerged);
    }

    /// <summary>
    /// A compare's windows take their failures from the one read: each window's PLAN_REGRESSION fact is the fact the window's own pass
    /// builds from its own read. With the two-window cost read on, the one read runs once, beside the cost read, and no window reads
    /// its own. With it off, each window reads its own and the facts are the same.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACompare_HandsEachWindowItsOwnFailures_FromTheOneRead(bool pairCostReads)
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 1, 7, lastExecution: FirstEnd.AddHours(-1), collected: FirstEnd.AddHours(1));
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        /* A Regular query with two plans, so the two-window cost read has a database to hold the store for. */
        await SeedTwoPlansAsync();

        var own = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var firstOwn = Assert.Single(await own.CollectFactsAsync(Window(FirstEnd)), f => f.Key == "PLAN_REGRESSION");
        var secondOwn = Assert.Single(await own.CollectFactsAsync(Window(SecondEnd)), f => f.Key == "PLAN_REGRESSION");

        var paired = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var (firstFacts, secondFacts) = await paired.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads);
        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");

        Assert.NotEqual(firstOwn.Metadata, secondOwn.Metadata);
        Assert.Equal(firstOwn.Value, firstPaired.Value);
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Value, secondPaired.Value);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);

        Assert.Equal(pairCostReads ? 1 : 0, paired.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(pairCostReads ? 0 : 2, paired.PlanRegressionFailureOwnReadsForTests);
    }

    /// <summary>
    /// The one failures read and the cost read's first hold have the store's read lock at the same time. Each hold waits inside itself
    /// for the other to be open, so a failures read that ran before the cost read's hold, or after it, never meets that hold: the wait
    /// ends without the other side and the test fails on it. The read count is still one, and no window reads its own. Two holds of
    /// the plan regression reads are the most open at once.
    /// </summary>
    [Fact]
    public async Task TheOneFailuresRead_HoldsTheStoreAtTheSameTimeAsTheCostReadsHold()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        /* A Regular query with two plans, so the two-window cost read has a database to hold the store for. */
        await SeedTwoPlansAsync();

        using var holds = WatchPlanRegressionHolds();
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var costHoldOpen = new System.Threading.ManualResetEventSlim();
        using var failuresHoldOpen = new System.Threading.ManualResetEventSlim();
        var otherSideMet = new List<bool>();
        collector.InPlanRegressionComparePairHoldForTests = () =>
        {
            costHoldOpen.Set();
            var met = failuresHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (otherSideMet) otherSideMet.Add(met);
        };
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            var met = costHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (otherSideMet) otherSideMet.Add(met);
        };

        await collector.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);

        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, collector.PlanRegressionFailureOwnReadsForTests);
        Assert.Equal(2, otherSideMet.Count);
        Assert.All(otherSideMet, met => Assert.True(met, "a hold ended its wait without the other read's hold open"));
        Assert.Equal(2, holds.Peak);
    }

    /// <summary>
    /// The read holds of the plan regression reads, counted from here: the name each hold is registered under is the file and member
    /// that took it, and the plan regression reads are the ones whose member says so. The collection this class sits in runs alone, so
    /// no hold of another class is open, and the other collectors of a pass, whose members say otherwise, are not counted.
    /// </summary>
    private static StoreLockHolders.ReadHoldWatch WatchPlanRegressionHolds() =>
        StoreLockHolders.WatchReadHoldsForTests(name =>
            name.StartsWith("DuckDbFactCollector.", StringComparison.Ordinal) && name.Contains("PlanRegression", StringComparison.Ordinal));

    /// <summary>The compare's two windows, both under one pass token as a pass's contexts are.</summary>
    private static (AnalysisContext First, AnalysisContext Second) WindowsUnder(System.Threading.CancellationToken pass)
    {
        var first = Window(FirstEnd);
        first.CancellationToken = pass;
        var second = Window(SecondEnd);
        second.CancellationToken = pass;
        return (first, second);
    }

    /// <summary>
    /// What the two-window cost read of a compare ends with: the value it returns or the exception it throws, and a sentence for a
    /// failed assertion.
    /// </summary>
    private static async Task<(Exception? Thrown, string Ended)> EndOfTheCompareAsync(DuckDbFactCollector collector, AnalysisContext first, AnalysisContext second)
    {
        var call = collector.ReadPlanRegressionCostForBothAsync(first, second, new DuckDbFactCollector.CompareOverlap(first));
        var thrown = await Record.ExceptionAsync(() => call);
        return (thrown, thrown is null ? $"returned {await call}" : $"threw {thrown.GetType().Name}: {thrown.Message}");
    }

    /// <summary>
    /// The end of a failures read's hold that ends with the pass token fired: the token fires on a pool thread, and the hold waits for it
    /// to report cancelled and ends with the abandonment. A token's callbacks run on the thread that fires it, and the compare's wait on
    /// the failures read, with the rest of the test after it, continue in them. Fired inside the hold they would run on the failures
    /// read's own thread while it holds the store's lock and the compare's gate, and a wait of the test, or of the next one, would wait
    /// on that thread for the lock and the gate it holds.
    /// </summary>
    private static void FireThePassTokenOutsideTheHold(System.Threading.CancellationTokenSource pass)
    {
        /* A thread of its own: a busy thread pool can start a queued task later than HangGuard, and the read then completes. */
        new System.Threading.Thread(pass.Cancel) { IsBackground = true }.Start();
        SpinWait.SpinUntil(() => pass.IsCancellationRequested, HangGuard);
        pass.Token.ThrowIfCancellationRequested();
    }

    /// <summary>
    /// A cost read that fails with a fault of its own after the pass token has fired, while the failures read beside it is abandoned
    /// by that token. The call does not return false under a fired token: it lets the failures read's abandonment through, as every
    /// other catch of the fact collector does. The cost read fails before it takes its lock, so what it ends with is its own fault.
    /// </summary>
    [Fact]
    public async Task ACostReadThatFaultsAfterThePassTokenFired_LetsTheFailuresReadsAbandonmentThrough_NeverReturnsFalse()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedTwoPlansAsync();

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresHoldOpen = new System.Threading.ManualResetEventSlim();
        using var passFired = new System.Threading.ManualResetEventSlim();
        using var failuresHookEnded = new System.Threading.ManualResetEventSlim();
        var met = new List<bool>();
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            var fired = passFired.Wait(TimeSpan.FromSeconds(30));
            lock (met) met.Add(fired);
            failuresHookEnded.Set();
            pass.Token.ThrowIfCancellationRequested();
        };
        collector.ComparePairReadInFlightForTests = () =>
        {
            var open = failuresHoldOpen.Wait(TimeSpan.FromSeconds(30));
            lock (met) met.Add(open);
            pass.Cancel();
            passFired.Set();
            throw new InvalidOperationException("the cost read failed");
        };

        var (thrown, ended) = await EndOfTheCompareAsync(collector, first, second);

        /* A call under a fired token does not wait for the failures read, so the test waits for its hold to have ended. */
        Assert.True(failuresHookEnded.Wait(HangGuard), "the failures read never ended its hold");
        Assert.All(met, ok => Assert.True(ok, "a read waited for the other without it arriving"));
        Assert.Equal(2, met.Count);
        Assert.True(thrown is OperationCanceledException, $"the call {ended} under a fired pass token");
        /* The gate is let go when the failures read has ended, not when the call has: the next compare's read waits for it and then reads. */
        var next = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await next.ReadPlanRegressionCostForBothAsync(Window(FirstEnd), Window(SecondEnd)).WaitAsync(HangGuard), "the call left the store's gate taken");
        Assert.True(next.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>The bound on a wait that only stops a stuck test: it never decides what a test finds.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>
    /// A call whose pass token fires while the failures read beside the cost read still holds the store ends at once, with the
    /// abandonment, and does not wait for that read. The test holds the failures read inside its hold, as a statement that runs long
    /// is held, and lets it go only after the call has ended: the call ends because the token fired, not because the read did. The
    /// gate stays taken while that read holds the store, so a compare that starts then waits at the gate and never opens its two holds
    /// beside the abandoned read's: three holds are never open at once. The read then ends with the abandonment too, lets go of its
    /// hold, and the gate with it, and the waiting compare reads both windows.
    /// </summary>
    [Fact]
    public async Task ACallWhoseTokenFires_EndsWithoutWaitingForTheFailuresReadBesideIt_WhichKeepsTheGateUntilItLetsGoOfItsHold()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedTwoPlansAsync();

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresHoldOpen = new System.Threading.ManualResetEventSlim();
        using var releaseFailuresRead = new System.Threading.ManualResetEventSlim();
        using var holds = WatchPlanRegressionHolds();
        var next = new Compare(_duckDb, "compare that starts while the abandoned read holds the store");
        using var nextParkedAtTheGate = new ManualResetEventSlim();
        next.Collector.ComparePairReadWaitsForGateForTests = nextParkedAtTheGate.Set;
        next.HoldBothUntilEachMeetsTheOther();
        var nextArrived = -1;
        collector.InPlanRegressionFailuresPairHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            releaseFailuresRead.Wait(HangGuard);
        };
        collector.ComparePairReadInFlightForTests = () =>
        {
            /* The cost read, holding no lock, is abandoned once the failures read holds the store. */
            failuresHoldOpen.Wait(HangGuard);
            pass.Cancel();
            pass.Token.ThrowIfCancellationRequested();
        };

        var call = collector.ReadPlanRegressionCostForBothAsync(first, second, new DuckDbFactCollector.CompareOverlap(first));
        Exception? thrown;
        try
        {
            var ended = await Task.WhenAny(call, Task.Delay(HangGuard));
            Assert.True(ReferenceEquals(call, ended), "the call waited for the failures read, which is held until the call has ended");
            thrown = await Record.ExceptionAsync(() => call);

            /* A second compare starts while the abandoned call's failures read still holds the store: it either waits at the gate or
               opens both its holds. */
            next.Start();
            nextArrived = WaitHandle.WaitAny([nextParkedAtTheGate.WaitHandle, next.BothHoldsOpen.WaitHandle], HangGuard);
        }
        finally
        {
            releaseFailuresRead.Set();
        }

        Assert.True(thrown is OperationCanceledException, $"the call {(thrown is null ? "returned" : "threw " + thrown.GetType().Name)} under a fired pass token");
        Assert.True(await next.Result.WaitAsync(HangGuard), "the compare that started during the abandoned read did not read both windows");
        /* The abandoned call kept the gate while its failures read held the store, so the next compare's two holds opened after that
           read let go: the most holds open at once is the two one compare has. */
        Assert.True(holds.Peak <= 2, $"{holds.Peak} holds of the plan regression reads were open at once");
        Assert.Equal(0, nextArrived);
        Assert.True(nextParkedAtTheGate.IsSet, "the compare that started during the abandoned read did not wait at the gate");
        Assert.True(next.Collector.ComparePairReadGateIsFreeForTests);

        /* The released read meets the fired token and lets go: a write lock is had once no read holds the store, and no statement ran. */
        using (_duckDb.AcquireWriteLock(HangGuard)) { }
        Assert.Equal(0, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(1, next.Collector.PlanRegressionFailurePairReadsForTests);
    }

    /// <summary>
    /// A cost read that fails with a fault of its own while the pass token has not fired: the call returns false only once the failures
    /// read beside it has ended, so no read of a call that is not abandoned outlives it. The failures read is held until the cost read
    /// has failed.
    /// </summary>
    [Fact]
    public async Task ACostReadThatFailsWithItsOwnFault_EndsOnlyWhenTheFailuresReadBesideItHasEnded()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedTwoPlansAsync();

        var first = Window(FirstEnd);
        var second = Window(SecondEnd);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var costFailed = new System.Threading.ManualResetEventSlim();
        var heldUntilTheCostReadFailed = false;
        collector.InPlanRegressionFailuresPairHoldForTests = () => heldUntilTheCostReadFailed = costFailed.Wait(HangGuard);
        collector.ComparePairReadInFlightForTests = () =>
        {
            costFailed.Set();
            throw new InvalidOperationException("the cost read failed");
        };

        var (thrown, ended) = await EndOfTheCompareAsync(collector, first, second);

        Assert.True(heldUntilTheCostReadFailed, "the failures read was not held until the cost read failed");
        Assert.True(thrown is null && ended == "returned False", $"the call {ended}, not false");
        /* The failures read had read its rows and counted itself when the call ended. */
        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);
        Assert.True(collector.ComparePairReadGateIsFreeForTests, "a cost read that failed left the store's gate taken");
    }

    /// <summary>
    /// A cost read that ends normally, its rows kept, while the pass token fires inside the failures read's hold. The failures read is
    /// abandoned, and the call lets that abandonment through instead of returning true under a fired token. The failures read asks
    /// for its lock only after the cost read has kept its rows, so it never holds the lock while the cost read still needs one: the
    /// order of the two reads does not depend on what another test class's writer does with the process's one store lock.
    /// </summary>
    [Fact]
    public async Task ACostReadThatEndsNormally_LetsTheFailuresReadsAbandonmentThrough_NeverReturnsTrue()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedTwoPlansAsync();

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var costKeptEvent = new System.Threading.ManualResetEventSlim();
        var costKept = false;
        collector.AfterComparePairCostKeptForTests = costKeptEvent.Set;
        collector.BeforePlanRegressionFailuresPairHoldForTests = () => costKept = costKeptEvent.Wait(HangGuard);
        collector.InPlanRegressionFailuresPairHoldForTests = () => FireThePassTokenOutsideTheHold(pass);

        var (thrown, ended) = await EndOfTheCompareAsync(collector, first, second);

        Assert.True(costKept, "the cost read never kept its rows");
        Assert.True(thrown is OperationCanceledException, $"the call {ended} under a fired pass token");
        Assert.Equal(0, collector.PlanRegressionFailurePairReadsForTests);
    }

    /// <summary>Failures in both windows and in one of them, and a Regular query with two plans so the two-window cost read has a database to hold the store for.</summary>
    private async Task SeedTheCompareAsync()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 1, 7, lastExecution: FirstEnd.AddHours(-1), collected: FirstEnd.AddHours(1));
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        await SeedTwoPlansAsync();
    }

    /// <summary>The PLAN_REGRESSION fact of each window as the window's own pass builds it, each from a read of its own.</summary>
    private async Task<(Fact First, Fact Second)> OwnFactsAsync()
    {
        var own = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var first = Assert.Single(await own.CollectFactsAsync(Window(FirstEnd)), f => f.Key == "PLAN_REGRESSION");
        var second = Assert.Single(await own.CollectFactsAsync(Window(SecondEnd)), f => f.Key == "PLAN_REGRESSION");
        Assert.NotEqual(first.Metadata, second.Metadata);
        return (first, second);
    }

    /// <summary>One window as an on-demand pass reads it: the families of the pass run beside each other, and so does the window's failures read with its cost read (#11246).</summary>
    private static AnalysisContext OnDemandWindow(DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-1),
        TimeRangeEnd = end,
        FamilyParallelism = DuckDbFactCollector.MaxFamilyParallelism,
    };

    /// <summary>
    /// #11246: an on-demand pass starts its window's failures read beside its cost read. The failures read keeps its hold of the store open
    /// until the pass reaches its cost read, which a pass that reads one statement after the other never does (the read waits out the guard and is
    /// not released by the cost read), and the fact and the failures the pass hands over are the serial pass's.
    /// </summary>
    [Fact]
    public async Task AnOnDemandPass_ReadsItsFailuresBesideItsCostRead_AndHandsOverWhatTheSerialPassDoes()
    {
        await SeedTheCompareAsync();
        var serialContext = Window(SecondEnd);
        var serialFacts = new List<Fact>();
        await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.CollectPlanRegressionFactsAsync(serialContext, serialFacts);
        var serialFact = Assert.Single(serialFacts);
        Assert.NotEmpty(serialContext.PlanRegressionFailures!);

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresHoldOpen = new ManualResetEventSlim();
        using var costReadReached = new ManualResetEventSlim();
        var failuresHoldEndedByTheCostRead = false;
        var costReadFoundTheFailuresHoldOpen = false;
        collector.InPlanRegressionFailuresOwnHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            failuresHoldEndedByTheCostRead = costReadReached.Wait(HangGuard);
        };
        collector.BeforePlanRegressionCostReadForTests = _ =>
        {
            costReadFoundTheFailuresHoldOpen = failuresHoldOpen.Wait(HangGuard);
            costReadReached.Set();
        };

        var context = OnDemandWindow(SecondEnd);
        var facts = new List<Fact>();
        using var holds = WatchPlanRegressionHolds();
        await collector.CollectPlanRegressionFactsAsync(context, facts);

        Assert.True(costReadFoundTheFailuresHoldOpen, "the failures read had no hold open when the pass reached its cost read");
        Assert.True(failuresHoldEndedByTheCostRead, "the failures read's hold was not open while the pass reached its cost read");
        Assert.True(holds.Peak <= 2, $"{holds.Peak} holds of the plan regression reads were open at once");
        Assert.Equal(1, collector.PlanRegressionFailureOwnReadsForTests);
        var fact = Assert.Single(facts);
        Assert.Equal(serialFact.Value, fact.Value);
        Assert.Equal(serialFact.Metadata, fact.Metadata);
        Assert.Equal(serialContext.PlanRegressionFailures!.Select(f => (f.DatabaseName, f.QueryId)), context.PlanRegressionFailures!.Select(f => (f.DatabaseName, f.QueryId)));
        Assert.Equal(serialContext.PlanRegressionOffenders, context.PlanRegressionOffenders);
    }

    /// <summary>
    /// #11246: a failures read that faults beside the cost read is reported once, by the pass, and the pass goes on with the cost read: the fact is the
    /// one a serial pass builds when its failures read faults the same way.
    /// </summary>
    [Fact]
    public async Task AnOnDemandPassWhoseFailuresReadFaults_ReportsItOnce_AndRaisesTheFactTheSerialPassDoes()
    {
        await SeedTheCompareAsync();
        var serial = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        serial.InPlanRegressionFailuresOwnHoldForTests = () => throw new InvalidOperationException("the failures read failed");
        var serialContext = Window(SecondEnd);
        var serialFacts = new List<Fact>();
        await serial.CollectPlanRegressionFactsAsync(serialContext, serialFacts);

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        collector.InPlanRegressionFailuresOwnHoldForTests = () => throw new InvalidOperationException("the failures read failed");
        var context = OnDemandWindow(SecondEnd);
        var facts = new List<Fact>();
        await collector.CollectPlanRegressionFactsAsync(context, facts);

        Assert.Single(serialContext.CollectionFailures);
        Assert.Single(context.CollectionFailures);
        /* The failures read faulted, so the fact (if the cost read raises one) comes from the cost rows alone, in both passes. */
        Assert.Equal(serialFacts.Count, facts.Count);
        Assert.Equal(serialContext.PlanRegressionFailures, context.PlanRegressionFailures);
        Assert.Equal(serialContext.PlanRegressionOffenders, context.PlanRegressionOffenders);
        Assert.Equal(serialFacts.Select(f => f.Value), facts.Select(f => f.Value));
    }

    /// <summary>
    /// #11246: a pass whose cost read fails while its failures read is still in its hold cancels that read and waits for it, so no hold of the pass is
    /// open when the call returns, and the one failure the pass reports is the cost read's.
    /// </summary>
    [Fact]
    public async Task AnOnDemandPassWhoseCostReadFails_EndsItsFailuresReadBeforeItReturns()
    {
        await SeedTheCompareAsync();
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresHoldOpen = new ManualResetEventSlim();
        using var costReadFailed = new ManualResetEventSlim();
        var failuresHoldReleased = false;
        collector.InPlanRegressionFailuresOwnHoldForTests = () =>
        {
            failuresHoldOpen.Set();
            failuresHoldReleased = costReadFailed.Wait(HangGuard);
        };
        collector.BeforePlanRegressionCostReadForTests = _ =>
        {
            /* The cost read fails only once the failures read is in its hold: a read cancelled before it starts never opens one. */
            failuresHoldOpen.Wait(HangGuard);
            costReadFailed.Set();
            throw new InvalidOperationException("the cost read failed");
        };

        var context = OnDemandWindow(SecondEnd);
        var facts = new List<Fact>();
        await collector.CollectPlanRegressionFactsAsync(context, facts);

        Assert.True(failuresHoldReleased, "the failures read never reached its hold before the cost read failed");
        Assert.Empty(facts);
        Assert.Single(context.CollectionFailures);
        /* A read of the pass still in its hold would keep this from the lock: the pass ended it before it returned. */
        using var write = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(30));
    }

    /// <summary>
    /// A failures read that faults is reported, and no window goes without its failures: the compare's two windows read their own,
    /// the pair read is not counted, and each window's fact is the fact its own read gives.
    /// </summary>
    [Fact]
    public async Task AFailuresReadThatFaults_LeavesEachWindowToReadItsOwn_AndTheFactsAreTheSame()
    {
        await SeedTheCompareAsync();
        var (firstOwn, secondOwn) = await OwnFactsAsync();

        var paired = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        paired.InPlanRegressionFailuresPairHoldForTests = () => throw new InvalidOperationException("the failures read failed");
        var (firstFacts, secondFacts) = await paired.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);

        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");
        Assert.Equal(firstOwn.Value, firstPaired.Value);
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Value, secondPaired.Value);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);
        Assert.Equal(0, paired.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(2, paired.PlanRegressionFailureOwnReadsForTests);
    }

    /// <summary>
    /// A failures read that faults leaves each window to read its own once the cost read has let go of its last hold, not before: the
    /// cost read's holds and the windows' own failures reads are never open together, so the plan regression reads hold the store at
    /// most twice at once (the cost read's hold and the failures read's, at the time it faulted). The cost read's hold waits for the
    /// failures read to have ended, and then, only if the windows have already been told to read their own (a compare that tells them
    /// as the failures read faults), keeps its hold open until both windows' own reads hold the store as well: that compare has three
    /// holds open and the peak says so. A compare that tells them when the cost read ends never waits there, and its two own reads
    /// meet each other alone.
    /// </summary>
    [Fact]
    public async Task AFailuresReadThatFaults_LeavesEachWindowToReadItsOwn_OnlyOnceTheCostReadHasLetGoOfItsLastHold()
    {
        await SeedTheCompareAsync();
        var (firstOwn, secondOwn) = await OwnFactsAsync();

        var first = Window(FirstEnd);
        var second = Window(SecondEnd);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var failuresReadEnded = new ManualResetEventSlim();
        using var ownHoldsOpen = new CountdownEvent(2);
        var windowsToldInsideTheCostHold = false;
        collector.InPlanRegressionFailuresPairHoldForTests = () => throw new InvalidOperationException("the failures read failed");
        collector.AfterPlanRegressionFailuresPairReadForTests = failuresReadEnded.Set;
        collector.InPlanRegressionFailuresOwnHoldForTests = () =>
        {
            ownHoldsOpen.Signal();
            ownHoldsOpen.Wait(HangGuard);
        };
        collector.InPlanRegressionComparePairHoldForTests = () =>
        {
            failuresReadEnded.Wait(HangGuard);
            windowsToldInsideTheCostHold = collector.CompareFailuresDecidedForTests(first);
            if (windowsToldInsideTheCostHold) ownHoldsOpen.Wait(HangGuard);
        };

        using var holds = WatchPlanRegressionHolds();
        var (firstFacts, secondFacts) = await collector.CollectFactsForBothAsync(first, second, pairCostReads: true);

        Assert.False(windowsToldInsideTheCostHold, "the windows were told to read their own failures while the cost read's hold was open");
        Assert.True(holds.Peak <= 2, $"{holds.Peak} holds of the plan regression reads were open at once");
        /* Not vacuous: the two own reads did hold the store together, and the cost read's hold was open when the failures read ended. */
        Assert.True(ownHoldsOpen.IsSet, "the windows' own reads never held the store together");
        Assert.True(failuresReadEnded.IsSet);
        Assert.Equal(0, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(2, collector.PlanRegressionFailureOwnReadsForTests);
        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);
        Assert.True(collector.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>
    /// One compare's read of both windows (its cost read and the failures read beside it) at a time on the store. A second compare
    /// that starts while the first holds the store finds the store's gate taken and waits for it, holding no store lock, so the
    /// holds of the plan regression reads are never more than the two one compare keeps. The first compare's two holds are kept
    /// open until the second has either reached the gate or opened its own two holds (a compare with no gate does): the test then lets
    /// the first go and the second runs after it, by the same rendezvous. The peak of the whole is two, as one compare alone has it.
    /// The first compare starts with both of its reads queued at the store, so no writer in the process comes between its two lock
    /// acquisitions and its holds open together whatever else the process does (<see cref="Compare.StartWithBothReadsQueuedAsync"/>).
    /// </summary>
    [Fact]
    public async Task TwoComparesAtOnce_HoldTheStoreNoMoreOftenThanOneAlone_TheSecondWaitingForTheFirst()
    {
        await SeedTheCompareAsync();

        using var holds = WatchPlanRegressionHolds();
        var one = new Compare(_duckDb, "first compare");
        var other = new Compare(_duckDb, "second compare");
        using var parkedAtTheGate = new ManualResetEventSlim();
        using var letTheFirstGo = new ManualResetEventSlim();
        other.Collector.ComparePairReadWaitsForGateForTests = parkedAtTheGate.Set;
        one.HoldBothUntil(letTheFirstGo);
        other.HoldBothUntilEachMeetsTheOther();

        await one.StartWithBothReadsQueuedAsync();
        Assert.True(one.BothHoldsOpen.Wait(HangGuard), $"the first compare's holds never opened together: {one.Describe()}");
        other.Start();
        var arrived = WaitHandle.WaitAny([parkedAtTheGate.WaitHandle, other.BothHoldsOpen.WaitHandle], HangGuard);
        letTheFirstGo.Set();

        Assert.True(await one.Result.WaitAsync(HangGuard), "the first compare did not read both windows");
        Assert.True(await other.Result.WaitAsync(HangGuard), "the second compare did not read both windows");
        Assert.Equal(0, arrived);
        Assert.True(parkedAtTheGate.IsSet, "the second compare did not wait for the first");
        Assert.Equal(2, holds.Peak);
        Assert.True(one.Collector.ComparePairReadGateIsFreeForTests);
        Assert.Equal(1, one.Collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(1, other.Collector.PlanRegressionFailurePairReadsForTests);
    }

    /// <summary>
    /// A compare that waits for the store's gate is abandoned by its pass token, and ends with that abandonment at once, not when the
    /// compare that holds the gate ends. It never took the gate, so it gives none back: the compare that held the gate lets it go, and
    /// the next compare gets it and reads both windows.
    /// </summary>
    [Fact]
    public async Task ACompareWaitingForTheGate_EndsWithTheAbandonmentWhenItsTokenFires_AndTheGateIsFreeForTheNextCompare()
    {
        await SeedTheCompareAsync();

        var holder = new Compare(_duckDb, "compare that holds the gate");
        using var letTheHolderGo = new ManualResetEventSlim();
        holder.HoldBothUntil(letTheHolderGo);
        await holder.StartWithBothReadsQueuedAsync();
        Assert.True(holder.BothHoldsOpen.Wait(HangGuard), $"the holder's holds never opened together: {holder.Describe()}");

        using var pass = new CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var waiter = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        using var parkedAtTheGate = new ManualResetEventSlim();
        waiter.ComparePairReadWaitsForGateForTests = parkedAtTheGate.Set;
        var waiting = Task.Run(() => waiter.ReadPlanRegressionCostForBothAsync(first, second, new DuckDbFactCollector.CompareOverlap(first)));
        Assert.True(parkedAtTheGate.Wait(HangGuard), "the second compare never reached the gate");
        pass.Cancel();

        var ended = await Task.WhenAny(waiting, Task.Delay(HangGuard));
        Assert.True(ReferenceEquals(waiting, ended), "the waiting compare was not abandoned while the other held the gate");
        Assert.True(await Record.ExceptionAsync(() => waiting) is OperationCanceledException);
        Assert.False(holder.Collector.ComparePairReadGateIsFreeForTests, "the abandoned compare let go of a gate it never took");

        letTheHolderGo.Set();
        Assert.True(await holder.Result.WaitAsync(HangGuard));
        Assert.True(holder.Collector.ComparePairReadGateIsFreeForTests);

        var next = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await next.ReadPlanRegressionCostForBothAsync(Window(FirstEnd), Window(SecondEnd), new DuckDbFactCollector.CompareOverlap(Window(FirstEnd))).WaitAsync(HangGuard));
        Assert.True(next.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>
    /// Two identical compares at once cost one scan. The second finds the store's gate taken and waits for it, and when it gets the gate
    /// the first compare has stored both windows in the keep they share: the second returns as a keep-hit does and runs no statement,
    /// where it would otherwise scan both windows again. The first compare is held in its read, with the gate taken, until the second
    /// has parked at the gate.
    /// </summary>
    [Fact]
    public async Task ACompareThatWaitedForTheGate_FindsTheKeepTheCompareAheadOfItFilled_AndRunsNoStatement()
    {
        await SeedTheCompareAsync();

        var keep = new PlanRegressionCostKeep();
        var ahead = new DuckDbFactCollector(_duckDb) { CostKeep = keep };
        var behind = new DuckDbFactCollector(_duckDb) { CostKeep = keep };
        using var aheadInFlight = new ManualResetEventSlim();
        using var letTheAheadGo = new ManualResetEventSlim();
        using var behindParked = new ManualResetEventSlim();
        var aheadSteps = new StepTrace();
        ahead.ComparePairReadStepReachedForTests = aheadSteps.Reached;
        ahead.ComparePairReadInFlightForTests = () =>
        {
            aheadInFlight.Set();
            letTheAheadGo.Wait(HangGuard);
        };
        behind.ComparePairReadWaitsForGateForTests = behindParked.Set;

        var (first, second) = (Window(FirstEnd), Window(SecondEnd));
        var aheadRead = Task.Run(() => ahead.ReadPlanRegressionCostForBothAsync(first, second));
        /* The wait ends when the read reaches its in-flight seam or ends without it, whichever is first, so a read that ended early is
           reported at once and one that stalls is bounded by the same guard. */
        var aheadReached = WaitHandle.WaitAny([aheadInFlight.WaitHandle, ((IAsyncResult)aheadRead).AsyncWaitHandle], HangGuard) == 0;
        Assert.True(aheadReached, $"the first compare never started its read: {DescribeAStalledRead(ahead, aheadRead, aheadSteps)}");
        var behindRead = Task.Run(() => behind.ReadPlanRegressionCostForBothAsync(first, second));
        Assert.True(behindParked.Wait(HangGuard), "the second compare never waited for the gate");
        letTheAheadGo.Set();

        Assert.True(await aheadRead.WaitAsync(HangGuard), "the first compare did not read both windows");
        Assert.False(await behindRead.WaitAsync(HangGuard), "the second compare read both windows again");
        Assert.Equal(1, ahead.PlanRegressionCostStatementRunsForTests + behind.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(0, behind.PlanRegressionCostStatementRunsForTests);
        Assert.True(ahead.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>
    /// The keep is asked again after the gate about each of the compare's two windows, so a compare that waited for the gate and finds
    /// either one of them stored (a partial hit) returns as a keep-hit does and runs no statement. The window is stored while the
    /// compare is parked at the gate, after its first check of the keep found neither.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACompareThatWaitedForTheGate_FindsOneOfItsWindowsKept_AndRunsNoStatement(bool theSecondWindowIsKept)
    {
        await SeedTheCompareAsync();

        var ahead = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var behindKeep = new PlanRegressionCostKeep();
        var behind = new DuckDbFactCollector(_duckDb) { CostKeep = behindKeep };
        using var aheadInFlight = new ManualResetEventSlim();
        using var letTheAheadGo = new ManualResetEventSlim();
        using var behindParked = new ManualResetEventSlim();
        var aheadSteps = new StepTrace();
        ahead.ComparePairReadStepReachedForTests = aheadSteps.Reached;
        ahead.ComparePairReadInFlightForTests = () =>
        {
            aheadInFlight.Set();
            letTheAheadGo.Wait(HangGuard);
        };

        var (first, second) = (Window(FirstEnd), Window(SecondEnd));
        var kept = theSecondWindowIsKept ? second : first;
        behind.ComparePairReadWaitsForGateForTests = () =>
        {
            behindKeep.Store(new PlanRegressionCostKeep.Key(ServerId, kept.TimeRangeStart.AddDays(-14), kept.TimeRangeEnd, ""), []);
            behindParked.Set();
        };

        var aheadRead = Task.Run(() => ahead.ReadPlanRegressionCostForBothAsync(first, second));
        var aheadReached = WaitHandle.WaitAny([aheadInFlight.WaitHandle, ((IAsyncResult)aheadRead).AsyncWaitHandle], HangGuard) == 0;
        Assert.True(aheadReached, $"the first compare never started its read: {DescribeAStalledRead(ahead, aheadRead, aheadSteps)}");
        var behindRead = Task.Run(() => behind.ReadPlanRegressionCostForBothAsync(first, second));
        Assert.True(behindParked.Wait(HangGuard), "the second compare never waited for the gate");
        letTheAheadGo.Set();

        Assert.True(await aheadRead.WaitAsync(HangGuard), "the first compare did not read both windows");
        Assert.False(await behindRead.WaitAsync(HangGuard), "the second compare read both windows although one of them was kept");
        Assert.Equal(1, ahead.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(0, behind.PlanRegressionCostStatementRunsForTests);
        Assert.True(ahead.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>
    /// A compare whose steps overlap (<see cref="DuckDbFactCollector.CollectFactsForBothAsync"/>) that waited for the gate and finds
    /// the compare ahead of it has stored both windows ends its cost read with no statement, and reads the failures of both windows
    /// once under the gate it holds (#11656): each window takes its failures from that read, reads none of its own, and builds the
    /// fact its own pass builds from the kept rows.
    /// </summary>
    [Fact]
    public async Task AnOverlappingCompare_ThatWaitedForTheGate_FindsTheKeepFilled_AndReadsTheFailuresOfBothWindowsOnce()
    {
        await SeedTheCompareAsync();
        var (firstOwn, secondOwn) = await OwnFactsAsync();

        var keep = new PlanRegressionCostKeep();
        var ahead = new DuckDbFactCollector(_duckDb) { CostKeep = keep };
        var behind = new DuckDbFactCollector(_duckDb) { CostKeep = keep };
        using var aheadInFlight = new ManualResetEventSlim();
        using var letTheAheadGo = new ManualResetEventSlim();
        using var behindParked = new ManualResetEventSlim();
        var aheadSteps = new StepTrace();
        ahead.ComparePairReadStepReachedForTests = aheadSteps.Reached;
        ahead.ComparePairReadInFlightForTests = () =>
        {
            aheadInFlight.Set();
            letTheAheadGo.Wait(HangGuard);
        };
        behind.ComparePairReadWaitsForGateForTests = behindParked.Set;

        var aheadRead = Task.Run(() => ahead.ReadPlanRegressionCostForBothAsync(Window(FirstEnd), Window(SecondEnd)));
        var aheadReached = WaitHandle.WaitAny([aheadInFlight.WaitHandle, ((IAsyncResult)aheadRead).AsyncWaitHandle], HangGuard) == 0;
        Assert.True(aheadReached, $"the first compare never started its read: {DescribeAStalledRead(ahead, aheadRead, aheadSteps)}");
        var behindRead = Task.Run(() => behind.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true));
        Assert.True(behindParked.Wait(HangGuard), "the second compare never waited for the gate");
        letTheAheadGo.Set();

        Assert.True(await aheadRead.WaitAsync(HangGuard), "the first compare did not read both windows");
        var (firstFacts, secondFacts) = await behindRead.WaitAsync(HangGuard);
        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");

        Assert.Equal(0, behind.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(1, behind.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, behind.PlanRegressionFailureOwnReadsForTests);
        Assert.Equal(firstOwn.Value, firstPaired.Value);
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Value, secondPaired.Value);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);
        Assert.True(ahead.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>The steps a compare's read of both windows reached, in the order it reached them, for the message of a wait that failed.</summary>
    private sealed class StepTrace
    {
        private readonly object _gate = new();
        private readonly List<DuckDbFactCollector.ComparePairReadStep> _steps = [];

        internal void Reached(DuckDbFactCollector.ComparePairReadStep step)
        {
            lock (_gate) _steps.Add(step);
        }

        internal string Describe()
        {
            lock (_gate)
            {
                return _steps.Count == 0 ? "none" : $"{_steps[^1]} (reached {string.Join(", ", _steps)})";
            }
        }
    }

    /// <summary>
    /// What a read that never reached its in-flight seam was doing: the last step it reached before the seam, what its task is
    /// (running, or what it ended with), whether the store's gate of compare reads is held and by how many, how many reads wait for the
    /// store, who holds the store, and how busy the thread pool is.
    /// </summary>
    private string DescribeAStalledRead(DuckDbFactCollector collector, Task<bool> read, StepTrace steps) =>
        $"last step {steps.Describe()}, read {(read.IsCompleted ? (read.IsFaulted ? "faulted " + read.Exception!.GetBaseException().GetType().Name : read.IsCanceled ? "cancelled" : "returned " + read.Result) : "still running")}, " +
        $"gate {(collector.ComparePairReadGateIsFreeForTests ? "free" : "held")} with {collector.ComparePairReadGateHoldersForTests} holder(s), " +
        $"reads waiting for the store {_duckDb.WaitingReaderCountForTests}, " +
        $"holders [{StoreLockTimeoutException.FormatHolders(StoreLockHolders.Snapshot()).ReplaceLineEndings(" | ")}], " +
        $"pool threads {ThreadPool.ThreadCount} with {ThreadPool.PendingWorkItemCount} work items pending";

    /// <summary>
    /// A fresh price for the store (factor 1, no overrun noted) on a clock the test holds still. The compare's reads note and read this
    /// price, so its factor is judged to the digit, with no time taken off its excess.
    /// </summary>
    private PlanRegressionHoldPrice PriceOnAManualClock() =>
        PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new PlanRegressionHoldPriceTests.ManualTime());

    /// <summary>The store's price as production has it, at factor 1 with no overrun noted and on the system clock, so a test leaves none behind.</summary>
    private void PriceOnTheSystemClock() => PlanRegressionHoldPrice.ReplaceForTests(_duckDb);

    /// <summary>
    /// One compare's read of both windows, on a keep of its own, whose first hold counts as having spent <paramref name="spent"/> when its
    /// statement started and as having ended <paramref name="actual"/> after the lock was taken, so its statement took
    /// <paramref name="actual"/> less <paramref name="spent"/> against a price of about 250 ms for the two rows the compare lists.
    /// </summary>
    private async Task<bool> CompareWhoseFirstHoldRanAsync(TimeSpan spent, TimeSpan actual, Action? inTheHold = null, System.Threading.CancellationToken pass = default)
    {
        DuckDbFactCollector.SetFirstHoldSpentForTests(spent);
        DuckDbFactCollector.SetHoldActualForTests(actual);
        try
        {
            var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep(), InPlanRegressionComparePairHoldForTests = inTheHold };
            var (first, second) = WindowsUnder(pass);
            return await collector.ReadPlanRegressionCostForBothAsync(first, second);
        }
        finally
        {
            DuckDbFactCollector.SetHoldActualForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
        }
    }

    private static readonly TimeSpan OverrunSpent = TimeSpan.FromMilliseconds(1300);
    private static readonly TimeSpan OverrunActual = TimeSpan.FromMilliseconds(2050);

    /// <summary>What the compare's two listed rows make of an overrun: its statement's time over the time the row price gives it.</summary>
    private static readonly double OverrunRatio = (OverrunActual - OverrunSpent) / DuckDbFactCollector.EstimatedStatement(2);

    /// <summary>
    /// The wiring from a compare's hold to the store's price. A hold that ended past 1.5 times its target, its statement taking three
    /// times its price, is an overrun, and the first of them leaves the price alone: a hold that stalled says nothing of the next one.
    /// The second in a row raises it to their ratio. The hold's time and its statement's time reach the price in that order: the
    /// price is judged from what the statement took against what the row price gave it.
    /// </summary>
    [Fact]
    public async Task TwoHoldsInARowThatOverranTheirPrice_RaiseTheStoresPriceToTheirRatio_ButOneDoesNot()
    {
        await SeedTheCompareAsync();
        var price = PriceOnAManualClock();
        try
        {
            Assert.True(await CompareWhoseFirstHoldRanAsync(OverrunSpent, OverrunActual));
            Assert.Equal(1.0, price.Factor);
            Assert.True(await CompareWhoseFirstHoldRanAsync(OverrunSpent, OverrunActual));
            Assert.Equal(OverrunRatio, price.Factor, 9);
        }
        finally
        {
            PriceOnTheSystemClock();
        }
    }

    /// <summary>
    /// A hold past its target of 1.3 s but inside 1.5 times it, with its statement taking 4.8 times its price, is a hold the estimate
    /// allows, not an overrun: the price stays at 1 however many such holds there are.
    /// </summary>
    [Fact]
    public async Task HoldsPastTheTargetButInsideTheTolerance_NeverRaiseTheStoresPrice_HoweverSlowTheirStatement()
    {
        await SeedTheCompareAsync();
        var price = PriceOnAManualClock();
        try
        {
            for (var compare = 0; compare < 3; compare++)
            {
                Assert.True(await CompareWhoseFirstHoldRanAsync(TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(1400)));
                Assert.Equal(1.0, price.Factor);
            }
        }
        finally
        {
            PriceOnTheSystemClock();
        }
    }

    /// <summary>
    /// A read that faults inside its hold and a read whose pass token fires inside it end before the hold is reported: neither
    /// notes anything, so the price they find is the price they leave. The holds they would have reported fit, which would move a raised
    /// price back toward 1.
    /// </summary>
    [Fact]
    public async Task AReadThatFaultsOrIsCancelledInItsHold_LeavesTheStoresPriceAsItWas()
    {
        await SeedTheCompareAsync();
        var price = PriceOnAManualClock();
        try
        {
            Assert.True(await CompareWhoseFirstHoldRanAsync(OverrunSpent, OverrunActual));
            Assert.True(await CompareWhoseFirstHoldRanAsync(OverrunSpent, OverrunActual));
            Assert.Equal(OverrunRatio, price.Factor, 9);

            var fitting = TimeSpan.FromMilliseconds(300);
            var faulted = await CompareWhoseFirstHoldRanAsync(TimeSpan.FromMilliseconds(100), fitting, inTheHold: () => throw new InvalidOperationException("the read faulted"));
            Assert.False(faulted);
            Assert.Equal(OverrunRatio, price.Factor, 9);

            using var pass = new System.Threading.CancellationTokenSource();
            var cancelled = await Record.ExceptionAsync(() => CompareWhoseFirstHoldRanAsync(
                TimeSpan.FromMilliseconds(100), fitting, inTheHold: () => FireThePassTokenOutsideTheHold(pass), pass.Token));
            Assert.True(cancelled is OperationCanceledException, $"the read {(cancelled is null ? "returned" : "threw " + cancelled.GetType().Name)} under a fired pass token");
            Assert.Equal(OverrunRatio, price.Factor, 9);
        }
        finally
        {
            PriceOnTheSystemClock();
        }
    }

    /// <summary>
    /// One compare's read of both windows on a collector of its own, with the two seams that keep its cost hold and its failures hold
    /// open: each waits for the other to be open, and a compare held by <see cref="HoldBothUntil"/> keeps both open until the test lets
    /// it go.
    /// </summary>
    private sealed class Compare
    {
        private readonly DuckDbInitializer _store;
        private readonly string _name;
        private readonly ManualResetEventSlim _costOpen = new();
        private readonly ManualResetEventSlim _failuresOpen = new();
        private Task<bool>? _result;

        internal Compare(DuckDbInitializer store, string name)
        {
            _store = store;
            _name = name;
            Collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        }

        internal DuckDbFactCollector Collector { get; }

        /// <summary>Set once both of the compare's holds have been open at the same time.</summary>
        internal ManualResetEventSlim BothHoldsOpen { get; } = new();

        internal Task<bool> Result => _result ?? throw new InvalidOperationException($"{_name} was not started");

        internal void HoldBothUntilEachMeetsTheOther() => HoldBothUntil(null);

        /// <summary>Each hold waits for the other to be open, and then, with <paramref name="release"/>, for the test to let it go.</summary>
        internal void HoldBothUntil(ManualResetEventSlim? release)
        {
            Collector.InPlanRegressionComparePairHoldForTests = () => Rendezvous(_costOpen, _failuresOpen, release);
            Collector.InPlanRegressionFailuresPairHoldForTests = () => Rendezvous(_failuresOpen, _costOpen, release);
        }

        private void Rendezvous(ManualResetEventSlim mine, ManualResetEventSlim theirs, ManualResetEventSlim? release)
        {
            mine.Set();
            if (!theirs.Wait(HangGuard)) return;
            BothHoldsOpen.Set();
            release?.Wait(HangGuard);
        }

        internal void Start()
        {
            var (first, second) = (Window(FirstEnd), Window(SecondEnd));
            _result = Task.Run(() => Collector.ReadPlanRegressionCostForBothAsync(first, second, new DuckDbFactCollector.CompareOverlap(first)));
        }

        /// <summary>
        /// Starts the compare with both of its reads queued at the store, so its two holds open together. The store's lock is one for the
        /// whole process, and a writer that queues between a compare's two read acquisitions keeps the second from opening while the first
        /// hold waits for it. A writer holds the store while the compare starts and lets go once both reads wait for the lock: they take
        /// it in one wake-up, so no acquisition is left for a writer to come between, and a writer already queued has its turn first.
        /// </summary>
        internal async Task StartWithBothReadsQueuedAsync()
        {
            using var writerHasTheStore = new ManualResetEventSlim();
            using var letTheWriterGo = new ManualResetEventSlim();
            var writer = Task.Run(() =>
            {
                using var write = _store.AcquireWriteLock(HangGuard);
                writerHasTheStore.Set();
                letTheWriterGo.Wait(HangGuard);
            });
            try
            {
                Assert.True(writerHasTheStore.Wait(HangGuard), $"no writer took the store for {_name}");
                Start();
                Assert.True(
                    SpinWait.SpinUntil(() => _store.WaitingReaderCountForTests >= 2, HangGuard),
                    $"{_name}'s two reads were not both waiting for the store: {Describe()}");
            }
            finally
            {
                letTheWriterGo.Set();
                await writer;
            }
        }

        /// <summary>Which of the compare's holds are open, what its read is doing and who holds the store, for the message of a failed wait.</summary>
        internal string Describe() =>
            $"{_name}: cost hold open {_costOpen.IsSet}, failures hold open {_failuresOpen.IsSet}, read {(_result is null ? "not started" : _result.Status.ToString())}, " +
            $"gate free {Collector.ComparePairReadGateIsFreeForTests}, reads waiting for the store {_store.WaitingReaderCountForTests}, " +
            $"holders [{StoreLockTimeoutException.FormatHolders(StoreLockHolders.Snapshot()).ReplaceLineEndings(" | ")}]";
    }

    /// <summary>
    /// A compare whose window holds no Regular run runs no cost statement: the database list names none, so its hold ends after the
    /// list. Its failures read still runs, because the failures read takes the rows of every other outcome and a compare of windows
    /// that hold failures alone is one the failures raise the fact for. The windows' facts are the facts their own reads give.
    /// </summary>
    [Fact]
    public async Task ACompareOverWindowsWithNoRegularRun_RunsNoCostStatement_ButReadsTheFailuresOfBothWindowsOnce()
    {
        await SeedAsync("Aborted", "FailDb1", 1, 10, lastExecution: FirstEnd.AddHours(-3), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Aborted", "FailDb1", 1, 7, lastExecution: FirstEnd.AddHours(-1), collected: FirstEnd.AddHours(1));
        await SeedAsync("Exception", "FailDb1", 2, 5, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
        var (firstOwn, secondOwn) = await OwnFactsAsync();

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        var statements = 0;
        collector.InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref statements);
        var (firstFacts, secondFacts) = await collector.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);

        Assert.Equal(0, statements);
        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, collector.PlanRegressionFailureOwnReadsForTests);
        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);
    }

    /// <summary>
    /// A keep that holds one of the two windows makes the two-window read return false with no cost read, and the failures of both
    /// windows are read once instead (#11656) and handed to the windows: the rows are the rows each window's own read gives, and
    /// no window reads its own.
    /// </summary>
    [Fact]
    public async Task AKeepThatHoldsOneWindow_MakesThePairReadReturnFalse_AndReadsTheFailuresOfBothWindowsOnce()
    {
        await SeedTheCompareAsync();
        var (firstOwn, secondOwn) = await OwnFactsAsync();

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        /* The first window read on its own keeps its rows: the keep then holds one of the pair's two windows. */
        await collector.CollectFactsAsync(Window(FirstEnd));
        var ownBefore = collector.PlanRegressionFailureOwnReadsForTests;
        var statementsBefore = collector.PlanRegressionCostStatementRunsForTests;

        var overlap = new DuckDbFactCollector.CompareOverlap(Window(FirstEnd));
        Assert.False(await collector.ReadPlanRegressionCostForBothAsync(Window(FirstEnd), Window(SecondEnd), overlap));
        var handed = await overlap.Failures;
        Assert.NotNull(handed);
        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(statementsBefore, collector.PlanRegressionCostStatementRunsForTests);
        Assert.True(collector.ComparePairReadGateIsFreeForTests);

        var (firstFacts, secondFacts) = await collector.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);
        var firstPaired = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondPaired = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");
        Assert.Equal(firstOwn.Metadata, firstPaired.Metadata);
        Assert.Equal(secondOwn.Metadata, secondPaired.Metadata);
        Assert.Equal(2, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(ownBefore, collector.PlanRegressionFailureOwnReadsForTests);
    }

    /// <summary>
    /// A compare whose cost is answered from the keep reads the failures of both windows once (#11656), where each window read its
    /// own: a first compare fills the keep with both windows (one failures read beside its cost read), and a second compare of the same
    /// windows runs no cost statement and reads the failures once more, not once for each window. Each window's PLAN_REGRESSION fact is
    /// the fact its own pass builds from its own read of its failures.
    /// </summary>
    [Fact]
    public async Task ACompareWhoseCostComesFromTheKeep_ReadsTheFailuresOfBothWindowsOnce_AndEachWindowGetsItsOwnRows()
    {
        await SeedTheCompareAsync();
        var (firstOwn, secondOwn) = await OwnFactsAsync();

        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        await collector.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);
        Assert.Equal(1, collector.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(1, collector.PlanRegressionFailurePairReadsForTests);

        var (firstFacts, secondFacts) = await collector.CollectFactsForBothAsync(Window(FirstEnd), Window(SecondEnd), pairCostReads: true);

        Assert.Equal(1, collector.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(2, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, collector.PlanRegressionFailureOwnReadsForTests);
        var firstKept = Assert.Single(firstFacts, f => f.Key == "PLAN_REGRESSION");
        var secondKept = Assert.Single(secondFacts, f => f.Key == "PLAN_REGRESSION");
        Assert.Equal(firstOwn.Value, firstKept.Value);
        Assert.Equal(firstOwn.Metadata, firstKept.Metadata);
        Assert.Equal(secondOwn.Value, secondKept.Value);
        Assert.Equal(secondOwn.Metadata, secondKept.Metadata);
        Assert.True(collector.ComparePairReadGateIsFreeForTests);
    }

    /// <summary>
    /// A pass token that fires inside the failures read's hold ends the compare with the abandonment: no window goes on to read its
    /// own failures, and no pair read is counted.
    /// </summary>
    [Fact]
    public async Task ACompareWhoseTokenFiresInsideTheFailuresHold_EndsWithTheAbandonment_AndNoWindowReadsItsOwn()
    {
        await SeedTheCompareAsync();

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        collector.InPlanRegressionFailuresPairHoldForTests = () => FireThePassTokenOutsideTheHold(pass);

        var thrown = await Record.ExceptionAsync(() => collector.CollectFactsForBothAsync(first, second, pairCostReads: true));

        Assert.True(thrown is OperationCanceledException, $"the compare {(thrown is null ? "returned its facts" : "threw " + thrown.GetType().Name)} under a fired pass token");
        Assert.Equal(0, collector.PlanRegressionFailurePairReadsForTests);
        Assert.Equal(0, collector.PlanRegressionFailureOwnReadsForTests);
    }

    /// <summary>
    /// A two-window cost read with no failures read beside it, whose pass token fires in the pair seam, ends with the abandonment and
    /// never returns false. With nothing beside it the wait on the failures read has nothing to throw, so the filter on the cost
    /// read's catch is what lets the abandonment through.
    /// </summary>
    [Fact]
    public async Task ACostReadWithNoFailuresReadBesideIt_WhoseTokenFiresInThePairSeam_EndsWithTheAbandonment_NeverReturnsFalse()
    {
        await SeedTheCompareAsync();

        using var pass = new System.Threading.CancellationTokenSource();
        var (first, second) = WindowsUnder(pass.Token);
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        collector.ComparePairReadInFlightForTests = () =>
        {
            pass.Cancel();
            pass.Token.ThrowIfCancellationRequested();
        };

        var call = collector.ReadPlanRegressionCostForBothAsync(first, second);
        var thrown = await Record.ExceptionAsync(() => call);

        Assert.True(thrown is OperationCanceledException, $"the call {(thrown is null ? "returned " + await call : "threw " + thrown.GetType().Name)} under a fired pass token");
        Assert.Equal(0, collector.PlanRegressionFailurePairReadsForTests);
    }

    /// <summary>
    /// Query 9 of FailDb1 run in both windows under two plans of the same cost, two Regular rows: a query with two plans is what the
    /// compare's key pass lists a database for, so the two-window cost read holds the store for its statement, and it is no regression.
    /// </summary>
    private async Task SeedTwoPlansAsync()
    {
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        await SeedAsync("Regular", "FailDb1", 9, 500, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2), plan: 91);
    }

    /// <summary>
    /// One interval of one query and outcome, one snapshot. Its first execution is 30 minutes before its last. Its plan is
    /// <paramref name="plan"/>, with a hash of its own, or the query's one plan when that is null.
    /// </summary>
    private async Task SeedAsync(string type, string database, long queryId, long executions, DateTime lastExecution, DateTime collected, long? interval = null, long? plan = null)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        var id = _nextId++;
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 1000, 2000, $13, false, 0, $14, $9, NULL, 'SELECT 1', NULL)";
        cmd.Parameters.Add(new DuckDBParameter { Value = id });
        cmd.Parameters.Add(new DuckDBParameter { Value = collected });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = plan ?? queryId * 10 });
        cmd.Parameters.Add(new DuckDBParameter { Value = type });
        cmd.Parameters.Add(new DuckDBParameter { Value = lastExecution.AddMinutes(-30) });
        cmd.Parameters.Add(new DuckDBParameter { Value = lastExecution });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xQH" + queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xPH" + queryId + (plan is null ? "" : "_" + plan) });
        cmd.Parameters.Add(new DuckDBParameter { Value = interval ?? _nextInterval++ });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// 40 failing queries in each of three databases (#11484), 120 in all, over the read's limit of 100. Every database has the same
    /// failure counts, so the cut at the limit falls between ties and the database's name decides it. FailDb1 and FailDb3 are in both
    /// windows (collected before the first window's end), FailDb2 only in the second.
    /// </summary>
    private async Task SeedThreeDatabasesAsync()
    {
        for (var q = 1; q <= 40; q++)
        {
            var executions = 8 + q % 4;
            await SeedAsync("Aborted", "FailDb1", q, executions, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
            await SeedAsync("Aborted", "FailDb2", q, executions, lastExecution: SecondEnd.AddHours(-2), collected: FirstEnd.AddHours(1));
            await SeedAsync("Exception", "FailDb3", q, executions, lastExecution: FirstEnd.AddHours(-2), collected: FirstEnd.AddHours(-2));
        }
    }

    /// <summary>
    /// #11484: the failures of a window are read in slices of databases, each under a hold of the store's read lock of its own, and the
    /// rows are the rows the one statement over every database returns, in its order. Three databases with 120 failing queries, over
    /// the read's limit, with the same counts in each, so the limit cuts between ties. A hold target of zero puts the one window's
    /// read of each database in a slice of its own and cuts the read of both windows into slices of a day of collection time (#9994).
    /// The rows are the same for one window's read and for the read of both windows, which sees a database only the second window holds.
    /// </summary>
    [Fact]
    public async Task TheFailuresReadInSlices_ReturnsTheRowsOfTheOneStatement_ForAWindowAndForBothWindows()
    {
        await SeedThreeDatabasesAsync();
        var (firstOwn, secondOwn, firstMerged, secondMerged) = await ReadAsync();
        var token = TestContext.Current.CancellationToken;
        var first = Window(FirstEnd);
        var second = Window(SecondEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", FirstEnd.AddHours(-1).AddDays(-14), token);
        var (firstSlices, secondSlices, pairSlices) = (0, 0, 0);

        var (firstSliced, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresInSlicesAsync(
            _duckDb, first, plan, TimeSpan.Zero, null, null, () => firstSlices++);
        var (secondSliced, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresInSlicesAsync(
            _duckDb, second, plan, TimeSpan.Zero, null, null, () => secondSlices++);
        var (firstPair, secondPair, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothInSlicesAsync(
            _duckDb, first, second, plan, TimeSpan.Zero, null, null, () => pairSlices++);

        /* Not vacuous: the second window is cut at the limit, the first is not, and every read ran in more than one slice. */
        Assert.Equal(PlanRegressionFailureRule.ReadLimit, secondOwn.Count);
        Assert.InRange(firstOwn.Count, 1, PlanRegressionFailureRule.ReadLimit - 1);
        Assert.NotEqual(firstOwn, secondOwn);
        Assert.True(firstSlices >= 2 && secondSlices >= 2 && pairSlices >= 2, $"slices: {firstSlices}, {secondSlices}, {pairSlices}");
        Assert.Equal(firstOwn, firstSliced);
        Assert.Equal(secondOwn, secondSliced);
        Assert.Equal(firstMerged, firstPair);
        Assert.Equal(secondMerged, secondPair);
    }

    /// <summary>
    /// #11484: a writer waiting for the write lock while the failures read holds the store for its first slice gets in before the
    /// read's second slice: the read lets go of the lock between two slices, so no one hold of the read runs as long as the whole scan.
    /// The writer starts inside the first slice's hold and waits for the lock, polling or parked as the store's park tail sets. The read's hook between two slices,
    /// which holds no lock, waits for the writer to have held and let go, and the second slice finds it done. The test waits on the
    /// writer's own state, never on a clock.
    /// </summary>
    [Fact]
    public async Task AWriterWaitingForTheStore_GetsInBetweenTwoSlicesOfTheFailuresRead()
    {
        await SeedThreeDatabasesAsync();
        var (_, secondOwn, _, _) = await ReadAsync();
        var token = TestContext.Current.CancellationToken;
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", FirstEnd.AddHours(-1).AddDays(-14), token);
        Task? writer = null;
        var (slices, betweens) = (0, 0);
        var writerWaitedInTheFirstSlice = false;
        var writerDoneAtTheSecondSlice = false;
        var writerDoneAtEachGap = new List<bool>();

        void InASlice()
        {
            slices++;
            if (slices == 1)
            {
                var started = Task.Run(() =>
                {
                    using var write = _duckDb.AcquireWriteLock(HangGuard);
                });
                writer = started;
                writerWaitedInTheFirstSlice = SpinWait.SpinUntil(
                    () => _duckDb.PollingWriterCountForTests + _duckDb.ParkedWriterCountForTests >= 1 && !started.IsCompleted, HangGuard);
            }
            else if (slices == 2)
            {
                writerDoneAtTheSecondSlice = writer is not null && writer.IsCompleted;
            }
        }

        void BetweenTwoSlices()
        {
            betweens++;
            writerDoneAtEachGap.Add(writer is not null && writer.Wait(HangGuard));
        }

        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresInSlicesAsync(
            _duckDb, Window(SecondEnd), plan, TimeSpan.Zero, BetweenTwoSlices, null, InASlice);

        /* A slice a day of collection time, and a gap between each two. */
        Assert.True(slices >= 3, $"{slices} slices");
        Assert.Equal(slices - 1, betweens);
        Assert.True(writerWaitedInTheFirstSlice, "the writer was not waiting for the store while the first slice held it");
        Assert.All(writerDoneAtEachGap, done => Assert.True(done, "the writer did not get the store in the gap between two slices"));
        Assert.True(writerDoneAtTheSecondSlice, "the second slice started before the waiting writer had held the store");
        await writer!.WaitAsync(HangGuard, token);
        Assert.Equal(secondOwn, rows);
    }
}
