using System;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: the step a compare's read makes before its first hold takes no read lock, and its time is part of the statement time the
/// slow-read line gives, kept apart as the read's <c>Check</c>. The counts are the read's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>The compare's pair read as the product runs it over the store (the list and the first batch in one hold), with the time it reports.</summary>
    private static async Task<(DuckDbFactCollector.PlanRegressionStatementTime Time, QueryStoreReducedSource.ReadTally Tally)> ReadThePairTimeAsync(DuckDbInitializer store)
    {
        var context = Context(Now);
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, TestContext.Current.CancellationToken);

        var tally = QueryStoreReducedSource.TallyForTests();
        var (_, time) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source),
            null, null, null, both, BothWindows(), firstBatchInListHold: true);
        return (time, tally);
    }

    /// <summary>
    /// The compare's read over partials no call has seen makes its check before the first hold, and the time of that step is the read's
    /// <c>Check</c> and inside its statement time, so the slow-read line accounts for it.
    /// </summary>
    [Fact]
    public async Task TheStepBeforeTheFirstHold_IsInsideTheStatementTimeTheSlowReadLineGives()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);

        var (time, tally) = await ReadThePairTimeAsync(store);

        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.HeldPartialsOnlyChecks);
        Assert.True(time.Check > TimeSpan.Zero, "the step before the first hold has no time of its own");
        Assert.True(time.Statement >= time.Check, "the step's time is not part of the statement time");
        Assert.StartsWith(" (of which the partials check before the first hold ", DuckDbFactCollector.DescribeCheck(time), StringComparison.Ordinal);
    }

    /// <summary>
    /// A read over no partial makes no step before its first hold: its <c>Check</c> is zero (a live read, not a hand-built value), and the
    /// slow-read line's check clause is empty.
    /// </summary>
    [Fact]
    public async Task AReadOverNoPartial_HasNoCheckTime_AndTheSlowReadLineSaysNothingOfOne()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        File.Delete(ThePartialOf(store));
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);

        var (time, tally) = await ReadThePairTimeAsync(store);

        Assert.Equal(0, tally.PartialsOnlyChecks);
        Assert.Equal(TimeSpan.Zero, time.Check);
        Assert.Equal("", DuckDbFactCollector.DescribeCheck(time));
    }

    /// <summary>The step's time goes into the statement time and into the check, and no other time moves; a read with no check says nothing of one.</summary>
    [Fact]
    public void AddCheck_AddsTheStepsTimeToTheStatementTime_AndKeepsItApartAsTheCheck()
    {
        var read = new DuckDbFactCollector.PlanRegressionStatementTime { Statement = TimeSpan.FromMilliseconds(7), Held = TimeSpan.FromMilliseconds(6) };

        var after = DuckDbFactCollector.AddCheck(read, TimeSpan.FromMilliseconds(5));

        Assert.Equal(TimeSpan.FromMilliseconds(5), after.Check);
        Assert.Equal(TimeSpan.FromMilliseconds(12), after.Statement);
        Assert.Equal(TimeSpan.FromMilliseconds(6), after.Held);
        Assert.Equal("", DuckDbFactCollector.DescribeCheck(read));
    }
}
