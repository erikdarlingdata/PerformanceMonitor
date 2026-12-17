using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace Lite.Tests;

public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// #11985: the compare's read of two windows takes the pass's window as a third and hands its rows over. The pass's window gets the rows its own
    /// read returns (the keyed read is the reference), the compare's two windows keep the rows they had, and the archive is read once for the three
    /// where two separate reads of the same windows read it twice.
    /// </summary>
    [Fact]
    public async Task TheCompareReadOfTwoWindows_TakesThePassWindowAsAThirdWindow_AndReadsOnce()
    {
        var store = await StoreWithEveryDayCaseAsync();
        var shared = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var apart = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var token = TestContext.Current.CancellationToken;

        var (pass, first, second) = (Context(Now.AddHours(-1)), Context(Now.AddHours(-2)), Context(Now));
        var read = shared.BeginSharedPlanRegressionRead(pass);
        shared.JoinSharedPlanRegressionRead(read, first, second);
        Assert.True(await shared.ReadPlanRegressionCostForBothAsync(first, second));

        Assert.Equal(DuckDbFactCollector.SharedReadKind.Answered, (await read.Outcome).Kind);
        Assert.Equal(1, shared.PlanRegressionCostStatementRunsForTests);
        var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", Now.AddDays(-16), token);
        var (passRows, passTime) = await shared.ReadPlanRegressionCostAsync(pass, plan);
        Assert.False(passTime.FromKeep);
        Assert.Equal(1, shared.PlanRegressionCostStatementRunsForTests);

        /* The same three windows, read the way they were before: one read of the two, one read of the pass's window, the keyed read as the reference. */
        Assert.True(await apart.ReadPlanRegressionCostForBothAsync(first, second));
        var (apartRows, _) = await apart.ReadPlanRegressionCostAsync(pass, plan);
        Assert.Equal(2, apart.PlanRegressionCostStatementRunsForTests);
        Assert.True(await keyed.ReadPlanRegressionCostForBothAsync(first, second));
        var (keyedRows, _) = await keyed.ReadPlanRegressionCostAsync(pass, plan);

        Assert.True(keyedRows.Count > 0, "the pass window returned no row, so its equality proves nothing");
        Assert.Equal(keyedRows, passRows);
        Assert.Equal(apartRows, passRows);
        var pairRows = 0;
        foreach (var context in new[] { first, second })
        {
            var (sharedWindow, _) = await shared.ReadPlanRegressionCostAsync(context, plan);
            var (keyedWindow, _) = await keyed.ReadPlanRegressionCostAsync(context, plan);
            Assert.Equal(keyedWindow, sharedWindow);
            pairRows += keyedWindow.Count;
        }

        Assert.True(pairRows > 0, "neither window of the compare returned a row, so their equality proves nothing");
    }

    /// <summary>
    /// #11985: a read by day that cannot answer leaves the pass's window the keyed read, as its own read by day that fails does, and the rows are the
    /// keyed read's. A compare that reads nothing (the keep holds its windows) ends the shared read at once, so the pass's own read runs and answers.
    /// </summary>
    [Fact]
    public async Task ADeclinedSharedRead_LeavesThePassWindowTheKeyedRead_AndAKeptCompareLeavesItItsOwn()
    {
        var store = await StoreWithEveryDayCaseAsync();
        var token = TestContext.Current.CancellationToken;
        var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", Now.AddDays(-16), token);
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var (pass, first, second) = (Context(Now.AddHours(-1)), Context(Now.AddHours(-2)), Context(Now));
        Assert.True(await keyed.ReadPlanRegressionCostForBothAsync(first, second));
        var (keyedRows, _) = await keyed.ReadPlanRegressionCostAsync(pass, plan);
        Assert.NotEmpty(keyedRows);

        var declined = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var declinedRead = declined.BeginSharedPlanRegressionRead(pass);
        declined.JoinSharedPlanRegressionRead(declinedRead, first, second);
        Assert.True(await declined.ReadPlanRegressionCostForBothAsync(first, second));
        Assert.Equal(DuckDbFactCollector.SharedReadKind.Keyed, (await declinedRead.Outcome).Kind);
        var (declinedRows, _) = await declined.ReadPlanRegressionCostAsync(pass, plan);
        Assert.Equal(keyedRows, declinedRows);

        var kept = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await kept.ReadPlanRegressionCostForBothAsync(first, second));
        var keptRead = kept.BeginSharedPlanRegressionRead(pass);
        kept.JoinSharedPlanRegressionRead(keptRead, first, second);
        Assert.False(await kept.ReadPlanRegressionCostForBothAsync(first, second));
        Assert.Equal(DuckDbFactCollector.SharedReadKind.NotShared, (await keptRead.Outcome).Kind);
        var runsBefore = kept.PlanRegressionCostStatementRunsForTests;
        var (ownRows, _) = await kept.ReadPlanRegressionCostAsync(pass, plan);
        Assert.Equal(runsBefore + 1, kept.PlanRegressionCostStatementRunsForTests);
        Assert.Equal(keyedRows, ownRows);
    }
}
