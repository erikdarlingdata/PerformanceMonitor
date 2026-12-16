using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace Lite.Tests;

public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// #11484: a compare's read by day of first_execution_time returns, for each window, the rows the keyed read returns, from a store whose old rows are
    /// in an archive file with its derived file and whose newer rows are in the hot table.
    /// </summary>
    [Fact]
    public async Task TheReadByDay_ReturnsTheRowsTheKeyedReadReturns_ForBothWindows()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        var token = TestContext.Current.CancellationToken;

        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        Assert.True(await byDays.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));
        Assert.True(await keyed.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));
        Assert.True(byDays.PlanRegressionDayHoldsForTests > 0, "the read by day did not answer");

        var returned = 0;
        foreach (var context in new[] { Context(Now.AddHours(-2)), Context(Now) })
        {
            var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromDays, daysTime) = await byDays.ReadPlanRegressionCostAsync(context, plan);
            var (fromKeyed, keyedTime) = await keyed.ReadPlanRegressionCostAsync(context, plan);
            Assert.True(daysTime.FromKeep);
            Assert.True(keyedTime.FromKeep);
            returned += fromKeyed.Count;
            Assert.Equal(fromKeyed, fromDays);
        }

        Assert.True(returned > 0, "no window returned a row, so the equality proves nothing");
    }

    /// <summary>#11484: a day priced past the ceiling is split by hour, no hold is priced past the ceiling, and an hour past it cannot be split.</summary>
    [Fact]
    public void ADayPricedPastTheCeiling_SplitsByHour_AndNoHoldIsPricedPastTheCeiling()
    {
        var day = new DateTime(2026, 3, 1);
        var hours = Enumerable.Range(0, 24).ToDictionary(h => day.AddHours(h), _ => 100L);
        var target = TimeSpan.FromMilliseconds(167);
        const double fixedMicros = 250_000;
        const double rowMicros = 1.25;

        var holds = DuckDbFactCollector.PlanDayHolds(hours, 0, fixedMicros, rowMicros, target, out _);

        Assert.NotNull(holds);
        Assert.True(holds.Count > 1);
        var ceiling = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(target);
        Assert.All(holds, h => Assert.True(fixedMicros + h.Rows * rowMicros <= ceiling.TotalMicroseconds));
        Assert.Equal(2400, holds.Sum(h => h.Rows));

        hours[day] = 1_000_000;
        Assert.Null(DuckDbFactCollector.PlanDayHolds(hours, 0, fixedMicros, rowMicros, target, out var reason));
        Assert.NotEmpty(reason);
    }
}
