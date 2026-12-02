using System;
using System.IO;
using System.Linq;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: what a compare's first hold learns from an overrun. The first hold is priced from the rows the database list returns and a
/// cost for each row, the same on every host. A hold that ran past its target at a measured time above its price raises a per-store
/// factor, which scales the next first hold's price, so the next call's first hold takes fewer rows. A hold that fits moves the factor
/// back toward 1. The factor is never below 1, so it can only make a first hold smaller. The members here are pure: they judge no
/// time and run no read.
/// </summary>
public sealed class PlanRegressionHoldPriceTests
{
    private static readonly TimeSpan Priced = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
    private static readonly TimeSpan Spent = TimeSpan.FromMilliseconds(200);
    private const long Large = 10_000_000;

    private static TimeSpan Took(double ratio) => TimeSpan.FromSeconds(ratio);

    [Fact]
    public void ANewPrice_IsOne()
    {
        Assert.Equal(1.0, new PlanRegressionHoldPrice().Factor);
    }

    /// <summary>A hold past its target whose statement took longer than its price raises the factor to the ratio of the two.</summary>
    [Theory]
    [InlineData(2.5)]
    [InlineData(3.0)]
    [InlineData(3.75)]
    public void AHoldPastItsTargetThatRanSlowerThanItsPrice_RaisesTheFactorToTheMeasuredRatio(double ratio)
    {
        var price = new PlanRegressionHoldPrice();

        var after = price.Note(Priced, Took(ratio), pastTarget: true);

        Assert.Equal(ratio, after, 9);
        Assert.Equal(ratio, price.Factor, 9);
    }

    [Fact]
    public void TheFactor_IsNeverPastTheCap()
    {
        var price = new PlanRegressionHoldPrice();

        Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Note(Priced, Took(10), pastTarget: true));
        Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Note(Priced, Took(1000), pastTarget: true));
        Assert.Equal(4.0, PlanRegressionHoldPrice.MaxFactor);
    }

    /// <summary>A hold that ended inside its target never raises the factor, whatever its statement took against its price.</summary>
    [Fact]
    public void AHoldInsideItsTarget_NeverRaisesTheFactor_WhateverItsRatio()
    {
        var price = new PlanRegressionHoldPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(3), pastTarget: false));
        Assert.Equal(1.0, price.Factor);
    }

    /// <summary>A hold past its target that took no longer than its price says the price was not short: the factor does not rise.</summary>
    [Theory]
    [InlineData(1.0)]
    [InlineData(0.5)]
    public void AHoldPastItsTargetThatRanNoSlowerThanItsPrice_DoesNotRaiseTheFactor(double ratio)
    {
        var price = new PlanRegressionHoldPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(ratio), pastTarget: true));
    }

    /// <summary>A hold with no price or no time to compare is no overrun, whatever else it says.</summary>
    [Fact]
    public void AHoldWithNoPriceOrNoTimeToCompare_IsNoOverrun()
    {
        var price = new PlanRegressionHoldPrice();

        Assert.Equal(1.0, price.Note(TimeSpan.Zero, Took(5), pastTarget: true));
        Assert.Equal(1.0, price.Note(Priced, TimeSpan.Zero, pastTarget: true));
        Assert.Equal(1.0, price.Note(Priced, TimeSpan.FromTicks(-1), pastTarget: true));
    }

    /// <summary>A hold that fits moves the factor back toward 1 by a fixed share of what is left, one step for each hold.</summary>
    [Fact]
    public void AFittingHold_MovesTheFactorBackTowardOne_ByAFixedShareOfWhatIsLeft()
    {
        var price = new PlanRegressionHoldPrice();
        price.Note(Priced, Took(3.0), pastTarget: true);

        Assert.Equal(1.0 + 2.0 * PlanRegressionHoldPrice.FitDecay, price.Note(Priced, Priced, pastTarget: false), 9);
        Assert.Equal(1.0 + 2.0 * PlanRegressionHoldPrice.FitDecay * PlanRegressionHoldPrice.FitDecay, price.Note(Priced, Priced, pastTarget: false), 9);
        Assert.Equal(0.75, PlanRegressionHoldPrice.FitDecay);
    }

    /// <summary>The factor settles at exactly 1 once the holds that fit have brought it there, and no hold takes it below 1.</summary>
    [Fact]
    public void TheFactor_SettlesAtExactlyOne_AndNoHoldTakesItBelowOne()
    {
        var price = new PlanRegressionHoldPrice();
        price.Note(Priced, Took(10), pastTarget: true);
        var previous = price.Factor;

        for (var hold = 0; hold < 60; hold++)
        {
            var next = price.Note(Priced, Took(0.1), pastTarget: hold % 2 == 0);
            Assert.True(next >= 1.0, $"hold {hold}: the factor {next} is below 1");
            Assert.True(next <= previous, $"hold {hold}: the factor rose from {previous} to {next} with no overrun");
            previous = next;
        }

        Assert.Equal(1.0, price.Factor);
        Assert.Equal(1.0, price.Note(Priced, Priced, pastTarget: false));
    }

    /// <summary>A smaller overrun than the factor already holds leaves it where it was: only a larger one moves it up.</summary>
    [Fact]
    public void ASmallerOverrunThanTheFactor_LeavesItAsItWas()
    {
        var price = new PlanRegressionHoldPrice();
        price.Note(Priced, Took(3.0), pastTarget: true);

        Assert.Equal(3.0, price.Note(Priced, Took(2.0), pastTarget: true));
        Assert.Equal(3.5, price.Note(Priced, Took(3.5), pastTarget: true));
    }

    /// <summary>Each store has a price of its own, and a store has the same price every time it is asked for it.</summary>
    [Fact]
    public void EachStore_HasAPriceOfItsOwn()
    {
        var folder = Path.Combine(Path.GetTempPath(), "HoldPrice_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(folder);
        try
        {
            using var one = new DuckDbInitializer(Path.Combine(folder, "one.duckdb"));
            using var other = new DuckDbInitializer(Path.Combine(folder, "other.duckdb"));

            PlanRegressionHoldPrice.For(one).Note(Priced, Took(3), pastTarget: true);

            Assert.Same(PlanRegressionHoldPrice.For(one), PlanRegressionHoldPrice.For(one));
            Assert.Equal(3.0, PlanRegressionHoldPrice.For(one).Factor);
            Assert.Equal(1.0, PlanRegressionHoldPrice.For(other).Factor);
        }
        finally
        {
            try { Directory.Delete(folder, recursive: true); }
            catch (IOException) { }
        }
    }

    /// <summary>
    /// The rows the first hold takes shrink as the factor grows, strictly, and a factor below 1 prices like 1: the factor can only make
    /// the first hold smaller. The read is too large to fit, so its first hold takes the rows that end inside the target.
    /// </summary>
    [Fact]
    public void ThePriceFactor_ShrinksTheRowsTheFirstHoldTakes_AndNeverGrowsThem()
    {
        var factors = new[] { 1.0, 1.25, 1.5, 2.0, 2.5, 3.0, 4.0 };
        var rows = factors.Select(f => DuckDbFactCollector.FirstBatchRows(Large, Spent, Target, f)).ToArray();

        Assert.True(rows[0] > 0);
        for (var i = 1; i < rows.Length; i++)
        {
            Assert.True(rows[i] < rows[i - 1], $"factor {factors[i]} takes {rows[i]} rows, factor {factors[i - 1]} takes {rows[i - 1]}");
        }

        Assert.True(rows[^1] > 0);
        Assert.Equal(rows[0], DuckDbFactCollector.FirstBatchRows(Large, Spent, Target, 0.25));
        Assert.Equal(rows[0], DuckDbFactCollector.FirstBatchRows(Large, Spent, Target, 0.0));
        Assert.Equal(rows[0], DuckDbFactCollector.FirstBatchRows(Large, Spent, Target, -2.0));
        Assert.Equal(DuckDbFactCollector.FirstBatchRows(Large, Spent, Target), rows[0]);
    }

    /// <summary>A read that nearly fits at the price of its rows is split once the price is raised, and a read well inside it stays whole.</summary>
    [Fact]
    public void AFactorAboveOne_SplitsAReadThatNearlyFits_AndLeavesAReadWellInsideItWhole()
    {
        var edge = (long)((Target * DuckDbFactCollector.PlanRegressionOneHoldTolerance - Spent - DuckDbFactCollector.PlanRegressionStatementFixedCost).TotalMicroseconds
            / DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);

        Assert.True(DuckDbFactCollector.FitsOneHold(edge, Spent, Target));
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(edge, Spent, Target));
        Assert.False(DuckDbFactCollector.FitsOneHold(edge, Spent, Target, 1.1));
        Assert.NotEqual(long.MaxValue, DuckDbFactCollector.FirstBatchRows(edge, Spent, Target, 1.1));

        /* A few rows cost the fixed cost: they fit whole at the largest factor the price takes. */
        Assert.True(DuckDbFactCollector.FitsOneHold(1_000, TimeSpan.Zero, Target, PlanRegressionHoldPrice.MaxFactor));
    }

    /// <summary>The estimate is the row price scaled by the factor, and a factor below 1 leaves it as it was.</summary>
    [Fact]
    public void TheEstimate_IsScaledByTheFactor_AndNeverBelowItsRowPrice()
    {
        var unscaled = DuckDbFactCollector.EstimatedStatement(400_000);

        Assert.Equal(unscaled.TotalMicroseconds * 2.5, DuckDbFactCollector.EstimatedStatement(400_000, 2.5).TotalMicroseconds, 3);
        Assert.Equal(unscaled, DuckDbFactCollector.EstimatedStatement(400_000, 0.5));
        Assert.Equal(unscaled, DuckDbFactCollector.EstimatedStatement(400_000, 1.0));
    }

    /// <summary>A line and a first-hold account name the price factor when it is above 1, and say nothing of it at 1.</summary>
    [Fact]
    public void TheHoldLines_NameThePriceFactor_OnlyWhenItIsAboveOne()
    {
        var scaled = DuckDbFactCollector.DescribeHoldPastTarget("SRV", 7, 2, 1234, TimeSpan.FromMilliseconds(3100), TimeSpan.FromMilliseconds(4200), TimeSpan.FromSeconds(3), 2.5);
        var plain = DuckDbFactCollector.DescribeHoldPastTarget("SRV", 7, 2, 1234, TimeSpan.FromMilliseconds(3100), TimeSpan.FromMilliseconds(4200), TimeSpan.FromSeconds(3), 1.0);

        Assert.EndsWith("estimated 3100 ms, actual 4200 ms, price factor 2.50", scaled, StringComparison.Ordinal);
        Assert.EndsWith("estimated 3100 ms, actual 4200 ms", plain, StringComparison.Ordinal);

        var account = DuckDbFactCollector.DescribeFirstBatch(new DuckDbFactCollector.FirstBatchPricing(100, TimeSpan.FromMilliseconds(300), TimeSpan.FromMilliseconds(400), 2.5));
        var unscaledAccount = DuckDbFactCollector.DescribeFirstBatch(new DuckDbFactCollector.FirstBatchPricing(100, TimeSpan.FromMilliseconds(300), TimeSpan.FromMilliseconds(400)));

        Assert.Contains("plus 250 ms times a price factor of 2.50: estimated hold 300 ms, actual hold 400 ms", account, StringComparison.Ordinal);
        Assert.DoesNotContain("price factor", unscaledAccount, StringComparison.Ordinal);
    }
}
