using System;
using System.Collections.Generic;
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

    /// <summary>Two overruns in a row at <paramref name="ratio"/>, the run that raises the factor to it.</summary>
    private static void Raise(PlanRegressionHoldPrice price, double ratio)
    {
        price.Note(Priced, Took(ratio), overran: true, firstHold: true);
        price.Note(Priced, Took(ratio), overran: true, firstHold: true);
    }

    /// <summary>A price on a clock the test moves by hand: every test of the price takes its time from one, never from the system's.</summary>
    private static PlanRegressionHoldPrice NewPrice(ManualTime? time = null) => new(time ?? new ManualTime());

    /// <summary>A clock a test moves by hand, in place of the one the price reads in production.</summary>
    internal sealed class ManualTime : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _ticks;

        public void Advance(TimeSpan by) => _ticks += by.Ticks;
    }

    [Fact]
    public void ANewPrice_IsOne()
    {
        Assert.Equal(1.0, NewPrice().Factor);
    }

    /// <summary>A hold that overran whose statement took longer than its price raises the factor to the ratio of the two once the hold before it overran too.</summary>
    [Theory]
    [InlineData(2.5)]
    [InlineData(3.0)]
    [InlineData(3.75)]
    public void AHoldPastItsTargetThatRanSlowerThanItsPrice_RaisesTheFactorToTheMeasuredRatio(double ratio)
    {
        var price = new PlanRegressionHoldPrice(new ManualTime());

        Assert.Equal(1.0, price.Note(Priced, Took(ratio), overran: true, firstHold: true));
        var after = price.Note(Priced, Took(ratio), overran: true, firstHold: true);

        Assert.Equal(ratio, after, 9);
        Assert.Equal(ratio, price.Factor, 9);
    }

    [Fact]
    public void TheFactor_IsNeverPastTheCap()
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(10), overran: true, firstHold: true));
        Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Note(Priced, Took(10), overran: true, firstHold: true));
        Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Note(Priced, Took(1000), overran: true, firstHold: true));
        Assert.Equal(4.0, PlanRegressionHoldPrice.MaxFactor);
    }

    /// <summary>A hold that ended inside its target never raises the factor, whatever its statement took against its price.</summary>
    [Fact]
    public void AHoldInsideItsTarget_NeverRaisesTheFactor_WhateverItsRatio()
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(3), overran: false, firstHold: true));
        Assert.Equal(1.0, price.Factor);
    }

    /// <summary>A hold past its target that took no longer than its price says the price was not short: the factor does not rise.</summary>
    [Theory]
    [InlineData(1.0)]
    [InlineData(0.5)]
    public void AHoldPastItsTargetThatRanNoSlowerThanItsPrice_DoesNotRaiseTheFactor(double ratio)
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(ratio), overran: true, firstHold: true));
    }

    /// <summary>A hold with no price or no time to compare is no overrun, whatever else it says.</summary>
    [Fact]
    public void AHoldWithNoPriceOrNoTimeToCompare_IsNoOverrun()
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(TimeSpan.Zero, Took(5), overran: true, firstHold: true));
        Assert.Equal(1.0, price.Note(Priced, TimeSpan.Zero, overran: true, firstHold: true));
        Assert.Equal(1.0, price.Note(Priced, TimeSpan.FromTicks(-1), overran: true, firstHold: true));
    }

    /// <summary>A hold that fits moves the factor back toward 1 by a fixed share of what is left, one step for each hold.</summary>
    [Fact]
    public void AFittingHold_MovesTheFactorBackTowardOne_ByAFixedShareOfWhatIsLeft()
    {
        var price = new PlanRegressionHoldPrice(new ManualTime());
        Raise(price, 3.0);

        Assert.Equal(1.0 + 2.0 * PlanRegressionHoldPrice.FitDecay, price.Note(Priced, Priced, overran: false, firstHold: true), 9);
        Assert.Equal(1.0 + 2.0 * PlanRegressionHoldPrice.FitDecay * PlanRegressionHoldPrice.FitDecay, price.Note(Priced, Priced, overran: false, firstHold: true), 9);
        Assert.Equal(0.75, PlanRegressionHoldPrice.FitDecay);
    }

    /// <summary>The factor settles at exactly 1 once the holds that fit have brought it there, and no hold takes it below 1.</summary>
    [Fact]
    public void TheFactor_SettlesAtExactlyOne_AndNoHoldTakesItBelowOne()
    {
        var price = NewPrice();
        Raise(price, 10);
        var previous = price.Factor;

        for (var hold = 0; hold < 60; hold++)
        {
            var next = price.Note(Priced, Took(0.1), overran: hold % 2 == 0, firstHold: true);
            Assert.True(next >= 1.0, $"hold {hold}: the factor {next} is below 1");
            Assert.True(next <= previous, $"hold {hold}: the factor rose from {previous} to {next} with no overrun");
            previous = next;
        }

        Assert.Equal(1.0, price.Factor);
        Assert.Equal(1.0, price.Note(Priced, Priced, overran: false, firstHold: true));
    }

    /// <summary>A smaller overrun than the factor already holds leaves it where it was: only a larger one moves it up.</summary>
    [Fact]
    public void ASmallerOverrunThanTheFactor_LeavesItAsItWas()
    {
        var price = new PlanRegressionHoldPrice(new ManualTime());
        Raise(price, 3.0);

        Assert.Equal(3.0, price.Note(Priced, Took(2.0), overran: true, firstHold: true));
        Assert.Equal(3.0, price.Note(Priced, Took(3.5), overran: true, firstHold: true));
        Assert.Equal(3.5, price.Note(Priced, Took(3.5), overran: true, firstHold: true));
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

            /* Each store's price reads a clock the test holds still, so the factor is judged to the digit. */
            var onePrice = PlanRegressionHoldPrice.ReplaceForTests(one, new ManualTime());
            var otherPrice = PlanRegressionHoldPrice.ReplaceForTests(other, new ManualTime());
            Raise(onePrice, 3);

            Assert.Same(onePrice, PlanRegressionHoldPrice.For(one));
            Assert.Same(otherPrice, PlanRegressionHoldPrice.For(other));
            Assert.Equal(3.0, PlanRegressionHoldPrice.For(one).Factor, 9);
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

    /// <summary>
    /// At the largest factor, a first hold that has already spent the target less four fixed costs (300 ms of a compare's 1.3 s) has no
    /// room for a row: the first batch's row budget is zero, and one millisecond less leaves room for a few rows. A batch is whole
    /// databases, so the priced first batch with no room is the smallest database alone, and the hold is estimated to end inside the
    /// one hold limit (the target times the tolerance), where the largest database would run far past it. The largest is left for the
    /// holds after it, which take it first.
    /// </summary>
    [Fact]
    public void AtTheLargestFactor_AFirstHoldThatHasSpentTheTargetLessFourFixedCosts_HasNoRowBudget_AndTakesTheSmallestDatabaseAlone()
    {
        var spent = Target - PlanRegressionHoldPrice.MaxFactor * DuckDbFactCollector.PlanRegressionStatementFixedCost;
        Assert.Equal(TimeSpan.FromMilliseconds(300), spent);

        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(Large, spent, Target, PlanRegressionHoldPrice.MaxFactor));
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(Large, spent + TimeSpan.FromMilliseconds(1), Target, PlanRegressionHoldPrice.MaxFactor));
        Assert.Equal(200, DuckDbFactCollector.FirstBatchRows(Large, spent - TimeSpan.FromMilliseconds(1), Target, PlanRegressionHoldPrice.MaxFactor));

        var budget = DuckDbFactCollector.FirstBatchRows(Large, spent, Target, PlanRegressionHoldPrice.MaxFactor);
        var pending = new List<DuckDbFactCollector.PlanRegressionDatabase>
        {
            new("largest", 5_000_000_000),
            new("middle", 40),
            new("smallest", 1),
        };
        Assert.True(DuckDbFactCollector.NoDatabaseFits(pending, budget));
        var (databases, rows) = DuckDbFactCollector.TakeBatch(pending, budget, foldRemainder: false, onlyWhatFits: true);

        Assert.Equal("smallest", Assert.Single(databases));
        Assert.Equal(1, rows);
        Assert.Equal(["largest", "middle"], pending.Select(d => d.Name));
        var limit = Target * DuckDbFactCollector.PlanRegressionOneHoldTolerance;
        Assert.True(spent + DuckDbFactCollector.EstimatedStatement(rows, PlanRegressionHoldPrice.MaxFactor) <= limit);
        Assert.True(spent + DuckDbFactCollector.EstimatedStatement(5_000_000_000, PlanRegressionHoldPrice.MaxFactor) > limit);

        /* The holds after the first are not priced: they take the largest database first, and always at least one. */
        var (next, nextRows) = DuckDbFactCollector.TakeBatch(pending, 0, foldRemainder: true);
        Assert.Equal("largest", Assert.Single(next));
        Assert.Equal(5_000_000_000, nextRows);
    }

    private static List<DuckDbFactCollector.PlanRegressionDatabase> LargestMiddleSmallest() =>
        new List<DuckDbFactCollector.PlanRegressionDatabase>
        {
            new("largest", 5_000_000_000),
            new("middle", 40),
            new("smallest", 1),
        };

    /// <summary>
    /// The priced first batch takes only the databases that fit its row budget, largest first, and skips each one that does not: a
    /// budget of 200 rows takes the middle and the smallest databases (41 rows) and leaves the largest for the holds after it, and a
    /// budget of 1 row takes the smallest, which fits it. Neither takes the largest, which no budget below its rows fits.
    /// </summary>
    [Theory]
    [InlineData(200L, new[] { "middle", "smallest" }, 41L)]
    [InlineData(40L, new[] { "middle" }, 40L)]
    [InlineData(1L, new[] { "smallest" }, 1L)]
    public void ThePricedFirstBatch_TakesOnlyTheDatabasesThatFitItsBudget_AndSkipsTheLargest(long budget, string[] expected, long expectedRows)
    {
        var pending = LargestMiddleSmallest();

        Assert.False(DuckDbFactCollector.NoDatabaseFits(pending, budget));
        var (databases, rows) = DuckDbFactCollector.TakeBatch(pending, budget, foldRemainder: false, onlyWhatFits: true);

        Assert.Equal(expected, databases);
        Assert.Equal(expectedRows, rows);
        Assert.DoesNotContain("largest", databases);
        /* Every database is read once: what the first batch took is gone from the list, and the rest keep their order. */
        Assert.Equal(new[] { "largest", "middle", "smallest" }.Except(expected), pending.Select(d => d.Name));
        Assert.Equal(5_000_000_041 - expectedRows, pending.Sum(d => d.Rows));
    }

    /// <summary>
    /// A priced first batch with a budget above zero that the smallest database is still past has no room for any database: a
    /// budget of 5 rows over databases of 100 and 10 rows takes the 10-row database alone and leaves the 100-row one for the holds
    /// after it, as a budget of zero does.
    /// </summary>
    [Fact]
    public void ThePricedFirstBatch_WithABudgetAboveZeroThatTheSmallestDatabaseIsPast_TakesTheSmallestAlone()
    {
        var pending = new List<DuckDbFactCollector.PlanRegressionDatabase>
        {
            new("hundred", 100),
            new("ten", 10),
        };

        Assert.True(DuckDbFactCollector.NoDatabaseFits(pending, 5));
        var (databases, rows) = DuckDbFactCollector.TakeBatch(pending, 5, foldRemainder: false, onlyWhatFits: true);

        Assert.Equal(["ten"], databases);
        Assert.Equal(10, rows);
        Assert.Equal(["hundred"], pending.Select(d => d.Name));
    }

    /// <summary>
    /// A batch that is not the priced first batch takes the largest database first, and always at least one, whatever the budget:
    /// the holds after the first are sized from its measured rate, and a database is never split.
    /// </summary>
    [Fact]
    public void ABatchAfterTheFirst_TakesTheLargestDatabaseFirst_WhateverItsBudget()
    {
        var pending = LargestMiddleSmallest();

        var (databases, rows) = DuckDbFactCollector.TakeBatch(pending, 200, foldRemainder: false);

        Assert.Equal("largest", Assert.Single(databases));
        Assert.Equal(5_000_000_000, rows);
    }

    /// <summary>
    /// A first hold that had no room for any database read the smallest alone, so its time says nothing of what the read's rows cost.
    /// One that fit leaves a raised factor where it was, where a first hold that fit would move it back toward 1, and the clock still
    /// ages it.
    /// </summary>
    [Fact]
    public void AFirstHoldWithNoRoomThatFits_LeavesTheFactorAsItWas_AndTheClockStillAgesIt()
    {
        var time = new ManualTime();
        var price = new PlanRegressionHoldPrice(time);
        Raise(price, 3.0);

        Assert.Equal(3.0, price.Note(Priced, Took(0.5), overran: false, firstHold: true, noRoom: true), 9);
        Assert.Equal(3.0, price.Factor, 9);

        time.Advance(PlanRegressionHoldPrice.Memory);
        Assert.Equal(2.0, price.Note(Priced, Took(0.5), overran: false, firstHold: true, noRoom: true), 9);
    }

    /// <summary>
    /// A first hold that had no room for any database and overran is not an overrun of the price either: after one overrun it does not
    /// raise the factor, and it does not end the run, so the next first hold that overruns is the second in a row and raises it to the
    /// smaller of its ratio and the first overrun's.
    /// </summary>
    [Fact]
    public void AFirstHoldWithNoRoomThatOverran_LeavesTheFactorAsItWas_AndNeitherExtendsNorEndsTheRun()
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));
        Assert.Equal(1.0, price.Note(Priced, Took(3.5), overran: true, firstHold: true, noRoom: true));
        Assert.Equal(1.0, price.Note(Priced, Took(0.5), overran: false, firstHold: true, noRoom: true));
        Assert.Equal(1.0, price.Factor);

        Assert.Equal(2.5, price.Note(Priced, Took(2.5), overran: true, firstHold: true), 9);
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

    /// <summary>A hold overran when it ended past the target times the one-hold tolerance: a hold between the two is one the estimate allows.</summary>
    [Fact]
    public void AHoldPastTheTargetButInsideTheTolerance_IsNoOverrun_AndAHoldPastTheToleranceIs()
    {
        var edge = Target * DuckDbFactCollector.PlanRegressionOneHoldTolerance;

        Assert.False(PlanRegressionHoldPrice.Overran(TimeSpan.FromMilliseconds(1250), Target));
        Assert.False(PlanRegressionHoldPrice.Overran(TimeSpan.FromMilliseconds(1400), Target));
        Assert.False(PlanRegressionHoldPrice.Overran(edge, Target));
        Assert.True(PlanRegressionHoldPrice.Overran(edge + TimeSpan.FromTicks(1), Target));
        Assert.True(PlanRegressionHoldPrice.Overran(TimeSpan.FromSeconds(5), Target));
    }

    /// <summary>
    /// One hold that stalled, at 3.5 times its price, leaves the factor at 1, so the next compare's first hold takes the read whole
    /// where it fits, as it did before the stall: the read that nearly fits is not split.
    /// </summary>
    [Fact]
    public void OneStalledHold_DoesNotSplitTheNextFirstHold()
    {
        var price = NewPrice();
        var edge = (long)((Target * DuckDbFactCollector.PlanRegressionOneHoldTolerance - Spent - DuckDbFactCollector.PlanRegressionStatementFixedCost).TotalMicroseconds
            / DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);

        Assert.Equal(1.0, price.Note(Priced, Took(3.5), overran: true, firstHold: true));

        Assert.True(DuckDbFactCollector.FitsOneHold(edge, Spent, Target, price.Factor));
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(edge, Spent, Target, price.Factor));
        Assert.False(DuckDbFactCollector.FitsOneHold(edge, Spent, Target, 3.5), "a read at the edge does not fit at the stalled ratio, so the factor would have split it");
    }

    /// <summary>
    /// A slow host overruns hold after hold: the second overrun in a row raises the factor to the smaller of the two ratios, and each
    /// later one keeps it at the smaller of its ratio and the one before, never past the cap.
    /// </summary>
    [Fact]
    public void ASlowHost_OverrunningHoldAfterHold_RaisesTheFactor_ToTheSmallerOfTwoRatiosInARow()
    {
        var price = new PlanRegressionHoldPrice(new ManualTime());

        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));
        Assert.Equal(2.5, price.Note(Priced, Took(2.5), overran: true, firstHold: true), 9);
        Assert.Equal(2.5, price.Note(Priced, Took(4.0), overran: true, firstHold: true), 9);
        Assert.Equal(4.0, price.Note(Priced, Took(9.0), overran: true, firstHold: true), 9);
        Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Factor);
    }

    /// <summary>A first hold that fits between two first holds that overran ends the run: the two are not in a row, and the factor stays at 1.</summary>
    [Fact]
    public void AHoldThatFitsBetweenTwoOverruns_LeavesThemNoRunOfOverruns()
    {
        var price = NewPrice();

        price.Note(Priced, Took(3.0), overran: true, firstHold: true);
        price.Note(Priced, Took(0.5), overran: false, firstHold: true);

        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));
    }

    /// <summary>
    /// A later hold of a call is sized from the first hold's measured rate, so it fits whatever a row costs and says nothing of the
    /// price: on a store whose every call's first hold overruns, each call's later hold that fits neither ends the run of overruns nor
    /// moves the factor, so the second call's first hold raises it and the third keeps it there.
    /// </summary>
    [Fact]
    public void ALaterHoldThatFits_DoesNotEndTheRunOfOverruns_OnAStoreWhoseEveryFirstHoldOverruns()
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));
        Assert.Equal(1.0, price.Note(Priced, Took(0.5), overran: false, firstHold: false));

        Assert.Equal(3.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true), 9);
        Assert.Equal(3.0, price.Note(Priced, Took(0.5), overran: false, firstHold: false), 9);

        Assert.Equal(3.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true), 9);
        Assert.Equal(3.0, price.Note(Priced, Took(0.5), overran: false, firstHold: false), 9);
        Assert.Equal(3.0, price.Factor, 9);
    }

    /// <summary>
    /// A later hold that overran is not the hold before the next call's first, and is not a second overrun in its own call: one call
    /// that overran twice, in a load spike, leaves the factor at 1, and the next call's first hold raises it to the smaller of its ratio
    /// and the first hold's, not the later hold's.
    /// </summary>
    [Fact]
    public void ALaterHoldThatOverran_DoesNotExtendTheRunOfOverruns()
    {
        var price = NewPrice();

        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));
        Assert.Equal(1.0, price.Note(Priced, Took(3.5), overran: true, firstHold: false));
        Assert.Equal(1.0, price.Factor, 9);

        Assert.Equal(3.0, price.Note(Priced, Took(3.5), overran: true, firstHold: true), 9);
    }

    /// <summary>
    /// A clock that stands still or steps back ages nothing: the factor stays where it was, and never rises. An overrun noted before a
    /// step back is still the hold before the next one, so the next overrun raises the factor, after a step back longer than the
    /// memory too: a step back is no time passed, whatever its size.
    /// </summary>
    [Fact]
    public void AClockThatStandsStillOrStepsBack_AgesNothing_AndKeepsTheOverrunNotedBeforeIt()
    {
        var longStep = new ManualTime();
        var longStepPrice = new PlanRegressionHoldPrice(longStep);
        Assert.Equal(1.0, longStepPrice.Note(Priced, Took(3.0), overran: true, firstHold: true));
        longStep.Advance(-(PlanRegressionHoldPrice.Memory + TimeSpan.FromMinutes(1)));
        Assert.Equal(3.0, longStepPrice.Note(Priced, Took(3.0), overran: true, firstHold: true), 9);

        var time = new ManualTime();
        var price = new PlanRegressionHoldPrice(time);

        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));
        time.Advance(-TimeSpan.FromMinutes(1));
        Assert.Equal(3.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true), 9);

        Assert.Equal(3.0, price.Factor, 9);
        Assert.Equal(3.0, price.Factor, 9);

        time.Advance(-PlanRegressionHoldPrice.Memory);
        Assert.Equal(3.0, price.Factor, 9);

        time.Advance(-TimeSpan.FromHours(3));
        Assert.Equal(3.0, price.Factor, 9);
    }

    /// <summary>An overrun older than the memory is not the hold before the next one, so an overrun long after it is the first of a new run.</summary>
    [Fact]
    public void AnOverrunOlderThanTheMemory_IsNotTheHoldBeforeTheNext()
    {
        var time = new ManualTime();
        var price = new PlanRegressionHoldPrice(time);

        price.Note(Priced, Took(3.0), overran: true, firstHold: true);
        time.Advance(PlanRegressionHoldPrice.Memory + TimeSpan.FromSeconds(1));
        Assert.Equal(1.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true));

        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(3.0, price.Note(Priced, Took(3.0), overran: true, firstHold: true), 9);
    }

    /// <summary>The factor's excess over 1 halves for every memory that passes with no hold noted, and the factor settles at 1.</summary>
    [Fact]
    public void TheFactor_HalvesItsExcess_ForEveryMemoryThatPasses_AndSettlesAtOne()
    {
        var time = new ManualTime();
        var price = new PlanRegressionHoldPrice(time);
        Raise(price, 3.0);
        Assert.Equal(3.0, price.Factor, 9);

        time.Advance(PlanRegressionHoldPrice.Memory);
        Assert.Equal(2.0, price.Factor, 9);

        time.Advance(PlanRegressionHoldPrice.Memory);
        Assert.Equal(1.5, price.Factor, 9);

        time.Advance(TimeSpan.FromHours(3));
        Assert.Equal(1.0, price.Factor);
    }

    /// <summary>The factor is never below 1, whatever the holds, their ratios and the time between them.</summary>
    [Fact]
    public void TheFactor_IsNeverBelowOne_WhateverHoldsAndTimeCome()
    {
        var time = new ManualTime();
        var price = new PlanRegressionHoldPrice(time);
        var ratios = new[] { 0.0001, 0.5, 1.0, 1.0001, 3.0, 9.0, 1000.0 };

        foreach (var overran in new[] { true, false })
        {
            foreach (var first in ratios)
            {
                foreach (var second in ratios)
                {
                    foreach (var waitSeconds in new[] { 0.0, 1.0, 600.0, 36000.0 })
                    {
                        time.Advance(TimeSpan.FromSeconds(waitSeconds));
                        Assert.True(price.Note(Priced, Took(first), overran, firstHold: true) >= 1.0, $"after {first}, overran {overran}, the factor is below 1");
                        Assert.True(price.Note(Priced, Took(second), overran: true, firstHold: true) >= 1.0, $"after {second}, the factor is below 1");
                        Assert.True(price.Factor >= 1.0, "the factor is below 1");
                    }
                }
            }
        }
    }
}
