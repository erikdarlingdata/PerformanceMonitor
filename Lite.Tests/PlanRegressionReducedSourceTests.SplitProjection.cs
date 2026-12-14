using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10330: a compare's read past its one-hold limit splits, and what is left after a hold goes in one final hold only while that hold,
/// at the time per row the hold before it measured on this host, is estimated inside the writers' park tail. The holds after a split's
/// first are sized from the statement's own time per row. Every time is injected or counted, never measured.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private const long LabListedRows = 6_062_585;

    private async Task<PerformanceMonitorLite.Database.DuckDbInitializer> ThreeDatabaseArchiveStoreAsync(bool derivedFiles = true)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        if (derivedFiles) await ReconcileAsync(store);
        return store;
    }

    /// <summary>
    /// A hold's time on a host whose rows cost <paramref name="microsPerRow"/> each past <paramref name="fixedCost"/> a hold, over this
    /// store's rows scaled to the lab's <see cref="LabListedRows"/>.
    /// </summary>
    private static Func<long, long, TimeSpan> LabScaledHost(TimeSpan fixedCost, double microsPerRow) =>
        (rows, listed) => fixedCost + TimeSpan.FromMicroseconds(rows * microsPerRow * LabListedRows / Math.Max(1, listed));

    private static async Task<PairRead> ReadPairPastTheLimitAsync(PerformanceMonitorLite.Database.DuckDbInitializer store, TimeSpan fixedCost, double microsPerRow)
    {
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetHoldTimeForTests(LabScaledHost(fixedCost, microsPerRow));
        try
        {
            return await ReadPairInTheListHoldAsync(store, TimeSpan.Zero, pathHoldFixedCost: true);
        }
        finally
        {
            DuckDbFactCollector.SetHoldTimeForTests(null);
        }
    }

    /// <summary>
    /// A read past its one-hold limit (a zero target) on a host at the lab build box's 0.29 us a row, at the derived path's own fixed
    /// cost a hold: its first hold reads the smallest database, and what is left, at the rate that hold measured, is estimated inside
    /// the writers' park tail, so it is one final hold. Two statements with the lock let go between them, a line that names the rule and
    /// its figures, and the rows of the read that fits one hold.
    /// </summary>
    [Fact]
    public async Task APastLimitReadAtTheLabHostsRate_ReadsTheRestInOneHold_WithTheLockLetGoBetween_AndReturnsTheOneHoldRows()
    {
        var store = await ThreeDatabaseArchiveStoreAsync();
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();

        var past = await ReadPairPastTheLimitAsync(store, DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost, 0.29);

        Assert.False(past.HotOnly);
        Assert.Equal(1, one.Statements);
        Assert.Equal(2, past.Statements);
        Assert.Equal(1, past.LockReleases);
        var rest = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("reads the rest in one hold after hold 1, decided by the measured rate: ", rest, StringComparison.Ordinal);
        Assert.Contains("at 250 ms a hold", rest, StringComparison.Ordinal);
        Assert.Contains("inside the writers' configured park tail of 4000 ms", rest, StringComparison.Ordinal);
        Assert.Equal(one.Rows, past.Rows);
        Assert.Equal(past.Full, past.Rows);
    }

    /// <summary>
    /// The same read with every derived file removed: its source reads every archive file whole
    /// (<see cref="PerformanceMonitorLite.Database.QueryStoreReducedSource.ReadsOnlyRawArchiveFiles"/>), so what is left is set against
    /// the park tail at the raw archive's fixed cost and no less, and at the lab's rate it is one final hold. The source reads no derived
    /// file, and the rows are the read that fits one hold's.
    /// </summary>
    [Fact]
    public async Task APastLimitReadOfTheRawArchive_IsSetAgainstTheParkTailAtTheRawArchivesFixedCost_AndReadsTheRestInOneHold()
    {
        var store = await ThreeDatabaseArchiveStoreAsync(derivedFiles: false);
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();

        var past = await ReadPairPastTheLimitAsync(store, DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost, 0.29);

        Assert.False(past.HotOnly);
        Assert.Equal(2, past.Statements);
        Assert.Equal(1, past.LockReleases);
        var rest = Assert.Single(lines, l => l.Contains("after hold 1,", StringComparison.Ordinal));
        Assert.Contains("reads the rest in one hold after hold 1", rest, StringComparison.Ordinal);
        Assert.Contains($"at {(long)DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost.TotalMilliseconds} ms a hold", rest, StringComparison.Ordinal);
        Assert.Equal(0, past.Tally.DerivedFileReads);
        Assert.Equal(one.Rows, past.Rows);
        Assert.Equal(past.Full, past.Rows);
    }

    /// <summary>
    /// The lab shapes (6,062,585 listed rows, a 1.3 s target): the first hold reads the 840,000 rows its price allows. At the lab build
    /// box's 0.29 us a row the rest is estimated about 2.52 s on the derived path, and 3.73 s on the raw archive's, whose first hold is
    /// mostly its fixed cost and so is priced at a quarter of its whole hold's rate. Both are inside the park tail's 4 s cap, so the read is
    /// 2 holds where the tail writers park for is at its cap. Where it is shorter, as the shipped 1 s tail is until reads that long have
    /// held the lock, the rest is set against that tail and splits again (the store tests read that). At the slow-host regime's 2 us
    /// (derived) and 2.5 us (raw) the rest is estimated past the cap and splits, and the next hold, sized from that rate, ends at the target.
    /// </summary>
    [Fact]
    public void TheLabShapes_ReadTheRestInOneHoldAtTheLabHostsRate_AndSplitAtTheSlowHostsRate()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var derivedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var rawCost = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;
        Assert.Equal(TimeSpan.FromSeconds(4), ceiling);

        var first = DuckDbFactCollector.FirstBatchRows(LabListedRows, TimeSpan.Zero, target);
        Assert.Equal(840_000, first);
        var rest = LabListedRows - first;
        TimeSpan Held(TimeSpan fixedCost, double microsPerRow, long rows) => fixedCost + TimeSpan.FromMicroseconds(rows * microsPerRow);

        var derivedLab = DuckDbFactCollector.RemainderCeilingEstimate(rest, first, Held(derivedCost, 0.29, first), derivedCost, derivedCost);
        Assert.InRange((long)derivedLab.TotalMilliseconds, 2_521, 2_522);
        Assert.True(DuckDbFactCollector.RemainderTakesOneHold(derivedLab, ceiling));
        var rawLab = DuckDbFactCollector.RemainderCeilingEstimate(rest, first, Held(rawCost, 0.29, first), rawCost, rawCost);
        Assert.InRange((long)rawLab.TotalMilliseconds, 3_732, 3_733);
        Assert.True(DuckDbFactCollector.RemainderTakesOneHold(rawLab, ceiling));

        foreach (var (cost, micros) in new[] { (derivedCost, 2.0), (rawCost, 2.5) })
        {
            var held = Held(cost, micros, first);
            Assert.True(held <= ceiling, $"the first hold at {micros} us a row took {held}");
            var slow = DuckDbFactCollector.RemainderCeilingEstimate(rest, first, held, cost, cost);
            Assert.False(DuckDbFactCollector.RemainderTakesOneHold(slow, ceiling), $"the rest at {micros} us a row is estimated {slow}");
            var next = DuckDbFactCollector.NextBatchRows(first, held, target, cost, cost, floorRows: 0);
            var nextHeld = Held(cost, micros, next);
            Assert.InRange(nextHeld, target - TimeSpan.FromMilliseconds(1), target);
        }
    }

    /// <summary>
    /// The estimate of one final hold over what is left: the path's fixed cost and every row left at the hold before's own time per row
    /// times the margin, the longer of the two ends of a mixed source's fixed cost, the whole hold's rate when the hold took no longer
    /// than its fixed cost, and past any ceiling when the hold read no row. A final hold estimated at the park tail itself is one hold.
    /// </summary>
    [Fact]
    public void TheRemaindersEstimate_IsTheMeasuredRateTimesTheMargin_AndAHoldAtTheParkTailIsOneHold()
    {
        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var derived = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var raw = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;
        Assert.Equal(1.5, DuckDbFactCollector.PlanRegressionRemainderRateMargin);

        /* 1,000 rows in 1,250 ms, 1 ms a row past the 250 ms: 2,000 rows left at 1.5 ms each and 250 ms, 3,250 ms. */
        Assert.Equal(TimeSpan.FromMilliseconds(3_250), DuckDbFactCollector.RemainderCeilingEstimate(2_000, 1_000, TimeSpan.FromMilliseconds(1_250), derived, derived));
        /* A mixed source: at 950 ms the statement's 0.3 ms a row is under a quarter of the whole hold's 1.25, so the rate is 0.3125 ms a
           row, 950 + 937.5 = 1,887.5 ms, shorter than the derived end's 3,250 ms. */
        Assert.Equal(TimeSpan.FromMilliseconds(3_250), DuckDbFactCollector.RemainderCeilingEstimate(2_000, 1_000, TimeSpan.FromMilliseconds(1_250), raw, derived));
        /* A hold no longer than its fixed cost: its whole 900 ms is the rate's, 0.9 ms a row, 950 + 2,000 x 1.35 = 3,650 ms. */
        Assert.Equal(TimeSpan.FromMilliseconds(3_650), DuckDbFactCollector.RemainderCeilingEstimate(2_000, 1_000, TimeSpan.FromMilliseconds(900), raw, raw));
        Assert.False(DuckDbFactCollector.RemainderTakesOneHold(DuckDbFactCollector.RemainderCeilingEstimate(2_000, 0, TimeSpan.FromSeconds(1), derived, derived), ceiling));

        Assert.True(DuckDbFactCollector.RemainderTakesOneHold(ceiling, ceiling));
        Assert.False(DuckDbFactCollector.RemainderTakesOneHold(ceiling + TimeSpan.FromTicks(1), ceiling));
        /* 2,500 rows left at 1 ms a row: 250 + 3,750 = 4,000 ms, the park tail itself. */
        Assert.True(DuckDbFactCollector.RemainderTakesOneHold(
            DuckDbFactCollector.RemainderCeilingEstimate(2_500, 1_000, TimeSpan.FromMilliseconds(1_250), derived, derived), ceiling));
    }

    /// <summary>
    /// A later hold's rows, on both paths, from the statement's own time per row: the hold's time less the path's fixed cost over its rows,
    /// into what the target leaves after that fixed cost. Never below the next database. A hold no longer than its fixed cost is sized
    /// from the whole hold, never every pending row.
    /// </summary>
    [Fact]
    public void ALaterHold_IsSizedFromTheStatementsOwnTimePerRow_OnBothPaths()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var derived = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var raw = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;

        /* Derived: 1,000 rows in 1,250 ms, 1,000 of them the statement's, 1 ms a row, into the 1,050 ms the target leaves. */
        Assert.Equal(1_050, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_250), target, derived, floorRows: 10));
        /* Raw archive: 1,000 rows in 1,450 ms, 500 of them the statement's, 0.5 ms a row, into the 350 ms the target leaves. */
        Assert.Equal(700, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_450), target, raw, floorRows: 10));
        /* Never below the next database. */
        Assert.Equal(5_000, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_250), target, derived, floorRows: 5_000));
        Assert.Equal(5_000, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_450), TimeSpan.Zero, raw, floorRows: 5_000));
        /* A hold no longer than its fixed cost says nothing of a row's time: the whole hold's rate, 1,000 rows in 250 ms (or 950 ms) into
           1,300 ms. */
        Assert.Equal(5_200, DuckDbFactCollector.NextBatchRows(1_000, derived, target, derived, floorRows: 10));
        Assert.Equal(1_368, DuckDbFactCollector.NextBatchRows(1_000, raw, target, raw, floorRows: 10));
    }

    /// <summary>
    /// A source that reads some archive files whole has a fixed cost a hold somewhere between the derived path's and the raw archive's,
    /// and its later hold takes the fewer rows of the two ends. Inside the target the derived end sizes fewer: 1,000 rows in 1,280 ms is
    /// 1,019 rows at 250 ms a hold and 1,060 at 950 ms. Past it the raw end does: 1,000 rows in 2,000 ms is 600 rows at 250 ms and 333
    /// at 950 ms.
    /// </summary>
    [Fact]
    public void ALaterHoldOfAMixedSource_IsSizedAtWhicheverEndOfItsFixedCostSizesFewerRows()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var derived = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var raw = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;
        Assert.Equal(derived, DuckDbFactCollector.LowestHoldFixedCost(null));

        Assert.Equal(1_019, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_280), target, raw, derived, floorRows: 10));
        Assert.Equal(333, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(2_000), target, raw, derived, floorRows: 10));
        /* A source with no raw file: both ends are the derived path's. */
        Assert.Equal(1_050, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_250), target, derived, derived, floorRows: 10));
    }

    /// <summary>
    /// The floor that keeps a later hold at the next database raises the batch's budget, never the remainder's: with a rate that reads 100
    /// rows a hold and 1,500 rows left (1,000 and 500), the floor of 1,000 would fold the whole remainder into one hold, 1.5 times the
    /// largest database. Set against the 100 rows the rate allows, the batch is the largest database alone.
    /// </summary>
    [Fact]
    public void TheNextDatabaseFloor_DoesNotFoldTheRemainderIntoOneHold()
    {
        var pending = new List<DuckDbFactCollector.PlanRegressionDatabase> { new("Db1", 1_000), new("Db2", 500) };

        var (databases, rows) = DuckDbFactCollector.TakeBatch(pending, budget: 1_000, foldRemainder: true, foldBudget: 100);

        Assert.Equal(["Db1"], databases);
        Assert.Equal(1_000, rows);
        Assert.Equal(["Db2"], pending.Select(d => d.Name));
    }

    /// <summary>
    /// A hold just past its fixed cost says almost nothing of a row's time, so its rows are priced at no less than a quarter of the whole
    /// hold's rate, and the rest is not folded as if rows cost nothing. 10,000 rows in 251 ms at 250 ms a hold is 0.1 us a row past the
    /// fixed cost, which would put 6,000,000 rows left at 1.15 s, inside the park tail. A quarter of the whole hold's 25.1 us a row is
    /// 6.275, about 56.7 s. A hold no longer than its fixed cost (249 ms) is priced at the whole hold, past the tail too.
    /// </summary>
    [Fact]
    public void AHoldJustPastItsFixedCost_PricesItsRowsAtAQuarterOfTheWholeHold_SoTheRestIsNotFoldedAsIfRowsCostNothing()
    {
        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var derived = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        Assert.Equal(0.25, DuckDbFactCollector.PlanRegressionStatementRateFloorShare);

        Assert.Equal(6.275, DuckDbFactCollector.StatementMicrosPerRow(10_000, TimeSpan.FromMilliseconds(251), derived), 9);
        var justPast = DuckDbFactCollector.RemainderCeilingEstimate(6_000_000, 10_000, TimeSpan.FromMilliseconds(251), derived, derived);
        Assert.InRange((long)justPast.TotalMilliseconds, 56_724, 56_725);
        Assert.False(DuckDbFactCollector.RemainderTakesOneHold(justPast, ceiling), $"the rest is estimated {justPast}");
        var atFixed = DuckDbFactCollector.RemainderCeilingEstimate(6_000_000, 10_000, TimeSpan.FromMilliseconds(249), derived, derived);
        Assert.False(DuckDbFactCollector.RemainderTakesOneHold(atFixed, ceiling), $"the rest is estimated {atFixed}");

        /* The next hold is sized from the same floored rate: 1,050 ms the target leaves at 6.275 us a row, not at 0.1. */
        Assert.Equal(167_330, DuckDbFactCollector.NextBatchRows(10_000, TimeSpan.FromMilliseconds(251), DuckDbFactCollector.PlanRegressionComparePairHoldTarget, derived, floorRows: 0));
        /* A hold whose statement is most of it is priced at the statement's own rate: 1,000 rows in 1,250 ms is 1 ms a row. */
        Assert.Equal(1_000, DuckDbFactCollector.StatementMicrosPerRow(1_000, TimeSpan.FromMilliseconds(1_250), derived), 9);
    }

    /// <summary>
    /// The remainder's line names the figures its estimate was made from: the end of a mixed source's fixed cost whose estimate it is,
    /// that end's time per row and the margin, so 250 + 2,000 x 1 x 1.5 = 3,250 ms reads off the line. One database left that does not fit
    /// is read alone, as no hold splits a database, and the line says so rather than that the rest splits.
    /// </summary>
    [Fact]
    public void TheRemaindersLine_NamesTheFiguresItsEstimateWasMadeFrom_AndOneDatabaseLeftIsReadAlone()
    {
        var derived = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var raw = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;
        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var held = TimeSpan.FromMilliseconds(1_250);

        var (estimate, fixedCost, rate) = DuckDbFactCollector.RemainderEstimate(2_000, 1_000, held, raw, derived);
        Assert.Equal(TimeSpan.FromMilliseconds(3_250), estimate);
        Assert.Equal(derived, fixedCost);
        Assert.Equal(1_000, rate, 9);

        var line = DuckDbFactCollector.DescribeRemainder("SRV", 7, 1, 1_000, held, fixedCost, rate, 2_000, 2, estimate, ceiling);
        Assert.Equal(
            "Plan regression cost read for SRV (server 7) reads the rest in one hold after hold 1, decided by the measured rate: 1000.000 us a row over 1000 rows in 1250 ms at 250 ms a hold, times the margin of 1.5, 2000 rows left in 2 databases estimated 3250 ms, inside the writers' configured park tail of 4000 ms",
            line);

        var one = DuckDbFactCollector.DescribeRemainder("SRV", 7, 3, 1_000, held, fixedCost, rate, 2_000, 1, estimate, TimeSpan.FromSeconds(1));
        Assert.Contains("reads the one database left alone, as no hold splits a database, after hold 3,", one, StringComparison.Ordinal);
        Assert.Contains("past the writers' configured park tail of 1000 ms", one, StringComparison.Ordinal);
        Assert.DoesNotContain("splits the rest", one, StringComparison.Ordinal);
    }
}
