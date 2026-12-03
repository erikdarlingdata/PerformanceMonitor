using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10330: a compare's read past its one-hold limit takes one hold only while that hold is estimated inside the writers' park tail and
/// the split is projected longer than the one hold, and the holds after a split's first are sized from the statement's own time per
/// row. Every time is injected or counted, never measured.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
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
    /// A read past its one-hold limit (a zero target) whose split is projected longer, at the path's own fixed cost a hold, with nothing
    /// held before its statement, takes one hold, logs that the projection decided, reads the archive no more often than the read that
    /// fits one hold, and returns its rows.
    /// </summary>
    [Fact]
    public async Task APastLimitReadWhoseSplitIsLonger_TakesOneHold_LogsTheLimit_AndReturnsTheOneHoldRows()
    {
        var store = await ThreeDatabaseArchiveStoreAsync();
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);

        var past = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero, pathHoldFixedCost: true);

        Assert.False(past.HotOnly);
        Assert.Equal(1, one.Statements);
        Assert.Equal(1, past.Statements);
        Assert.Equal(0, past.LockReleases);
        var limit = Assert.Single(lines, l => l.Contains("is estimated past its one-hold limit", StringComparison.Ordinal));
        Assert.Contains("takes one hold, decided by the projection", limit, StringComparison.Ordinal);
        Assert.Contains("a split into 3 holds", limit, StringComparison.Ordinal);
        Assert.Contains("at 250 ms a hold", limit, StringComparison.Ordinal);
        /* The issue's count: the read past the limit reads the archive no more times than the read that fits one hold. Not vacuous: the
           one hold reads the derived files. */
        Assert.True(one.Tally.DerivedFileReads > 0, "the one-hold read read no derived file");
        Assert.Equal(one.Tally.Builds, past.Tally.Builds);
        Assert.Equal(one.Tally.DerivedFileReads, past.Tally.DerivedFileReads);
        Assert.Equal(one.Rows, past.Rows);
        Assert.Equal(past.Full, past.Rows);
    }

    /// <summary>
    /// The same read with every derived file removed: its source reads the archive file whole
    /// (<see cref="PerformanceMonitorLite.Database.QueryStoreReducedSource.ReadsRawArchiveFiles"/>), so its holds are priced at the raw
    /// archive's fixed cost, the split is projected longer at that cost, and the read takes one hold that builds one source and reads no
    /// derived file, and returns the rows of the read that fits one hold.
    /// </summary>
    [Fact]
    public async Task APastLimitReadOfTheRawArchive_IsPricedAtTheRawArchivesFixedCost_AndTakesOneHold()
    {
        var store = await ThreeDatabaseArchiveStoreAsync(derivedFiles: false);
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);

        var past = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero, pathHoldFixedCost: true);

        Assert.False(past.HotOnly);
        Assert.Equal(1, past.Statements);
        Assert.Equal(0, past.LockReleases);
        var limit = Assert.Single(lines, l => l.Contains("is estimated past its one-hold limit", StringComparison.Ordinal));
        Assert.Contains("takes one hold, decided by the projection", limit, StringComparison.Ordinal);
        Assert.Contains($"at {(long)DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost.TotalMilliseconds} ms a hold", limit, StringComparison.Ordinal);
        /* Counted, not timed: the one hold builds one source, as the read that fits one hold does, and no derived file is there to read. */
        Assert.Equal(1, past.Tally.Builds);
        Assert.Equal(one.Tally.Builds, past.Tally.Builds);
        Assert.Equal(0, past.Tally.DerivedFileReads);
        Assert.Equal(one.Rows, past.Rows);
        Assert.Equal(past.Full, past.Rows);
    }

    /// <summary>
    /// The same read at the production target and the path's own fixed cost, whose first hold has already spent the writers' park tail
    /// when its statement starts: its one hold is estimated past the park tail, so it splits into more than one statement, with the lock
    /// let go between them, logs that the park tail decided, and returns the rows of the read that fits one hold.
    /// </summary>
    [Fact]
    public async Task APastParkTailReadAtTheProductionFixedCost_Splits_WithTheLockLetGoBetweenItsHolds()
    {
        var store = await ThreeDatabaseArchiveStoreAsync();
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionOneHoldCeiling);

        var past = await ReadPairInTheListHoldAsync(store, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, pathHoldFixedCost: true);

        Assert.True(past.Statements > 1, $"the read past the park tail took {past.Statements} statement(s)");
        Assert.Equal(past.Statements - 1, past.LockReleases);
        var tail = Assert.Single(lines, l => l.Contains("is estimated past its one-hold limit", StringComparison.Ordinal));
        Assert.Contains("splits, decided by the park tail", tail, StringComparison.Ordinal);
        Assert.Contains($"past the writers' park tail of {(long)DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMilliseconds} ms", tail, StringComparison.Ordinal);
        Assert.Equal(one.Rows, past.Rows);
        Assert.Equal(past.Full, past.Rows);
    }

    /// <summary>
    /// The same read with a fixed cost of none a hold is projected shorter split, so it splits, a hold a database, logs no limit line,
    /// and returns the rows of the read that fits one hold, for the same window pair.
    /// </summary>
    [Fact]
    public async Task APastLimitReadWhoseSplitIsShorter_Splits_AndReturnsTheOneHoldRows()
    {
        var store = await ThreeDatabaseArchiveStoreAsync();
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);

        var split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);

        Assert.Equal(3, split.Statements);
        Assert.Equal(2, split.LockReleases);
        Assert.DoesNotContain(lines, l => l.Contains("is estimated past its one-hold limit", StringComparison.Ordinal));
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(split.Full, split.Rows);
    }

    /// <summary>
    /// The lab shapes: the probe's read (6,062,585 listed rows over 40 databases, a 1.3 s target) is estimated inside the writers' 4 s
    /// park tail on both paths, about 2.98 s derived and 3.68 s raw, so the projection decides, and the split is projected longer than
    /// its one hold on both, 8 holds derived and 22 raw. A raw read of 1.3 times those rows, or a lab-size read at twice the price, is
    /// estimated past the park tail and splits. With a fixed cost of none the split is the shorter answer.
    /// </summary>
    [Fact]
    public void TheLabShapes_AreEstimatedInsideTheParkTail_AndTheirSplitsAreProjectedLonger()
    {
        const long Listed = 6_062_585;
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var derivedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var rawCost = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;
        var oneHold = DuckDbFactCollector.EstimatedStatement(Listed);
        Assert.Equal(TimeSpan.FromSeconds(4), ceiling);

        Assert.Equal(2_978, (long)DuckDbFactCollector.OneHoldCeilingEstimate(Listed, derivedCost).TotalMilliseconds);
        Assert.Equal(3_678, (long)DuckDbFactCollector.OneHoldCeilingEstimate(Listed, rawCost).TotalMilliseconds);
        Assert.True(DuckDbFactCollector.OneHoldCeilingEstimate((long)(Listed * 1.3), derivedCost) <= ceiling);
        Assert.True(DuckDbFactCollector.OneHoldCeilingEstimate((long)(Listed * 1.3), rawCost) > ceiling);
        Assert.True(DuckDbFactCollector.OneHoldCeilingEstimate(Listed, derivedCost, priceFactor: 2.0) > ceiling);

        var derived = DuckDbFactCollector.ProjectedSplit(Listed, 40, target, derivedCost);
        Assert.Equal(8, derived.Holds);
        Assert.True(derived.Total > oneHold, $"derived split {derived.Total} against one hold {oneHold}");

        var raw = DuckDbFactCollector.ProjectedSplit(Listed, 40, target, rawCost);
        Assert.Equal(22, raw.Holds);
        Assert.True(raw.Total > oneHold, $"raw split {raw.Total} against one hold {oneHold}");

        var free = DuckDbFactCollector.ProjectedSplit(Listed, 40, target, TimeSpan.Zero);
        Assert.True(free.Total < oneHold, $"split at no fixed cost {free.Total} against one hold {oneHold}");

        Assert.Equal(derivedCost, DuckDbFactCollector.HoldFixedCost(null));
    }

    /// <summary>
    /// At either path's fixed cost the split is projected longer than one hold for any rows and any number of databases from two, at any
    /// price: holds, at least two, times a fixed cost of at least the statement's own is more than the one hold's fixed cost. So under the
    /// park tail a compare's read past the limit takes one hold, and past it the park tail alone makes it split.
    /// </summary>
    [Fact]
    public void AtEitherPathsFixedCost_TheSplitIsProjectedLongerThanOneHold_ForAnyRowsAndDatabases()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        foreach (var cost in new[] { DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost, DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost })
        foreach (var rows in new long[] { 1, 1_000, 1_360_000, 6_062_585, 100_000_000 })
        foreach (var databases in new[] { 2, 3, 40, 1_000 })
        foreach (var factor in new[] { 1.0, 2.5 })
        {
            var (_, split) = DuckDbFactCollector.ProjectedSplit(rows, databases, target, cost, factor);
            var oneHold = DuckDbFactCollector.EstimatedStatement(rows, factor);
            Assert.True(split > oneHold, $"{rows} rows over {databases} databases at {cost} a hold, factor {factor}: split {split} against one hold {oneHold}");
        }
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
    /// and its later hold takes the fewer rows of the two ends. Inside the target the derived end sizes fewer: 1,000 rows in 1,000 ms is
    /// 1,400 rows at 250 ms a hold and 7,000 at 950 ms. Past it the raw end does: 1,000 rows in 2,000 ms is 600 rows at 250 ms and 333
    /// at 950 ms.
    /// </summary>
    [Fact]
    public void ALaterHoldOfAMixedSource_IsSizedAtWhicheverEndOfItsFixedCostSizesFewerRows()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var derived = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var raw = DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost;
        Assert.Equal(derived, DuckDbFactCollector.LowestHoldFixedCost);

        Assert.Equal(1_400, DuckDbFactCollector.NextBatchRows(1_000, TimeSpan.FromMilliseconds(1_000), target, raw, derived, floorRows: 10));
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
}
