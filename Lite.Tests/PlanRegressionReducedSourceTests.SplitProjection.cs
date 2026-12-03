using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10330: a compare's read past its one-hold limit splits only when the split is projected to be shorter than the one hold, and the
/// holds after a split's first are sized from the statement's own time per row. Every time is injected or counted, never measured.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private async Task<PerformanceMonitorLite.Database.DuckDbInitializer> ThreeDatabaseArchiveStoreAsync()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        return store;
    }

    /// <summary>
    /// A read past its one-hold limit (a zero target) whose split is projected longer, at the path's own fixed cost a hold, takes one
    /// hold, logs that it passed the limit and why, reads the archive no more often than the read that fits one hold, and returns its rows.
    /// </summary>
    [Fact]
    public async Task APastLimitReadWhoseSplitIsLonger_TakesOneHold_LogsTheLimit_AndReturnsTheOneHoldRows()
    {
        var store = await ThreeDatabaseArchiveStoreAsync();
        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();

        var past = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero, pathHoldFixedCost: true);

        Assert.False(past.HotOnly);
        Assert.Equal(1, one.Statements);
        Assert.Equal(1, past.Statements);
        Assert.Equal(0, past.LockReleases);
        var limit = Assert.Single(lines, l => l.Contains("passed its one-hold limit", StringComparison.Ordinal));
        Assert.Contains("took one hold, because a split would take longer", limit, StringComparison.Ordinal);
        Assert.Contains("a split into 3 holds", limit, StringComparison.Ordinal);
        /* The issue's count: the read past the limit reads the archive no more times than the read that fits one hold. Not vacuous: the
           one hold reads the derived files. */
        Assert.True(one.Tally.DerivedFileReads > 0, "the one-hold read read no derived file");
        Assert.Equal(one.Tally.Builds, past.Tally.Builds);
        Assert.Equal(one.Tally.DerivedFileReads, past.Tally.DerivedFileReads);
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

        var split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);

        Assert.Equal(3, split.Statements);
        Assert.Equal(2, split.LockReleases);
        Assert.DoesNotContain(lines, l => l.Contains("passed its one-hold limit", StringComparison.Ordinal));
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(split.Full, split.Rows);
    }

    /// <summary>
    /// The projection: at the measured fixed cost of either path, the probe's read (6,062,585 listed rows over 40 databases, a 1.3 s
    /// target) splits into 8 holds on the derived path and 22 on the raw archive, each projected longer than its one hold. With a fixed cost of none the split is the shorter answer.
    /// </summary>
    [Fact]
    public void TheSplitsProjection_IsLongerThanOneHoldAtEitherPathsFixedCost_AndShorterAtNone()
    {
        const long Listed = 6_062_585;
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var oneHold = DuckDbFactCollector.EstimatedStatement(Listed);

        var derived = DuckDbFactCollector.ProjectedSplit(Listed, 40, target, DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost);
        Assert.Equal(8, derived.Holds);
        Assert.True(derived.Total > oneHold, $"derived split {derived.Total} against one hold {oneHold}");

        var raw = DuckDbFactCollector.ProjectedSplit(Listed, 40, target, DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost);
        Assert.Equal(22, raw.Holds);
        Assert.True(raw.Total > oneHold, $"raw split {raw.Total} against one hold {oneHold}");

        var free = DuckDbFactCollector.ProjectedSplit(Listed, 40, target, TimeSpan.Zero);
        Assert.True(free.Total < oneHold, $"split at no fixed cost {free.Total} against one hold {oneHold}");

        Assert.Equal(DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost, DuckDbFactCollector.HoldFixedCost(null));
    }

    /// <summary>
    /// A later hold's rows, on both paths, from the statement's own time per row: the hold's time less the path's fixed cost over its rows,
    /// into what the target leaves after that fixed cost. Never below the next database, and every pending row when the hold took no
    /// longer than its fixed cost.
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
        /* A hold no longer than its fixed cost says nothing of a row's time: every pending row. */
        Assert.Equal(long.MaxValue, DuckDbFactCollector.NextBatchRows(1_000, derived, target, derived, floorRows: 10));
    }
}
