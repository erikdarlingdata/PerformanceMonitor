using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: the two-window read lists its databases and reads its first batch under one hold, with one reduced source. What it reads is
/// counted here (statements, lock releases, sources built, reads of every derived file), never timed.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private sealed record PairRead(
        List<DuckDbFactCollector.WindowedPlanRegression> Full, List<DuckDbFactCollector.WindowedPlanRegression> Rows,
        int Statements, int LockReleases, QueryStoreReducedSource.ReadTally Tally, bool HotOnly, DuckDbFactCollector.PlanRegressionStatementTime Time);

    /// <summary>
    /// The pair read of the windows ending two hours ago and now, as the compare makes it (the first batch under the list's hold),
    /// beside one statement over every raw row of every database.
    /// </summary>
    private static async Task<PairRead> ReadPairInTheListHoldAsync(DuckDbInitializer store, TimeSpan holdTarget, PlanRegressionCostKeep? keep = null)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Context(Now);
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);

        List<DuckDbFactCollector.WindowedPlanRegression> full;
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            full = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        }

        var statements = 0;
        var lockReleases = 0;
        var tally = QueryStoreReducedSource.TallyForTests();
        var (rows, time) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) =>
            {
                statements++;
                return DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source);
            },
            () => lockReleases++, null, holdTarget, both,
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
            firstBatchInListHold: true, keep: keep);

        static List<DuckDbFactCollector.WindowedPlanRegression> Cut(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
            rows.GroupBy(r => r.Window).OrderBy(g => g.Key)
                .SelectMany(g => DuckDbFactCollector.InRankOrder(g, r => r.Row.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit))
                .ToList();

        return new PairRead(Cut(full), Cut(rows), statements, lockReleases, tally, plan.IsHot(Table), time);
    }

    /// <summary>
    /// The three settings the read's holds depend on, in every combination: a hold target every database fits (an hour) or none does
    /// (zero), the archive file's derived file built or not, and a plan that reads the hot table alone or the archive too. Three
    /// databases. Every combination returns the rows, in the order, of one statement over every raw row. With room, the read is one
    /// statement under one hold with one source, and the derived files are read five times: once by the list and four times by the
    /// statement. With no room it is a statement per database, the first under the list's hold, each hold with a source of its own.
    /// </summary>
    [Theory]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    public async Task TheTwoWindowRead_ReturnsTheOneStatementRows_AndItsHoldsAndReadsAreCounted(bool room, bool derivedFile, bool hotOnly)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        /* A row twenty days old, before every window: the only row the archive holds when the plan is to read the hot table alone. */
        rows.Add(Snapshot(6, 1, Now.AddDays(-20), Now.AddDays(-20), 10_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, hotOnly ? Now.AddDays(-18) : Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        if (derivedFile) await ReconcileAsync(store);
        var derivedFolder = Path.Combine(store.ArchivePath, QueryStoreDerivedFiles.DirectoryName);
        Assert.Equal(derivedFile, Directory.Exists(derivedFolder) && Directory.GetFiles(derivedFolder, "*.parquet").Length > 0);

        var read = await ReadPairInTheListHoldAsync(store, room ? TimeSpan.FromHours(1) : TimeSpan.Zero);

        Assert.Equal(hotOnly, read.HotOnly);
        /* Not vacuous: the one statement finds the regressed queries of all three databases. */
        Assert.Equal(["Db1", "Db2", "Db3"], read.Full.Select(r => r.Row.Candidate.DatabaseName).Distinct().Order());
        Assert.Equal(read.Full, read.Rows);

        var holds = room ? 1 : 3;
        Assert.Equal(holds, read.Statements);
        Assert.Equal(holds - 1, read.LockReleases);
        Assert.Equal(holds, read.Tally.Builds);
        Assert.InRange(read.Tally.KeyReads, 0, holds);
        /* The list once, in the first hold, and each statement four times: the multi-plan gate, the keys the source holds more than once,
           and the aggregate and the pass-through that split the intervals by them. */
        Assert.Equal(derivedFile && !hotOnly ? 1 + 4 * holds : 0, read.Tally.DerivedFileReads);
    }

    /// <summary>
    /// The first batch's rows: the list's own time prices the statement, a fixed number of list times plus a number of list times for
    /// every listed row, and the batch takes the rows that fit what is left of the target.
    /// </summary>
    [Fact]
    public void TheFirstBatch_TakesTheRowsTheListsTimeSaysFitTheTarget()
    {
        const double fixedTimes = DuckDbFactCollector.PlanRegressionStatementFixedListTimes;
        const double rowTimes = DuckDbFactCollector.PlanRegressionStatementRowListTimes;
        var list = TimeSpan.FromMilliseconds(125);
        TimeSpan ListTimes(double times) => TimeSpan.FromTicks((long)(list.Ticks * times));

        /* Room for the fixed cost and twice the listed rows. */
        Assert.Equal(2000, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, ListTimes(fixedTimes + 2 * rowTimes)));
        /* The hold so far comes out of the target. */
        Assert.Equal(1000, DuckDbFactCollector.FirstBatchRows(1000, list, ListTimes(rowTimes), ListTimes(fixedTimes + 2 * rowTimes)));
        /* The fixed cost alone fills the target, or the target is already spent, or it is zero: no rows, so the largest database alone. */
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, ListTimes(fixedTimes)));
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(1000, list, ListTimes(fixedTimes + rowTimes), ListTimes(fixedTimes + rowTimes)));
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, TimeSpan.Zero));
        /* A list too quick to time prices nothing. */
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(1000, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.FromSeconds(3)));
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(long.MaxValue / 2, TimeSpan.FromTicks(1), TimeSpan.Zero, TimeSpan.FromSeconds(3)));
    }

    /// <summary>
    /// A measured ratio prices the rest of the statement in place of the lab's rows factor: the same target holds fewer rows when the
    /// store's own statement ran 58 list times than when it ran the lab's 28, and the fixed cost stays the lab's.
    /// </summary>
    [Fact]
    public void TheFirstBatch_IsPricedFromTheMeasuredRatio_WhenTheServerHasOne_AndFromTheConstantsWhenItHasNone()
    {
        const double fixedTimes = DuckDbFactCollector.PlanRegressionStatementFixedListTimes;
        var list = TimeSpan.FromMilliseconds(125);
        TimeSpan ListTimes(double times) => TimeSpan.FromTicks((long)(list.Ticks * times));
        var target = ListTimes(fixedTimes + 100);

        /* None: the constants, 20 list times for every listed row, so 100 list times past the fixed cost read 5 times the listed rows. */
        Assert.Equal(5000, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, target));
        Assert.Equal(5000, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, target, statementListRatio: null));
        /* The constants' own total as a measurement is the constants. */
        Assert.Equal(5000, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, target, DuckDbFactCollector.PlanRegressionStatementRatioFloor));
        /* Measured at 58 list times, 50 of them past the fixed cost: twice the listed rows. */
        Assert.Equal(2000, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, target, fixedTimes + 50));
        /* The hold so far still comes out of the target. */
        Assert.Equal(1000, DuckDbFactCollector.FirstBatchRows(1000, list, ListTimes(50), target, fixedTimes + 50));
        /* The fixed cost alone filling the target is zero rows whatever the ratio. */
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(1000, list, TimeSpan.Zero, ListTimes(fixedTimes), fixedTimes + 50));
    }

    /// <summary>
    /// The ratio used is held between the lab constants' total (a cheap window must not price a heavy one below the lab) and four times
    /// it (a stalled hold must not split every later read): at each bound, past it, and for a value that is no number.
    /// </summary>
    [Fact]
    public void AMeasuredRatio_IsHeldBetweenTheFloorAndTheCeiling()
    {
        const double floor = DuckDbFactCollector.PlanRegressionStatementRatioFloor;
        const double ceiling = DuckDbFactCollector.PlanRegressionStatementRatioCeiling;
        Assert.Equal(28, floor);
        Assert.Equal(112, ceiling);

        Assert.Equal(floor, DuckDbFactCollector.StatementRatioUsed(null));
        Assert.Equal(floor, DuckDbFactCollector.StatementRatioUsed(13));
        Assert.Equal(floor, DuckDbFactCollector.StatementRatioUsed(floor));
        Assert.Equal(59, DuckDbFactCollector.StatementRatioUsed(59));
        Assert.Equal(ceiling, DuckDbFactCollector.StatementRatioUsed(ceiling));
        Assert.Equal(ceiling, DuckDbFactCollector.StatementRatioUsed(5000));
        Assert.Equal(floor, DuckDbFactCollector.StatementRatioUsed(double.NaN));
        Assert.Equal(floor, DuckDbFactCollector.StatementRatioUsed(double.PositiveInfinity));

        /* The same rows at the ceiling whatever lies past it, and at the floor whatever lies below it. */
        var list = TimeSpan.FromMilliseconds(40);
        var target = TimeSpan.FromSeconds(3);
        Assert.Equal(
            DuckDbFactCollector.FirstBatchRows(1_000_000, list, TimeSpan.Zero, target, ceiling),
            DuckDbFactCollector.FirstBatchRows(1_000_000, list, TimeSpan.Zero, target, 1_000_000));
        Assert.Equal(
            DuckDbFactCollector.FirstBatchRows(1_000_000, list, TimeSpan.Zero, target),
            DuckDbFactCollector.FirstBatchRows(1_000_000, list, TimeSpan.Zero, target, 3));
        Assert.True(
            DuckDbFactCollector.FirstBatchRows(1_000_000, list, TimeSpan.Zero, target, ceiling) < DuckDbFactCollector.FirstBatchRows(1_000_000, list, TimeSpan.Zero, target));
    }

    /// <summary>
    /// What a first batch's statement shows is its ratio for every listed row: the whole statement as it ran, or the rest of it past the
    /// fixed cost scaled up from the share of the rows it read.
    /// </summary>
    [Fact]
    public void AFirstStatementsRatio_IsReadAsForEveryListedRow()
    {
        var list = TimeSpan.FromMilliseconds(50);
        TimeSpan ListTimes(double times) => TimeSpan.FromTicks((long)(list.Ticks * times));

        /* Every row: the statement's own 60 list times. */
        Assert.Equal(60, DuckDbFactCollector.MeasuredStatementRatio(ListTimes(60), list, 1000, 1000)!.Value, 6);
        /* A quarter of the rows in 8 + 13 list times: 13 past the fixed cost for a quarter, so 52 for all of them. */
        Assert.Equal(60, DuckDbFactCollector.MeasuredStatementRatio(ListTimes(21), list, 250, 1000)!.Value, 6);
        /* Less than the fixed cost: no row cost to scale, the fixed cost alone. */
        Assert.Equal(8, DuckDbFactCollector.MeasuredStatementRatio(ListTimes(3), list, 250, 1000)!.Value, 6);
        /* Nothing to measure against. */
        Assert.Null(DuckDbFactCollector.MeasuredStatementRatio(ListTimes(60), TimeSpan.Zero, 1000, 1000));
        Assert.Null(DuckDbFactCollector.MeasuredStatementRatio(ListTimes(60), list, 0, 1000));
        Assert.Null(DuckDbFactCollector.MeasuredStatementRatio(ListTimes(60), list, 1000, 0));
    }

    private sealed class ManualTime : TimeProvider
    {
        private long _ticks;
        public override long GetTimestamp() => _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public void Advance(TimeSpan by) => _ticks += by.Ticks;
    }

    /// <summary>A server's measured ratio is its own, the latest replaces the last, it lasts a day, and a store whose rows were replaced loses it.</summary>
    [Fact]
    public void ARemembered_RatioBelongsToItsServer_ExpiresAfterADay_AndIsClearedWithTheKeep()
    {
        var time = new ManualTime();
        var keep = new PlanRegressionCostKeep(time);

        Assert.False(keep.TryGetStatementRatio(1, out _));
        keep.RememberStatementRatio(1, 40);
        keep.RememberStatementRatio(2, 70);
        Assert.True(keep.TryGetStatementRatio(1, out var one));
        Assert.Equal(40, one);
        Assert.True(keep.TryGetStatementRatio(2, out var two));
        Assert.Equal(70, two);
        Assert.False(keep.TryGetStatementRatio(3, out _));

        keep.RememberStatementRatio(1, 45);
        Assert.True(keep.TryGetStatementRatio(1, out one));
        Assert.Equal(45, one);

        time.Advance(PlanRegressionCostKeep.StatementRatioKeepFor);
        Assert.True(keep.TryGetStatementRatio(1, out _));
        time.Advance(TimeSpan.FromTicks(1));
        Assert.False(keep.TryGetStatementRatio(1, out _));

        keep.RememberStatementRatio(2, 70);
        keep.Clear();
        Assert.False(keep.TryGetStatementRatio(2, out _));
    }

    /// <summary>
    /// The two-window read prices its first batch from the lab constants on a store with no measurement, keeps the ratio its first
    /// statement showed, and prices the next read of the same server from it. The ratio is what the statement showed, so it is at least
    /// the fixed cost, and the pricing carries the list's time and the estimated and actual holds for the log line.
    /// </summary>
    [Fact]
    public async Task TheTwoWindowRead_KeepsTheFirstStatementsRatio_AndPricesTheNextReadFromIt()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        var keep = new PlanRegressionCostKeep();

        var first = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1), keep);

        var coldPricing = Assert.NotNull(first.Time.FirstBatch);
        Assert.False(coldPricing.Measured);
        Assert.Equal(DuckDbFactCollector.PlanRegressionStatementRatioFloor, coldPricing.Ratio);
        Assert.True(coldPricing.List > TimeSpan.Zero);
        Assert.True(coldPricing.EstimatedHold >= coldPricing.List * DuckDbFactCollector.PlanRegressionStatementFixedListTimes);
        Assert.True(coldPricing.ActualHold > TimeSpan.Zero);
        Assert.True(keep.TryGetStatementRatio(ServerId, out var kept));
        Assert.True(kept >= DuckDbFactCollector.PlanRegressionStatementFixedListTimes);
        Assert.False(keep.TryGetStatementRatio(ServerId + 1, out _));

        var second = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1), keep);

        var warmPricing = Assert.NotNull(second.Time.FirstBatch);
        Assert.True(warmPricing.Measured);
        Assert.Equal(DuckDbFactCollector.StatementRatioUsed(kept), warmPricing.Ratio);
        /* The same rows either way: pricing moves where a read splits, never what it returns. */
        Assert.Equal(first.Rows, second.Rows);

        /* A read whose server has no measurement reads from the constants again. */
        var other = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1), new PlanRegressionCostKeep());
        Assert.False(Assert.NotNull(other.Time.FirstBatch).Measured);
    }
}
