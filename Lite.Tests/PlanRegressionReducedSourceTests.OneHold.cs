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
    /// beside one statement over every raw row of every database. <paramref name="tally"/> is a tally the caller started on its own
    /// flow, so it can read it after a read that throws, and <paramref name="cancel"/> the read's token.
    /// </summary>
    private static async Task<PairRead> ReadPairInTheListHoldAsync(
        DuckDbInitializer store, TimeSpan holdTarget, List<IReadOnlyList<string>?>? batches = null, Action? betweenReads = null,
        QueryStoreReducedSource.ReadTally? tally = null, System.Threading.CancellationToken? cancel = null)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Context(Now);
        if (cancel is { } readToken) context.CancellationToken = readToken;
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
        tally ??= QueryStoreReducedSource.TallyForTests();
        var (rows, time) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) =>
            {
                statements++;
                batches?.Add(databases);
                return DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source);
            },
            () => { lockReleases++; betweenReads?.Invoke(); }, null, holdTarget, both,
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
            firstBatchInListHold: true);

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
        /* #10330: one source, built in the first hold, whether the read is one hold or three. */
        Assert.Equal(1, read.Tally.Builds);
        Assert.InRange(read.Tally.KeyReads, 0, 1);
        Assert.Equal(room ? 0 : 1, read.Tally.Snapshots);
        /* The list once, in the first hold. One statement reads the source four times: the multi-plan gate, the keys the source holds
           more than once, and the aggregate and the pass-through that split the intervals by them. A read that splits reads it once
           more, into its snapshot, and its statements read the snapshot. */
        Assert.Equal(derivedFile && !hotOnly ? (room ? 5 : 2) : 0, read.Tally.DerivedFileReads);
        /* #10330: each hold's statement reads the archive view once outside the source, in its `texts` step, a read that splits included. */
        Assert.Equal(hotOnly ? 0 : holds, read.Tally.ArchiveViewReads);
    }

    /// <summary>
    /// #10330: a compare's read that splits into a hold for each of its three databases reads the archive's derived files no more
    /// often than the same read in one hold, builds one source, not one per hold, and returns the same rows. Counted through the read
    /// tally, never timed.
    /// </summary>
    [Fact]
    public async Task AReadThatSplits_ReadsTheArchiveNoMoreOftenThanOneHold_AndReturnsItsRows()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);

        Assert.False(one.HotOnly);
        Assert.Equal(1, one.Statements);
        Assert.Equal(3, split.Statements);
        /* Not vacuous: the one hold reads the derived files, once for the list and four times in its statement. */
        Assert.True(one.Tally.DerivedFileReads > 0, "the one-hold read read no derived file");
        Assert.InRange(split.Tally.DerivedFileReads, 1, one.Tally.DerivedFileReads);
        Assert.InRange(split.Tally.KeyReads, 0, one.Tally.KeyReads);
        Assert.Equal(one.Tally.Builds, split.Tally.Builds);
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(split.Full, split.Rows);
    }

    /// <summary>
    /// #10330: every batch of a read that splits reads the snapshot its first hold saw. Rows published between its holds, a regressed
    /// query in every database, reach none of the later holds, so the split returns the rows one statement over every database
    /// returned before them.
    /// </summary>
    [Fact]
    public async Task EveryBatchOfASplit_ReadsTheFirstHoldsSnapshot_NotRowsWrittenBetweenItsHolds()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);

        var before = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var published = false;
        var split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero, betweenReads: () =>
        {
            if (published) return;
            published = true;
            var later = new List<Row>();
            later.AddRange(Query(7, "Db1", 900_000));
            later.AddRange(Query(8, "Db2", 900_000));
            later.AddRange(Query(9, "Db3", 900_000));
            Publish(store, later);
        });

        Assert.True(published);
        Assert.Equal(3, split.Statements);
        Assert.Equal(before.Rows, split.Rows);
        /* Not vacuous: the rows published between the holds are rows the statement returns once they are in the store. */
        var after = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        Assert.NotEqual(before.Rows, after.Rows);
    }

    private static readonly TimeSpan HoldTarget = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;

    /// <summary>The source rows an estimate of <paramref name="estimate"/> reads, from the per-row cost: the inverse of <see cref="DuckDbFactCollector.EstimatedStatement"/>.</summary>
    private static long RowsFor(TimeSpan estimate) =>
        (long)((estimate - DuckDbFactCollector.PlanRegressionStatementFixedCost).TotalMicroseconds / DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);

    /// <summary>
    /// The holds a compare's read plans for databases of the given rows, as the read plans them, with every hold taking exactly the time
    /// the per-row cost estimates for it (no timing): the rows each hold reads. The first hold has already spent
    /// <paramref name="heldBeforeStatement"/> of the target on the list and the source.
    /// </summary>
    private static List<long> PlannedHolds(long[] databaseRows, TimeSpan heldBeforeStatement)
    {
        var pending = databaseRows.Select((r, i) => new DuckDbFactCollector.PlanRegressionDatabase("Db" + i, r)).OrderByDescending(d => d.Rows).ThenBy(d => d.Name, StringComparer.Ordinal).ToList();
        var listed = pending.Sum(d => d.Rows);
        var holds = new List<long>();

        var budget = DuckDbFactCollector.FirstBatchRows(listed, heldBeforeStatement, HoldTarget);
        var (_, firstRows) = DuckDbFactCollector.TakeBatch(pending, budget, foldRemainder: false, onlyWhatFits: true);
        holds.Add(firstRows);
        var held = heldBeforeStatement + DuckDbFactCollector.EstimatedStatement(firstRows);
        budget = DuckDbFactCollector.NextBatchRows(firstRows, held, HoldTarget);
        while (pending.Count > 0)
        {
            var (_, rows) = DuckDbFactCollector.TakeBatch(pending, budget, foldRemainder: true);
            holds.Add(rows);
            budget = DuckDbFactCollector.NextBatchRows(rows, DuckDbFactCollector.EstimatedStatement(rows), HoldTarget);
        }

        return holds;
    }

    /// <summary>
    /// The first hold is priced from the rows the list returns and a cost for each row, not from the list's time: a read whose estimate
    /// is within 1.5 times the target is every database in one hold, and a read past that is not.
    /// </summary>
    [Fact]
    public void TheFirstHold_IsPricedFromTheListedRows_AndTakesEveryDatabaseWhenTheReadNearlyFits()
    {
        var spent = TimeSpan.FromMilliseconds(200);
        var edge = RowsFor(HoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance - spent);

        /* The target itself, and past it up to 1.5 times it: one hold. Not a row more. */
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(RowsFor(HoldTarget - spent), spent, HoldTarget));
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(edge, spent, HoldTarget));
        Assert.NotEqual(long.MaxValue, DuckDbFactCollector.FirstBatchRows(edge + 1000, spent, HoldTarget));
        Assert.True(DuckDbFactCollector.FitsOneHold(edge, spent, HoldTarget));
        Assert.False(DuckDbFactCollector.FitsOneHold(edge + 1000, spent, HoldTarget));
        /* The hold so far counts against it. */
        Assert.False(DuckDbFactCollector.FitsOneHold(edge, spent + TimeSpan.FromSeconds(1), HoldTarget));

        /* A read that does not fit takes the rows that end inside the target, not inside 1.5 times it. */
        var first = DuckDbFactCollector.FirstBatchRows(10 * edge, spent, HoldTarget);
        Assert.InRange(first, RowsFor(HoldTarget - spent) - 1000, RowsFor(HoldTarget - spent) + 1000);
        /* No room for even the fixed cost, or a target of zero: no rows, so the smallest database alone. */
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(1000, TimeSpan.Zero, TimeSpan.Zero));
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(10 * edge, HoldTarget, HoldTarget));
        Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(10 * edge, TimeSpan.Zero, DuckDbFactCollector.PlanRegressionStatementFixedCost / 2));
        /* A read of any size is priced without overflow. */
        Assert.Equal(long.MaxValue, DuckDbFactCollector.FirstBatchRows(0, spent, HoldTarget));
        Assert.NotEqual(long.MaxValue, DuckDbFactCollector.FirstBatchRows(long.MaxValue, spent, HoldTarget));
    }

    /// <summary>
    /// The largest read the first hold takes whole ends inside what a budgeted writer's park tail can follow when every row costs what
    /// it did in the slowest lab regime (one DuckDB thread, the lab process sharing its core with a busy loop, every derived file
    /// removed, the failures read running beside the statement), twice its price. The tail follows a read hold only up to 0.8 of the
    /// writer's budget (#9196), so the hold is one the tail counts when the tail the initializer gives a writer is at least as long as it.
    /// </summary>
    [Fact]
    public void TheLargestReadTheFirstHoldTakesWhole_EndsInsideWhatAWritersParkTailFollows_AtTheSlowestLabRate()
    {
        /* Microseconds a row, the fixed cost taken out: the slowest statement of the slowest lab regime, the failures read beside it. */
        const double slowestLabRowMicroseconds = 2.5;
        var fixedCost = DuckDbFactCollector.PlanRegressionStatementFixedCost;
        var budget = LocalDataService.DefaultWriteLockBudget;

        /* The largest read the first hold takes whole, whatever the list and the source have already held, ends at that rate inside
           what the tail follows. One more row than it does not fit. */
        var run = 0;
        foreach (var spent in new[] { TimeSpan.Zero, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(1) })
        {
            var edge = RowsFor(HoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance - spent);
            Assert.True(DuckDbFactCollector.FitsOneHold(edge, spent, HoldTarget));
            Assert.False(DuckDbFactCollector.FitsOneHold(edge + 1_000, spent, HoldTarget));

            var endsAt = spent + fixedCost + TimeSpan.FromMicroseconds(edge * slowestLabRowMicroseconds);
            using var initializer = new DuckDbInitializer(Path.Combine(_tempDir, $"park-tail-{run++}.duckdb"));
            initializer.RecordReadHold(endsAt);
            var tail = initializer.EffectiveWriteLockParkTail(budget);
            Assert.True(tail >= endsAt, $"a hold of {edge} rows spent {spent.TotalMilliseconds:0} ms before it ends at {endsAt.TotalMilliseconds:0} ms, past the {tail.TotalMilliseconds:0} ms a writer's tail follows");
        }
    }

    /// <summary>
    /// The compare's first hold takes a read whole up to 1.5 times its 1.3 s target, priced at 1.95 s: twice the price of every row of
    /// a read at that limit, and its fixed cost, end inside 0.8 of what the housekeeping writers wait. The constants are pinned so that
    /// a change to the target, the tolerance or a price has to be argued against the lab figures.
    /// </summary>
    [Fact]
    public void TheOneHoldLimit_IsTheTargetTimesTheTolerance_AndTheTargetIsAboveTheSingleWindowTarget()
    {
        Assert.Equal(TimeSpan.FromMilliseconds(1300), HoldTarget);
        Assert.Equal(1.5, DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        Assert.Equal(1.25, DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);
        Assert.Equal(TimeSpan.FromMilliseconds(250), DuckDbFactCollector.PlanRegressionStatementFixedCost);
        Assert.True(HoldTarget > DuckDbFactCollector.PlanRegressionHoldTarget);
        /* Twice the price of every row of the largest read the first hold takes whole, and its fixed cost, end inside 0.8 of what the
           writers wait: the slowest regime costs a row up to twice its price. */
        var limit = HoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance;
        var atTwiceThePrice = DuckDbFactCollector.PlanRegressionStatementFixedCost + (limit - DuckDbFactCollector.PlanRegressionStatementFixedCost) * 2;
        Assert.True(atTwiceThePrice < LocalDataService.DefaultWriteLockBudget * 0.8, $"{atTwiceThePrice.TotalMilliseconds:0} ms");
    }

    [Fact]
    public void ANearFitRead_IsOneHold_AndALargeReadSplits()
    {
        var spent = TimeSpan.FromMilliseconds(200);
        var edge = RowsFor(HoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance - spent);

        /* Twenty databases of equal rows that together fit within 1.5 times the target: one hold, every database. */
        Assert.Equal([edge / 20 * 20], PlannedHolds(Enumerable.Repeat(edge / 20, 20).ToArray(), spent));
        /* The same databases at twice the rows: the read splits. */
        var large = PlannedHolds(Enumerable.Repeat(edge / 10, 20).ToArray(), spent);
        Assert.True(large.Count > 1);
        Assert.Equal(edge / 10 * 20, large.Sum());
        /* The first hold of a split read ends inside the target. */
        Assert.True(DuckDbFactCollector.EstimatedStatement(large[0]) + spent <= HoldTarget);
    }

    [Fact]
    public void WhatIsLeftAfterASplit_IsOneFinalHold_NotAHoldForEveryDatabase()
    {
        var spent = TimeSpan.FromMilliseconds(200);
        var edge = RowsFor(HoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance - spent);

        /* Slightly past 1.5 times the target in twenty databases. The first hold takes databases up to the target, and the rest is
           one hold, where a hold for each of the nine left would decode the window's columns nine times. */
        var holds = PlannedHolds(Enumerable.Repeat(edge / 20 + edge / 200, 20).ToArray(), spent);
        Assert.Equal(2, holds.Count);
        Assert.Equal((edge / 20 + edge / 200) * 20, holds.Sum());
        /* A really large read keeps its batches, and its last hold is one final hold of what is left. */
        var huge = PlannedHolds(Enumerable.Repeat(edge / 4, 50).ToArray(), spent);
        Assert.True(huge.Count > 3);
        Assert.True(huge.Count < 50);
        Assert.Equal(edge / 4 * 50, huge.Sum());
        /* A single database larger than the target is its own hold, never split. The first hold skips it and takes the two that fit,
           and it is the hold after. */
        var single = PlannedHolds([10 * edge, 5, 5], spent);
        Assert.Equal(10, single[0]);
        Assert.Equal(10 * edge, single[1]);
        Assert.Equal(2, single.Count);
    }

    /// <summary>A remainder is one hold only when its rows are within 1.5 times the budget, and always when the budget has no limit.</summary>
    [Fact]
    public void TheRemainder_FitsOneHold_WithinTheToleranceOfTheBudget()
    {
        Assert.True(DuckDbFactCollector.RemainderFitsOneHold(1500, 1000));
        Assert.False(DuckDbFactCollector.RemainderFitsOneHold(1501, 1000));
        Assert.True(DuckDbFactCollector.RemainderFitsOneHold(long.MaxValue, long.MaxValue));
        Assert.False(DuckDbFactCollector.RemainderFitsOneHold(1, 0));
        Assert.False(DuckDbFactCollector.RemainderFitsOneHold(5, DuckDbFactCollector.NextBatchRows(10, TimeSpan.FromSeconds(1), TimeSpan.Zero)));
    }

    /// <summary>
    /// A hold that runs past the target writes a line with the rows it read, its estimate and its actual time, and one that ends
    /// inside the target writes none. The hold target of zero puts every hold of a read past it.
    /// </summary>
    [Fact]
    public async Task AHoldPastItsTarget_WritesALineWithItsEstimateAndActualTime_AndAHoldInsideItWritesNone()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");

        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        var inside = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        Assert.Empty(lines);

        var past = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);
        /* A target of zero is past at every one of the read's holds. */
        Assert.Equal(past.Statements, lines.Count);
        Assert.All(lines, l => Assert.Contains("estimated ", l, StringComparison.Ordinal));
        Assert.All(lines, l => Assert.Contains("actual ", l, StringComparison.Ordinal));
        Assert.Equal(inside.Rows, past.Rows);

        var line = DuckDbFactCollector.DescribeHoldPastTarget("SRV", 7, 2, 1234, TimeSpan.FromMilliseconds(3100), TimeSpan.FromMilliseconds(4200), TimeSpan.FromSeconds(3));
        Assert.Equal("Plan regression cost read hold 2 for SRV (server 7) ran past its target of 3000 ms: 1234 source rows, estimated 3100 ms, actual 4200 ms", line);
    }

    /// <summary>The first hold's pricing is the rows the list returned and the estimated and actual holds, for the slow read's line.</summary>
    [Fact]
    public async Task TheTwoWindowRead_PricesItsFirstHold_FromTheListedRows()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");

        var read = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));

        var pricing = Assert.NotNull(read.Time.FirstBatch);
        Assert.True(pricing.ListedRows > 0);
        Assert.True(pricing.EstimatedHold >= DuckDbFactCollector.EstimatedStatement(pricing.ListedRows));
        Assert.True(pricing.ActualHold > TimeSpan.Zero);
        var line = DuckDbFactCollector.DescribeFirstBatch(pricing);
        Assert.Contains($"first hold priced from {pricing.ListedRows} listed rows", line, StringComparison.Ordinal);
        Assert.Contains("estimated hold ", line, StringComparison.Ordinal);
        Assert.Contains("actual hold ", line, StringComparison.Ordinal);
        Assert.Equal("", DuckDbFactCollector.DescribeFirstBatch(null));
    }
}
