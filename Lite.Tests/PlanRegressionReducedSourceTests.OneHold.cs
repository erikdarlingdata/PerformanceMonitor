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
        int Statements, int LockReleases, QueryStoreReducedSource.ReadTally Tally, bool HotOnly);

    /// <summary>
    /// The pair read of the windows ending two hours ago and now, as the compare makes it (the first batch under the list's hold),
    /// beside one statement over every raw row of every database.
    /// </summary>
    private static async Task<PairRead> ReadPairInTheListHoldAsync(DuckDbInitializer store, TimeSpan holdTarget)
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
        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) =>
            {
                statements++;
                return DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source);
            },
            () => lockReleases++, null, holdTarget, both,
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
            firstBatchInListHold: true);

        static List<DuckDbFactCollector.WindowedPlanRegression> Cut(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
            rows.GroupBy(r => r.Window).OrderBy(g => g.Key)
                .SelectMany(g => DuckDbFactCollector.InRankOrder(g, r => r.Row.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit))
                .ToList();

        return new PairRead(Cut(full), Cut(rows), statements, lockReleases, tally, plan.IsHot(Table));
    }

    /// <summary>
    /// The three settings the read's holds depend on, in every combination: a hold target every database fits (an hour) or none does
    /// (zero), the archive file's derived file built or not, and a plan that reads the hot table alone or the archive too. Three
    /// databases. Every combination returns the rows, in the order, of one statement over every raw row. With room, the read is one
    /// statement under one hold with one source, and the derived files are read three times: once by the list and twice by the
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
        /* The list once, in the first hold, and each statement twice. */
        Assert.Equal(derivedFile && !hotOnly ? 1 + 2 * holds : 0, read.Tally.DerivedFileReads);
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
}
