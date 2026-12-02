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
/// #10263: a partial claims the slots of a database by that database's own first and last collection in the file, and a derived file
/// stands on its partial database by database. A database with a claimed slot some other source holds is read whole from the derived
/// file, and the file's other databases are read from the partial, so one database whose keys cross a file cut no longer sends the
/// whole file to the raw read. Every test compares the read that takes partials with the full read of every raw row on the same store.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static readonly string[] ClaimDatabases = ["Db1", "Db2", "Db3"];

    /// <summary>
    /// Three databases in the first archive file, each with its own first collection (interval 0) and last collection (interval 3), staggered
    /// so the file's first collection is Db3's and its last is Db1's, and the intervals between them (1 and 2) are inside each database's
    /// own edges. Interval 3 is open at the cut: <paramref name="openIntervalTwins"/> are the databases the hot table holds a later row of
    /// that interval for. <paramref name="claimedIntervalTwins"/> are the databases the hot table holds a row of interval 2 for, an
    /// interval the file closed.
    /// </summary>
    private void SeedClaimEdges(List<Row> rows, IReadOnlyList<string> openIntervalTwins, IReadOnlyList<string> claimedIntervalTwins)
    {
        rows.AddRange(Query(1));
        rows.AddRange(Query(2, costly: 300_000));
        rows.AddRange(Query(3, "Db2", 250_000));
        rows.AddRange(Query(4, "Db2", role: "PRIMARY"));
        rows.AddRange(Query(5, "Db3", 180_000));
        for (var k = 0; k < ClaimDatabases.Length; k++)
        {
            var opens = Old.AddMinutes(-30 - 10 * k);
            var closes = Old.AddHours(3).AddMinutes(-10 * k);
            rows.Add(Snapshot(80, 0, opens, opens.AddMinutes(-1), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(81, 3, closes, closes.AddMinutes(-1), 20_000, database: ClaimDatabases[k]));
        }

        foreach (var database in openIntervalTwins)
        {
            rows.Add(Snapshot(95, 3, Recent.AddMinutes(20), Recent.AddMinutes(19), 20_000, database: database));
        }

        foreach (var database in claimedIntervalTwins)
        {
            rows.Add(Snapshot(96, 2, Recent.AddMinutes(25), Recent.AddMinutes(24), 20_000, database: database));
        }
    }

    private async Task<DuckDbInitializer> ClaimEdgesStoreAsync(IReadOnlyList<string> openIntervalTwins, IReadOnlyList<string> claimedIntervalTwins)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedClaimEdges(rows, openIntervalTwins, claimedIntervalTwins);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        return store;
    }

    private static IReadOnlyList<QueryStoreReducedSource.Window> BothWindows()
    {
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        return [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)];
    }

    /// <summary>The partial plan a source built for the compare's two windows decides on, with the partials taken.</summary>
    private static async Task<QueryStoreReducedSource.PartialPlan?> PlanThePartialsAsync(DuckDbInitializer store)
    {
        var token = TestContext.Current.CancellationToken;
        var windows = BothWindows();
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", windows[0].Start, token);
        using var readLock = store.AcquireReadLock(token);
        using var connection = store.CreateConnection();
        await connection.OpenAsync(token);
        return await QueryStoreReducedSource.RunAsync(
            connection, store, plan, ServerId, windows, partials: true, source => Task.FromResult(source.PartialPlanForTests), token);
    }

    /// <summary>The compare's pair read as the product runs it (the list and the first batch in one hold, partials taken) beside the full read of every raw row.</summary>
    private static async Task<(List<DuckDbFactCollector.WindowedPlanRegression> Full, List<DuckDbFactCollector.WindowedPlanRegression> Reduced, QueryStoreReducedSource.ReadTally Tally)>
        ReadThePairFromPartialsAsync(DuckDbInitializer store)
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

        var tally = QueryStoreReducedSource.TallyForTests();
        var (reduced, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source),
            null, null, null, both, BothWindows(), firstBatchInListHold: true);

        static List<DuckDbFactCollector.WindowedPlanRegression> Cut(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
            rows.GroupBy(r => r.Window).OrderBy(g => g.Key)
                .SelectMany(g => DuckDbFactCollector.InRankOrder(g, r => r.Row.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit))
                .ToList();

        return (Cut(full), Cut(reduced), tally);
    }

    /// <summary>
    /// Every database has an interval open at the cut, and the hot table holds the later rows of each, but no database has a claimed
    /// interval held elsewhere: a slot is claimed by the first and last collection of its own database, so the open interval of each
    /// database, the last it collected in the file, is not claimed. The file stands whole on its partial, and the rows are the full read's.
    /// A file-wide edge would claim the open interval of the two databases whose last collection is not the file's.
    /// </summary>
    [Fact]
    public async Task AFileWhoseDatabasesAllHaveAnIntervalOpenAtTheCut_StandsWhollyOnItsPartial()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);

        var partialPlan = await PlanThePartialsAsync(store);
        Assert.NotNull(partialPlan);
        var survivor = Assert.Single(partialPlan.Survivors);
        Assert.Empty(survivor.Dropped);

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
        Assert.Equal(0, tally.DatabasesDropped);
        Assert.Equal(0, tally.PartialConflicts);
    }

    /// <summary>
    /// One database holds a claimed interval of the file elsewhere (the hot table has a row of its interval 2, which the file closed) and
    /// the other databases hold none: that database is read whole from the derived file and the other two stand on the partial.
    /// </summary>
    [Fact]
    public async Task OneDatabaseWithAClaimedIntervalHeldElsewhere_IsReadWhole_AndTheFilesOtherDatabasesStandOnThePartial()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: ["Db1"]);

        var partialPlan = await PlanThePartialsAsync(store);
        Assert.NotNull(partialPlan);
        var survivor = Assert.Single(partialPlan.Survivors);
        string[] expectedDropped = ["Db1"];
        Assert.Equal(expectedDropped, survivor.Dropped.ToArray());

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
        Assert.Equal(tally.Builds, tally.DatabasesDropped);
        Assert.Equal(0, tally.PartialConflicts);
        Assert.Equal(0, tally.BelowShareFloor);
    }

    /// <summary>
    /// Two of the file's three databases hold a claimed interval in the hot table, which only the full check reads: one of three pairs
    /// stands, below the share the partials need to pay, so the call reads the derived files as it does without partials. The full check
    /// ran once for the call (the stamp spares the later holds), no statement reads a partial, and the rows are the full read's.
    /// </summary>
    [Fact]
    public async Task WhenFewerThanTheFloorOfThePairsStandAfterTheFullCheck_NoStatementReadsAPartial()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: ["Db1", "Db2"]);

        Assert.Null(await PlanThePartialsAsync(store));

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(tally.Builds, tally.BelowShareFloor);
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(1, tally.ExclusivityChecks);
        Assert.Equal(0, tally.PartialFileReads);
        Assert.Equal(0, tally.DatabasesDropped);
    }

    /// <summary>
    /// Two archive files claim the same interval for two of the first file's three databases, so one of the five pairs the partials list
    /// can stand: the partials' own slots show it is below the share the partials need to pay, and neither the full check (the hot table,
    /// the pending rows and the raw files) nor any statement over a partial runs. The rows are the full read's.
    /// </summary>
    [Fact]
    public async Task WhenFewerThanTheFloorOfThePairsCanStandOnThePartialsAlone_TheFullCheckDoesNotRun()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedClaimEdges(rows, openIntervalTwins: [], claimedIntervalTwins: []);
        /* A second archive file: Db1 and Db2 hold interval 2 (claimed in the first file) between their own first and last collection. */
        var at = Now.AddMinutes(-300);
        for (var k = 0; k < 2; k++)
        {
            rows.Add(Snapshot(82, 20, at.AddMinutes(-10 * k), at.AddMinutes(-10 * k - 1), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(83, 2, at.AddMinutes(20), at.AddMinutes(19), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(84, 21, at.AddMinutes(60 - 10 * k), at.AddMinutes(59 - 10 * k), 20_000, database: ClaimDatabases[k]));
        }

        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddMinutes(-200), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        Assert.Null(await PlanThePartialsAsync(store));

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(tally.Builds, tally.BelowShareFloor);
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.ExclusivityChecks);
        Assert.Equal(0, tally.PartialFileReads);
    }

    /// <summary>Every database holds a claimed interval of the file elsewhere: no database stands, the file is read whole and no partial is read.</summary>
    [Fact]
    public async Task AFileEveryDatabaseOfWhichHasAClaimedIntervalHeldElsewhere_IsReadWhole()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: ["Db1", "Db2", "Db3"]);

        Assert.Null(await PlanThePartialsAsync(store));

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(0, tally.PartialFileReads);
        Assert.Equal(0, tally.DatabasesDropped);
        Assert.Equal(tally.Builds, tally.PartialConflicts);
    }

    /// <summary>
    /// The partial claims a slot by its database's own first and last collection in the file: each database's intervals 0 and 3 are the
    /// edges of its own rows, so none of those six is claimed, and the intervals between them are. A file-wide edge would claim the
    /// edge intervals of the databases whose first or last collection is not the file's.
    /// </summary>
    [Fact]
    public async Task ThePartialClaimsASlotByItsDatabasesOwnFirstAndLastCollection()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: [], claimedIntervalTwins: []);
        var derivedFiles = Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet");
        var derived = Assert.Single(derivedFiles);
        var partial = Assert.IsType<string>(QueryStoreDerivedFiles.PartialPathFor(store.ArchivePath, derived));

        var partialPath = DuckDbInitializer.EscapeSqlPath(partial.Replace("\\", "/"));
        var claimed = new List<string>();
        using (var readLock = store.AcquireReadLock())
        using (var connection = store.CreateConnection())
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"SELECT database_name || ':' || runtime_stats_interval_id::VARCHAR FROM read_parquet('{partialPath}')
WHERE kind = {QueryStoreDerivedFiles.SlotKind} AND claimed ORDER BY 1";
            using var reader = cmd.ExecuteReader();
            while (reader.Read()) claimed.Add(reader.GetString(0));
        }

        string[] expectedClaimed = ["Db1:1", "Db1:2", "Db2:1", "Db2:2", "Db3:1", "Db3:2"];
        Assert.Equal(expectedClaimed, claimed.ToArray());
    }

    /// <summary>
    /// Two archive files claim the same slot of a database (each holds it between its own first and last collection of that database): every
    /// claimed slot of each partial is a slot of the other, so no database of either file can stand, and the exclusivity check does not read
    /// the hot table, the pending rows or the raw files. The rows are the full read's.
    /// </summary>
    [Fact]
    public async Task WhenEveryCandidateConflictsWithAnotherPartial_TheHotAndRawSourcesAreNotChecked()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedClaimEdges(rows, openIntervalTwins: [], claimedIntervalTwins: []);
        /* A second archive file: every database holds interval 2 (claimed in the first file) between its own first and last collection. */
        var at = Now.AddMinutes(-300);
        for (var k = 0; k < ClaimDatabases.Length; k++)
        {
            rows.Add(Snapshot(82, 20, at.AddMinutes(-10 * k), at.AddMinutes(-10 * k - 1), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(83, 2, at.AddMinutes(20), at.AddMinutes(19), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(84, 21, at.AddMinutes(60 - 10 * k), at.AddMinutes(59 - 10 * k), 20_000, database: ClaimDatabases[k]));
        }

        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddMinutes(-200), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        Assert.Null(await PlanThePartialsAsync(store));

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(tally.Builds, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.ExclusivityChecks);
        Assert.Equal(2 * tally.Builds, tally.PartialConflicts);
    }

    /// <summary>
    /// A derived file whose partial is gone is no candidate, though the store has a derived file to plan over: it is read whole and
    /// neither check runs.
    /// </summary>
    [Fact]
    public async Task WithNoCandidatePartial_NeitherCheckRuns()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: [], claimedIntervalTwins: []);
        var derived = Assert.Single(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet"));
        File.Delete(Assert.IsType<string>(QueryStoreDerivedFiles.PartialPathFor(store.ArchivePath, derived)));

        Assert.Null(await PlanThePartialsAsync(store));

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(0, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.ExclusivityChecks);
        Assert.Equal(0, tally.PartialFileReads);
    }
}
