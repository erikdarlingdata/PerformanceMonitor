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
/// #10263: a call that reads in several holds proves its partials exclusive once, in its first hold, and every later hold takes that
/// proof while its stamp holds (the files the check read and the hot slots it saw). The counts are the check's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// The compare's pair read as the product runs it, with a hold target of zero so every database is a hold of its own, and
    /// <paramref name="betweenHolds"/> run with the lock let go before each hold after the first. The full read of every raw row is taken
    /// first on the store as it is then.
    /// </summary>
    private static async Task<(List<DuckDbFactCollector.WindowedPlanRegression> Full, List<DuckDbFactCollector.WindowedPlanRegression> Reduced, QueryStoreReducedSource.ReadTally Tally)>
        ReadThePairInHoldsAsync(DuckDbInitializer store, Action? betweenHolds)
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
            betweenHolds, null, TimeSpan.Zero, both, BothWindows(), firstBatchInListHold: true);

        static List<DuckDbFactCollector.WindowedPlanRegression> Cut(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
            rows.GroupBy(r => r.Window).OrderBy(g => g.Key)
                .SelectMany(g => DuckDbFactCollector.InRankOrder(g, r => r.Row.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit))
                .ToList();

        return (Cut(full), Cut(reduced), tally);
    }

    private static string ThePartialOf(DuckDbInitializer store)
    {
        var derived = Assert.Single(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet"));
        return Assert.IsType<string>(QueryStoreDerivedFiles.PartialPathFor(store.ArchivePath, derived));
    }

    /// <summary>A call of several holds runs the check once: its first hold proves the partials, and every later hold takes that proof.</summary>
    [Fact]
    public async Task ACallOfSeveralHolds_RunsTheCheckOnce()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);

        var (full, reduced, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: null);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.Builds > 1, "the read did not take several holds");
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(1, tally.ExclusivityChecks);
        Assert.Equal(tally.Builds - 1, tally.StampReuses);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
    }

    /// <summary>A file the check read that changed between two holds (its last write time moved) makes the next hold run the check again, and the holds after it take that hold's proof.</summary>
    [Fact]
    public async Task AChangedFileBetweenHolds_MakesTheNextHoldCheckAgain()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store);
        var changed = false;

        var (full, reduced, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: () =>
        {
            if (changed) return;
            changed = true;
            File.SetLastWriteTimeUtc(partial, File.GetLastWriteTimeUtc(partial).AddMinutes(7));
        });

        Assert.True(changed, "the read took one hold");
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.Builds > 2, "the read did not take enough holds to take the new proof");
        Assert.Equal(2, tally.PartialsOnlyChecks);
        Assert.Equal(2, tally.ExclusivityChecks);
        Assert.Equal(tally.Builds - 2, tally.StampReuses);
    }

    /// <summary>
    /// A row the collector stores between two holds, of a slot the file's partial claims (the hot table holds a row of interval 2 of Db1,
    /// which the file closed), changes the hot slots the first hold saw: the next hold checks again, finds Db1 held elsewhere and reads it
    /// whole. A hold that took the first hold's proof would go on reading Db1 from the partial and count its rows twice.
    /// </summary>
    [Fact]
    public async Task AHotSlotStoredBetweenHolds_MakesTheNextHoldCheckAgainAndDropsTheDatabase()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var stored = false;

        var (_, _, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: () =>
        {
            if (stored) return;
            stored = true;
            Publish(store, [Snapshot(96, 2, Recent.AddMinutes(25), Recent.AddMinutes(24), 20_000, database: "Db1")]);
        });

        Assert.True(stored, "the read took one hold");
        /* The partials did not change, so the second hold takes the partials-only verdicts the first kept and runs only the full check again. */
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(1, tally.KeptVerdictReuses);
        Assert.Equal(2, tally.ExclusivityChecks);
        Assert.True(tally.DatabasesDropped > 0, "no hold dropped the database whose slot was stored after the first hold");
    }

    /// <summary>
    /// The proof of a call whose partials alone settled it (every claimed database has a claimed slot another partial lists) does not depend
    /// on the hot part, so a row stored between holds does not make a hold check again.
    /// </summary>
    [Fact]
    public async Task AProofThePartialsAloneSettled_IsTakenWhateverIsStoredBetweenHolds()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedClaimEdges(rows, openIntervalTwins: [], claimedIntervalTwins: []);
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
        var stored = false;

        var (full, _, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: () =>
        {
            if (stored) return;
            stored = true;
            Publish(store, [Snapshot(97, 9, Recent.AddMinutes(30), Recent.AddMinutes(29), 20_000, database: "Db3")]);
        });

        Assert.NotEmpty(full);
        Assert.True(stored, "the read took one hold");
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.ExclusivityChecks);
        Assert.Equal(tally.Builds - 1, tally.StampReuses);
    }

    /// <summary>The time a check took is the stamp's to hand over once, so a hold that takes the proof is priced without it.</summary>
    [Fact]
    public void TheCheckTimeIsHandedOverOnce()
    {
        var stamp = new QueryStoreReducedSource.ClaimStamp();
        stamp.AddCheck(TimeSpan.FromMilliseconds(300));
        stamp.AddCheck(TimeSpan.FromMilliseconds(200));

        Assert.Equal(TimeSpan.FromMilliseconds(500), stamp.TakeCheckSpent());
        Assert.Equal(TimeSpan.Zero, stamp.TakeCheckSpent());
    }

    /// <summary>
    /// The next batch is the rows that fill what is left of the target after the next hold's fixed cost: a hold priced this way ends at the
    /// target, however much of the last hold was fixed cost. The rate of the whole hold charged every row for that fixed cost.
    /// </summary>
    [Fact]
    public void TheNextBatch_IsPricedAfterTheNextHoldsFixedCost()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var fixedCost = DuckDbFactCollector.PlanRegressionStatementFixedCost;
        var before = TimeSpan.FromMilliseconds(300);
        const long rowsRead = 100_000;
        var perRow = TimeSpan.FromMicroseconds(2);
        var held = before + fixedCost + perRow * rowsRead;

        var rows = DuckDbFactCollector.NextBatchRows(rowsRead, held, before, before, target);

        var next = before + fixedCost + perRow * rows;
        Assert.InRange((target - next).TotalMilliseconds, 0, 1);
        Assert.True(rows > DuckDbFactCollector.NextBatchRows(rowsRead, held, target), "the whole hold's rate sized a batch no larger");
    }

    /// <summary>
    /// A check that ran in the hold that just ended is not the next hold's cost once the stamp holds: the batch is sized from the build
    /// alone, and the same hold priced with its check in the next hold's fixed cost gets a batch that small.
    /// </summary>
    [Fact]
    public void TheNextBatch_IsNotChargedTheCheckAHoldWillNotRun()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var before = TimeSpan.FromMilliseconds(1100);
        var build = TimeSpan.FromMilliseconds(300);
        const long rowsRead = 100_000;
        var held = before + DuckDbFactCollector.PlanRegressionStatementFixedCost + TimeSpan.FromMicroseconds(2) * rowsRead;

        var withTheCheck = DuckDbFactCollector.NextBatchRows(rowsRead, held, before, before, target);
        var withoutIt = DuckDbFactCollector.NextBatchRows(rowsRead, held, before, build, target);

        Assert.Equal(0, withTheCheck);
        Assert.True(withoutIt > 100_000, "the batch after a hold whose check the next hold does not run is no larger than the hold's");
    }

    /// <summary>A hold whose fixed cost alone fills the target leaves no room: the batch is zero rows, one database, as the first hold's is.</summary>
    [Fact]
    public void TheNextBatch_IsZeroWhenTheFixedCostFillsTheTarget()
    {
        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var before = target - DuckDbFactCollector.PlanRegressionStatementFixedCost;

        Assert.Equal(0, DuckDbFactCollector.NextBatchRows(50_000, target + TimeSpan.FromSeconds(1), before, before, target));
    }
}
