using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a call that finds too few (file, database) pairs standing to pay for the partials reads and sizes its holds as it does without
/// partials, and it runs no partials-only check when an earlier call already ran it over the same partials. The counts are the tallies of
/// the read: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// Two archive files claim the same interval for two of the first file's three databases, so one of the five pairs the partials list
    /// can stand: the partials' own slots show the shortfall.
    /// </summary>
    private async Task<DuckDbInitializer> TwoFilesSharingClaimedIntervalsStoreAsync()
    {
        var store = await NewStoreAsync();
        var rows = new System.Collections.Generic.List<Row>();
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
        return store;
    }

    /// <summary>
    /// Too few pairs stand (two of three databases hold a claimed interval elsewhere), so the call reads the derived files as it does
    /// without partials, and every hold of it is sized by the rate of the whole hold: the price of a hold that read partials charges a fixed
    /// cost of the partials' own statements that these holds do not have.
    /// </summary>
    [Fact]
    public async Task BelowTheFloor_EveryHoldIsPricedAsWithoutPartials()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: ["Db1", "Db2"]);

        var (full, reduced, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: null);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.Builds > 1, "the read did not take several holds");
        Assert.Equal(tally.Builds, tally.BelowShareFloor);
        Assert.Equal(0, tally.PartialFileReads);
        Assert.Equal(0, tally.FixedCostPricedHolds);
        Assert.Equal(tally.Builds, tally.WholeHoldPricedHolds);
    }

    /// <summary>A hold that reads partials is priced after the next hold's own fixed cost, as before.</summary>
    [Fact]
    public async Task AHoldThatReadsPartials_IsPricedAfterTheNextHoldsFixedCost()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);

        var (full, reduced, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: null);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.Builds > 1, "the read did not take several holds");
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
        Assert.Equal(tally.Builds, tally.FixedCostPricedHolds);
        Assert.Equal(0, tally.WholeHoldPricedHolds);
    }

    /// <summary>
    /// The partials-only verdicts are a function of the partials, so a second call over the same partials takes the verdicts the first kept:
    /// it runs no partials-only check, no full check and no partial statement, and it reads as it does without partials.
    /// </summary>
    [Fact]
    public async Task ASecondCallOverThePartialsOfAFirst_RunsNoPartialsOnlyCheck()
    {
        var store = await TwoFilesSharingClaimedIntervalsStoreAsync();

        var first = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.NotEmpty(first.Full);
        Assert.Equal(first.Full, first.Reduced);
        Assert.Equal(1, first.Tally.PartialsOnlyChecks);
        Assert.Equal(0, first.Tally.KeptVerdictReuses);

        var second = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.Equal(second.Full, second.Reduced);
        Assert.Equal(0, second.Tally.PartialsOnlyChecks);
        Assert.Equal(1, second.Tally.KeptVerdictReuses);
        Assert.Equal(0, second.Tally.ExclusivityChecks);
        Assert.Equal(0, second.Tally.PartialFileReads);
        Assert.Equal(second.Tally.Builds, second.Tally.BelowShareFloor);
        Assert.Equal(second.Tally.Builds, second.Tally.WholeHoldPricedHolds);
    }

    /// <summary>A partial that changed since the first call (its write time moved) is read again by the second call's partials-only check.</summary>
    [Fact]
    public async Task ASecondCallAfterAPartialChanged_RunsThePartialsOnlyCheckAgain()
    {
        var store = await TwoFilesSharingClaimedIntervalsStoreAsync();

        var first = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.Equal(1, first.Tally.PartialsOnlyChecks);

        foreach (var partial in Directory.GetFiles(QueryStoreDerivedFiles.PartialFolderFor(store.ArchivePath), "*.parquet"))
        {
            File.SetLastWriteTimeUtc(partial, File.GetLastWriteTimeUtc(partial).AddMinutes(1));
        }

        var second = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.Equal(second.Full, second.Reduced);
        Assert.Equal(1, second.Tally.PartialsOnlyChecks);
        Assert.Equal(0, second.Tally.KeptVerdictReuses);
    }
}
