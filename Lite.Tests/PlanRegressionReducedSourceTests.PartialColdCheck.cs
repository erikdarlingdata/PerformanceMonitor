using System.Threading.Tasks;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a call over partials no call has read before makes its partials-only check before its first hold takes the read lock, so a
/// first hold that reads as it does without partials (too few pairs stand) carries no check, and a first hold that reads the partials
/// takes the verdicts already made. The counts are the read's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// Too few pairs can stand (two archive files claim the same intervals), so the call reads the derived files as it does without partials.
    /// The check that told it so ran once, before the first hold, and no hold ran one.
    /// </summary>
    [Fact]
    public async Task ACallBelowTheFloorOverPartialsItHasNotSeen_RunsItsPartialsOnlyCheckBeforeTheFirstHold()
    {
        var store = await TwoFilesSharingClaimedIntervalsStoreAsync();

        var (full, reduced, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: null);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.HeldPartialsOnlyChecks);
        Assert.Equal(0, tally.KeptVerdictReuses);
        Assert.Equal(tally.Builds, tally.BelowShareFloor);
        Assert.Equal(0, tally.ExclusivityChecks);
        Assert.Equal(0, tally.PartialFileReads);
    }

    /// <summary>
    /// Every pair can stand, so the call reads the partials. Its check ran once, before the first hold, and its first hold took the verdicts
    /// without running one.
    /// </summary>
    [Fact]
    public async Task ACallThatReadsThePartialsOfFilesItHasNotSeen_RunsItsPartialsOnlyCheckBeforeTheFirstHold()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);

        var (full, reduced, tally) = await ReadThePairInHoldsAsync(store, betweenHolds: null);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(1, tally.PartialsOnlyChecks);
        Assert.Equal(0, tally.HeldPartialsOnlyChecks);
        Assert.Equal(0, tally.KeptVerdictReuses);
        Assert.Equal(0, tally.BelowShareFloor);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
    }
}
