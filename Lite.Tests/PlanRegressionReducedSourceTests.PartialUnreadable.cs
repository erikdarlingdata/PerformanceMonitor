using System;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a partial that cannot be read (a file overwritten or cut short) is read whole for the call that finds it, remembered per store
/// by its path, length and write time so no later call opens it, deleted so the next pass builds it again, and logged once. The rows are
/// the full read's in every call. The counts are the read's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static void OverwriteWithGarbage(string path, DateTime written)
    {
        var garbage = new byte[257];
        for (var i = 0; i < garbage.Length; i++) garbage[i] = (byte)(i % 251);
        File.WriteAllBytes(path, garbage);
        File.SetLastWriteTimeUtc(path, written);
    }

    /// <summary>
    /// A garbage partial: the first call reads its derived file whole (rows equal to the full read), sets the partial aside once and deletes
    /// it. A second call over the same file (the delete having failed: the same bytes, length and write time back under the name) does not
    /// open it, and the rows are the full read's. A pass builds the partial again, and a third call reads it.
    /// </summary>
    [Fact]
    public async Task APartialThatCannotBeRead_IsReadWholeSetAsideOnceAndBuiltAgainByAPass()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store);
        var written = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        OverwriteWithGarbage(partial, written);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);

        var first = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.NotEmpty(first.Full);
        Assert.Equal(first.Full, first.Reduced);
        Assert.Equal(1, first.Tally.UnreadablePartials);
        Assert.Equal(0, first.Tally.PartialFileReads);
        Assert.False(File.Exists(partial), "the unreadable partial was not deleted for the next pass");

        OverwriteWithGarbage(partial, written);
        var second = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.Equal(second.Full, second.Reduced);
        Assert.Equal(0, second.Tally.UnreadablePartials);
        Assert.Equal(0, second.Tally.PartialsOnlyChecks);
        Assert.True(second.Tally.UnreadablePartialSkips > 0, "the second call did not leave the unreadable partial out");
        Assert.Equal(0, second.Tally.PartialFileReads);

        var pass = await QueryStoreDerivedFiles.ReconcileAsync(store.ArchivePath, null, TestContext.Current.CancellationToken);
        Assert.Equal(1, pass.PartialsBuilt);
        Assert.True(File.Exists(partial), "the pass did not build the partial again");

        var third = await ReadThePairFromPartialsAsync(store);
        Assert.Equal(third.Full, third.Reduced);
        Assert.Equal(0, third.Tally.UnreadablePartials);
        Assert.True(third.Tally.PartialFileReads > 0, "no statement read the rebuilt partial");
    }
}
