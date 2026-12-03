using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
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

    /// <summary>
    /// Two archive files, the partial of the first of them cannot be read: that one is set aside and its derived file read whole, the check
    /// is made again over the other partial, and the other file is still read from its partial. The rows are the full read's.
    /// </summary>
    [Fact]
    public async Task OneOfTwoPartialsThatCannotBeRead_IsSetAside_AndTheOtherIsStillReadFromItsPartial()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedMarginFile(rows, TimeSpan.FromHours(3), heldInHot: false);
        var at = Now.AddMinutes(-300);
        for (var k = 0; k < ClaimDatabases.Length; k++)
        {
            rows.Add(Snapshot(82, 20, at.AddMinutes(-10 * k), at.AddMinutes(-10 * k - 1), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(83, k == 0 ? 2 : 21 + k, at.AddMinutes(20), at.AddMinutes(19), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(84, 30, at.AddMinutes(60 - 10 * k), at.AddMinutes(59 - 10 * k), 20_000, database: ClaimDatabases[k]));
        }

        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddMinutes(-200), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var derived = Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet").OrderBy(f => f, StringComparer.Ordinal).ToList();
        Assert.Equal(2, derived.Count);
        var corrupt = Assert.IsType<string>(QueryStoreDerivedFiles.PartialPathFor(store.ArchivePath, derived[0]));
        var kept = Assert.IsType<string>(QueryStoreDerivedFiles.PartialPathFor(store.ArchivePath, derived[1]));
        OverwriteWithGarbage(corrupt, new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc));
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(1, tally.UnreadablePartials);
        Assert.False(File.Exists(corrupt), "the unreadable partial was not deleted for the next pass");
        Assert.True(File.Exists(kept), "the partial that reads was deleted");
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial that reads");
    }

    /// <summary>
    /// A partial a reader holds open cannot be deleted: the call sets it aside all the same (its derived file is read whole, the rows are the
    /// full read's), every call that leaves it out tries the delete again, and the first after the holder lets go deletes it.
    /// </summary>
    [Fact]
    public async Task APartialThatCannotBeDeleted_IsLeftOutByEveryCall_AndDeletedByTheFirstCallAfterTheHolderLetsGo()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store);
        OverwriteWithGarbage(partial, new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc));
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);

        using (new FileStream(partial, FileMode.Open, FileAccess.Read, FileShare.None))
        {
            var first = await ReadThePairInHoldsAsync(store, betweenHolds: null);
            Assert.NotEmpty(first.Full);
            Assert.Equal(first.Full, first.Reduced);
            Assert.Equal(1, first.Tally.UnreadablePartials);
            Assert.True(File.Exists(partial), "a file a reader holds open was deleted");

            var second = await ReadThePairInHoldsAsync(store, betweenHolds: null);
            Assert.Equal(second.Full, second.Reduced);
            Assert.Equal(0, second.Tally.UnreadablePartials);
            Assert.True(second.Tally.UnreadablePartialSkips > 0, "the second call did not leave the unreadable partial out");
            Assert.True(File.Exists(partial), "a file a reader holds open was deleted");
        }

        var third = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.Equal(third.Full, third.Reduced);
        Assert.True(third.Tally.UnreadablePartialSkips > 0, "the third call did not leave the unreadable partial out");
        Assert.False(File.Exists(partial), "no call deleted the partial after the holder let go");
    }

    /// <summary>The log line says what became of the file: deleted for the next pass, or not deleted and tried again by every call.</summary>
    [Fact]
    public void TheLogLineOfAnUnreadablePartial_SaysWhatBecameOfTheFile()
    {
        var deleted = QueryStoreReducedSource.UnreadableMessage("p.parquet", "damaged", deleted: true);
        var kept = QueryStoreReducedSource.UnreadableMessage("p.parquet", "damaged", deleted: false);

        Assert.Contains("p.parquet cannot be read (damaged)", deleted, StringComparison.Ordinal);
        Assert.EndsWith("deleted for the next pass to build again", deleted, StringComparison.Ordinal);
        Assert.DoesNotContain("not deleted", deleted, StringComparison.Ordinal);
        Assert.EndsWith("not deleted (a reader holds it open): every call tries to delete it again until that succeeds", kept, StringComparison.Ordinal);
    }
}
