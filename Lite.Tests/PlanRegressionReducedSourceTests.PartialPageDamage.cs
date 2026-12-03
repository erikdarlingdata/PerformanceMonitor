using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a partial whose footer and slot columns read but whose page of another column is damaged passes the check before the first hold
/// and fails the hold that reads it. The hold that throws on a partial decodes every column of each partial it read, sets the one that fails
/// aside (remembered by path, length and write time, deleted, logged) and runs again with that derived file read whole, so the rows are the
/// plain read's and no call after it opens the file. A probe that fails once on a readable partial leaves the file in place. The counts are
/// the read's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>The derived file of a store with one archive file.</summary>
    private static string TheDerivedOf(DuckDbInitializer store) =>
        Assert.Single(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet"));

    /// <summary>
    /// Overwrites the pages of <paramref name="column"/> in every row group of the Parquet file at <paramref name="path"/> with 0xFF bytes,
    /// keeping the file's length and write time: the footer and every other column still read.
    /// </summary>
    private static void DamageTheColumn(string path, string column)
    {
        var written = File.GetLastWriteTimeUtc(path);
        var chunks = new List<(long Start, long Size)>();
        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText =
                "SELECT CASE WHEN dictionary_page_offset IS NOT NULL AND dictionary_page_offset > 0 AND dictionary_page_offset < data_page_offset " +
                "THEN dictionary_page_offset ELSE data_page_offset END, total_compressed_size " +
                $"FROM parquet_metadata('{DuckDbInitializer.EscapeSqlPath(path)}') WHERE path_in_schema = '{column}'";
            using var reader = cmd.ExecuteReader();
            while (reader.Read()) chunks.Add((Convert.ToInt64(reader.GetValue(0)), Convert.ToInt64(reader.GetValue(1))));
        }

        Assert.NotEmpty(chunks);
        using (var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
        {
            foreach (var (start, size) in chunks)
            {
                var damage = new byte[size];
                Array.Fill(damage, (byte)0xFF);
                stream.Position = start;
                stream.Write(damage, 0, damage.Length);
            }
        }

        File.SetLastWriteTimeUtc(path, written);
    }

    /// <summary>
    /// A partial whose page of the <c>s_exec</c> column is damaged (a column only the hold's statement reads) passes the check before the
    /// first hold. The hold that reads it throws, decodes the partial in full, sets it aside and runs again with its derived file read whole:
    /// the rows are the full read's, the partial is deleted, and a second call over the same file (the same bytes, length and write time back
    /// under the name) opens neither it nor its page. A pass builds the partial again, which the store forgets as unreadable.
    /// </summary>
    [Fact]
    public async Task APartialWithADamagedPageOutsideTheSlotColumns_IsSetAsideByTheHoldThatFailsOnIt_AndTheCompareIsNotLost()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store);
        DamageTheColumn(partial, "s_exec");
        var damaged = File.ReadAllBytes(partial);
        var written = File.GetLastWriteTimeUtc(partial);
        QueryStoreReducedSource.ForgetKeptVerdictsForTests(store);
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);

        var first = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.NotEmpty(first.Full);
        Assert.Equal(first.Full, first.Reduced);
        Assert.Equal(1, first.Tally.UnreadablePartials);
        Assert.Equal(1, first.Tally.HoldRetries);
        Assert.Equal(0, first.Tally.PartialFileReads);
        Assert.False(File.Exists(partial), "the partial with the damaged page was not deleted for the next pass");
        Assert.Equal(1, QueryStoreReducedSource.UnreadablePartialCountForTests(store));

        File.WriteAllBytes(partial, damaged);
        File.SetLastWriteTimeUtc(partial, written);
        var second = await ReadThePairInHoldsAsync(store, betweenHolds: null);
        Assert.Equal(second.Full, second.Reduced);
        Assert.Equal(0, second.Tally.UnreadablePartials);
        Assert.Equal(0, second.Tally.HoldRetries);
        Assert.True(second.Tally.UnreadablePartialSkips > 0, "the second call did not leave the unreadable partial out");
        Assert.Equal(0, second.Tally.PartialFileReads);

        var pass = await QueryStoreDerivedFiles.ReconcileAsync(store.ArchivePath, null, TestContext.Current.CancellationToken);
        Assert.Equal(1, pass.PartialsBuilt);
        Assert.Equal(0, QueryStoreReducedSource.UnreadablePartialCountForTests(store));

        var third = await ReadThePairFromPartialsAsync(store);
        Assert.Equal(third.Full, third.Reduced);
        Assert.Equal(0, third.Tally.HoldRetries);
        Assert.True(third.Tally.PartialFileReads > 0, "no statement read the rebuilt partial");
    }

    /// <summary>The probe decodes every column: a partial whose damaged page is not a slot column fails it, is set aside and is deleted.</summary>
    [Fact]
    public async Task TheProbe_FindsAPartialWhoseDamagedPageIsNotASlotColumn()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store);
        DamageTheColumn(partial, "s_exec");
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);
        var candidate = new QueryStoreReducedSource.PartialFile(TheDerivedOf(store), partial, 1, []);
        var tally = QueryStoreReducedSource.TallyForTests();
        using var connection = new DuckDBConnection("DataSource=:memory:");
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        var unreadable = await QueryStoreReducedSource.SetAsideUnreadablePartialsAsync(connection, store, [candidate], TestContext.Current.CancellationToken);

        Assert.Single(unreadable);
        Assert.False(File.Exists(partial), "the partial with the damaged page was not deleted");
        Assert.Equal(1, tally.UnreadablePartials);
        Assert.Equal(1, QueryStoreReducedSource.UnreadablePartialCountForTests(store));
    }

    /// <summary>
    /// A probe that fails once on a partial that reads (a failure that does not repeat) is probed again on a connection of its own: the
    /// partial is no unreadable file, stays in place, and the store remembers nothing of it.
    /// </summary>
    [Fact]
    public async Task AProbeThatFailsOnceOnAReadablePartial_LeavesThePartialInPlace()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store);
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);
        var candidate = new QueryStoreReducedSource.PartialFile(TheDerivedOf(store), partial, 1, []);
        var tally = QueryStoreReducedSource.TallyForTests();
        using var connection = new DuckDBConnection("DataSource=:memory:");
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        QueryStoreReducedSource.FailNextProbesForTests(partial, 1);
        var unreadable = await QueryStoreReducedSource.SetAsideUnreadablePartialsAsync(connection, store, [candidate], TestContext.Current.CancellationToken);

        Assert.Empty(unreadable);
        Assert.True(File.Exists(partial), "a partial that reads was deleted after one failed probe");
        Assert.Equal(0, tally.UnreadablePartials);
        Assert.Equal(0, QueryStoreReducedSource.UnreadablePartialCountForTests(store));
    }

    /// <summary>
    /// A store remembers at most <see cref="QueryStoreReducedSource.MaxUnreadablePartials"/> unreadable partials: one more than the limit
    /// forgets the rest, so the memory of a store whose partials keep failing does not grow without bound.
    /// </summary>
    [Fact]
    public async Task TheUnreadablePartialsAStoreRemembers_AreCapped()
    {
        var store = await NewStoreAsync();
        QueryStoreReducedSource.ForgetUnreadablePartialsForTests(store);
        var folder = Path.Combine(_tempDir, "unreadable-cap");
        Directory.CreateDirectory(folder);
        var count = QueryStoreReducedSource.MaxUnreadablePartials + 6;
        var candidates = new List<QueryStoreReducedSource.PartialFile>();
        for (var i = 0; i < count; i++)
        {
            var path = Path.Combine(folder, $"p{i:D3}.parquet");
            OverwriteWithGarbage(path, new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc));
            candidates.Add(new QueryStoreReducedSource.PartialFile(path, path, 1, []));
        }

        using var connection = new DuckDBConnection("DataSource=:memory:");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        var unreadable = await QueryStoreReducedSource.SetAsideUnreadablePartialsAsync(connection, store, candidates, TestContext.Current.CancellationToken);

        Assert.Equal(count, unreadable.Count);
        var remembered = QueryStoreReducedSource.UnreadablePartialCountForTests(store);
        Assert.InRange(remembered, 1, QueryStoreReducedSource.MaxUnreadablePartials);
    }
}
