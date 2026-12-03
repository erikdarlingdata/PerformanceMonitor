using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10330: the snapshot a compare's split read takes under its first hold. What it holds, where its file goes and when the file is
/// deleted, how the holds after it are sized, and what the read does when the file cannot be written. Counted, never timed.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// The rows the reduced source of the two windows of <see cref="ReadPairInTheListHoldAsync"/> holds for the server, and the ones of
    /// them the cost statement's own filter passes (Regular, <c>last_execution_time</c> at or after the earliest window start and
    /// <c>collection_time</c> at or before the latest window end), read in one transaction of their own.
    /// </summary>
    private static async Task<(long All, long Passing, bool HotIsRaw, int RawArchiveFiles)> SourceRowsAsync(DuckDbInitializer store)
    {
        var token = TestContext.Current.CancellationToken;
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);
        using var readLock = store.AcquireReadLock(token);
        using var connection = store.CreateConnection();
        await connection.OpenAsync(token);
        return await QueryStoreReducedSource.RunAsync(
            connection, store, plan, ServerId,
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
            async source =>
            {
                async Task<long> CountAsync(bool filtered)
                {
                    using var cmd = connection.CreateCommand();
                    cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                    var sql = $"SELECT count(*) FROM {QueryStoreReducedSource.Marker} WHERE server_id = $1";
                    if (filtered)
                    {
                        cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanStart });
                        cmd.Parameters.Add(new DuckDBParameter { Value = both.ScanEnd });
                        sql += " AND execution_type_desc = 'Regular' AND last_execution_time >= $2 AND collection_time <= $3";
                    }

                    cmd.CommandText = plan.Apply(source.Apply(cmd, sql)).Replace("/*DB*/", "", StringComparison.Ordinal);
                    return Convert.ToInt64(await cmd.ExecuteScalarAsync(token));
                }

                var all = await CountAsync(filtered: false);
                var passing = await CountAsync(filtered: true);
                return (all, passing, source.HotIsRaw, source.RawArchiveFiles);
            },
            token);
    }

    private async Task<DuckDbInitializer> NewStoreInAsync(string folder)
    {
        var store = new DuckDbInitializer(Path.Combine(_tempDir, folder, "store.duckdb"));
        _stores.Add(store);
        await store.InitializeAsync();
        return store;
    }

    /// <summary>
    /// A split's snapshot holds the rows the cost statement's filter passes and no others, on a store that is ready with two raw archive
    /// files and no derived file (the older file's rows lie wholly before the windows), and on a store that is not ready, whose hot rows
    /// are read raw with one before the windows. The split returns the one-hold rows.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ASplitsSnapshot_HoldsOnlyTheRowsTheWindowsPass_AndTheSplitReturnsTheOneHoldRows(bool notReady)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        /* Twenty days old: before every window. */
        rows.Add(Snapshot(6, 1, Now.AddDays(-20), Now.AddDays(-20), 10_000));
        Publish(store, rows);
        await RefreshAsync(store);
        if (notReady)
        {
            /* A repair has started: the newest table is stale and marked so, and the hot rows are read raw. */
            await store.CreateArchiveViewsAsync();
            Execute(store,
                $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable}",
                $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable}",
                $"UPDATE {QueryStoreIntervalNewestSql.StateTable} SET ready = false");
        }
        else
        {
            await ArchiveBeforeAsync(store, Now.AddDays(-18), "20260101_000000_query_store_stats.parquet");
            await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");
        }

        var source = await SourceRowsAsync(store);
        Assert.Equal(notReady, source.HotIsRaw);
        Assert.Equal(notReady ? 0 : 2, source.RawArchiveFiles);
        /* Not vacuous: the source holds rows the filter drops. */
        Assert.True(source.All > source.Passing, $"the source holds {source.All} rows and the filter passes {source.Passing}");

        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);

        Assert.Equal(1, one.Statements);
        Assert.Equal(3, split.Statements);
        Assert.Equal(1, split.Tally.Snapshots);
        Assert.Equal(source.Passing, split.Tally.SnapshotRows);
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(split.Full, split.Rows);
    }

    /// <summary>
    /// The holds after a snapshot are sized from the first hold's time without its copy. With the copy counted as an hour and a target
    /// of zero, the first hold reads the smallest database alone and its statement leaves the rate unbounded, so the two databases left
    /// go in one final hold. Sized from the whole first hold, the copy included, each would be a hold of its own. The copy logs its own
    /// line, with its own time.
    /// </summary>
    [Fact]
    public async Task TheHoldsAfterASnapshot_AreSizedFromTheFirstHoldWithoutTheCopy()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);

        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var lines = DuckDbFactCollector.CaptureSnapshotLinesForTests();
        DuckDbFactCollector.SetSnapshotTimeForTests(TimeSpan.FromHours(1));
        PairRead split;
        try
        {
            split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);
        }
        finally
        {
            DuckDbFactCollector.SetSnapshotTimeForTests(null);
        }

        Assert.Equal(1, split.Tally.Snapshots);
        Assert.Equal(2, split.Statements);
        Assert.Equal(one.Rows, split.Rows);
        var line = Assert.Single(lines);
        Assert.Contains("copied its source into a snapshot under its first hold", line, StringComparison.Ordinal);
        Assert.Contains("actual 3600000 ms", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// A split's snapshot file is in the store's own folder while the read runs, and is gone when the read ends: after it returns, after
    /// a fault between its holds, and after it is cancelled between its holds.
    /// </summary>
    [Theory]
    [InlineData("success")]
    [InlineData("fault")]
    [InlineData("cancel")]
    public async Task ASplitsSnapshotFile_IsInTheStoresFolder_AndIsGoneWhenTheReadEnds(string ending)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);

        var tally = QueryStoreReducedSource.TallyForTests();
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var releases = 0;
        var existedBetween = new List<bool>();
        void Between()
        {
            releases++;
            existedBetween.AddRange(tally.SnapshotPaths.Select(File.Exists));
            if (ending == "fault") throw new InvalidOperationException("a fault between the holds");
            if (ending == "cancel") cancel.Cancel();
        }

        var read = ReadPairInTheListHoldAsync(store, TimeSpan.Zero, betweenReads: Between, tally: tally, cancel: cancel.Token);
        switch (ending)
        {
            case "success":
                Assert.Equal(3, (await read).Statements);
                break;
            case "fault":
                await Assert.ThrowsAsync<InvalidOperationException>(() => read);
                break;
            default:
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
                break;
        }

        var path = Assert.Single(tally.SnapshotPaths);
        Assert.Equal(
            Path.Combine(Path.GetDirectoryName(Path.GetFullPath(store.DatabasePath))!, "plan-cost"),
            Path.GetDirectoryName(path));
        /* Not vacuous: the file was there while the read ran. */
        Assert.Equal(ending == "success" ? 2 : 1, releases);
        Assert.NotEmpty(existedBetween);
        Assert.DoesNotContain(false, existedBetween);
        Assert.False(File.Exists(path), $"{path} is left after a read that ended in {ending}");
    }

    /// <summary>
    /// A store whose folder name holds <c>$1</c> and <c>$12</c>, so the archive file, the derived file and the snapshot paths do too:
    /// the split takes its snapshot and returns the one-hold rows.
    /// </summary>
    [Fact]
    public async Task ASplitOfAStoreWhosePathHoldsADollarAndDigits_TakesItsSnapshot_AndReturnsTheOneHoldRows()
    {
        var store = await NewStoreInAsync("store$1x$12");
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        Assert.Contains("$1", store.ArchivePath, StringComparison.Ordinal);

        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        var split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);

        Assert.False(one.HotOnly);
        Assert.Equal(3, split.Statements);
        Assert.Equal(1, split.Tally.Snapshots);
        Assert.Contains("$12", Assert.Single(split.Tally.SnapshotPaths), StringComparison.Ordinal);
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(split.Full, split.Rows);
    }

    /// <summary>
    /// The first snapshot made for a folder in a process deletes the snapshot files a process that ended before its read did left
    /// there, and no other file.
    /// </summary>
    [Fact]
    public void TheFirstSnapshotOfAFolder_DeletesTheSnapshotFilesLeftThere_AndNoOtherFile()
    {
        var folder = Path.Combine(_tempDir, "sweep-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(folder);
        var left = Path.Combine(folder, QueryStoreReducedSource.Snapshot.FilePrefix + "0123456789abcdef.parquet");
        var other = Path.Combine(folder, "query_store_stats.parquet");
        File.WriteAllText(left, "left by an ended process");
        File.WriteAllText(other, "not a snapshot");

        using (new QueryStoreReducedSource.Snapshot(folder))
        {
            Assert.False(File.Exists(left), "the first snapshot of the folder left the file an ended process wrote");
        }

        Assert.True(File.Exists(other));
    }

    /// <summary>
    /// A split whose snapshot folder cannot take a file reads a source of its own in each hold, as a split with no snapshot does, and
    /// returns the one-hold rows: no exception reaches the caller.
    /// </summary>
    [Fact]
    public async Task ASplitWhoseSnapshotFolderTakesNoFile_ReadsASourcePerHold_AndReturnsTheOneHoldRows()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);

        var one = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
        /* A file where the folder would be: no file can be made under it. */
        var notAFolder = Path.Combine(_tempDir, "not-a-folder-" + Guid.NewGuid().ToString("N")[..8]);
        File.WriteAllText(notAFolder, "a file");
        QueryStoreReducedSource.Snapshot.SetFolderForTests(notAFolder);
        PairRead split;
        try
        {
            split = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);
        }
        finally
        {
            QueryStoreReducedSource.Snapshot.SetFolderForTests(null);
        }

        Assert.Equal(3, split.Statements);
        Assert.Equal(0, split.Tally.Snapshots);
        /* A source per hold. */
        Assert.True(split.Tally.Builds >= 3, $"{split.Tally.Builds} sources built for 3 holds");
        Assert.Equal(one.Rows, split.Rows);
        Assert.Equal(split.Full, split.Rows);
    }
}
