using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: an archive file whose derived file shows that no row of the file passes any window's filter is not read by the cost statement.
/// The rows are the full read's, and the read counts the files it left out (never timed).
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>A query whose every row is older than the lower bound of every window: its plans regress, but no window can see them.</summary>
    private List<Row> VeryOld(long q, string database = "Db1")
    {
        var at = Now.AddDays(-40);
        var rows = new List<Row>();
        for (var interval = 0; interval < 2; interval++)
        {
            var last = at.AddHours(interval);
            rows.Add(new Row(_nextId++, last.AddMinutes(1), 30, q, q * 10 + 1, "0xCHEAP" + q, 20_000, 700 + interval, last, database));
            rows.Add(new Row(_nextId++, last.AddMinutes(2), 60, q, q * 10 + 1, "0xCHEAP" + q, 20_000, 700 + interval, last, database));
            rows.Add(new Row(_nextId++, last.AddMinutes(11), 30, q, q * 10 + 2, "0xCOSTLY" + q, 300_000, 710 + interval, last.AddMinutes(10), database));
            rows.Add(new Row(_nextId++, last.AddMinutes(12), 60, q, q * 10 + 2, "0xCOSTLY" + q, 300_000, 710 + interval, last.AddMinutes(10), database));
        }

        return rows;
    }

    /// <summary>
    /// One archive file holds only rows older than every window, the next holds the rows the windows read. The old file is not read (the
    /// tally counts it for each statement that would have read it), and one statement or one statement per database returns the rows of
    /// the statement over every raw row, in the single and the two-window read.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnArchiveFileWhollyOutsideEveryWindow_IsNotRead_AndTheRowsAreTheFullReads(bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(VeryOld(31));
        rows.AddRange(VeryOld(32, "Db2"));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-30), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Assert.Equal(2, Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet").Length);

        var tally = QueryStoreReducedSource.TallyForTests();
        var (full, reduced) = await ReadSingleAsync(store, batched);
        AssertSame(full, reduced, 4);
        Assert.True(tally.OutsideFilesSkipped > 0, "the file older than every window was read");

        var pair = await ReadPairInTheListHoldAsync(store, batched ? TimeSpan.Zero : TimeSpan.FromHours(1));
        Assert.Equal(pair.Full, pair.Rows);
        Assert.Contains(pair.Rows, r => r.Window == 1);
        Assert.True(pair.Tally.OutsideFilesSkipped > 0, "the file older than every window was read by the two-window read");
    }
}
