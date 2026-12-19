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

/// <summary>#9994: the day files of closed days the hot table still holds rows of.</summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static Dictionary<DateOnly, string> HotFingerprints(DuckDbInitializer store)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        return QueryStoreHotDayFiles.ReadFingerprints(connection);
    }

    private static async Task<int> BuildHotDayFilesAsync(DuckDbInitializer store) =>
        await QueryStoreHotDayFiles.BuildAsync(store, store.ArchivePath!, null, maxDays: 30, waitForGate: true, today: null, TestContext.Current.CancellationToken);

    /// <summary>A later collection of the same interval as <see cref="LateRowOfDayNine"/>, with other figures, so a file built without it gives other rows.</summary>
    private Row LaterRowOfDayNine() => new(_nextId++, Recent.AddMinutes(9), 700, 1, 12, "0xCOSTLY1", 1_200_000, 52, Recent.AddMinutes(8), First: Now.AddDays(-9));

    /// <summary>
    /// A closed day whose rows are in the hot table has a day file built from the hot rows, and a read that takes the day from it returns the rows
    /// the read of its intervals returns and the keyed read returns, for one window and for two. The days with no hot row keep the files they had.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADayFileBuiltFromTheHotRows_GivesTheRowsOfTheIntervalReadAndOfTheKeyedRead(bool twoWindows)
    {
        var store = await StoreForDayCasesAsync();
        /* Day 9 back is in an archive file and also holds a late hot row: before its file is built from both it is read as intervals. */
        Publish(store, [LateRowOfDayNine()]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        var plainBefore = Directory.GetFiles(QueryStoreDayFiles.FolderFor(store.ArchivePath!)).Select(Path.GetFileName).OrderBy(n => n, StringComparer.Ordinal).ToList();
        var (filesBefore, intervalsBefore, rowsBefore) = await ReadByDaysAndByKeyAsync(store, twoWindows);

        var built = await BuildHotDayFilesAsync(store);
        Assert.True(built >= 2, $"{built} hot day files were built, the days 9 and 6 back both hold hot rows");
        var folder = Directory.GetFiles(QueryStoreDayFiles.FolderFor(store.ArchivePath!)).Select(Path.GetFileName).ToList();
        Assert.All(plainBefore, name => Assert.Contains(name, folder));
        Assert.Equal(plainBefore.Count + built, folder.Count);
        var listed = QueryStoreDayFiles.CurrentDays(store.ArchivePath!, HotFingerprints(store)).Select(d => d.Day).ToList();
        Assert.Contains(DateOnly.FromDateTime(Now.AddDays(-9)), listed);
        Assert.Contains(DateOnly.FromDateTime(Now.AddDays(-6)), listed);

        /* The helper's own assert is the keyed read's rows: the read by day with the built files returns them. */
        var (filesAfter, intervalsAfter, rowsAfter) = await ReadByDaysAndByKeyAsync(store, twoWindows);
        Assert.Equal(rowsBefore, rowsAfter);
        Assert.True(filesAfter > filesBefore, $"no day moved to its file: {filesBefore} before, {filesAfter} after");
        /* With two windows a day one window's rows do not all pass is read as intervals for that window, so the count of such days may not fall. */
        if (!twoWindows) Assert.True(intervalsAfter < intervalsBefore, $"{intervalsBefore} days as intervals before, {intervalsAfter} after");
    }

    /// <summary>
    /// A closed day whose hot rows change after its file was built is read from its intervals, not from the stale file: the file's name carries the
    /// fingerprint of the hot rows it was built from, and a read lists a day that has hot rows under its current fingerprint only.
    /// </summary>
    [Fact]
    public async Task ADayWhoseHotRowsChangedAfterItsFileWasBuilt_IsReadAsIntervalsNotFromTheStaleFile()
    {
        var store = await StoreForDayCasesAsync();
        Publish(store, [LateRowOfDayNine()]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        Assert.True(await BuildHotDayFilesAsync(store) >= 2);
        var dayNine = DateOnly.FromDateTime(Now.AddDays(-9));
        var (filesWithFile, _, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);

        /* A later collection of the same interval arrives: the file of day 9 lacks it. */
        Publish(store, [LaterRowOfDayNine()]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        Assert.DoesNotContain(dayNine, QueryStoreDayFiles.CurrentDays(store.ArchivePath!, HotFingerprints(store)).Select(d => d.Day));

        /* The read returns the keyed read's rows, which hold the later row, and takes day 9 from no file. */
        var (filesAfter, _, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);
        Assert.True(filesAfter < filesWithFile, $"day 9 was still taken from a file: {filesWithFile} days from files before the change, {filesAfter} after");

        /* The next pass builds the file of the new fingerprint, and replaces the stale one. */
        Assert.True(await BuildHotDayFilesAsync(store) >= 1);
        Assert.Contains(dayNine, QueryStoreDayFiles.CurrentDays(store.ArchivePath!, HotFingerprints(store)).Select(d => d.Day));
        Assert.Equal(1, Directory.GetFiles(QueryStoreDayFiles.FolderFor(store.ArchivePath!), $"{dayNine:yyyyMMdd}.*").Count(f => Path.GetFileName(f).Split('.').Length == 5));
        var (filesRebuilt, _, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: false);
        Assert.Equal(filesWithFile, filesRebuilt);
    }

    /// <summary>The read builds the file of the newest closed day that has none, one day for a read, and the next read takes the day from it.</summary>
    [Fact]
    public async Task TheReadBuildsOneHotDayFile_AndTheNextReadTakesTheDayFromIt()
    {
        var store = await StoreForDayCasesAsync();
        var token = TestContext.Current.CancellationToken;
        var folder = QueryStoreDayFiles.FolderFor(store.ArchivePath!);
        var hotFilesBefore = Directory.GetFiles(folder).Count(f => Path.GetFileName(f).Split('.').Length == 5);
        Assert.Equal(0, hotFilesBefore);

        var collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var context = Context(Now);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
        var (first, _) = await collector.ReadPlanRegressionCostAsync(context, plan);
        Assert.True(collector.PlanRegressionDayHoldsForTests > 0, "the read by day did not answer");
        Assert.Equal(1, Directory.GetFiles(folder).Count(f => Path.GetFileName(f).Split('.').Length == 5));

        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var (fromKeyed, _) = await keyed.ReadPlanRegressionCostAsync(context, plan);
        Assert.NotEmpty(fromKeyed);
        Assert.Equal(fromKeyed, first);
    }
}
