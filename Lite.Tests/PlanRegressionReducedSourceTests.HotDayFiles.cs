using System;
using System.Collections.Generic;
using System.Globalization;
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

    /// <summary>
    /// The read builds the file of the newest closed day that has none, one day for a read, and the next read takes the day from it: the second read
    /// counts a day more from files than a read before the build did, builds nothing, and returns the same rows.
    /// </summary>
    [Fact]
    public async Task TheReadBuildsOneHotDayFile_AndTheNextReadTakesTheDayFromIt()
    {
        var store = await StoreForDayCasesAsync();
        var token = TestContext.Current.CancellationToken;
        var folder = QueryStoreDayFiles.FolderFor(store.ArchivePath!);
        var hotFilesBefore = Directory.GetFiles(folder).Count(f => Path.GetFileName(f).Split('.').Length == 5);
        Assert.Equal(0, hotFilesBefore);

        var context = Context(Now);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
        var before = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHotDayFilesOffForTests = true };
        var (beforeRows, _) = await before.ReadPlanRegressionCostAsync(context, plan);
        Assert.Equal(0, Directory.GetFiles(folder).Count(f => Path.GetFileName(f).Split('.').Length == 5));

        var collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var (first, _) = await collector.ReadPlanRegressionCostAsync(context, plan);
        Assert.True(collector.PlanRegressionDayHoldsForTests > 0, "the read by day did not answer");
        Assert.Equal(1, Directory.GetFiles(folder).Count(f => Path.GetFileName(f).Split('.').Length == 5));

        var next = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var (second, _) = await next.ReadPlanRegressionCostAsync(context, plan);
        Assert.True(next.PlanRegressionDaysForTests.FromFiles > before.PlanRegressionDaysForTests.FromFiles,
            $"the day was not taken from its file: {before.PlanRegressionDaysForTests} before the build, {next.PlanRegressionDaysForTests} after");
        Assert.Equal(1, Directory.GetFiles(folder).Count(f => Path.GetFileName(f).Split('.').Length == 5));
        Assert.Equal(beforeRows, second);
        Assert.Equal(first, second);

        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
        var (fromKeyed, _) = await keyed.ReadPlanRegressionCostAsync(context, plan);
        Assert.NotEmpty(fromKeyed);
        Assert.Equal(fromKeyed, second);
    }

    /// <summary>
    /// A hot day file the read built is not built again by the next read, nor by a fresh collector over the same folder (a restart), while the day's
    /// rows and derived files are the ones it was built from. Each build the read makes writes the day file line with its reason (#9994): no file for
    /// the day, or which part of the name moved. The file is rebuilt, and the line says why, once a hot row of the day arrives.
    /// </summary>
    [Fact]
    public async Task TheReadsHotDayFileBuild_IsLoggedWithItsReason_AndARepeatOrAFreshCollectorBuildsNone()
    {
        var store = await StoreForDayCasesAsync();
        var token = TestContext.Current.CancellationToken;
        var folder = QueryStoreDayFiles.FolderFor(store.ArchivePath!);
        var context = Context(Now);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
        var sink = new List<string>();
        var logger = new HotDayLineLogger(sink);
        List<string> BuildLines()
        {
            var lines = sink.Where(l => l.Contains("Query Store day file of", StringComparison.Ordinal)).ToList();
            sink.Clear();
            return lines;
        }

        DuckDbFactCollector Collector() => new(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionHotDayLoggerForTests = logger };
        string[] HotFiles() => Directory.GetFiles(folder).Where(f => Path.GetFileName(f).Split('.').Length == 5).ToArray();

        await Collector().ReadPlanRegressionCostAsync(context, plan);
        var built = Assert.Single(HotFiles());
        var builtAt = File.GetLastWriteTimeUtc(built);
        var first = Assert.Single(BuildLines());
        Assert.Contains("no file for the day", first);

        /* The same collector's next read and a fresh collector's read build nothing and write nothing. */
        var again = Collector();
        await again.ReadPlanRegressionCostAsync(context, plan);
        await again.ReadPlanRegressionCostAsync(context, plan);
        await Collector().ReadPlanRegressionCostAsync(context, plan);
        Assert.Empty(BuildLines());
        Assert.Equal(built, Assert.Single(HotFiles()));
        Assert.Equal(builtAt, File.GetLastWriteTimeUtc(built));

        /* A hot row of the day arrives: the next read builds the file again, and the line names the hot rows as the change. */
        Publish(store, [new Row(_nextId++, Recent, 50, 61, 612, "0xNEW61", 100_000, 61, Recent, First: Now.AddDays(-6))]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        await Collector().ReadPlanRegressionCostAsync(context, plan);
        var stale = Assert.Single(BuildLines());
        Assert.Contains("stale, the day's hot rows changed", stale);
        Assert.DoesNotContain("derived files", stale);
        Assert.NotEqual(built, Assert.Single(HotFiles()));
    }

    /// <summary>
    /// #9994: a start builds the hot day files a store lacks, so no read after it builds one inside itself (1-2 s a read for the first hour). A store
    /// whose derived and day files are all current but whose closed days with hot rows have no hot file runs the pass at start and gets the files. A
    /// second start finds every hot file current, runs nothing and leaves the files as they were.
    /// </summary>
    [Fact]
    public async Task TheStartBuildsTheMissingHotDayFiles_AndAStartWithCurrentFilesBuildsNone()
    {
        var store = await StoreForDayCasesAsync();
        var token = TestContext.Current.CancellationToken;
        Assert.Empty(HotFileDays(store));
        Assert.NotEmpty(HotFingerprints(store));
        var archive = new ArchiveService(store, store.ArchivePath!);

        Assert.True(await archive.ReconcileQueryStoreDerivedFilesAtStartupAsync(token), "the start ran no pass for a closed day with hot rows and no hot file");
        var built = HotFileDays(store);
        Assert.NotEmpty(built);
        Assert.Contains(DateOnly.FromDateTime(Now.AddDays(-6)), built);

        /* A read after the start builds nothing: its day is listed under its current name already. */
        var folder = QueryStoreDayFiles.FolderFor(store.ArchivePath!);
        var writtenAt = Directory.GetFiles(folder).ToDictionary(f => f, File.GetLastWriteTimeUtc);
        Assert.False(await archive.ReconcileQueryStoreDerivedFilesAtStartupAsync(token), "a store whose hot files are current ran a pass at start");
        Assert.Equal(built, HotFileDays(store));
        Assert.Equal(writtenAt, Directory.GetFiles(folder).ToDictionary(f => f, File.GetLastWriteTimeUtc));
    }

    private sealed class HotDayLineLogger(List<string> sink) : Microsoft.Extensions.Logging.ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => sink.Add(formatter(state, exception));
    }

    /// <summary>One pass as the archive runs it: the derived and day files made current and swept, then the day files of the hot rows built.</summary>
    private static async Task<int> ArchivePassAsync(DuckDbInitializer store)
    {
        await ReconcileAsync(store);
        return await QueryStoreHotDayFiles.BuildAsync(store, store.ArchivePath!, null, QueryStoreDayFiles.MaxDays, waitForGate: true, today: null, TestContext.Current.CancellationToken);
    }

    /// <summary>The days of the files built from hot rows (five dot-separated parts in the name, as the tests above count them).</summary>
    private static List<DateOnly> HotFileDays(DuckDbInitializer store) =>
        Directory.GetFiles(QueryStoreDayFiles.FolderFor(store.ArchivePath!)).Select(f => Path.GetFileName(f)!).Where(n => n.Split('.').Length == 5)
            .Select(n => DateOnly.ParseExact(n[..8], "yyyyMMdd", CultureInfo.InvariantCulture)).OrderBy(d => d).ToList();

    /// <summary>
    /// The backfill writes intervals back to the retention horizon, so the hot table holds days older than the sweep keeps. Such a day gets no file
    /// (the sweep would delete it at the next pass and the builder would build it again), and a read that finds it unlisted builds nothing for it.
    /// A closed day in range gets its file, and a second pass builds nothing.
    /// </summary>
    [Fact]
    public async Task AHotDayPastTheSweepBound_GetsNoFileAndNoSecondBuild_WhileADayInRangeDoes()
    {
        var store = await StoreForDayCasesAsync();
        var old = DateOnly.FromDateTime(Now.AddDays(-25));
        var recent = DateOnly.FromDateTime(Now.AddDays(-2));
        Publish(store,
        [
            new Row(_nextId++, Recent, 50, 60, 602, "0xOLD60", 100_000, 60, Recent, First: Now.AddDays(-25)),
            new Row(_nextId++, Recent, 50, 61, 612, "0xNEW61", 100_000, 61, Recent, First: Now.AddDays(-2)),
        ]);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        Assert.True(HotFingerprints(store).ContainsKey(old), "the hot table holds no row of the old day");

        Assert.True(await ArchivePassAsync(store) >= 1);
        Assert.Contains(recent, HotFileDays(store));
        Assert.DoesNotContain(old, HotFileDays(store));

        /* The read finds the old day unlisted: it builds nothing, and the answer is the keyed read's. */
        await ReadByDaysAndByKeyAsync(store, twoWindows: false, hotFilesOff: false);
        Assert.Contains(recent, HotFileDays(store));
        Assert.DoesNotContain(old, HotFileDays(store));

        Assert.Equal(0, await ArchivePassAsync(store));
        Assert.Contains(recent, HotFileDays(store));
        Assert.DoesNotContain(old, HotFileDays(store));
    }
}
