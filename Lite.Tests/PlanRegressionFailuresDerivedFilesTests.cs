/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11734: the PLAN_REGRESSION failures read takes its archive rows from the derived newest-row files (format v4, a row per interval key and
/// execution type) in place of every raw row of the kept archive files, and must return what the failures statement over the whole archive
/// returns (<see cref="DuckDbFactCollector.ReadPlanRegressionFailuresByDatabaseAsync"/> for a window, the pair statement for a compare). The seed has
/// timeouts and errors inside the window, a key whose older rows are before the window start and whose newest is inside, a key whose newest
/// row was collected after the window end (a derived row alone no longer holds the older row the window picks), a key whose snapshots sit in an
/// archive file and the hot table, a NULL execution count tied on collection time with a counted row, a key wholly before the window, and Regular
/// rows that the statement drops.
/// </summary>
public sealed class PlanRegressionFailuresDerivedFilesTests : IDisposable
{
    private const int ServerId = 7;
    private const string ServerName = "FailDerivedSrv";
    private static readonly DateTime AsOf = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsFailDerived_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;
    private long _nextId = 1;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static DateTime At(double hoursFromAsOf) => AsOf.AddHours(hoursFromAsOf);

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    /// <summary>One snapshot row. The interval's first execution time is its own start, so a key is (database, query, plan, interval).</summary>
    private string Snap(string type, string db, long query, long interval, double ctHours, double letHours, long? execs)
    {
        var first = At(-600 + interval);
        return string.Create(CultureInfo.InvariantCulture,
            $"({_nextId++}, {Ts(At(ctHours))}, {ServerId}, '{ServerName}', '{db}', {query}, {query * 10}, '{type}', {Ts(first)}, {Ts(At(letHours))}, {Ts(first.AddHours(1))}, {interval}, " +
            $"'SELECT 1', '0xH{query}', {(execs is null ? "NULL" : execs.ToString())}, 1000, 2000, 10, '0xP{query}', false, 0)");
    }

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
        "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES ";

    private static void Exec(DuckDbInitializer store, string sql)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>Writes the rows as one archive file and empties the hot table, the way the archive pass does.</summary>
    private void Archive(string fileName, IEnumerable<string> rows)
    {
        Exec(_duckDb!, InsertHead + string.Join(", ", rows));
        var file = Path.Combine(_duckDb!.ArchivePath, fileName).Replace('\\', '/');
        Exec(_duckDb, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec(_duckDb, "DELETE FROM query_store_stats");
    }

    private const string FileA = "20261105_query_store_stats.parquet";
    private const string FileB = "20261119_query_store_stats.parquet";
    private const string FileC = "20261120_query_store_stats.parquet";
    private const string FileOld = "20261022_query_store_stats.parquet";

    /// <summary>
    /// The one-window read of the seed has the window [AsOf less 360 hours, AsOf], with the recent hours the last 24. File A holds queries 3 and 8 and
    /// the baseline of query 1, file B queries 1, 2, 9 and 11, file C queries 3, 4, 5 and 6, and the hot table queries 2 and 10.
    /// </summary>
    private async Task SeedAsync(bool withOldFile = false)
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);

        /* File A: query 3's interval 4 has an older row last executed before the window start and a newest inside it (the window start cuts the
           key), query 8's only row was last executed before the start (no row of it passes), and query 1's baseline timeouts are one row. */
        Archive(FileA,
        [
            Snap("Aborted", "Db1", 3, 4, -372, -372.1, 99), Snap("Aborted", "Db1", 3, 4, -350, -350.1, 70),
            Snap("Aborted", "Db2", 8, 8, -371, -371.1, 500),
            Snap("Aborted", "Db1", 1, 2, -349, -349.1, 40),
        ]);

        /* File B: query 1's recent timeouts, query 2's first errors, query 9's interval with a NULL count tied on collection time with a counted row,
           and query 11's timeouts, which the compare's first window (it ends 30 hours before the as-of instant) sees as recent and the window of the
           as-of instant sees as baseline. */
        Archive(FileB,
        [
            Snap("Aborted", "Db1", 11, 12, -32, -32.1, 18),
            Snap("Aborted", "Db1", 1, 1, -20, -20.1, 60),
            Snap("Exception", "Db2", 2, 3, -14, -14.1, 30),
            Snap("Aborted", "Db2", 9, 9, -15, -15.1, null), Snap("Aborted", "Db2", 9, 9, -15, -15.1, 25),
        ]);

        /* File C: query 3's recent timeouts, query 5's errors, a Regular row of query 6 the statement drops, and query 4's key the window end cuts:
           33 collected before the end, 7 after it, so the window's winner is the 33 and the newest row of the key is not in the window. */
        Archive(FileC,
        [
            Snap("Aborted", "Db1", 3, 5, -2, -2.1, 80),
            Snap("Exception", "Db2", 5, 7, -6, -6.1, 28),
            Snap("Regular", "Db1", 6, 11, -4, -4.1, 500),
            Snap("Aborted", "Db1", 4, 6, -3, -3.1, 33), Snap("Aborted", "Db1", 4, 6, 2, 1.9, 7),
        ]);

        /* #11797: a file named for a day long before every window, holding timeouts last executed before them. Its name bounds its rows below
           the earliest start the plan keeps files from, so no window can read a row of it. */
        if (withOldFile)
        {
            Archive(FileOld,
            [
                Snap("Aborted", "Db1", 20, 20, -700, -700.1, 50), Snap("Exception", "Db2", 21, 21, -690, -690.1, 40),
            ]);
        }

        /* The hot table: query 2's interval goes on (its newest row is the hot one), and query 10's timeouts are only here. */
        Exec(_duckDb, InsertHead + string.Join(", ",
        [
            Snap("Exception", "Db2", 2, 3, -1, -1.1, 45),
            Snap("Aborted", "Db1", 10, 10, -1, -1.1, 22),
        ]));

        await _duckDb.CreateArchiveViewsAsync();
    }

    private async Task BuildDerivedAsync()
    {
        var result = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(3, result.Built);
    }

    private string DerivedFileOf(string sourceName) =>
        Path.Combine(QueryStoreDerivedFiles.FolderFor(_duckDb!.ArchivePath), QueryStoreDerivedFiles.DerivedNameFor(Path.Combine(_duckDb.ArchivePath, sourceName))!);

    private static AnalysisContext Window(DateTime end, double rangeHours = 24) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-rangeHours),
        TimeRangeEnd = end,
    };

    private async Task<ArchiveReadPlan> PlanAsync(AnalysisContext window) =>
        await _duckDb!.PlanArchiveReadAsync(
            TestContext.Current.CancellationToken,
            new ArchiveWindow("query_store_stats", "last_execution_time", window.TimeRangeStart.AddDays(-14), PruneFiles: true));

    private static PlanRegressionFailureRule.Failure Of(List<PlanRegressionFailureRule.Failure> rows, long query) =>
        Assert.Single(rows, f => f.QueryId == query);

    /// <summary>The read and what it cost: the rows, the holds it took, and the reduced source's tally.</summary>
    private sealed record Read(
        List<PlanRegressionFailureRule.Failure> Rows, int Holds, QueryStoreReducedSource.ReadTally Tally);

    /// <summary>The rows of the failures statement over the whole archive (the reference): the read by database, which is the statement on the raw view.</summary>
    private async Task<List<PlanRegressionFailureRule.Failure>> ReferenceAsync(AnalysisContext window)
    {
        var plan = await PlanAsync(window);
        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresByDatabaseAsync(_duckDb!, window, plan, null, null, null);
        return rows;
    }

    private async Task<Read> SlicedAsync(AnalysisContext window, TimeSpan? target = null)
    {
        var plan = await PlanAsync(window);
        var tally = QueryStoreReducedSource.TallyForTests();
        var holds = 0;
        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresInSlicesAsync(
            _duckDb!, window, plan, target, null, null, () => holds++);
        return new Read(rows, holds, tally);
    }

    private async Task<((List<PlanRegressionFailureRule.Failure> First, List<PlanRegressionFailureRule.Failure> Second) Reference, Read First, Read Second)> PairAsync(
        AnalysisContext first, AnalysisContext second, TimeSpan? target = null)
    {
        var token = TestContext.Current.CancellationToken;
        var plan = await PlanAsync(first);

        (List<PlanRegressionFailureRule.Failure>, List<PlanRegressionFailureRule.Failure>) reference;
        using (var readLock = _duckDb!.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            reference = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan);
        }

        var tally = QueryStoreReducedSource.TallyForTests();
        var holds = 0;
        var (slicedFirst, slicedSecond, _) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothInSlicesAsync(
            _duckDb, first, second, plan, target, null, null, () => holds++);
        return (reference, new Read(slicedFirst, holds, tally), new Read(slicedSecond, holds, tally));
    }

    /// <summary>The seed's failures: eight queries (1 to 5, 9 and 10 fail, 3 and 4 are the keys the window cuts), and none for query 8, query 6 or the baseline alone.</summary>
    private static void AssertTheSeedIsWorthComparing(List<PlanRegressionFailureRule.Failure> reference)
    {
        Assert.Equal(new long[] { 1, 2, 3, 4, 5, 9, 10 }, reference.Select(f => f.QueryId).Order().ToArray());
        /* The key the window's end cuts: its winner is the row collected before the end, which the newest row of its derived file is not. */
        Assert.Equal(33, Of(reference, 4).RecentTimeouts);
        /* The key the window's start cuts: the newest row is the baseline, the older row before the start is not counted. */
        Assert.Equal((80L, 70L), (Of(reference, 3).RecentTimeouts, Of(reference, 3).BaselineTimeouts));
        /* A key in an archive file and the hot table takes the hot row, and a NULL count tied with a counted row loses. */
        Assert.Equal(45, Of(reference, 2).RecentErrors);
        Assert.Equal(25, Of(reference, 9).RecentTimeouts);
    }

    /// <summary>
    /// Every source has its derived file: the read takes the derived rows, reads the raw rows of the sources that hold a key a window cuts (the
    /// files of queries 3 and 4) and no other source, in one hold, and returns the rows the failures statement over the whole archive returns.
    /// </summary>
    [Fact]
    public async Task TheFailuresRead_OverDerivedFiles_ReturnsTheRowsOfTheStatementOverTheWholeArchive_InOneHold()
    {
        await SeedAsync();
        await BuildDerivedAsync();
        var window = Window(AsOf);
        var reference = await ReferenceAsync(window);
        AssertTheSeedIsWorthComparing(reference);

        var read = await SlicedAsync(window);

        Assert.Equal(reference, read.Rows);
        Assert.True(read.Tally.DerivedFileReads > 0, "the read did not use the derived files");
        Assert.Equal(1, read.Holds);
        Assert.Equal(read.Holds, read.Tally.Builds);
        /* File B holds no key a window cuts: it is read through its derived file alone, and files A and C are read raw for the keys they hold. */
        Assert.Equal(2 * read.Holds, read.Tally.RawFilesRead);
    }

    /// <summary>A compare reads two windows in one pass over the same source: each window's rows are the pair statement's, and each window's cut keys are its own.</summary>
    [Fact]
    public async Task TheFailuresReadOfACompare_OverDerivedFiles_ReturnsTheRowsOfTheStatementForEachWindow()
    {
        await SeedAsync();
        await BuildDerivedAsync();
        var first = Window(AsOf.AddHours(-30));
        var second = Window(AsOf);

        var (reference, firstRead, secondRead) = await PairAsync(first, second);

        /* Not vacuous: the windows differ, each holds rows, and the second window's cut keys are in its rows. */
        Assert.NotEmpty(reference.First);
        Assert.NotEmpty(reference.Second);
        Assert.NotEqual(reference.First, reference.Second);
        AssertTheSeedIsWorthComparing(reference.Second);
        Assert.Equal(reference.First, firstRead.Rows);
        Assert.Equal(reference.Second, secondRead.Rows);
        Assert.True(firstRead.Tally.DerivedFileReads > 0, "the compare did not use the derived files");
        Assert.Equal(1, firstRead.Holds);
        Assert.Equal(firstRead.Holds, firstRead.Tally.Builds);
    }

    /// <summary>
    /// Sources with no derived file (a build has not run for them) are read whole, and the answer is the same. The first hold's source reads
    /// those sources raw whole, so its slice is the start width and the read over the seed's 16-day union takes more than one hold, each building its own source.
    /// </summary>
    [Fact]
    public async Task TheFailuresRead_WhenSourcesHaveNoDerivedFile_ReadsThoseSourcesRawInSlices_AndReturnsTheSameRows()
    {
        await SeedAsync();
        await BuildDerivedAsync();
        File.Delete(DerivedFileOf(FileB));
        File.Delete(DerivedFileOf(FileC));
        var window = Window(AsOf);
        var reference = await ReferenceAsync(window);
        AssertTheSeedIsWorthComparing(reference);

        var read = await SlicedAsync(window);

        Assert.Equal(reference, read.Rows);
        Assert.True(read.Tally.DerivedFileReads > 0, "the one source with a derived file was not read through it");
        /* B and C have none, and A holds a cut key (query 3's older row): all three are read raw in each hold. */
        Assert.Equal(3 * read.Holds, read.Tally.RawFilesRead);
        Assert.True(read.Holds > 1, $"the union was read in {read.Holds} hold with sources read raw whole");
        Assert.Equal(read.Holds, read.Tally.Builds);
    }

    /// <summary>
    /// #11797: a source with no derived file is opened only when the plan keeps its file. The old file's name bounds its rows before the
    /// earliest start the plan keeps files from, so it is not opened, and file B, which has no derived file and can hold rows of the window,
    /// still is. The rows are the failures statement's over the whole archive.
    /// </summary>
    [Fact]
    public async Task TheFailuresRead_OpensNoUnmatchedFileThePlanDoesNotKeep_AndReturnsTheSameRows()
    {
        await SeedAsync(withOldFile: true);
        var result = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(4, result.Built);
        File.Delete(DerivedFileOf(FileOld));
        File.Delete(DerivedFileOf(FileB));
        var window = Window(AsOf);
        var reference = await ReferenceAsync(window);
        AssertTheSeedIsWorthComparing(reference);

        var read = await SlicedAsync(window);

        Assert.Equal(reference, read.Rows);
        Assert.True(read.Tally.DerivedFileReads > 0, "the sources with a derived file were not read through it");
        /* B has none and can hold the window's rows, A and C hold a key a window cuts: three raw files in each hold, not the old file's fourth. */
        Assert.Equal(3 * read.Holds, read.Tally.RawFilesRead);
        Assert.Equal(read.Holds, read.Tally.Builds);
    }

    /// <summary>
    /// A store with no derived file at all reads every source raw whole, so its first slice is the start width and the read over the seed's
    /// 16-day union takes more than one hold, each building its own source, and returns the same rows.
    /// </summary>
    [Fact]
    public async Task TheFailuresRead_WhenThereAreNoDerivedFiles_ReadsEverySourceRawInMoreThanOneHold_AndReturnsTheSameRows()
    {
        await SeedAsync();
        var window = Window(AsOf);
        var reference = await ReferenceAsync(window);
        AssertTheSeedIsWorthComparing(reference);

        var read = await SlicedAsync(window);

        Assert.Equal(reference, read.Rows);
        Assert.Equal(0, read.Tally.DerivedFileReads);
        Assert.Equal(3 * read.Holds, read.Tally.RawFilesRead);
        Assert.True(read.Holds > 1, $"the union was read in {read.Holds} hold with every source read raw whole");
        Assert.Equal(read.Holds, read.Tally.Builds);
    }

    /// <summary>
    /// The usual union (a window of 7 days and the 14 days before it) is one hold, whatever the hold's time says, because there is no slice
    /// after the first. A union longer than the first slice can span (a window of 60 days) takes more: a slow first hold shrinks every
    /// slice after it to a day and a fast one lets them reach the widest, so the slice rule decides the hold count there, and the rows are the
    /// statement's either way.
    /// </summary>
    [Fact]
    public async Task TheFailuresRead_TakesOneHoldOverTheUsualUnion_AndSlicesALongerOneByTheRule()
    {
        await SeedAsync();
        await BuildDerivedAsync();

        var usual = Window(AsOf, 7 * 24);
        var usualReference = await ReferenceAsync(usual);
        Assert.NotEmpty(usualReference);
        DuckDbFactCollector.SetHoldTimeForTests((_, _) => TimeSpan.FromHours(1));
        try
        {
            var slow = await SlicedAsync(usual);
            Assert.Equal(usualReference, slow.Rows);
            Assert.Equal(1, slow.Holds);
        }
        finally
        {
            DuckDbFactCollector.SetHoldTimeForTests(null);
        }

        var longWindow = Window(AsOf, 60 * 24);
        var longReference = await ReferenceAsync(longWindow);
        var unionDays = (int)(longWindow.TimeRangeEnd.Date - longWindow.TimeRangeStart.AddDays(-14).Date).TotalDays + 1;
        Read slice, fast;
        DuckDbFactCollector.SetHoldTimeForTests((_, _) => TimeSpan.FromHours(1));
        try
        {
            slice = await SlicedAsync(longWindow);
            DuckDbFactCollector.SetHoldTimeForTests((_, _) => TimeSpan.FromMilliseconds(1));
            fast = await SlicedAsync(longWindow);
        }
        finally
        {
            DuckDbFactCollector.SetHoldTimeForTests(null);
        }

        Assert.Equal(longReference, slice.Rows);
        Assert.Equal(longReference, fast.Rows);
        Assert.True(fast.Holds >= 2, $"the union of {unionDays} days was read in {fast.Holds} hold");
        Assert.True(slice.Holds > fast.Holds, $"slow holds {slice.Holds} are not more than fast holds {fast.Holds}");
        Assert.InRange(slice.Holds, 2, unionDays);
        Assert.Equal(slice.Holds, slice.Tally.Builds);
    }
}
