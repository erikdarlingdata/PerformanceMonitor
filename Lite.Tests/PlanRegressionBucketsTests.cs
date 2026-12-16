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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994: a compare that finds per-day partial sums kept answers from them and a filtered read of the edge, and the answer is the keyed
/// read's answer for the same two windows. Each test seeds one store, reads the two windows through the buckets and through the keyed
/// read (the oracle, which keeps no bucket), and compares the rows. The windows are a day apart and both start mid-day, so the days
/// between them are closed for both, and the days the starts cut and the days the windows end in are kept per hour, so each cut leaves
/// at most one hour to read as the edge.
/// Which buckets a read kept, rebuilt or dropped is read from the kept entries (a rebuilt bucket is a new entry), how many intervals the
/// edge was left is read from the exact count the final read priced itself from, and the holds are counted through the read's hold seam.
/// Nothing is timed: the price of the final read is injected through the server's fitted row cost.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class PlanRegressionBucketsTests : IDisposable
{
    private const int ServerId = 99946;
    private const string ServerName = "BucketsServer";

    /// <summary>The second window's end. Its start is four hours before, and the first window is the same window a day earlier.</summary>
    private static readonly DateTime Anchor = At(3, 15, 9);

    private static readonly DateTime s_epoch = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_9994_buckets_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly DuckDbFactCollector _collector;
    private readonly List<string> _statements = [];
    private long _nextId = 1;
    private int _active = ServerId;
    private long _nextInterval = 1;
    private int _holds;
    private int _buildHolds;
    private readonly TaskCompletionSource _buildReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _buildRelease = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>A wait no hold of a test may outlast: a hang is a failure, not a stalled run.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>The most a one-hold final read is priced at before it takes more holds: the one-sample limit of the compare's hold target.</summary>
    private static double FinalReadLimitMicros =>
        DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(DuckDbFactCollector.PlanRegressionComparePairHoldTarget).TotalMicroseconds;

    public PlanRegressionBucketsTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        /* Every build in a test is one the test asks for: no pass or answered compare starts one beside it. */
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, false);
        _collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        _collector.InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref _holds);
    }

    public void Dispose()
    {
        _buildRelease.TrySetResult();
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static DateTime At(int month, int day, int hour) => new(2026, month, day, hour, 0, 0, DateTimeKind.Unspecified);

    private static long DayOf(DateTime t) => (long)Math.Floor((t - s_epoch).TotalDays);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private AnalysisContext Window(DateTime end) => new()
    {
        ServerId = _active,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-4),
        TimeRangeEnd = end,
        WindowEndsAtClock = false,
    };

    /// <summary>Runs <paramref name="statements"/> against the store, synchronously: the store's lock is thread-affine.</summary>
    private void Execute(params string[] statements) => ExecuteOn(_duckDb, statements);

    private static void ExecuteOn(DuckDbInitializer store, params string[] statements)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>
    /// One Query Store interval of a plan, first run at <paramref name="first"/> and last an hour later, in two snapshots collected a minute
    /// after the last run (the newer holds more executions, so it is the interval's row).
    /// </summary>
    private string[] Interval(string database, long query, long plan, string hash, DateTime first, double cpu)
    {
        var last = first.AddHours(1);
        var interval = _nextInterval++;
        return
        [
            Row(database, query, plan, hash, interval, first, last, last.AddMinutes(1), 30, cpu),
            Row(database, query, plan, hash, interval, first, last, last.AddMinutes(2), 60, cpu),
        ];
    }

    private string Row(string database, long query, long plan, string hash, long interval, DateTime first, DateTime last, DateTime collected, long execs, double cpu) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role)
VALUES ({_nextId++}, {Ts(collected)}, {_active}, '{ServerName}', '{database}', {query}, {plan}, 'Regular', {Ts(first)}, {Ts(last)},
     'SELECT {query} FROM dbo.t{query}', '0xQ{query}', {execs}, {cpu}, {cpu + 20000}, '{hash}', false, 0, {interval}, {Ts(first)}, 10, NULL)";

    /// <summary>
    /// One query with a cheap plan and a costly plan. The cheap plan runs on Feb 28 and Mar 1 (the second window's start, Mar 1 05:00, cuts
    /// Mar 1; its boundary interval last ran at exactly 05:00, and the two intervals before it cost more than the others, so a window that
    /// holds them shows it), then once a day to Mar 12. The costly plan runs from Mar 13: its Mar 14 and Mar 15 intervals at 10:00 are
    /// collected after the first window's end and the second window's end.
    /// </summary>
    private void SeedQuery(string database, long query)
    {
        var cheap = query * 10 + 1;
        var costly = query * 10 + 2;
        var cheapHash = "0xCHEAP" + cheap;
        var costlyHash = "0xCOSTLY" + costly;
        var costlyCpu = 400_000 + query * 10_000;
        void Cheap(DateTime first, double cpu = 20_000) => _statements.AddRange(Interval(database, query, cheap, cheapHash, first, cpu));
        void Costly(DateTime first) => _statements.AddRange(Interval(database, query, costly, costlyHash, first, costlyCpu));

        Cheap(At(2, 28, 8));
        Cheap(At(2, 28, 20));
        Cheap(At(3, 1, 2), 90_000);
        Cheap(At(3, 1, 3), 90_000);
        Cheap(At(3, 1, 4));
        Cheap(At(3, 1, 7));
        Cheap(At(3, 1, 15));
        for (var day = 2; day <= 12; day++) Cheap(At(3, day, 10));

        Costly(At(3, 13, 10));
        Costly(At(3, 14, 2));
        Costly(At(3, 14, 10));
        Costly(At(3, 15, 2));
        Costly(At(3, 15, 10));
    }

    /// <summary>
    /// One row of query 1's costly plan in hour <paramref name="hour"/>, collected at <paramref name="collected"/>, after a window that ends
    /// between the two: the hour's bucket is then never closed for that window, so the window's intervals of that hour are its edge.
    /// </summary>
    private string LateRowInHour(DateTime hour, DateTime collected)
    {
        var first = hour.AddMinutes(30);
        return Row("Db1", 1, 12, "0xCOSTLY12", _nextInterval++, first, first.AddMinutes(20), collected, 30, 410_000);
    }

    private void SeedAll()
    {
        SeedQuery("Db1", 1);
        SeedQuery("Db1", 2);
        SeedQuery("Db2", 3);
        Flush();
    }

    private void Flush()
    {
        Execute([.. _statements]);
        _statements.Clear();
    }

    /// <summary>Two windows of one compare, a day apart, with the scans and archive plan a read of them is made over.</summary>
    private sealed record Compare(
        AnalysisContext First, AnalysisContext Second,
        DuckDbFactCollector.PlanRegressionCostWindow FirstScan, DuckDbFactCollector.PlanRegressionCostWindow SecondScan,
        DuckDbFactCollector.PlanRegressionCostWindow Both, ArchiveReadPlan Plan);

    private async Task<Compare> CompareOfAsync(TimeSpan shift)
    {
        var second = Window(Anchor + shift);
        var first = Window(Anchor + shift - TimeSpan.FromHours(24));
        var firstScan = await _collector.ResolvePlanRegressionCostWindowAsync(first);
        var secondScan = await _collector.ResolvePlanRegressionCostWindowAsync(second);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(
            firstScan.ScanStart < secondScan.ScanStart ? firstScan.ScanStart : secondScan.ScanStart,
            firstScan.ScanEnd > secondScan.ScanEnd ? firstScan.ScanEnd : secondScan.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, TestContext.Current.CancellationToken);
        return new Compare(first, second, firstScan, secondScan, both, plan);
    }

    /// <summary>The build a pass or an answered compare starts: the buckets of the two windows and the day after the scan, no answer.</summary>
    private Task BuildAsync(Compare c) => _collector.BuildPlanRegressionBucketsAsync(c.First, c.Second);

    /// <summary>
    /// Sets the floor and the time per raw row the server's last build measured, which prices what a read finds missing. A read builds
    /// inline only when its missing buckets fit one build hold's rows at this price.
    /// </summary>
    private void PinBuildPrice(double microsPerRow)
    {
        var server = Server();
        lock (server)
        {
            server.BuildFixedMicros = 1.0;
            server.BuildMicrosPerRow = microsPerRow;
        }
    }

    /// <summary>The compare's read of both windows through the buckets, building what is missing first (a build priced to fit one hold).</summary>
    private async Task<List<DuckDbFactCollector.WindowedPlanRegression>> ThroughBucketsAsync(Compare c)
    {
        PinBuildPrice(0.001);
        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        Assert.False(time.BuildTooLarge, "the read built what was missing inline, so it answered");
        return InOrder(rows);
    }

    private string ArchiveFilePath(string fileName) => Path.Combine(_tempDir, "archive", fileName).Replace("\\", "/");

    /// <summary>
    /// An interval of query 1's cheap plan, first run at <paramref name="first"/>, that lives in the archive file <paramref name="fileName"/>
    /// only: it is written to the hot table, copied to the file and deleted from the hot table, so the hot table is as it was and the
    /// view reads one interval more.
    /// </summary>
    private async Task AddAnArchiveFileOfAnIntervalAsync(string fileName, DateTime first, double cpu)
    {
        Execute(Interval("Db1", 1, 11, "0xCHEAP11", first, cpu));
        var onlyIt = $"first_execution_time = {Ts(first)}";
        Execute(
            $"COPY (SELECT * FROM query_store_stats WHERE {onlyIt}) TO '{DuckDbInitializer.EscapeSqlPath(ArchiveFilePath(fileName))}' (FORMAT PARQUET)",
            $"DELETE FROM query_store_stats WHERE {onlyIt}");
        await _duckDb.CreateArchiveViewsAsync();
    }

    private static void AssertSameEntries(Dictionary<long, DuckDbFactCollector.BucketEntry> before, Dictionary<long, DuckDbFactCollector.BucketEntry> after, params long[] exceptKeys)
    {
        Assert.Equal(before.Count, after.Count);
        foreach (var (key, entry) in before)
        {
            if (exceptKeys.Contains(key)) Assert.NotSame(entry, after[key]);
            else Assert.Same(entry, after[key]);
        }
    }

    /// <summary>
    /// After a clear of every bucket, a read builds only what its compare needs, so the buckets can be fewer than a background build
    /// keeps; each one it holds is a new entry, never one that was kept from before.
    /// </summary>
    private static void AssertNoneKept(Dictionary<long, DuckDbFactCollector.BucketEntry> before, Dictionary<long, DuckDbFactCollector.BucketEntry> after)
    {
        Assert.NotEmpty(after);
        foreach (var (key, entry) in after)
            if (before.TryGetValue(key, out var old)) Assert.NotSame(old, entry);
    }

    /// <summary>The oracle: the compare's keyed read of both windows, which keeps and reads no bucket.</summary>
    private async Task<List<DuckDbFactCollector.WindowedPlanRegression>> KeyedAsync(Compare c, DuckDbInitializer? store = null)
    {
        var keyPass = new DuckDbFactCollector.PlanRegressionKeyPass(c.FirstScan, c.SecondScan);
        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store ?? _duckDb, c.First, c.Plan,
            (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, c.First, c.Plan, databases, c.Both, c.FirstScan, c.SecondScan, source, keys: keyPass),
            null, null, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, c.Both,
            [new QueryStoreReducedSource.Window(c.FirstScan.ScanStart, c.FirstScan.ScanEnd), new QueryStoreReducedSource.Window(c.SecondScan.ScanStart, c.SecondScan.ScanEnd)],
            firstBatchInListHold: true, keyPass: keyPass);
        return InOrder(rows);
    }

    private static List<DuckDbFactCollector.WindowedPlanRegression> InOrder(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
        rows.OrderBy(r => r.Window)
            .ThenBy(r => r.Row.Candidate.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.Row.Candidate.QueryId)
            .ThenBy(r => r.Row.Candidate.QueryHash, StringComparer.Ordinal)
            .ThenBy(r => r.Row.ReplicaRole, StringComparer.Ordinal)
            .ToList();

    private DuckDbFactCollector.BucketServer Server() => DuckDbFactCollector.BucketCache.Server(_duckDb, _active, "");

    private Dictionary<long, DuckDbFactCollector.BucketEntry> Days()
    {
        var server = Server();
        lock (server) return new Dictionary<long, DuckDbFactCollector.BucketEntry>(server.Buckets);
    }

    private Dictionary<long, DuckDbFactCollector.BucketEntry> Hours()
    {
        var server = Server();
        lock (server) return new Dictionary<long, DuckDbFactCollector.BucketEntry>(server.HourBuckets);
    }

    private long[] LastExactEdge()
    {
        var server = Server();
        lock (server) return [.. server.LastExactEdgeForTests];
    }

    /// <summary>The scan's two windows hold rows that differ, so the answers compared are not the same rows twice.</summary>
    private static void AssertAnswerIsNotVacuous(List<DuckDbFactCollector.WindowedPlanRegression> rows)
    {
        var first = rows.Where(r => r.Window == 0).Select(r => r.Row.Candidate.QueryId).Order().ToList();
        var second = rows.Where(r => r.Window == 1).Select(r => r.Row.Candidate.QueryId).Order().ToList();
        Assert.Equal([1L, 2L, 3L], first);
        Assert.Equal([1L, 2L, 3L], second);
    }

    [Fact]
    public async Task TwoWindowsThatShareClosedDays_ReadThroughTheBuckets_ReturnTheKeyedReadsRows()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        Assert.True(_collector.PlanRegressionBucketsKept(c.First));
        Assert.Equal(new long[] { -1, -1 }, LastExactEdge());
        _holds = 0;

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        /* The read counted its edge, which only a read through the buckets does, and ran in the one hold its price fits. */
        Assert.DoesNotContain(-1L, LastExactEdge());
        Assert.Equal(1, _holds);
        /* The days between the windows' starts and ends are kept as day buckets, except Mar 2, the day after the second window's start
           day, which is kept as its hours, and Mar 14 and Mar 15, the windows' end days, which are kept as their hours. */
        var days = Days();
        for (var day = 3; day <= 13; day++) Assert.True(days.ContainsKey(DayOf(At(3, day, 0))), $"Mar {day} is kept as a day");
        Assert.False(days.ContainsKey(DayOf(At(3, 2, 0))), "Mar 2 is kept as its hours, not as a day");
        foreach (var day in new[] { 14, 15 }) Assert.False(days.ContainsKey(DayOf(At(3, day, 0))), $"Mar {day} is kept as its hours, not as a day");
    }

    [Fact]
    public async Task AWindowStartThatCutsADay_ReadsTheDaysHoursFromTheirPartials_AndReturnsTheKeyedReadsRows()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);

        /* Nothing is kept: this read builds what it needs, and the day the second window's start (Mar 1 05:00) cuts is kept per hour. */
        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        var cutDay = DayOf(At(3, 1, 0));
        Assert.False(Days().ContainsKey(cutDay), "the cut day is kept per hour, not as a day");
        var hours = Hours();
        for (var hour = 0; hour < 24; hour++) Assert.True(hours.ContainsKey(cutDay * 24 + hour), $"hour {hour} of the cut day is kept");
        /* The hours before the start are not the second window's (its cheap plan costs 20000 where the first window's two earlier
           intervals cost 90000), and the hours after it are. */
        var firstWindowCheapCosts = keyed.Where(r => r.Window == 0).Select(r => r.Row.Candidate.BestCpu).ToList();
        var secondWindowCheapCosts = keyed.Where(r => r.Window == 1).Select(r => r.Row.Candidate.BestCpu).ToList();
        Assert.All(secondWindowCheapCosts, cpu => Assert.Equal(20_000d, cpu, 3));
        Assert.All(firstWindowCheapCosts, cpu => Assert.True(cpu > 20_000d, "the first window holds the two dearer intervals before the second window's start"));
        /* Each window's end day is kept per hour too, so the hour of its one interval before the window's end is closed and no interval is
           left to read: the edge is empty. With the cut day kept as one day bucket, the second window's edge would hold the three
           intervals after the start on Mar 1 for each query. */
        Assert.Equal(new long[] { 0, 0 }, LastExactEdge());
    }

    [Fact]
    public async Task ARowAddedToABuiltDayInTheHotTable_DropsThatDaysBucket_AndTheNextReadReturnsTheKeyedReadsRows()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var rebuiltDay = DayOf(At(3, 5, 0));
        var keptDay = DayOf(At(3, 8, 0));
        var before = Days();
        var keyedBefore = await KeyedAsync(c);

        /* A dearer interval of query 1's cheap plan on Mar 5, collected after the build: the day's count and newest collection change. */
        Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
        var keyedAfter = await KeyedAsync(c);
        Assert.NotEqual(keyedBefore, keyedAfter);

        var viaBuckets = await ThroughBucketsAsync(c);

        Assert.Equal(keyedAfter, viaBuckets);
        var after = Days();
        Assert.NotSame(before[rebuiltDay], after[rebuiltDay]);
        Assert.Same(before[keptDay], after[keptDay]);
    }

    [Fact]
    public async Task AnArchiveFileThatTakesADayFromTheHotTable_DropsOnlyThatDay_AndTheNextReadReturnsTheKeyedReadsRows()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var movedDay = DayOf(At(3, 5, 0));
        var daysBefore = Days();
        var hoursBefore = Hours();
        var keyedBefore = await KeyedAsync(c);

        /* The archiver moves Mar 5 from the hot table to a Parquet file: the view's rows are the same, the hot table loses the day's rows
           and the archive gains a file whose rows are all Mar 5's. Only Mar 5's bucket is stale. */
        var path = ArchiveFilePath("20260101_000000_query_store_stats.parquet");
        var from = Ts(At(3, 5, 0));
        var to = Ts(At(3, 6, 0));
        Execute(
            $"COPY (SELECT * FROM query_store_stats WHERE first_execution_time >= {from} AND first_execution_time < {to}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)",
            $"DELETE FROM query_store_stats WHERE first_execution_time >= {from} AND first_execution_time < {to}");
        await _duckDb.CreateArchiveViewsAsync();
        c = await CompareOfAsync(TimeSpan.Zero);

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyedBefore, keyed);
        Assert.Equal(keyed, viaBuckets);
        AssertSameEntries(daysBefore, Days(), movedDay);
        AssertSameEntries(hoursBefore, Hours());
    }

    [Fact]
    public async Task AddingAnArchiveFileWhoseRowsFallOutsideEveryKeptDay_LeavesEveryBucketKept()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var daysBefore = Days();
        var hoursBefore = Hours();

        /* An archive file of one interval that first ran on Feb 10, days before the scan's first day. */
        await AddAnArchiveFileOfAnIntervalAsync("20260101_000000_query_store_stats.parquet", At(2, 10, 8), 80_000);
        c = await CompareOfAsync(TimeSpan.Zero);
        _holds = 0;

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        AssertSameEntries(daysBefore, Days());
        AssertSameEntries(hoursBefore, Hours());
        Assert.Equal(1, _holds);
        var server = Server();
        lock (server) Assert.Contains("20260101_000000_query_store_stats.parquet", server.ArchiveFiles.Keys);
    }

    [Fact]
    public async Task AddingAnArchiveFileWhoseRowsFallInOneKeptDay_DropsThatDayOnly_AndTheNextReadReturnsTheKeyedReadsRows()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var addedDay = DayOf(At(3, 5, 0));
        var daysBefore = Days();
        var hoursBefore = Hours();
        var keyedBefore = await KeyedAsync(c);

        /* An archive file of one dearer interval that first ran on Mar 5. The hot table is as it was, so only the file's rows can have
           changed the day: the row is in the view now and in no kept bucket. */
        await AddAnArchiveFileOfAnIntervalAsync("20260101_000000_query_store_stats.parquet", At(3, 5, 14), 80_000);
        c = await CompareOfAsync(TimeSpan.Zero);
        var keyed = await KeyedAsync(c);
        Assert.NotEqual(keyedBefore, keyed);

        var viaBuckets = await ThroughBucketsAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        AssertSameEntries(daysBefore, Days(), addedDay);
        AssertSameEntries(hoursBefore, Hours());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnArchiveFileThatIsRemovedOrRewritten_DropsEveryBucket_AndTheNextReadReturnsTheKeyedReadsRows(bool rewrite)
    {
        SeedAll();
        const string fileName = "20260101_000000_query_store_stats.parquet";
        await AddAnArchiveFileOfAnIntervalAsync(fileName, At(2, 10, 8), 80_000);
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var daysBefore = Days();
        var hoursBefore = Hours();
        Assert.NotEmpty(daysBefore);
        Assert.NotEmpty(hoursBefore);

        /* A retention purge removes the file, or a reset rewrites it: a file the buckets were checked against is gone or changed, so any
           bucket may differ. */
        File.Delete(ArchiveFilePath(fileName));
        if (rewrite) await AddAnArchiveFileOfAnIntervalAsync(fileName, At(2, 11, 8), 90_000);
        else await _duckDb.CreateArchiveViewsAsync();
        c = await CompareOfAsync(TimeSpan.Zero);

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        var daysAfter = Days();
        var hoursAfter = Hours();
        AssertNoneKept(daysBefore, daysAfter);
        AssertNoneKept(hoursBefore, hoursAfter);
    }

    [Fact]
    public async Task AParquetFileOfAnotherTable_OrOneInASubfolder_ChangesNothing()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var daysBefore = Days();
        var hoursBefore = Hours();

        /* A wait_stats archive file in the archive folder, and a query_store_stats file of Mar 5's rows in a subfolder: the view reads
           neither, so neither can change a bucket. */
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive", "derived"));
        var from = Ts(At(3, 5, 0));
        var to = Ts(At(3, 6, 0));
        Execute(
            $"COPY (SELECT * FROM wait_stats) TO '{DuckDbInitializer.EscapeSqlPath(ArchiveFilePath("20260101_000000_wait_stats.parquet"))}' (FORMAT PARQUET)",
            $"COPY (SELECT * FROM query_store_stats WHERE first_execution_time >= {from} AND first_execution_time < {to}) TO '{DuckDbInitializer.EscapeSqlPath(ArchiveFilePath("derived/20260101_000000_query_store_stats.parquet"))}' (FORMAT PARQUET)");
        _holds = 0;

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        AssertSameEntries(daysBefore, Days());
        AssertSameEntries(hoursBefore, Hours());
        Assert.Equal(1, _holds);
        var server = Server();
        lock (server) Assert.Empty(server.ArchiveFiles);
    }

    /// <summary>A kept day goes stale (a row of it is added to the hot table) and the build's price is over one build hold.</summary>
    private async Task<(Compare Compare, long StaleDay)> ACompareWithAStaleDayAndAnOverpricedBuildAsync()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
        PinBuildPrice(DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds);
        /* No floor under the measured budget of one row, so the compare decides on the budget alone. */
        _collector.BucketCompareBudgetFloorRowsForTests = 0;
        return (c, DayOf(At(3, 5, 0)));
    }

    [Fact]
    public async Task AReadThatFindsMoreMissingThanOneBuildHold_ReturnsNoRows_AndBuildsNothingInline()
    {
        var (c, staleDay) = await ACompareWithAStaleDayAndAnOverpricedBuildAsync();
        var daysBefore = Days();
        _holds = 0;

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        Assert.True(time.BuildTooLarge);
        Assert.Empty(rows);
        /* One hold, the one that found the stale day: no bucket was built under the compare's gate, and the stale day is not kept. */
        Assert.Equal(1, _holds);
        var daysAfter = Days();
        Assert.False(daysAfter.ContainsKey(staleDay));
        foreach (var (day, entry) in daysAfter) Assert.Same(daysBefore[day], entry);
    }

    [Fact]
    public async Task ACompareThatFindsMoreMissingThanOneBuildHold_AnswersThroughTheKeyedRead_AndStartsABackgroundBuild()
    {
        var (c, staleDay) = await ACompareWithAStaleDayAndAnOverpricedBuildAsync();
        var keyed = await KeyedAsync(c);
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        Assert.Equal(0, _collector.KeyPassReadsForTests);

        var answered = await _collector.ReadPlanRegressionCostForBothAsync(c.First, c.Second);

        /* The keyed read answered: it ran its key pass, and no read through the buckets counted an edge. */
        Assert.True(answered);
        Assert.True(_collector.KeyPassReadsForTests > 0);
        Assert.Equal(new long[] { -1, -1 }, LastExactEdge());
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb);
        /* The build the compare started kept the stale day: its raw rows are past the one-row budget this price allows, so it was built
           per hour and is kept as one day bucket, and the next read through the buckets is the keyed read's answer. */
        Assert.True(Days().ContainsKey(staleDay));
        var hours = Hours();
        for (var hour = 0; hour < 24; hour++) Assert.False(hours.ContainsKey(staleDay * 24 + hour), $"hour {hour} of the stale day is not kept beside its day bucket");
        var viaBuckets = await ThroughBucketsAsync(c);
        Assert.Equal(keyed, viaBuckets);
        Assert.DoesNotContain(-1L, LastExactEdge());
    }

    [Fact]
    public async Task TheCompareOfTheNextDay_FindsItsCutDayKept_BuildsOnlyItsNewEndDaysHours_AndRebuildsNoKeptBucket()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        /* The build keeps per hour the day after each window's start day (Mar 1 and Mar 2), and the day after the scan's last day (Mar 16). */
        var hoursBefore = Hours();
        var daysBefore = Days();
        for (var hour = 0; hour < 24; hour++)
        {
            Assert.True(hoursBefore.ContainsKey(DayOf(At(3, 2, 0)) * 24 + hour), $"hour {hour} of Mar 2 is kept by the build");
        }

        Assert.True(daysBefore.ContainsKey(DayOf(At(3, 16, 0))), "the day after the scan's last day is kept by the build");
        var next = await CompareOfAsync(TimeSpan.FromDays(1));
        _holds = 0;

        var viaBuckets = await ThroughBucketsAsync(next);
        var keyed = await KeyedAsync(next);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        /* The next compare's second window ends in Mar 16, which the build kept as a day. That end day is kept per hour, so the compare
           builds its hours inline (more holds than the one a read of kept buckets takes), and every other kept bucket, the cut day's hours
           and each day, is read as kept and not rebuilt. */
        Assert.True(_holds > 1, "the new end day's hours are built inline");
        var hoursAfter = Hours();
        var daysAfter = Days();
        var newEndDay = DayOf(At(3, 16, 0));
        /* The hours the window passes (it ends at 09:00) are built; the hours after its end are not read by it. */
        for (var hour = 0; hour < 9; hour++) Assert.True(hoursAfter.ContainsKey(newEndDay * 24 + hour), $"hour {hour} of Mar 16 is kept per hour");
        foreach (var (hour, entry) in hoursBefore) Assert.Same(entry, hoursAfter[hour]);
        foreach (var (day, entry) in daysBefore.Where(d => d.Key != newEndDay)) Assert.Same(entry, daysAfter[day]);
    }

    /// <summary>
    /// The holds of a read of the two windows when the kept buckets leave the edge of three intervals a window and the final read is priced
    /// at <paramref name="microsPerInterval"/> an interval. The first hold counts the edge exactly, and a read priced under the ceiling
    /// finishes in it. The answer is the keyed read's whatever the holds.
    /// </summary>
    private async Task<int> HoldsOfAReadPricedAtAsync(double microsPerInterval)
    {
        SeedAll();
        /* A row of each window's end day's hour 2 collected after the first window's end: that hour is never closed for the window, so the
           three queries' intervals of the hour (collected before the end) are the window's edge. */
        _statements.Add(LateRowInHour(At(3, 14, 2), At(3, 14, 12)));
        _statements.Add(LateRowInHour(At(3, 15, 2), At(3, 15, 12)));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var server = Server();
        lock (server)
        {
            server.FitFixedMicros = 1.0;
            server.FitMicrosPerInterval = microsPerInterval;
        }

        _holds = 0;
        var viaBuckets = await ThroughBucketsAsync(c);
        var holds = _holds;

        var keyed = await KeyedAsync(c);
        Assert.Equal(keyed, viaBuckets);
        Assert.Equal(new long[] { 3, 3 }, LastExactEdge());
        return holds;
    }

    [Fact]
    public async Task TheFinalRead_TakesOneHold_WhenItsPriceIsUnderTheOneHoldCeiling()
    {
        Assert.Equal(1, await HoldsOfAReadPricedAtAsync(0.001));
    }

    [Fact]
    public async Task TheFinalRead_PacksTheTwoEdgeReadsIntoOneHold_AndTheMergeIntoAnother_WhenOnlyThoseFitTogether()
    {
        /* Each edge read (three intervals) is priced at about a third of the final read's limit, so the two fit one hold; the merge of the
           kept rows is priced at about half of it, which fits in no hold beside the two. The whole read is priced past the limit, so the
           hold that counted the edge ends with the count, and the two edge reads' hold and the merge's hold follow. */
        var micros = FinalReadLimitMicros / 8.075;
        Assert.Equal(3, await HoldsOfAReadPricedAtAsync(micros));
    }

    [Fact]
    public async Task TheFinalRead_TakesAHoldForEachPart_WhenNoTwoPartsFitTheFinalReadsLimitTogether()
    {
        /* Every interval is priced at the whole limit, so each edge read and the merge is a hold of its own, after the hold that counted. */
        Assert.Equal(4, await HoldsOfAReadPricedAtAsync(FinalReadLimitMicros));
    }

    /// <summary>
    /// One row of an interval of query 1's costly plan that has no first_execution_time, last run at <paramref name="last"/> and collected
    /// at <paramref name="collected"/>: no bucket holds it, so it is in the edge of the window it falls in.
    /// </summary>
    private string RowWithNoFirstExecution(DateTime last, DateTime collected) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role)
VALUES ({_nextId++}, {Ts(collected)}, {_active}, '{ServerName}', 'Db1', 1, 12, 'Regular', NULL, {Ts(last)},
     'SELECT 1 FROM dbo.t1', '0xQ1', 45, 900000, 920000, '0xCOSTLY12', false, 0, {_nextInterval++}, {Ts(last)}, 10, NULL)";

    /// <summary>
    /// The read of the two windows when each window's edge is the three intervals of its end day's hour 2, and with
    /// <paramref name="noFirstExecution"/> an interval with no first_execution_time as well, priced so the final read fits one hold.
    /// Returns the statements that read each window's edge from the store and the read's rows, after checking them against the keyed read's.
    /// </summary>
    private async Task<int[]> EdgeStatementsOfAOneHoldReadAsync(bool noFirstExecution)
    {
        SeedAll();
        _statements.Add(LateRowInHour(At(3, 14, 2), At(3, 14, 12)));
        _statements.Add(LateRowInHour(At(3, 15, 2), At(3, 15, 12)));
        (DateTime Last, DateTime Collected)[] noFirstRows = noFirstExecution
            ? [(At(3, 14, 8), At(3, 14, 8).AddMinutes(5)), (At(3, 15, 8), At(3, 15, 8).AddMinutes(5))]
            : [];
        foreach (var (last, collected) in noFirstRows) _statements.Add(RowWithNoFirstExecution(last, collected));

        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var server = Server();
        lock (server)
        {
            server.FitFixedMicros = 1.0;
            server.FitMicrosPerInterval = 0.001;
        }

        var statements = new int[2];
        _collector.BucketEdgeStatementForTests = win => Interlocked.Increment(ref statements[win]);
        _holds = 0;
        List<DuckDbFactCollector.WindowedPlanRegression> viaBuckets;
        try
        {
            viaBuckets = await ThroughBucketsAsync(c);
        }
        finally
        {
            _collector.BucketEdgeStatementForTests = null;
        }

        var keyed = await KeyedAsync(c);
        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        /* Each window's edge is its end day's three hour-2 intervals and every interval with no first_execution_time its scan takes. */
        long EdgeOf(DuckDbFactCollector.PlanRegressionCostWindow scan) =>
            3 + noFirstRows.Count(r => r.Last >= scan.ScanStart && r.Collected <= scan.ScanEnd);
        if (noFirstExecution) Assert.All(new[] { c.FirstScan, c.SecondScan }, scan => Assert.True(EdgeOf(scan) > 3, "the window's edge holds an interval with no first_execution_time"));
        Assert.Equal(new[] { EdgeOf(c.FirstScan), EdgeOf(c.SecondScan) }, LastExactEdge());
        Assert.Equal(1, _holds);
        return statements;
    }

    [Fact]
    public async Task AnEdgeThatFitsOneHold_IsReadInOneStatementAWindow_WithNoSeparateCount_AndReturnsTheKeyedReadsRows()
    {
        /* The read that counts a window's edge is the read that takes its rows, so the store is read once a window. */
        Assert.Equal(new[] { 1, 1 }, await EdgeStatementsOfAOneHoldReadAsync(noFirstExecution: false));
    }

    [Fact]
    public async Task AnEdgeWithAnIntervalThatHasNoFirstExecutionTime_IsReadInOneStatementAWindow_AndReturnsTheKeyedReadsRows()
    {
        Assert.Equal(new[] { 1, 1 }, await EdgeStatementsOfAOneHoldReadAsync(noFirstExecution: true));
    }

    [Fact]
    public async Task AnEdgePastTheCap_StopsItsOneReadAtTheCap_AndTheCompareAnswersThroughTheKeyedReadWithItsRows()
    {
        SeedAll();
        /* The second window's edge gains 300 intervals of query 1's costly plan: 600 raw rows, past the 500-row floor of the edge's cap. */
        for (var i = 0; i < 300; i++) _statements.AddRange(Interval("Db1", 1, 12, "0xCOSTLY12", At(3, 15, 6), 410_000));
        _statements.Add(LateRowInHour(At(3, 15, 6), At(3, 15, 12)));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var server = Server();
        lock (server)
        {
            server.FitFixedMicros = 1.0;
            server.FitMicrosPerInterval = FinalReadLimitMicros / 100;
        }

        var counts = new List<(long Read, long Limit)>();
        var statements = new int[2];
        _collector.BucketCappedCountForTests = (read, limit) => counts.Add((read, limit));
        _collector.BucketEdgeStatementForTests = win => Interlocked.Increment(ref statements[win]);
        /* No floor leaves the cap to the 500-row floor and the measured price. */
        _collector.BucketCompareBudgetFloorRowsForTests = 0;
        try
        {
            _holds = 0;
            PinBuildPrice(0.001);
            var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

            var capped = Assert.Single(counts, x => x.Read >= x.Limit);
            Assert.Equal(capped.Limit, capped.Read);
            Assert.True(time.BuildTooLarge, "a capped edge read is a floor, so the compare is answered through the keyed read");
            Assert.Empty(rows);
            Assert.Equal(1, _holds);
            Assert.Equal(new[] { 1, 1 }, statements);

            /* The compare itself: the keyed read answers it, and the rows it keeps are the keyed read's. */
            Assert.True(await _collector.ReadPlanRegressionCostForBothAsync(c.First, c.Second));
            Assert.True(_collector.KeyPassReadsForTests > 0, "the keyed read answered the compare");
            var kept = new List<DuckDbFactCollector.WindowedPlanRegression>();
            foreach (var (window, scan) in new[] { (0, c.FirstScan), (1, c.SecondScan) })
            {
                var windowRows = _collector.CostKeep.TryGet(new PlanRegressionCostKeep.Key(ServerId, scan.ScanStart, scan.ScanEnd, ""));
                Assert.NotNull(windowRows);
                kept.AddRange(windowRows.Select(r => new DuckDbFactCollector.WindowedPlanRegression(window, r)));
            }

            var keyed = await KeyedAsync(c);
            AssertAnswerIsNotVacuous(keyed);
            Assert.Equal(keyed, InOrder(kept));
        }
        finally
        {
            _collector.BucketCappedCountForTests = null;
            _collector.BucketEdgeStatementForTests = null;
            _collector.BucketCompareBudgetFloorRowsForTests = null;
        }
    }

    /// <summary>
    /// A build of both windows in the background that is held at the start of its sixth hold (the budget below gives it a day bucket built
    /// by then), by the hook between holds. The hook ends
    /// when the build's token is cancelled (so only the hold's own check of the token stops the build), or, with
    /// <paramref name="holdPastTheCancel"/>, only when the test releases it.
    /// </summary>
    private async Task<Task> AHeldBuildAsync(bool holdPastTheCancel)
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        /* A budget of nine raw rows, so the build takes many holds. */
        _collector.BucketBuildMicrosPerRowForTests = 130_000;
        _collector.InBucketBuildHoldForTests = () => Interlocked.Increment(ref _buildHolds);
        var between = 0;
        _collector.BucketBuildBetweenHoldsForTests = async token =>
        {
            if (Interlocked.Increment(ref between) != 6) return;
            _buildReached.TrySetResult();
            if (holdPastTheCancel)
            {
                await _buildRelease.Task;
                return;
            }

            try { await _buildRelease.Task.WaitAsync(token); }
            catch (OperationCanceledException) { /* the build's own check of its token ends the build */ }
        };
        _collector.StartPlanRegressionBucketBuildAfterAnswer(c.First, c.Second);
        var build = Server().BuildTask;
        Assert.NotNull(build);
        await _buildReached.Task.WaitAsync(HangGuard);
        Assert.False(build.IsCompleted);
        return build;
    }

    [Fact]
    public async Task AStopOfTheStore_CancelsABuildBetweenTwoHolds_WaitsForItsEnd_KeepsWhatItBuilt_AndStartsNoHoldAfterTheCancel()
    {
        var build = await AHeldBuildAsync(holdPastTheCancel: true);
        var startedBefore = Volatile.Read(ref _buildHolds);

        var stopping = DuckDbFactCollector.BucketCache.StopAsync(_duckDb);

        /* The build is held past the cancel, so a stop that waits for it has not returned. */
        Assert.True(DuckDbFactCollector.BucketCache.State(_duckDb).Stop.IsCancellationRequested);
        Assert.False(stopping.IsCompleted, "the stop waits for the build to end");
        _buildRelease.TrySetResult();
        await stopping.WaitAsync(HangGuard);

        Assert.True(build.IsCompleted);
        Assert.False(build.IsFaulted, "a stop's cancel is an abandonment, never a fault");
        Assert.Equal(startedBefore, Volatile.Read(ref _buildHolds));
        Assert.NotEmpty(Days());
        DuckDbFactCollector.BucketCache.Resume(_duckDb);
    }

    [Fact]
    public async Task AResetOfTheStore_EndsABuildBetweenTwoHolds_BeforeItReturns_AndTheNextReadIsTheKeyedReads()
    {
        /* The build is held past the cancel, so only the reset's wait keeps the reset from its write lock: a reset that reaches the file
           deletion (which runs synchronously once the wait is gone) while the build is held did not wait. */
        var build = await AHeldBuildAsync(holdPastTheCancel: true);
        var startedBefore = Volatile.Read(ref _buildHolds);
        var reachedTheFiles = false;
        DuckDbInitializer.AfterDatabaseFilesDeletedForTests = () => reachedTheFiles = true;
        Task resetting;
        try
        {
            resetting = _duckDb.ResetDatabaseAsync();
            Assert.False(reachedTheFiles, "the reset waits for the held build before it takes its write lock");
            Assert.False(resetting.IsCompleted);
            Assert.False(build.IsCompleted);
            _buildRelease.TrySetResult();
            await resetting.WaitAsync(HangGuard);
        }
        finally
        {
            DuckDbInitializer.AfterDatabaseFilesDeletedForTests = null;
        }

        Assert.True(reachedTheFiles, "the reset ran once the build ended");
        Assert.True(build.IsCompleted, "the reset returned only once the build had ended");
        Assert.False(build.IsFaulted);
        Assert.Equal(startedBefore, Volatile.Read(ref _buildHolds));
        Assert.False(DuckDbFactCollector.BucketCache.State(_duckDb).Stop.IsCancellationRequested, "builds may start again once the store is reset");
        _collector.BucketBuildBetweenHoldsForTests = null;
        _collector.BucketBuildMicrosPerRowForTests = null;
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, false);
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    [Fact]
    public async Task ACloseOfTheStore_EndsABuildBetweenTwoHolds_BeforeItReturns_AndStartsNoHoldAfterTheCancel()
    {
        var build = await AHeldBuildAsync(holdPastTheCancel: false);
        var startedBefore = Volatile.Read(ref _buildHolds);

        _duckDb.Dispose();

        Assert.True(build.IsCompleted, "the close returned only once the build had ended");
        Assert.False(build.IsFaulted);
        Assert.Equal(startedBefore, Volatile.Read(ref _buildHolds));
        Assert.True(DuckDbFactCollector.BucketCache.State(_duckDb).Stop.IsCancellationRequested, "a closed store starts no build");
    }

    [Fact]
    public async Task ADayOfMoreRawRowsThanTheBudget_IsBuiltAsItsHours_PackedAcrossHolds_ThenKeptAsOneDayBucket_AndReadsTheKeyedReadsRows()
    {
        SeedAll();
        /* Mar 5 gains five intervals of query 1: with the three queries' intervals at 10:00 it holds more raw rows than the budget below. */
        foreach (var hour in new[] { 1, 5, 9, 13, 17 }) _statements.AddRange(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, hour), 25_000));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        var planned = new List<(int Width, long[] Buckets, long Rows, long Budget)>();
        _collector.BucketBuildMicrosPerRowForTests = 150_000;
        _collector.BucketBuildHoldPlannedForTests = (width, buckets, rows, budget) => planned.Add((width, [.. buckets], rows, budget));

        await BuildAsync(c);

        _collector.BucketBuildMicrosPerRowForTests = null;
        _collector.BucketBuildHoldPlannedForTests = null;
        var day = DayOf(At(3, 5, 0));
        Assert.NotEmpty(planned);
        Assert.All(planned, p => Assert.True(p.Rows <= p.Budget, $"a hold of {p.Rows} raw rows is past its budget of {p.Budget}"));
        Assert.DoesNotContain(planned, p => p.Width == 24 && p.Buckets.Contains(day));
        var ofTheDay = planned.Where(p => p.Width == 1 && p.Buckets.Any(h => h >= day * 24 && h < (day + 1) * 24)).ToList();
        Assert.True(ofTheDay.Count > 1, "the day's hours are packed over more than one hold");
        /* The day was split only for the hold budget, so once its 24th hour is built it is kept as one day bucket of its three keys (not
           the eight partial rows its hours held), and none of its hours stays beside it. */
        Assert.True(Days().TryGetValue(day, out var kept), "the day split for the hold budget is kept as one day bucket");
        Assert.Equal(3, kept!.Rows.Count);
        Assert.Equal(8, kept.Intervals);
        var hours = Hours();
        for (var hour = 0; hour < 24; hour++) Assert.False(hours.ContainsKey(day * 24 + hour), $"hour {hour} of the day is not kept beside its day bucket");

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    /// <summary>What one build of a store with a split day did: its capped counts, the groups it planned, the buckets it kept and the lines it logged for a grouped count that was not used.</summary>
    private sealed class SplitDayRun
    {
        public List<(long Read, long Limit)> Counts { get; } = [];
        public List<(int Width, long[] Buckets, long Rows, long Budget)> Planned { get; } = [];
        public List<string> Fallbacks { get; } = [];
        public List<string> Kept { get; set; } = [];
        public IEnumerable<string> PlannedText => Planned.Select(p => $"{p.Width}:{string.Join(',', p.Buckets)}:{p.Rows}:{p.Budget}");
    }

    /// <summary>The build budget the split-day tests set: 130,000 microseconds a raw row under the compare's hold target.</summary>
    private static long SplitDayBudget =>
        (long)((DuckDbFactCollector.PlanRegressionComparePairHoldTarget.TotalMicroseconds - 1.0) / 130_000);

    /// <summary>The price of a count hold the split-day builds set (#11442): the grouped hour count's limit is the fit over the count holds, so it is priced here and not read off the timer.</summary>
    private static readonly (double MicrosPerRow, double FixedMicros) SplitDayCountPrice = (2_000, 1_000);

    /// <summary>Mar 5 holds 16 raw rows, past the budget of nine and within two budgets, so a build splits it into its hours.</summary>
    private async Task<Compare> SeedASplitDayAsync()
    {
        SeedAll();
        foreach (var hour in new[] { 1, 5, 9, 13, 17 }) _statements.AddRange(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, hour), 25_000));
        Flush();
        return await CompareOfAsync(TimeSpan.Zero);
    }

    /// <summary>The build budget at <paramref name="microsPerRow"/> microseconds a raw row under the compare's hold target.</summary>
    private static long BudgetAt(double microsPerRow) =>
        (long)((DuckDbFactCollector.PlanRegressionComparePairHoldTarget.TotalMicroseconds - 1.0) / microsPerRow);

    /// <summary>
    /// Builds the store's buckets from nothing at a build price of <paramref name="microsPerRow"/> microseconds a raw row, with the grouped
    /// hour count turned off when <paramref name="groupedOff"/> and its limit in rows set to <paramref name="limitRows"/> (null is the limit the count holds give).
    /// </summary>
    private async Task<SplitDayRun> BuildSplitDayStoreAsync(Compare c, bool groupedOff = false, long? limitRows = null, double microsPerRow = 130_000)
    {
        DuckDbFactCollector.ClearBucketsForTests(_duckDb);
        var run = new SplitDayRun();
        _collector.BucketBuildMicrosPerRowForTests = microsPerRow;
        _collector.BucketGroupedHourCountOffForTests = groupedOff;
        _collector.BucketGroupedHourCountLimitRowsForTests = limitRows;
        _collector.BucketCountPriceForTests = SplitDayCountPrice;
        _collector.BucketCappedCountForTests = (read, limit) => run.Counts.Add((read, limit));
        _collector.BucketBuildHoldPlannedForTests = (width, buckets, rows, budget) => run.Planned.Add((width, [.. buckets], rows, budget));
        _collector.BucketGroupedCountFellBackForTests = line => run.Fallbacks.Add(line);
        try
        {
            await BuildAsync(c);
        }
        finally
        {
            _collector.BucketBuildMicrosPerRowForTests = null;
            _collector.BucketGroupedHourCountOffForTests = false;
            _collector.BucketGroupedHourCountLimitRowsForTests = null;
            _collector.BucketCountPriceForTests = null;
            _collector.BucketCappedCountForTests = null;
            _collector.BucketBuildHoldPlannedForTests = null;
            _collector.BucketGroupedCountFellBackForTests = null;
        }

        run.Kept =
        [
            .. Days().OrderBy(kv => kv.Key).Select(kv => $"day {kv.Key}: {kv.Value.Intervals} intervals, {kv.Value.Rows.Count} rows"),
            .. Hours().OrderBy(kv => kv.Key).Select(kv => $"hour {kv.Key}: {kv.Value.Intervals} intervals, {kv.Value.Rows.Count} rows"),
        ];
        return run;
    }

    [Fact]
    public async Task ASplitDaysHours_AreCountedInOneGroupedHold_SoTheDayTakesTwoCountHolds_AndTheBuildKeepsWhatTheHourByHourCountsKeep()
    {
        var c = await SeedASplitDayAsync();
        var budget = SplitDayBudget;
        var day = DayOf(At(3, 5, 0));
        Assert.InRange(16L, budget + 1, 2 * budget);

        var hourByHour = await BuildSplitDayStoreAsync(c, groupedOff: true);
        var grouped = await BuildSplitDayStoreAsync(c);

        /* A grouped count reads past one budget by definition (the per-bucket counts stop at one budget and one row); none is made when grouping is off. */
        var perBucketLimit = budget + 1;
        Assert.DoesNotContain(hourByHour.Counts, x => x.Limit != perBucketLimit);
        var groupedCounts = grouped.Counts.Where(x => x.Limit != perBucketLimit).ToList();
        Assert.Contains(groupedCounts, x => x.Read == 16);
        Assert.DoesNotContain(grouped.Fallbacks, l => l.Contains($"day {day} ", StringComparison.Ordinal));

        /* Each split day whose grouped count is used costs its day count and that count, where it cost its day count and a count for each
           of its 24 hours. A split day past the grouped bound costs the grouped count more. */
        var used = groupedCounts.Count(x => x.Read < x.Limit);
        Assert.Equal(groupedCounts.Count - used, grouped.Fallbacks.Count);
        Assert.Equal(hourByHour.Counts.Count - 23 * used + grouped.Fallbacks.Count, grouped.Counts.Count);

        /* The hours of the day carry the rows seeded for them, so the hours are packed into the same holds and kept the same way. */
        var plannedHoursOfTheDay = grouped.Planned.Where(p => p.Width == 1).SelectMany(p => p.Buckets).Where(h => h >= day * 24 && h < (day + 1) * 24).OrderBy(h => h);
        Assert.Equal(Enumerable.Range(0, 24).Select(h => day * 24 + h), plannedHoursOfTheDay);
        Assert.Equal(hourByHour.PlannedText, grouped.PlannedText);
        Assert.Equal(hourByHour.Kept, grouped.Kept);
        Assert.Contains(grouped.Kept, k => k == $"day {day}: 8 intervals, 3 rows");

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    /// <summary>#11442: the limit of a split day's grouped hour count is the one-sample ceiling over the fit of the count holds, and the count holds' price a test sets is that fit's input.</summary>
    [Fact]
    public async Task ASplitDaysGroupedHourCount_TakesTheLimitTheCountHoldsFitGivesAtTheTestsCountPrice()
    {
        var c = await SeedASplitDayAsync();
        var grouped = await BuildSplitDayStoreAsync(c);

        var (microsPerRow, fixedMicros) = SplitDayCountPrice;
        var expected = (long)((FinalReadLimitMicros - fixedMicros) / microsPerRow);
        Assert.True(expected > 16, "the priced limit leaves the split day's 16 rows under it");
        var groupedCounts = grouped.Counts.Where(x => x.Limit != SplitDayBudget + 1).ToList();
        Assert.Contains(groupedCounts, x => Math.Abs(x.Limit - 1 - expected) <= 1);
        Assert.Empty(grouped.Fallbacks);
    }

    [Fact]
    public async Task AGroupedHourCountThatStopsAtItsBound_IsNotUsed_LogsWhy_AndTheDaysHoursAreCountedOneAtATime()
    {
        var c = await SeedASplitDayAsync();
        var budget = SplitDayBudget;
        var day = DayOf(At(3, 5, 0));

        var hourByHour = await BuildSplitDayStoreAsync(c, groupedOff: true);
        /* A limit under the day's 16 raw rows: the grouped count stops at its limit of 6 rows (the limit and one more). */
        const long limitRows = 5;
        Assert.True(limitRows < 16 && limitRows != budget);
        var tripped = await BuildSplitDayStoreAsync(c, limitRows: limitRows);

        var line = Assert.Single(tripped.Fallbacks, l => l.Contains($"day {day} stopped after {limitRows + 1} raw rows", StringComparison.Ordinal));
        Assert.Contains($"its limit of {limitRows + 1} (what the one-sample ceiling allows at the count holds' measured time per row)", line, StringComparison.Ordinal);
        /* The grouped count is made once for each split day and then each of its hours is counted alone, as when grouping is off. */
        Assert.Equal(hourByHour.Counts.Count + tripped.Fallbacks.Count, tripped.Counts.Count);
        Assert.Equal(hourByHour.PlannedText, tripped.PlannedText);
        Assert.Equal(hourByHour.Kept, tripped.Kept);

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    [Fact]
    public async Task ASplitDayPastTwoBuildBudgetsButUnderTheLimitTheCountHoldsGive_IsCountedInOneGroupedHold_NotHourByHour()
    {
        var c = await SeedASplitDayAsync();
        /* 200,000 microseconds a raw row makes the build budget 6 rows: Mar 5's 16 raw rows pass two budgets (12), so a count bounded at
           two build budgets stops, while the limit the count holds give is the ceiling over a count's own time per row (#11429). */
        const double microsPerRow = 200_000;
        var budget = BudgetAt(microsPerRow);
        var day = DayOf(At(3, 5, 0));
        Assert.True(16 > 2 * budget, "the split day holds more raw rows than two build hold budgets");

        var hourByHour = await BuildSplitDayStoreAsync(c, groupedOff: true, microsPerRow: microsPerRow);
        var grouped = await BuildSplitDayStoreAsync(c, microsPerRow: microsPerRow);

        var groupedCounts = grouped.Counts.Where(x => x.Limit != budget + 1).ToList();
        Assert.Contains(groupedCounts, x => x.Read == 16);
        Assert.All(groupedCounts, x => Assert.True(x.Read < x.Limit, $"a grouped count read {x.Read} raw rows and stopped at its limit of {x.Limit}"));
        Assert.Empty(grouped.Fallbacks);
        /* The day's 24 hour counts are one grouped count: the day takes its day count and that one hold, where hour by hour it takes 24 more. */
        Assert.Equal(hourByHour.Counts.Count - 23 * groupedCounts.Count, grouped.Counts.Count);
        Assert.Equal(hourByHour.PlannedText, grouped.PlannedText);
        Assert.Equal(hourByHour.Kept, grouped.Kept);
        Assert.Contains(grouped.Kept, k => k == $"day {day}: 8 intervals, 3 rows");

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    [Fact]
    public async Task AfterAGroupedHourCountStopsAtItsLimit_TheNextSplitDayOfTheReadWithTheLimitUnchanged_TakesNoGroupedHold()
    {
        SeedAll();
        /* Mar 5 and Mar 6 each hold 16 raw rows, past the build budget of nine, so a build splits both into their hours. */
        foreach (var d in new[] { 5, 6 })
            foreach (var hour in new[] { 1, 5, 9, 13, 17 }) _statements.AddRange(Interval("Db1", 1, 11, "0xCHEAP11", At(3, d, hour), 25_000));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        const long limitRows = 5;

        var hourByHour = await BuildSplitDayStoreAsync(c, groupedOff: true);
        var tripped = await BuildSplitDayStoreAsync(c, limitRows: limitRows);

        Assert.Contains(tripped.Kept, k => k == $"day {DayOf(At(3, 5, 0))}: 8 intervals, 3 rows");
        Assert.Contains(tripped.Kept, k => k == $"day {DayOf(At(3, 6, 0))}: 8 intervals, 3 rows");
        /* The first split day tries the grouped count and it stops at its limit of 6 rows. The limit has not changed, so the next split day would
           stop again at the same limit: it takes no grouped hold, and its hours are counted one at a time as when grouping is off. */
        var line = Assert.Single(tripped.Fallbacks);
        Assert.Contains($"stopped after {limitRows + 1} raw rows", line, StringComparison.Ordinal);
        Assert.Equal(hourByHour.Counts.Count + 1, tripped.Counts.Count);
        Assert.Equal(hourByHour.PlannedText, tripped.PlannedText);
        Assert.Equal(hourByHour.Kept, tripped.Kept);

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    [Fact]
    public async Task AReadThatFindsMoreMissingRowsThanTheBudget_StopsItsCountAtTheBudget_AnswersThroughTheKeyedRead_AndStartsABuild()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        /* Mar 5 goes stale: it holds eight raw rows, more than the four the budget below allows. */
        Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
        var keyed = await KeyedAsync(c);
        const double microsPerRow = 288_000;
        var budget = (long)((DuckDbFactCollector.PlanRegressionComparePairHoldTarget.TotalMicroseconds - 1.0) / microsPerRow);
        _collector.BucketBuildMicrosPerRowForTests = microsPerRow;
        /* No floor under the measured budget, so the compare decides on the budget alone. */
        _collector.BucketCompareBudgetFloorRowsForTests = 0;
        var counts = new List<(long Read, long Limit)>();
        _collector.BucketCappedCountForTests = (read, limit) => counts.Add((read, limit));
        _holds = 0;

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        Assert.True(time.BuildTooLarge);
        Assert.Empty(rows);
        Assert.Equal(1, _holds);
        var count = Assert.Single(counts);
        Assert.Equal(budget + 1, count.Limit);
        Assert.Equal(count.Limit, count.Read);
        _collector.BucketCappedCountForTests = null;

        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        Assert.Equal(0, _collector.KeyPassReadsForTests);
        var answered = await _collector.ReadPlanRegressionCostForBothAsync(c.First, c.Second);

        Assert.True(answered);
        Assert.True(_collector.KeyPassReadsForTests > 0);
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        Assert.True(Days().ContainsKey(DayOf(At(3, 5, 0))), "the build the compare started kept the stale day, as one day bucket");
        _collector.BucketBuildMicrosPerRowForTests = null;
        var viaBuckets = await ThroughBucketsAsync(c);
        Assert.Equal(keyed, viaBuckets);
    }

    /// <summary>The buckets of the two windows kept, then Mar 5 gone stale (it holds eight raw rows: six at 10:00 and two at <paramref name="staleHour"/>), at a build price of <paramref name="microsPerRow"/> microseconds a raw row.</summary>
    private async Task<Compare> AStaleDayAtABuildPriceAsync(double microsPerRow, int staleHour = 14)
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, staleHour), 80_000));
        _collector.BucketBuildMicrosPerRowForTests = microsPerRow;
        return c;
    }

    [Fact]
    public async Task ACompareWhoseMissingRowsPassTheMeasuredBudgetButNotTheFloor_BuildsThemInSeveralHoldsOfItsOwn_AndReadsTheKeyedReadsRows()
    {
        /* A measured budget of one raw row (a slow hold) against eight missing raw rows: the compare decides on the pre-fit hold budget,
           and the holds it builds are still packed to the measured budget. The two stale rows are at 11:00, beside the six at 10:00, so
           the day's hours pack into four holds at that budget (the zero hours before 10:00, 10:00, 11:00, the zero hours after), the
           most a compare builds. */
        const double microsPerRow = 1_000_000;
        var c = await AStaleDayAtABuildPriceAsync(microsPerRow, staleHour: 11);
        var budget = BudgetAt(microsPerRow);
        Assert.InRange(budget, 1, 2);
        var keyed = await KeyedAsync(c);
        var counts = new List<(long Read, long Limit)>();
        var planned = new List<(int Width, long[] Buckets, long Rows, long Budget)>();
        _collector.BucketCappedCountForTests = (read, limit) => counts.Add((read, limit));
        _collector.BucketBuildHoldPlannedForTests = (width, buckets, rawRows, holdBudget) => planned.Add((width, [.. buckets], rawRows, holdBudget));

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        /* The count of the missing buckets is the first, and stops at the floor's limit (the final read's edge counts, made after it, share that limit). */
        var count = counts[0];
        Assert.Equal(DuckDbFactCollector.BucketPreFitHoldBudgetRows + 1, count.Limit);
        Assert.True(count.Read > budget && count.Read < count.Limit, $"the missing buckets hold {count.Read} raw rows, past the measured budget of {budget} and under the floor");
        Assert.False(time.BuildTooLarge, $"the compare builds what is missing under the floor, not through the keyed read: {time.BucketLeftReason}");
        Assert.InRange(planned.Count, 2, DuckDbFactCollector.BucketCompareMaxHolds);
        Assert.All(planned, p => Assert.Equal(budget, p.Budget));
        Assert.All(planned, p => Assert.True(p.Buckets.Length == 1 || p.Rows <= p.Budget, $"a hold of {p.Buckets.Length} buckets reads {p.Rows} raw rows, past its budget of {p.Budget}"));
        Assert.Equal(keyed, InOrder(rows));
    }

    [Fact]
    public async Task ACompareWhoseMissingBucketsPackIntoMoreHoldsThanTheCap_AnswersThroughTheKeyedRead_BuildsNoHoldUnderTheGate_AndTheBuildItStartsGivesTheKeyedReadsRows()
    {
        /* A measured budget of one raw row against rows in five hours of a stale day: the rows pass the pre-fit floor's rows, but the
           day's hours pack into more build holds than a compare builds under its gate. */
        const double microsPerRow = 1_000_000;
        var c = await AStaleDayAtABuildPriceAsync(microsPerRow);
        foreach (var hour in new[] { 1, 5, 17 }) _statements.AddRange(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, hour), 25_000));
        Flush();
        Assert.Equal(1, BudgetAt(microsPerRow));
        var keyed = await KeyedAsync(c);
        var planned = new List<(int Width, long[] Buckets, long Rows, long Budget)>();
        _collector.BucketBuildHoldPlannedForTests = (width, buckets, rawRows, holdBudget) => planned.Add((width, [.. buckets], rawRows, holdBudget));
        _holds = 0;

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        Assert.True(time.BuildTooLarge, "the compare answers through the keyed read");
        Assert.Empty(rows);
        Assert.StartsWith("hold count: the missing buckets pack into ", time.BucketLeftReason, StringComparison.Ordinal);
        var packed = int.Parse(Regex.Match(time.BucketLeftReason ?? string.Empty, @"pack into (\d+) build holds").Groups[1].Value, CultureInfo.InvariantCulture);
        Assert.True(packed > DuckDbFactCollector.BucketCompareMaxHolds, $"the missing buckets pack into {packed} holds");
        Assert.EndsWith($"build holds at one build hold's budget of 1 raw rows, past a compare's {DuckDbFactCollector.BucketCompareMaxHolds}", time.BucketLeftReason, StringComparison.Ordinal);
        Assert.Equal(1, _holds);
        Assert.Empty(planned);
        _collector.BucketBuildHoldPlannedForTests = null;

        /* The compare itself: the keyed read answers it, and the build it starts (a build is not capped) keeps the buckets. */
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        Assert.Equal(0, _collector.KeyPassReadsForTests);
        var answered = await _collector.ReadPlanRegressionCostForBothAsync(c.First, c.Second);

        Assert.True(answered);
        Assert.True(_collector.KeyPassReadsForTests > 0, "the keyed read answered the compare");
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        Assert.True(Days().ContainsKey(DayOf(At(3, 5, 0))), "the build the compare started kept the stale day, as one day bucket");
        _collector.BucketBuildMicrosPerRowForTests = null;
        Assert.Equal(keyed, await ThroughBucketsAsync(c));
    }

    [Theory]
    [InlineData(6)]
    [InlineData(2)]
    public async Task ACompareWhoseMissingRowsPassTheFloor_AnswersThroughTheKeyedRead_AndSaysItsCountStoppedAtItsLimit(long floorRows)
    {
        /* A floor of six raw rows against eight missing, and a measured budget of four: the count stops at the larger of the two, a
           floor and not the true count. With a floor of two, under the measured budget, the compare decides on the budget and the
           reason still prints the floor itself. */
        const double microsPerRow = 288_000;
        var c = await AStaleDayAtABuildPriceAsync(microsPerRow);
        var budget = BudgetAt(microsPerRow);
        var decideRows = Math.Max(budget, floorRows);
        Assert.NotEqual(budget, floorRows);
        Assert.True(decideRows < 8, "the missing rows pass the larger of the budget and the floor");
        _collector.BucketCompareBudgetFloorRowsForTests = floorRows;
        var keyed = await KeyedAsync(c);
        var counts = new List<(long Read, long Limit)>();
        _collector.BucketCappedCountForTests = (read, limit) => counts.Add((read, limit));

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        _collector.BucketCappedCountForTests = null;

        Assert.True(time.BuildTooLarge);
        Assert.Empty(rows);
        var count = Assert.Single(counts);
        Assert.Equal(decideRows + 1, count.Limit);
        Assert.Equal(count.Limit, count.Read);
        Assert.StartsWith(
            $"hold budget: the missing buckets hold more than {decideRows} raw rows (the count stops at its limit), past one build hold's budget of {budget} (floor {floorRows})",
            time.BucketLeftReason, StringComparison.Ordinal);

        /* The compare itself: the keyed read answers it, and the buckets it builds afterwards give the keyed read's rows. */
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        Assert.Equal(0, _collector.KeyPassReadsForTests);
        var answered = await _collector.ReadPlanRegressionCostForBothAsync(c.First, c.Second);

        Assert.True(answered);
        Assert.True(_collector.KeyPassReadsForTests > 0, "the keyed read answered the compare");
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        _collector.BucketBuildMicrosPerRowForTests = null;
        _collector.BucketCompareBudgetFloorRowsForTests = null;
        Assert.Equal(keyed, await ThroughBucketsAsync(c));
    }

    [Fact]
    public async Task AnEdgeOfMoreRawRowsThanTheCap_IsAFloorAndNotAnEstimate_SoTheCompareAnswersThroughTheKeyedRead_AndStartsABuild()
    {
        SeedAll();
        /* The second window's edge gains 300 intervals of query 1's costly plan: 600 raw rows, past the 500-row floor of the count's cap. */
        for (var i = 0; i < 300; i++) _statements.AddRange(Interval("Db1", 1, 12, "0xCOSTLY12", At(3, 15, 6), 410_000));
        /* A row of hour 6 collected after the window's end keeps the hour from closing, so its 300 intervals are the edge. */
        _statements.Add(LateRowInHour(At(3, 15, 6), At(3, 15, 12)));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var server = Server();
        lock (server)
        {
            server.FitFixedMicros = 1.0;
            server.FitMicrosPerInterval = FinalReadLimitMicros / 100;
        }

        var counts = new List<(long Read, long Limit)>();
        _collector.BucketCappedCountForTests = (read, limit) => counts.Add((read, limit));
        /* The count's limit is the larger of the final read's limit in intervals and the compare's budget floor; no floor leaves it to the 500-row floor and the measured price. */
        _collector.BucketCompareBudgetFloorRowsForTests = 0;
        _holds = 0;
        PinBuildPrice(0.001);
        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        _collector.BucketCappedCountForTests = null;

        var capped = Assert.Single(counts, x => x.Read >= x.Limit);
        Assert.Equal(capped.Limit, capped.Read);
        Assert.True(time.BuildTooLarge, "a capped edge count is a floor, so the compare is answered through the keyed read");
        Assert.Empty(rows);
        Assert.Equal(1, _holds);

        /* The compare itself: the keyed read answers it, and the build it starts keeps the buckets for the next one. */
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        _collector.InBucketBuildHoldForTests = () => Interlocked.Increment(ref _buildHolds);
        Assert.Equal(0, _collector.KeyPassReadsForTests);
        var answered = await _collector.ReadPlanRegressionCostForBothAsync(c.First, c.Second);

        Assert.True(answered);
        Assert.True(_collector.KeyPassReadsForTests > 0, "the keyed read answered the compare");
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        Assert.True(Volatile.Read(ref _buildHolds) > 0, "the compare started a build");
        _collector.BucketCompareBudgetFloorRowsForTests = null;
    }

    /// <summary>
    /// The second window's hours 0 to 7 of Mar 15 each hold 130 intervals of query 1's costly plan, and a row of each hour collected after
    /// the window's end keeps the hour from closing: the window's edge is 1,040 intervals (2,080 raw rows and the late ones), four times
    /// the 500-row floor of the edge count's cap when the final read is priced at 1/500 of its limit an interval (#11449).
    /// </summary>
    private async Task<Compare> SeedAnEdgeOfFourTimesTheFloorAsync(double microsPerInterval)
    {
        SeedAll();
        for (var hour = 0; hour < 8; hour++)
        {
            for (var i = 0; i < 130; i++) _statements.AddRange(Interval("Db1", 1, 12, "0xCOSTLY12", At(3, 15, hour), 410_000));
            _statements.Add(LateRowInHour(At(3, 15, hour), At(3, 15, 12)));
        }

        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var server = Server();
        lock (server)
        {
            server.FitFixedMicros = 1.0;
            server.FitMicrosPerInterval = microsPerInterval;
        }

        PinBuildPrice(0.001);
        return c;
    }

    [Fact]
    public async Task AnEdgeOfSeveralTimesTheOldCap_IsReadInHoldsEachPricedUnderTheLimit_AndAnswersFromTheBucketsWithTheKeyedReadsRows()
    {
        var limit = FinalReadLimitMicros;
        var c = await SeedAnEdgeOfFourTimesTheFloorAsync(limit / 500);
        var priced = new List<double>();
        _collector.BucketPackedHoldPricedForTests = (price, _) => priced.Add(price);
        _holds = 0;
        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        _collector.BucketPackedHoldPricedForTests = null;

        Assert.False(time.BuildTooLarge, $"the compare answers from the buckets, not through the keyed read: {time.BucketLeftReason}");
        var oldCap = Math.Max(500L, (long)(limit / (limit / 500)));
        Assert.True(LastExactEdge()[1] * 2 > 4 * oldCap, "the edge is past four times the old cap in raw rows");
        Assert.True(priced.Count > 1, "an edge priced past one hold is read in more than one hold");
        Assert.All(priced, p => Assert.True(p <= limit, $"a hold priced at {p} past the one-hold limit of {limit}"));
        Assert.Equal(1 + priced.Count, _holds);
        var keyed = await KeyedAsync(c);
        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, InOrder(rows));
    }

    [Fact]
    public async Task AnEdgeThatPacksIntoMoreHoldsThanACompareTakes_AnswersThroughTheKeyedRead_AndNamesTheHoldCount()
    {
        /* Priced at 1/100 of the limit an interval, the edge's 1,040 intervals take more than ten holds of the limit's room. */
        var c = await SeedAnEdgeOfFourTimesTheFloorAsync(FinalReadLimitMicros / 100);
        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        Assert.True(time.BuildTooLarge);
        Assert.Empty(rows);
        Assert.StartsWith("hold count: the final read packs into", time.BucketLeftReason, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFirstWindowThatEndsLateInADay_AnswersFromTheBuckets_ReadsAnEdgeOfOneHour_AndReturnsTheKeyedReadsRows()
    {
        SeedAll();
        /* Mar 14 holds 600 raw rows of query 1's costly plan in hour 20, which the first window (it ends Mar 14 23:00) holds whole, and five
           intervals in hour 21 beside one row collected after the window's end. Kept as one day bucket, Mar 14 is never closed for the
           first window (its newest collection is past the end), so the day up to the end is the edge: more raw rows than the 500-row floor
           of the edge count's cap. Kept per hour, hour 20 is closed and the edge is hour 21's five intervals. */
        for (var i = 0; i < 300; i++) _statements.AddRange(Interval("Db1", 1, 12, "0xCOSTLY12", At(3, 14, 20), 410_000));
        for (var i = 0; i < 5; i++) _statements.AddRange(Interval("Db1", 1, 12, "0xCOSTLY12", At(3, 14, 21), 410_000));
        var late = At(3, 14, 21).AddMinutes(30);
        _statements.Add(Row("Db1", 1, 12, "0xCOSTLY12", _nextInterval++, late, late.AddMinutes(20), At(3, 15, 0).AddMinutes(10), 30, 410_000));
        Flush();
        var c = await CompareOfAsync(TimeSpan.FromHours(14));
        Assert.Equal(At(3, 14, 23), c.FirstScan.ScanEnd);
        await BuildAsync(c);
        var server = Server();
        lock (server)
        {
            server.FitFixedMicros = 1.0;
            server.FitMicrosPerInterval = FinalReadLimitMicros / 400;
        }

        var counts = new List<(long Read, long Limit)>();
        _collector.BucketCappedCountForTests = (read, limit) => counts.Add((read, limit));
        _holds = 0;
        PinBuildPrice(0.001);
        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        _collector.BucketCappedCountForTests = null;

        Assert.False(time.BuildTooLarge, $"the compare answers from the buckets, not through the keyed read: {time.BucketLeftReason}");
        Assert.DoesNotContain(counts, x => x.Read >= x.Limit);
        Assert.Equal(1, _holds);
        var keyed = await KeyedAsync(c);
        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, InOrder(rows));
        Assert.Equal(5, LastExactEdge()[0]);
        Assert.False(Days().ContainsKey(DayOf(At(3, 14, 0))), "the first window's end day is kept per hour, not as a day");
        var hours = Hours();
        for (var hour = 0; hour < 24; hour++) Assert.True(hours.ContainsKey(DayOf(At(3, 14, 0)) * 24 + hour), $"hour {hour} of the end day is kept");
    }

    [Fact]
    public async Task AWindowThatEndsAtTheStartOfADay_KeepsNoHoursOfThatDay_AndReturnsTheKeyedReadsRows()
    {
        SeedAll();
        /* The first window ends at Mar 14 00:00 and the second at Mar 15 00:00. A day that starts at a window's end holds no row the
           window passes (a row is the window's when it is collected by the end), so its cut leaves nothing to read and the day stays a day bucket. */
        var c = await CompareOfAsync(TimeSpan.FromHours(-9));
        Assert.Equal(At(3, 14, 0), c.FirstScan.ScanEnd);
        Assert.Equal(At(3, 15, 0), c.SecondScan.ScanEnd);

        var viaBuckets = await ThroughBucketsAsync(c);
        var keyed = await KeyedAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        var days = Days();
        var hours = Hours();
        foreach (var day in new[] { DayOf(At(3, 14, 0)), DayOf(At(3, 15, 0)) })
        {
            Assert.True(days.ContainsKey(day), $"day {day}, which starts at a window's end, is kept as a day");
            Assert.DoesNotContain(hours.Keys, h => h / 24 == day);
        }
    }

    [Fact]
    public async Task TheRawRowsABuildHoldIsSizedTo_FollowTheCompareHoldTarget()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        const double microsPerRow = 65_000;
        var budgets = new List<long>();
        _collector.BucketBuildMicrosPerRowForTests = microsPerRow;
        _collector.BucketBuildHoldPlannedForTests = (_, _, _, budget) => budgets.Add(budget);
        var target = TimeSpan.FromMilliseconds(650);

        foreach (var held in new[] { target, target * 2 })
        {
            DuckDbFactCollector.ClearBucketsForTests(_duckDb);
            _collector.PlanRegressionHoldTargetForTests = held;
            budgets.Clear();

            await BuildAsync(c);

            var expected = (long)((held.TotalMicroseconds - 1.0) / microsPerRow);
            Assert.NotEmpty(budgets);
            Assert.All(budgets, b => Assert.Equal(expected, b));
        }
    }

    /// <summary>A second store with the first store's rows (the same ids too), its own collector, and the plan a read of the compare is made over.</summary>
    private async Task<(DuckDbFactCollector Collector, ArchiveReadPlan Plan)> SeedAnotherStoreWithTheSameRowsAsync(DuckDbInitializer store, Compare c)
    {
        await store.InitializeFromTemplateAsync();
        global::Lite.Tests.RawQueryStoreReads.Mark(store);
        _nextId = 1;
        _nextInterval = 1;
        SeedQuery("Db1", 1);
        SeedQuery("Db1", 2);
        SeedQuery("Db2", 3);
        ExecuteOn(store, [.. _statements]);
        _statements.Clear();
        var collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", c.Both.ScanStart, TestContext.Current.CancellationToken);
        return (collector, plan);
    }

    [Fact]
    public async Task BuildsTurnedOffOnOneStore_DoNotStopABuildOnAnotherStore_AndEachAnswerIsTheKeyedReads()
    {
        SeedAll();
        var keyedSource = await CompareOfAsync(TimeSpan.Zero);
        var otherDir = Path.Combine(_tempDir, "other");
        Directory.CreateDirectory(Path.Combine(otherDir, "archive"));
        using var otherDb = new DuckDbInitializer(Path.Combine(otherDir, "other.duckdb"));
        var (other, otherPlan) = await SeedAnotherStoreWithTheSameRowsAsync(otherDb, keyedSource);
        var c = keyedSource;

        /* Builds are off on this test's store (the constructor) and on for the other store, which no switch touched. */
        _collector.StartPlanRegressionBucketBuildAfterAnswer(c.First, c.Second);
        other.StartPlanRegressionBucketBuildAfterAnswer(c.First, c.Second);
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        await DuckDbFactCollector.BucketBuildsEndedForTests(otherDb).WaitAsync(HangGuard);

        Assert.False(_collector.PlanRegressionBucketsKept(c.First), "no build started on the store whose builds are off");
        Assert.True(other.PlanRegressionBucketsKept(c.First), "a build started on the other store");

        var keyed = await KeyedAsync(c);
        var keyedOther = await KeyedAsync(c with { Plan = otherPlan }, otherDb);
        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, keyedOther);
        Assert.Equal(keyed, await ThroughBucketsAsync(c));
        var otherServer = DuckDbFactCollector.BucketCache.Server(otherDb, ServerId, "");
        lock (otherServer)
        {
            otherServer.BuildFixedMicros = 1.0;
            otherServer.BuildMicrosPerRow = 0.001;
        }

        var (rows, time) = await other.ReadPlanRegressionPairByBucketsAsync(c.First, otherPlan, c.Both, c.FirstScan, c.SecondScan);
        Assert.False(time.BuildTooLarge);
        Assert.Equal(keyedOther, InOrder(rows));
    }

    [Fact]
    public async Task MoreDistinctWindowsThanTheCap_KeepTheDayCountAtTheCap_EvictTheLeastRecentlyUsedDay_AndEachAnswerIsTheKeyedReads()
    {
        SeedAll();
        var a = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(a);
        var viaA = await ThroughBucketsAsync(a);
        AssertAnswerIsNotVacuous(viaA);
        Assert.Equal(await KeyedAsync(a), viaA);

        /* The cap is the days the first compare kept, so each older window adds days the server must give back. */
        var server = Server();
        int cap;
        lock (server)
        {
            cap = server.DayCount();
            server.MaxDays = cap;
        }

        /* The use of a day is the latest use of its day bucket and its hour buckets. */
        var uses = new Dictionary<long, long>();
        foreach (var (day, entry) in Days()) uses[day] = entry.LastUsed;
        foreach (var (hour, entry) in Hours()) uses[hour / 24] = uses.TryGetValue(hour / 24, out var known) ? Math.Max(known, entry.LastUsed) : entry.LastUsed;
        Assert.Equal(cap, uses.Count);
        var leastRecent = uses.MinBy(x => x.Value).Key;
        var neverRead = new[] { DayOf(At(3, 15, 0)), DayOf(At(3, 16, 0)) };
        Assert.Contains(leastRecent, neverRead);
        var daysBefore = Days();

        /* An older window needs a day more than the cap holds: the least recently used day is the one that goes, and no other day. */
        var b = await CompareOfAsync(TimeSpan.FromDays(-1));
        var viaB = await ThroughBucketsAsync(b);
        var keyedB = await KeyedAsync(b);
        Assert.NotEmpty(keyedB);
        Assert.Equal(keyedB, viaB);
        lock (server) Assert.Equal(cap, server.DayCount());
        var daysAfterB = Days();
        Assert.False(daysAfterB.ContainsKey(leastRecent), "the least recently used day was evicted");
        Assert.True(Hours().Keys.All(h => h / 24 != leastRecent), "an evicted day keeps no hour bucket");
        foreach (var (day, entry) in daysBefore.Where(x => x.Key != leastRecent)) Assert.Same(entry, daysAfterB[day]);

        /* The next older window evicts the day no read has taken since. */
        var next = new[] { DayOf(At(3, 15, 0)), DayOf(At(3, 16, 0)) }.Single(d => d != leastRecent);
        var c = await CompareOfAsync(TimeSpan.FromDays(-2));
        var viaC = await ThroughBucketsAsync(c);
        Assert.Equal(await KeyedAsync(c), viaC);
        lock (server) Assert.Equal(cap, server.DayCount());
        Assert.False(Days().ContainsKey(next), "the next least recently used day was evicted");
    }

    [Fact]
    public async Task TwoPartialRowsWithEqualStrings_ShareOneStringInstance()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);

        var rows = Days().Values.Concat(Hours().Values).SelectMany(e => e.Rows).Where(r => r.QueryId == 1 && r.PlanId == 11).ToList();

        Assert.True(rows.Count > 1, "query 1's cheap plan has a partial row in several buckets");
        Assert.All(rows, r => Assert.Same(rows[0].Db, r.Db));
        Assert.All(rows, r => Assert.Same(rows[0].QueryHash, r.QueryHash));
        Assert.All(rows, r => Assert.Same(rows[0].PlanHash, r.PlanHash));
        var otherDatabase = Days().Values.SelectMany(e => e.Rows).First(r => r.Db == "Db2").Db;
        Assert.NotSame(rows[0].Db, otherDatabase);
    }

    [Fact]
    public async Task ARemovedServer_LeavesNoBucketState_AndTheNextCompareRebuildsItsBuckets()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        Assert.True(_collector.PlanRegressionBucketsKept(c.First));
        var state = DuckDbFactCollector.BucketCache.State(_duckDb);
        lock (state) Assert.Contains(state.Servers.Keys, k => k.Item1 == ServerId);

        _duckDb.ForgetBucketServer(ServerId);

        Assert.False(_collector.PlanRegressionBucketsKept(c.First));
        lock (state) Assert.DoesNotContain(state.Servers.Keys, k => k.Item1 == ServerId);
        Assert.Equal(await KeyedAsync(c), await ThroughBucketsAsync(c));
        Assert.True(_collector.PlanRegressionBucketsKept(c.First));
    }

    /// <summary>Seeds the store, turns this store's builds on, runs <paramref name="pass"/> over a context that is marked a scheduled pass or not, and waits for the builds it started to end.</summary>
    private async Task<Compare> RunAPassAsync(bool marked, Func<AnalysisContext, Task> pass)
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        var context = Window(Anchor);
        context.ScheduledPass = marked;
        await pass(context);
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        return c;
    }

    [Fact]
    public async Task AScheduledPassThatCompleted_StartsABuild_AndTheSamePassWithoutTheMark_StartsNone()
    {
        var c = await RunAPassAsync(marked: false, context => _collector.CollectPlanRegressionFactsAsync(context, new List<Fact>()));

        Assert.False(_collector.PlanRegressionBucketsKept(c.First), "a pass whose context carries no mark (a window of a compare) starts no build");
        Assert.Empty(Days());

        var scheduled = Window(Anchor);
        scheduled.ScheduledPass = true;
        await _collector.CollectPlanRegressionFactsAsync(scheduled, new List<Fact>());
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);

        Assert.True(_collector.PlanRegressionBucketsKept(c.First), "a scheduled pass that completed starts a build");
    }

    [Fact]
    public async Task AScheduledPassThatFaultedOrWasCancelled_StartsNoBuild()
    {
        var c = await RunAPassAsync(marked: true, context =>
        {
            _collector.BeforePlanRegressionCostReadForTests = _ => throw new InvalidOperationException("injected read fault");
            return _collector.CollectPlanRegressionFactsAsync(context, new List<Fact>());
        });
        _collector.BeforePlanRegressionCostReadForTests = null;
        Assert.False(_collector.PlanRegressionBucketsKept(c.First), "a pass whose plan regression read faulted starts no build");

        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        var cancelled = Window(Anchor);
        cancelled.ScheduledPass = true;
        cancelled.CancellationToken = cancel.Token;
        await Record.ExceptionAsync(() => _collector.CollectPlanRegressionFactsAsync(cancelled, new List<Fact>()));
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
        Assert.False(_collector.PlanRegressionBucketsKept(c.First), "a pass that was cancelled starts no build");
    }

    /// <summary>
    /// #11561: one query with one plan at a flat cost, a run every day and one inside each window, with no failed or aborted run: the
    /// pass over it finds no regressed plan and no failure, so it raises no fact. The store is turned on for builds afterwards.
    /// </summary>
    private async Task<Compare> SeedAQuietStoreAsync()
    {
        const string hash = "0xFLAT11";
        void Run(DateTime first) => _statements.AddRange(Interval("Db1", 1, 11, hash, first, 20_000));
        Run(At(2, 28, 8));
        for (var day = 1; day <= 15; day++) Run(At(3, day, 10));
        Run(At(3, 14, 6));
        Run(At(3, 15, 6));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        return c;
    }

    [Fact]
    public async Task AScheduledPassThatRaisedNoFact_StartsABuild()
    {
        var c = await SeedAQuietStoreAsync();
        var facts = new List<Fact>();
        var scheduled = Window(Anchor);
        scheduled.ScheduledPass = true;

        await _collector.CollectPlanRegressionFactsAsync(scheduled, facts);
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);

        Assert.Empty(facts);
        Assert.True(_collector.PlanRegressionBucketsKept(c.First), "a clean scheduled pass starts the build whether or not it raised a fact");
    }

    [Fact]
    public async Task APassThatRaisedNoFact_StartsNoBuild_OnAnUnmarkedContext_AnAsOfContext_OrAnInteractiveRead()
    {
        var c = await SeedAQuietStoreAsync();
        var unmarked = Window(Anchor);
        var asOf = Window(Anchor);
        asOf.ScheduledPass = true;
        asOf.AsOfUtc = Anchor;
        var interactive = Window(Anchor);
        interactive.ScheduledPass = true;
        interactive.InteractiveRead = true;

        foreach (var context in new[] { unmarked, asOf, interactive })
        {
            var facts = new List<Fact>();
            await _collector.CollectPlanRegressionFactsAsync(context, facts);
            await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);
            Assert.Empty(facts);
            Assert.False(_collector.PlanRegressionBucketsKept(c.First), "an unmarked, an as-of and an interactive context start no build");
        }
    }

    [Fact]
    public async Task AScheduledPassThatRaisedNoFactAndWasCancelled_StartsNoBuild()
    {
        var c = await SeedAQuietStoreAsync();
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        var cancelled = Window(Anchor);
        cancelled.ScheduledPass = true;
        cancelled.CancellationToken = cancel.Token;

        await Record.ExceptionAsync(() => _collector.CollectPlanRegressionFactsAsync(cancelled, new List<Fact>()));
        await DuckDbFactCollector.BucketBuildsEndedForTests(_duckDb).WaitAsync(HangGuard);

        Assert.False(_collector.PlanRegressionBucketsKept(c.First), "a pass that was cancelled starts no build");
    }

    [Fact]
    public async Task ABuildHold_KeepsItsEntriesBeforeItGivesUpTheGate()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        var keptAtHoldEnd = new List<int>();
        _collector.BucketHoldEndingForTests = () => keptAtHoldEnd.Add(Days().Count + Hours().Count);

        await BuildAsync(c);

        _collector.BucketHoldEndingForTests = null;
        var kept = Days().Count + Hours().Count;
        Assert.True(keptAtHoldEnd.Count >= 3, "hold 1, a hold of days and a hold of hours");
        Assert.Equal(0, keptAtHoldEnd[0]);
        Assert.Equal(kept, keptAtHoldEnd[^1]);
        Assert.All(keptAtHoldEnd.Zip(keptAtHoldEnd.Skip(1)), pair => Assert.True(pair.Second > pair.First, "each build hold keeps the buckets it read"));
    }

    [Fact]
    public async Task TheArchiveSignature_IsReadInsideHold1_SoAFileAddedBeforeTheHoldIsInIt()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        var calls = 0;
        var signedAtLaterHolds = new List<bool>();
        _collector.BucketBuildBetweenHoldsForTests = async _ =>
        {
            if (calls++ == 0)
            {
                await AddAnArchiveFileOfAnIntervalAsync("20260101_000000_query_store_stats.parquet", At(3, 5, 14), 80_000);
                return;
            }

            /* Every hold after hold 1 starts with the file in the signature the kept buckets were checked against. */
            var inHold = Server();
            lock (inHold) signedAtLaterHolds.Add(inHold.ArchiveFiles.ContainsKey("20260101_000000_query_store_stats.parquet"));
        };

        await BuildAsync(c);

        _collector.BucketBuildBetweenHoldsForTests = null;
        Assert.NotEmpty(signedAtLaterHolds);
        Assert.All(signedAtLaterHolds, signed => Assert.True(signed, "the archive file added before hold 1 is in the signature hold 1 left"));
        var movedDay = DayOf(At(3, 5, 0));
        var before = Days();
        var keyed = await KeyedAsync(c);
        var viaBuckets = await ThroughBucketsAsync(c);

        Assert.Equal(keyed, viaBuckets);
        Assert.Same(before[movedDay], Days()[movedDay]);
    }

    [Fact]
    public async Task AnEntry_IsStampedWithTheHotCountsOfItsOwnHold_SoABackfillRemovedAfterTheBuildDropsIt()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        var calls = 0;
        long backfilled = 0;
        /* The first build hold after hold 1 reads Mar 5 with a backfilled interval in the hot table. */
        _collector.BucketBuildBetweenHoldsForTests = _ =>
        {
            if (++calls == 2)
            {
                backfilled = _nextInterval;
                Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
            }

            return Task.CompletedTask;
        };

        await BuildAsync(c);

        _collector.BucketBuildBetweenHoldsForTests = null;
        Assert.True(calls >= 2);
        var rebuiltDay = DayOf(At(3, 5, 0));
        var stale = Days()[rebuiltDay];
        /* The backfilled rows are removed again: the hot table is back at the count and newest id hold 1 read. */
        Execute($"DELETE FROM query_store_stats WHERE server_id = {ServerId} AND runtime_stats_interval_id = {backfilled}");
        var keyed = await KeyedAsync(c);

        var viaBuckets = await ThroughBucketsAsync(c);

        Assert.Equal(keyed, viaBuckets);
        Assert.NotSame(stale, Days()[rebuiltDay]);
    }

    /// <summary>Runs <paramref name="statements"/> on a connection of its own with no lock taken: a write of the Query Store backfill, which runs under the read lock a hold already has.</summary>
    private void ExecuteUnlocked(params string[] statements)
    {
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    [Fact]
    public async Task ABackfillBetweenABuildHoldsHotStampAndItsRowRead_IsAStampMismatchAtTheNextCompare_AndTheNextAnswerIsTheKeyedReads()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        var inserted = false;
        /* The hold has read the hot counts and not yet the rows when the backfill commits Mar 5 rows dated to the day being built. */
        _collector.BucketHoldStampedForTests = () =>
        {
            if (inserted) return;
            inserted = true;
            ExecuteUnlocked(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
        };

        await BuildAsync(c);

        _collector.BucketHoldStampedForTests = null;
        Assert.True(inserted, "a build hold read the hot counts");
        var day = DayOf(At(3, 5, 0));
        var kept = Days()[day];
        var keyed = await KeyedAsync(c);

        var viaBuckets = await ThroughBucketsAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
        Assert.NotSame(kept, Days()[day]);
    }

    /// <summary>
    /// A compare with Mar 5 stale (a decide hold follows its inline build hold) or with the final read priced to pack into holds (a packed
    /// hold follows the one that counted), whose store changes before hold number 3: the backfill adds an interval dated to Mar 8, a day
    /// the compare keeps closed, or removes one.
    /// </summary>
    private async Task<(List<DuckDbFactCollector.WindowedPlanRegression> Rows, DuckDbFactCollector.PlanRegressionStatementTime Time, Compare Compare, DuckDbFactCollector.BucketEntry KeptBefore, int Holds)> AChangeToAKeptDayBeforeHold3Async(bool packed, bool delete)
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var keptDay = DayOf(At(3, 8, 0));
        var keptBefore = Days()[keptDay];
        PinBuildPrice(0.001);
        if (packed)
        {
            var server = Server();
            lock (server)
            {
                server.FitFixedMicros = 1.0;
                server.FitMicrosPerInterval = FinalReadLimitMicros;
            }
        }
        else
        {
            Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
        }

        var holdsSeen = 0;
        _collector.BucketCompareBetweenHoldsForTests = (hold, _) =>
        {
            holdsSeen = hold;
            if (hold != 3) return Task.CompletedTask;
            if (delete) Execute($"DELETE FROM query_store_stats WHERE server_id = {ServerId} AND query_id = 1 AND first_execution_time = {Ts(At(3, 8, 10))}");
            else Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 8, 14), 70_000));
            return Task.CompletedTask;
        };

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        _collector.BucketCompareBetweenHoldsForTests = null;
        return (rows, time, c, keptBefore, holdsSeen);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task AKeptDayThatChangesBeforeALaterHold_IsNeverMerged_TheCompareAnswersThroughTheKeyedRead_AndTheNextAnswerIsCurrent(bool packed, bool delete)
    {
        var (rows, time, c, keptBefore, holds) = await AChangeToAKeptDayBeforeHold3Async(packed, delete);

        Assert.True(holds >= 3, "the compare took the hold the store changed before");
        Assert.True(time.BuildTooLarge, "a kept day that changed was not merged: the compare is answered through the keyed read");
        Assert.Empty(rows);
        var keptDay = DayOf(At(3, 8, 0));
        Assert.False(Days().TryGetValue(keptDay, out var kept) && ReferenceEquals(kept, keptBefore), "the changed day is no longer kept as it was");
        var keyed = await KeyedAsync(c);

        var viaBuckets = await ThroughBucketsAsync(c);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    [Fact]
    public async Task AResetBetweenTwoHoldsOfACompare_AbandonsTheBucketAnswer_AndTheNextAnswerIsTheKeyedReadOfTheStoreAfterIt()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        /* Mar 5 is stale, so the compare builds it in a hold of its own after hold 1. */
        Execute(Interval("Db1", 1, 11, "0xCHEAP11", At(3, 5, 14), 80_000));
        PinBuildPrice(0.001);
        var generation = DuckDbFactCollector.BucketCache.GenerationOf(DuckDbFactCollector.BucketCache.State(_duckDb));
        _collector.BucketCompareBetweenHoldsForTests = async (hold, _) =>
        {
            if (hold != 2) return;
            await _duckDb.ResetDatabaseAsync();
            global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
            /* The ids start again, so the store after the reset holds the rows the first one held and every hot stamp of a kept piece
               still matches: only the store's generation tells the reset from no change. */
            _nextId = 1;
            _nextInterval = 1;
            SeedAll();
        };

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        _collector.BucketCompareBetweenHoldsForTests = null;
        Assert.True(DuckDbFactCollector.BucketCache.GenerationOf(DuckDbFactCollector.BucketCache.State(_duckDb)) > generation, "the reset bumped the store's generation");
        Assert.True(time.BuildTooLarge, "the store was replaced between holds, so the compare is answered through the keyed read");
        Assert.Empty(rows);
        var c2 = await CompareOfAsync(TimeSpan.Zero);
        var keyed = await KeyedAsync(c2);

        var viaBuckets = await ThroughBucketsAsync(c2);

        AssertAnswerIsNotVacuous(keyed);
        Assert.Equal(keyed, viaBuckets);
    }

    private static long RowsOfDay(Dictionary<long, DuckDbFactCollector.BucketEntry> days, Dictionary<long, DuckDbFactCollector.BucketEntry> hours, long day) =>
        (days.TryGetValue(day, out var dayEntry) ? dayEntry.Rows.Count : 0) + Enumerable.Range(0, 24).Sum(h => hours.TryGetValue(day * 24 + h, out var e) ? e.Rows.Count : 0);

    private List<(long Day, long Use, long Rows)> StatsOf(int serverId)
    {
        var server = DuckDbFactCollector.BucketCache.Server(_duckDb, serverId, "");
        lock (server) return server.DayStats();
    }

    private void SeedBoth(int other)
    {
        SeedAll();
        _active = other;
        SeedAll();
        _active = ServerId;
    }

    [Fact]
    public async Task TwoServersOverTheStoresRowCap_KeepTheStoreAtOrUnderIt_DropTheLeastRecentlyUsedDaysAcrossServers_AndEachAnswerIsTheKeyedReads()
    {
        const int other = ServerId + 1;
        SeedBoth(other);
        var a = await CompareOfAsync(TimeSpan.Zero);
        _active = other;
        var b = await CompareOfAsync(TimeSpan.Zero);
        _active = ServerId;
        await BuildAsync(a);
        var rowsOfOne = DuckDbFactCollector.KeptRowsForTests(_duckDb);
        Assert.True(rowsOfOne > 20, "a server's buckets hold rows to cap");
        /* The cap holds one server's buckets and half of another's. */
        var cap = (int)(rowsOfOne * 3 / 2);
        DuckDbFactCollector.SetBucketMaxRowsForTests(_duckDb, cap);
        var usesOfA = StatsOf(ServerId);

        await BuildAsync(b);

        var afterB = StatsOf(ServerId);
        var keptOfA = afterB.Select(s => s.Day).ToHashSet();
        var droppedOfA = usesOfA.Where(s => !keptOfA.Contains(s.Day)).ToList();
        Assert.True(DuckDbFactCollector.KeptRowsForTests(_duckDb) <= cap, "the store keeps no more rows than its cap");
        Assert.NotEmpty(droppedOfA);
        Assert.Equal(rowsOfOne, StatsOf(other).Sum(s => s.Rows));
        Assert.True(droppedOfA.Max(s => s.Use) < usesOfA.Where(s => keptOfA.Contains(s.Day)).Min(s => s.Use), "the days dropped are the server's least recently used");

        _active = other;
        AssertAnswerIsNotVacuous(await KeyedAsync(b));
        Assert.Equal(await KeyedAsync(b), await ThroughBucketsAsync(b));
        Assert.True(DuckDbFactCollector.KeptRowsForTests(_duckDb) <= cap);
        _active = ServerId;
        Assert.Equal(await KeyedAsync(a), await ThroughBucketsAsync(a));
        Assert.True(DuckDbFactCollector.KeptRowsForTests(_duckDb) <= cap);
    }

    [Fact]
    public async Task ADayWhoseRowsAlonePassTheRowCap_IsNotKept_AndTheCompareThatNeedsItAnswersThroughTheKeyedRead()
    {
        SeedAll();
        await BuildAsync(await CompareOfAsync(TimeSpan.Zero));
        var rowsOfTheStore = (int)DuckDbFactCollector.KeptRowsForTests(_duckDb);
        DuckDbFactCollector.ClearBucketsForTests(_duckDb);
        /* The cap holds the store as seeded with ten rows to spare. Mar 5 gains more plans of query 1, one an hour, than the store held
           rows, so its day bucket alone passes the cap while every other day fits it. */
        var cap = rowsOfTheStore + 10;
        for (var i = 0; i < rowsOfTheStore + 8; i++) _statements.AddRange(Interval("Db1", 1, 1001 + i, "0xBIG" + i, At(3, 5, i % 24), 25_000));
        Flush();
        var c = await CompareOfAsync(TimeSpan.Zero);
        DuckDbFactCollector.SetBucketMaxRowsForTests(_duckDb, cap);
        var bigDay = DayOf(At(3, 5, 0));
        PinBuildPrice(0.001);

        var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);

        Assert.True(time.BuildTooLarge, "the day does not fit the cap, so the compare is answered through the keyed read");
        Assert.Contains("oversize day built", time.BucketLeftReason);
        Assert.Empty(rows);
        Assert.False(Days().ContainsKey(bigDay), "the day is not kept");
        await BuildAsync(c);
        Assert.False(Days().ContainsKey(bigDay), "a build skips the day");
        Assert.True(Days().ContainsKey(DayOf(At(3, 4, 0))) && Days().ContainsKey(DayOf(At(3, 6, 0))), "the days beside it are kept");
        Assert.True(DuckDbFactCollector.KeptRowsForTests(_duckDb) <= cap);
        var (again, timeAgain) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        Assert.True(timeAgain.BuildTooLarge, "a later compare of the same scan is answered through the keyed read too");
        Assert.Contains("oversizeInScan", timeAgain.BucketLeftReason);
        Assert.Empty(again);
        AssertAnswerIsNotVacuous(await KeyedAsync(c));
    }

    [Fact]
    public async Task TheFiguresOfTheProcessMemoryLine_EqualTheKeptRowsAndTheCap_AfterABuildAnEvictionAndAClear_AndTheReadNeverWaitsOnALock()
    {
        const int other = ServerId + 1;
        Assert.Equal((0L, DuckDbFactCollector.BucketMaxRows), DuckDbFactCollector.BucketCacheFigures(_duckDb));
        SeedBoth(other);
        var a = await CompareOfAsync(TimeSpan.Zero);
        _active = other;
        var b = await CompareOfAsync(TimeSpan.Zero);
        _active = ServerId;
        await BuildAsync(a);
        var rowsOfOne = DuckDbFactCollector.KeptRowsForTests(_duckDb);
        Assert.True(rowsOfOne > 20, "a server's buckets hold rows");
        Assert.Equal((rowsOfOne, DuckDbFactCollector.BucketMaxRows), DuckDbFactCollector.BucketCacheFigures(_duckDb));

        var cap = (int)(rowsOfOne * 3 / 2);
        DuckDbFactCollector.SetBucketMaxRowsForTests(_duckDb, cap);
        await BuildAsync(b);
        var keptAfterEviction = DuckDbFactCollector.KeptRowsForTests(_duckDb);
        Assert.True(keptAfterEviction <= cap && keptAfterEviction < rowsOfOne * 2, "the second server's build evicted days of the first");
        Assert.Equal((keptAfterEviction, cap), DuckDbFactCollector.BucketCacheFigures(_duckDb));

        var server = DuckDbFactCollector.BucketCache.Server(_duckDb, ServerId, "");
        var state = DuckDbFactCollector.BucketCache.State(_duckDb);
        Assert.Null(await FiguresWhileAnotherThreadHoldsAsync(server, "the read does not wait on a server's lock"));
        Assert.Null(await FiguresWhileAnotherThreadHoldsAsync(state, "the read does not wait on the store's lock"));
        Assert.Equal((keptAfterEviction, cap), await Task.Run(() => DuckDbFactCollector.BucketCacheFigures(_duckDb)));

        DuckDbFactCollector.ClearBucketsForTests(_duckDb);
        Assert.Equal((0L, cap), DuckDbFactCollector.BucketCacheFigures(_duckDb));
    }

    /// <summary>The figures of the process memory line, read on a thread of the pool while a thread of its own holds <paramref name="gate"/>: a read that waited on the lock would not finish before the guard.</summary>
    private async Task<(long Rows, int MaxRows)?> FiguresWhileAnotherThreadHoldsAsync(object gate, string hangMessage)
    {
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var holder = new Thread(() =>
        {
            lock (gate)
            {
                held.Set();
                release.Wait();
            }
        }) { IsBackground = true };
        holder.Start();
        held.Wait();
        try
        {
            var read = Task.Run(() => DuckDbFactCollector.BucketCacheFigures(_duckDb));
            var finished = await Task.WhenAny(read, Task.Delay(HangGuard));
            Assert.True(ReferenceEquals(finished, read), hangMessage);
            return await read;
        }
        finally
        {
            release.Set();
            holder.Join(HangGuard);
        }
    }

    private DateTime _now = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task AServerNoCompareOrBuildUsedFor25Hours_DropsItsBuckets_AtTheNextCompareOfAnyServer_AndItsNextCompareIsTheKeyedReads()
    {
        const int other = ServerId + 1;
        DuckDbFactCollector.SetBucketClockForTests(_duckDb, () => _now);
        SeedBoth(other);
        var a = await CompareOfAsync(TimeSpan.Zero);
        _active = other;
        var b = await CompareOfAsync(TimeSpan.Zero);
        _active = ServerId;
        Assert.Equal(await KeyedAsync(a), await ThroughBucketsAsync(a));
        Assert.True(_collector.PlanRegressionBucketsKept(a.First));

        _now = _now.AddHours(23);
        _active = other;
        Assert.Equal(await KeyedAsync(b), await ThroughBucketsAsync(b));
        Assert.True(_collector.PlanRegressionBucketsKept(a.First), "23 hours idle keeps the buckets");

        _now = _now.AddHours(2);
        _active = other;
        Assert.Equal(await KeyedAsync(b), await ThroughBucketsAsync(b));

        Assert.False(_collector.PlanRegressionBucketsKept(a.First), "the buckets of the server idle for 25 hours are gone");
        Assert.True(_collector.PlanRegressionBucketsKept(b.First), "the server in use keeps its buckets");
        _active = ServerId;
        Assert.Equal(await KeyedAsync(a), await ThroughBucketsAsync(a));
        Assert.True(_collector.PlanRegressionBucketsKept(a.First));
        DuckDbFactCollector.SetBucketClockForTests(_duckDb, null);
    }

    [Fact]
    public async Task AServerWithABuildInFlight_IsNotDroppedAsIdle()
    {
        const int other = ServerId + 1;
        DuckDbFactCollector.SetBucketClockForTests(_duckDb, () => _now);
        SeedBoth(other);
        var a = await CompareOfAsync(TimeSpan.Zero);
        _active = other;
        var b = await CompareOfAsync(TimeSpan.Zero);
        _active = ServerId;
        await BuildAsync(a);
        Assert.True(_collector.PlanRegressionBucketsKept(a.First));
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, true);
        _collector.BucketBuildBetweenHoldsForTests = async token =>
        {
            _buildReached.TrySetResult();
            await _buildRelease.Task.WaitAsync(token);
        };
        _collector.StartPlanRegressionBucketBuildAfterAnswer(a.First, a.Second);
        var build = Server().BuildTask;
        await _buildReached.Task.WaitAsync(HangGuard);
        Assert.False(build.IsCompleted);

        _now = _now.AddHours(25);
        _active = other;
        Assert.Equal(await KeyedAsync(b), await ThroughBucketsAsync(b));

        Assert.True(_collector.PlanRegressionBucketsKept(a.First), "a server whose build is in flight keeps its buckets");
        _buildRelease.TrySetResult();
        await build.WaitAsync(HangGuard);
        _collector.BucketBuildBetweenHoldsForTests = null;
        DuckDbFactCollector.SetBucketClockForTests(_duckDb, null);
    }

    [Fact]
    public async Task ALookaheadDay_IsKeptOnceAsItsHours_AndEveryCompareThatUsesTheDayIsTheKeyedReads()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var startDays = new[] { c.FirstScan.ScanStart, c.SecondScan.ScanStart }.Select(DayOf).ToHashSet();
        var lookahead = startDays.Select(d => d + 1).Where(d => !startDays.Contains(d)).ToList();
        var lookaheadDay = Assert.Single(lookahead);
        Assert.Equal(DayOf(At(3, 2, 0)), lookaheadDay);

        var days = Days();
        var hours = Hours();
        var hourRows = Enumerable.Range(0, 24).Sum(h => hours.TryGetValue(lookaheadDay * 24 + h, out var e) ? e.Rows.Count : 0);
        Assert.True(hourRows > 0, "the lookahead day is kept as its hours");
        Assert.False(days.ContainsKey(lookaheadDay), "the lookahead day has no day bucket beside its hours");
        /* Kept as a day and as its hours, the day would hold its rows twice: three queries with two plans each, of which the day's own
           intervals give one row a key in each bucket. */
        Assert.Equal(hourRows, RowsOfDay(days, hours, lookaheadDay));
        Assert.All(startDays.Concat(lookahead), d => Assert.False(days.ContainsKey(d) && Enumerable.Range(0, 24).Any(h => hours.ContainsKey(d * 24 + h)), "no day is kept both ways"));

        AssertAnswerIsNotVacuous(await KeyedAsync(c));
        Assert.Equal(await KeyedAsync(c), await ThroughBucketsAsync(c));
        var next = await CompareOfAsync(TimeSpan.FromDays(1));
        Assert.Equal(await KeyedAsync(next), await ThroughBucketsAsync(next));
        Assert.Equal(await KeyedAsync(c), await ThroughBucketsAsync(c));
        Assert.False(Days().ContainsKey(lookaheadDay), "a compare that took the lookahead day from its hours built no day bucket for it");
    }

    /// <summary>
    /// #11408: query 9 runs its cheap plan under statement hash 0xQ9A on Mar 2 to 6 and Mar 10 and, once on Mar 8, under 0xQ9B (10 runs, below the floor), and its
    /// costly plan only under 0xQ9B. The hash moves between days that fall in different buckets, so no bucket holds both, and keyed by hash neither statement holds a
    /// pair. Query 10 is a steady statement, and query 11 a renumbered query_id: its cheap plan under one statement and its costly plan under another share no plan key.
    /// </summary>
    private void SeedMovingQueries()
    {
        const string Db = "Db1";
        void Add(long query, long plan, string planHash, string statement, DateTime first, double cpu, bool few = false)
        {
            IEnumerable<string> rows = few
                ? [Row(Db, query, plan, planHash, _nextInterval++, first, first.AddHours(1), first.AddHours(1).AddMinutes(1), 10, cpu)]
                : Interval(Db, query, plan, planHash, first, cpu);
            _statements.AddRange(rows.Select(r => r.Replace($"'0xQ{query}'", $"'{statement}'", StringComparison.Ordinal)));
        }

        foreach (var day in new[] { 2, 3, 4, 5, 6, 10 }) Add(9, 91, "0xCHEAP91", "0xQ9A", At(3, day, 10), 20_000);
        Add(9, 91, "0xCHEAP91", "0xQ9B", At(3, 8, 10), 20_000, few: true);
        foreach (var (day, hour) in new[] { (13, 10), (14, 2), (14, 10), (15, 2), (15, 10) }) Add(9, 92, "0xCOSTLY92", "0xQ9B", At(3, day, hour), 500_000);

        SeedQuery(Db, 10);

        foreach (var day in new[] { 2, 3, 4, 5, 6 }) Add(11, 111, "0xCHEAP111", "0xQ11A", At(3, day, 10), 20_000);
        foreach (var (day, hour) in new[] { (13, 10), (14, 2), (14, 10), (15, 2), (15, 10) }) Add(11, 112, "0xCOSTLY112", "0xQ11B", At(3, day, hour), 500_000);
        Flush();
    }

    [Fact]
    public async Task AQueryWhoseStatementHashMovesBetweenDays_IsOneQuery_OnTheKeyedAndTheBucketReads_AndASteadyOrRenumberedQueryIsNot()
    {
        SeedMovingQueries();
        var c = await CompareOfAsync(TimeSpan.Zero);

        var keyed = await KeyedAsync(c);
        var viaBuckets = await ThroughBucketsAsync(c);

        Assert.Equal(keyed, viaBuckets);
        /* Per window: the moving query once, with no statement hash, the steady one under its hash, and the renumbered query_id never. */
        foreach (var window in new[] { 0, 1 })
        {
            var named = keyed.Where(r => r.Window == window).Select(r => $"{r.Row.Candidate.QueryId}|{r.Row.Candidate.QueryHash ?? "<null>"}").Order().ToArray();
            Assert.True(named.Contains("9|<null>"), $"window {window} did not raise the moving query: " + string.Join(" ", named));
            Assert.Single(named, n => n.StartsWith("9|", StringComparison.Ordinal));
            Assert.Contains("10|0xQ10", named);
            Assert.DoesNotContain(named, n => n.StartsWith("11|", StringComparison.Ordinal));
        }
    }
}
