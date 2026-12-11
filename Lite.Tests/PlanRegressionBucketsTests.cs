/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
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
/// between them are closed for both, the days the starts cut are kept per hour, and the day the windows end in is an edge read.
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
    private long _nextInterval = 1;
    private int _holds;

    public PlanRegressionBucketsTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        /* Every build in a test is one the test asks for: no pass or answered compare starts one beside it. */
        DuckDbFactCollector.BucketBuildsStartForTests = false;
        _collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        _collector.InPlanRegressionComparePairHoldForTests = () => Interlocked.Increment(ref _holds);
    }

    public void Dispose()
    {
        DuckDbFactCollector.BucketBuildsStartForTests = true;
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static DateTime At(int month, int day, int hour) => new(2026, month, day, hour, 0, 0, DateTimeKind.Unspecified);

    private static long DayOf(DateTime t) => (long)Math.Floor((t - s_epoch).TotalDays);

    private static long HourOf(DateTime t) => (long)Math.Floor((t - s_epoch).TotalHours);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static AnalysisContext Window(DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-4),
        TimeRangeEnd = end,
        WindowEndsAtClock = false,
    };

    /// <summary>Runs <paramref name="statements"/> against the store, synchronously: the store's lock is thread-affine.</summary>
    private void Execute(params string[] statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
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
VALUES ({_nextId++}, {Ts(collected)}, {ServerId}, '{ServerName}', '{database}', {query}, {plan}, 'Regular', {Ts(first)}, {Ts(last)},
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

    /// <summary>The compare's read of both windows through the buckets, building what is missing first.</summary>
    private async Task<List<DuckDbFactCollector.WindowedPlanRegression>> ThroughBucketsAsync(Compare c)
    {
        var (rows, _) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
        return InOrder(rows);
    }

    /// <summary>The oracle: the compare's keyed read of both windows, which keeps and reads no bucket.</summary>
    private async Task<List<DuckDbFactCollector.WindowedPlanRegression>> KeyedAsync(Compare c)
    {
        var keyPass = new DuckDbFactCollector.PlanRegressionKeyPass(c.FirstScan, c.SecondScan);
        var (rows, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            _duckDb, c.First, c.Plan,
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

    private DuckDbFactCollector.BucketServer Server() => DuckDbFactCollector.BucketCache.Server(_duckDb, ServerId, "");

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
        /* The days between the windows' starts and ends are kept as day buckets. */
        var days = Days();
        for (var day = 2; day <= 14; day++) Assert.True(days.ContainsKey(DayOf(At(3, day, 0))), $"Mar {day} is kept as a day");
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
        /* The cut leaves the edge only each window's end day: the three queries' one interval before the window's end on that day. With the
           cut day kept as one day bucket, the second window's edge would hold the three intervals after the start on Mar 1 for each query too. */
        Assert.Equal(new long[] { 3, 3 }, LastExactEdge());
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
    public async Task AChangeOfTheArchivesFiles_DropsEveryBucket_AndTheNextReadReturnsTheKeyedReadsRows()
    {
        SeedAll();
        var c = await CompareOfAsync(TimeSpan.Zero);
        await BuildAsync(c);
        var keptDay = DayOf(At(3, 8, 0));
        var before = Days();
        var signatureBefore = Server().ArchiveSignature;

        /* The archiver moves Mar 5 from the hot table to a Parquet file: the file set changes, and every bucket is signed by it. */
        var path = Path.Combine(_tempDir, "archive", "20260101_000000_query_store_stats.parquet").Replace("\\", "/");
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
        Assert.Equal(keyed, viaBuckets);
        Assert.NotEqual(signatureBefore, Server().ArchiveSignature);
        /* Mar 8's rows are in the hot table still, unchanged: its bucket is a new one only because the file set changed. */
        Assert.NotSame(before[keptDay], Days()[keptDay]);
    }

    [Fact]
    public async Task TheCompareOfTheNextDay_FindsItsCutDayKept_AndRebuildsNothing()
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
        /* One hold: nothing was missing, so no bucket was built, and the cut day's hours and every day were read from what was kept. */
        Assert.Equal(1, _holds);
        var hoursAfter = Hours();
        var daysAfter = Days();
        Assert.Equal(hoursBefore.Count, hoursAfter.Count);
        Assert.Equal(daysBefore.Count, daysAfter.Count);
        foreach (var (hour, entry) in hoursBefore) Assert.Same(entry, hoursAfter[hour]);
        foreach (var (day, entry) in daysBefore) Assert.Same(entry, daysAfter[day]);
    }

    /// <summary>
    /// The holds of a read of the two windows when the kept buckets leave the edge of three intervals a window and the final read is priced
    /// at <paramref name="microsPerInterval"/> an interval. The first hold counts the edge exactly, and a read priced under the ceiling
    /// finishes in it. The answer is the keyed read's whatever the holds.
    /// </summary>
    private async Task<int> HoldsOfAReadPricedAtAsync(double microsPerInterval)
    {
        SeedAll();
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
        /* Each edge read (three intervals) is priced at about a third of the ceiling, so the two fit one hold; the merge of the kept rows is
           priced at about half of it, which fits in no hold beside the two. The whole read is priced past the ceiling, so the hold that
           counted the edge ends with the count, and the two edge reads' hold and the merge's hold follow. */
        var micros = DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds / 8.5;
        Assert.Equal(3, await HoldsOfAReadPricedAtAsync(micros));
    }

    [Fact]
    public async Task TheFinalRead_TakesAHoldForEachPart_WhenNoTwoPartsFitTheOneHoldCeilingTogether()
    {
        /* Every interval is priced at the whole ceiling, so each edge read and the merge is a hold of its own, after the hold that counted. */
        var micros = DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds;
        Assert.Equal(4, await HoldsOfAReadPricedAtAsync(micros));
    }
}
