/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11430: the bucket cache's memory and time at field shape. Two busy servers each hold about 12 thousand (query, plan) keys an hour
/// and about 46 thousand a day (a key runs six hours in a day), 18 days of history. For each server it warms the cache the way the scheduled
/// pass does (the build of the compare of a window against the same window a day earlier), then reads the compare through the buckets.
/// Every figure is a KEEP: line. No assertion reads a time. It runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>.
/// <c>PM_FOLD_KEYS</c> is the keys a day (default 46600).
/// </summary>
[Collection("timing")]
public sealed class PlanRegressionBucketFoldTimingTests : IDisposable
{
    private static readonly int[] ServerIds = [99471, 99472];
    private const string ServerName = "FoldServer";
    private const int Rounds = 7;

    private static readonly DateTime Anchor = new(2026, 3, 15, EnvInt("PM_FOLD_ANCHOR_HOUR", 9), 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime SeedFrom = new(2026, 2, 26, 0, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_11430_fold_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly DuckDbFactCollector _collector;

    public PlanRegressionBucketFoldTimingTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, false);
        _collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    /* The build machine's runner shows only lines that start with "KEEP: ", so the lines are also appended to PM_TIMING_OUT. */
    private static void Keep(string line)
    {
        Console.WriteLine("KEEP: " + line);
        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, "KEEP: " + line + "\n");
    }

    private static int EnvInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var n) && n > 0 ? n : fallback;

    private static string Median(List<double> ms) => string.Create(CultureInfo.InvariantCulture, $"median {ms.OrderBy(x => x).ElementAt(ms.Count / 2):F0} ms, range {ms.Min():F0} to {ms.Max():F0}");

    private static AnalysisContext Window(int serverId, DateTime end) => new()
    {
        ServerId = serverId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-4),
        TimeRangeEnd = end,
        WindowEndsAtClock = false,
    };

    private void Seed(int keysPerDay)
    {
        var from = SeedFrom.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var hours = (int)(Anchor.AddHours(1) - SeedFrom).TotalHours;
        foreach (var serverId in ServerIds)
        {
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandTimeout = 0;
            cmd.CommandText = string.Create(CultureInfo.InvariantCulture, $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role)
SELECT {serverId}::BIGINT * 100000000 + h * 100000 + k, ts + INTERVAL 21 MINUTE, {serverId}, '{ServerName}', 'Db' || (k % 4), k, k,
     'Regular', ts + to_minutes(k % 30), ts + to_minutes(k % 30 + 20), 'SELECT ' || k, '0xQ' || k, 10 + k % 7, 1000 + (k % 97) * 100 + (h % 5) * 10 + {serverId % 10},
     21000 + (k % 97) * 100, '0xP' || k, false, 0, h, ts, 10, NULL
FROM (SELECT h, TIMESTAMP '{from}' + to_hours(h) AS ts FROM range(0, {hours}) AS hh(h)) AS t
CROSS JOIN range(0, {keysPerDay}) AS kk(k)
WHERE ((k % 24) + (h % 24)) % 24 < 6 AND ts + to_minutes(50) <= TIMESTAMP '{Anchor:yyyy-MM-dd HH:mm:ss}' + INTERVAL 1 MINUTE");
            cmd.ExecuteNonQuery();
        }
    }

    private async Task<(AnalysisContext First, AnalysisContext Second, DuckDbFactCollector.PlanRegressionCostWindow FirstScan, DuckDbFactCollector.PlanRegressionCostWindow SecondScan, DuckDbFactCollector.PlanRegressionCostWindow Both, ArchiveReadPlan Plan)> CompareOfAsync(int serverId, TimeSpan shift)
    {
        var second = Window(serverId, Anchor + shift);
        var first = Window(serverId, Anchor + shift - TimeSpan.FromHours(24));
        var firstScan = await _collector.ResolvePlanRegressionCostWindowAsync(first);
        var secondScan = await _collector.ResolvePlanRegressionCostWindowAsync(second);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(
            firstScan.ScanStart < secondScan.ScanStart ? firstScan.ScanStart : secondScan.ScanStart,
            firstScan.ScanEnd > secondScan.ScanEnd ? firstScan.ScanEnd : secondScan.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, TestContext.Current.CancellationToken);
        return (first, second, firstScan, secondScan, both, plan);
    }

    private static string Checksum(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows)
    {
        var ordered = rows
            .OrderBy(r => r.Window)
            .ThenBy(r => r.Row.Candidate.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.Row.Candidate.QueryId)
            .ThenBy(r => r.Row.Candidate.QueryHash, StringComparer.Ordinal)
            .ThenBy(r => r.Row.ReplicaRole, StringComparer.Ordinal)
            .Select(r => r.Window.ToString(CultureInfo.InvariantCulture) + "|" + r.Row.ToString())
            .ToList();
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join("\n", ordered))))[..12];
        return $"{ordered.Count} rows, hash {hash}";
    }

    private (long DayRows, long HourRows, int Days, int Hours) Kept(int serverId)
    {
        var server = DuckDbFactCollector.BucketCache.Server(_duckDb, serverId, "");
        lock (server)
        {
            return (server.Buckets.Values.Sum(e => (long)e.Rows.Count), server.HourBuckets.Values.Sum(e => (long)e.Rows.Count), server.Buckets.Count, server.HourBuckets.Count);
        }
    }

    /// <summary>
    /// The fewest rows any fold of the kept hour buckets can leave, measured on the kept entries: an hour no window of the compare can
    /// take as closed is dropped, and the neighbouring hours that the same windows take are merged by the plan_agg key into one block.
    /// The lookahead day (the day after the second window's start day) is reported both folded and as it is kept.
    /// </summary>
    private async Task ReportBestCaseFoldAsync(int serverId)
    {
        var c = await CompareOfAsync(serverId, TimeSpan.Zero);
        var windows = new[] { c.FirstScan, c.SecondScan };
        var lookaheadDay = (long)Math.Floor((c.SecondScan.ScanStart - new DateTime(1970, 1, 1)).TotalDays) + 1;
        var server = DuckDbFactCollector.BucketCache.Server(_duckDb, serverId, "");
        long hourRows = 0, folded = 0, foldedKeepLookahead = 0, dropped = 0, lookaheadRows = 0, blocks = 0;
        lock (server)
        {
            foreach (var dayGroup in server.HourBuckets.GroupBy(x => DuckDbFactCollector.BucketServer.DayOfHour(x.Key)))
            {
                var isLookahead = dayGroup.Key == lookaheadDay;
                var run = new HashSet<(string, long, string?, long?, string?, string?)>();
                var runSet = -1;
                long Flush()
                {
                    var n = run.Count;
                    run.Clear();
                    if (n > 0) blocks++;
                    return n;
                }

                long dayFolded = 0;
                foreach (var (hour, entry) in dayGroup.OrderBy(x => x.Key))
                {
                    hourRows += entry.Rows.Count;
                    if (isLookahead) lookaheadRows += entry.Rows.Count;
                    var set = (entry.ClosedFor(windows[0].ScanStart, windows[0].ScanEnd) ? 1 : 0) | (entry.ClosedFor(windows[1].ScanStart, windows[1].ScanEnd) ? 2 : 0);
                    if (set == 0) { dropped += entry.Rows.Count; dayFolded += Flush(); runSet = -1; continue; }
                    if (set != runSet) { dayFolded += Flush(); runSet = set; }
                    foreach (var p in entry.Rows) run.Add((p.Db, p.QueryId, p.QueryHash, p.PlanId, p.Role, p.PlanHash));
                }

                dayFolded += Flush();
                folded += dayFolded;
                foldedKeepLookahead += isLookahead ? dayGroup.Sum(x => x.Value.Rows.Count) : dayFolded;
            }
        }

        lock (server)
        {
            Keep($"windows: first scan {c.FirstScan.ScanStart:MM-dd HH:mm} to {c.FirstScan.ScanEnd:MM-dd HH:mm}, second scan {c.SecondScan.ScanStart:MM-dd HH:mm} to {c.SecondScan.ScanEnd:MM-dd HH:mm}, lookahead day {lookaheadDay}");
            foreach (var dayGroup in server.HourBuckets.GroupBy(x => DuckDbFactCollector.BucketServer.DayOfHour(x.Key)).OrderBy(g => g.Key))
            {
                var map = dayGroup.ToDictionary(x => x.Key % 24, x => x.Value);
                var pattern = string.Concat(Enumerable.Range(0, 24).Select(h => !map.TryGetValue(h, out var e) ? '.' : (char)('0' + ((e.ClosedFor(windows[0].ScanStart, windows[0].ScanEnd) ? 1 : 0) | (e.ClosedFor(windows[1].ScanStart, windows[1].ScanEnd) ? 2 : 0)))));
                Keep($"hour day {dayGroup.Key} ({new DateTime(1970, 1, 1).AddDays(dayGroup.Key):MM-dd}): {pattern}, rows {dayGroup.Sum(x => x.Value.Rows.Count)}");
            }
        }

        foreach (var g in new[] { 2, 3, 4, 6, 8 })
        {
            /* A grid fold: the hours of an aligned g-hour block that every window takes alike merge into one block, except the blocks a cut
               or an end sits in (the cut moves through them) and the block the second window's cut falls in a day on (the lookahead day). */
            var s2Hour = (long)Math.Floor((c.SecondScan.ScanStart - new DateTime(1970, 1, 1)).TotalHours);
            var cutHours = new[] { c.FirstScan.ScanStart, c.SecondScan.ScanStart, c.FirstScan.ScanEnd, c.SecondScan.ScanEnd }
                .Select(t => (long)Math.Floor((t - new DateTime(1970, 1, 1)).TotalHours)).Append(s2Hour + 24).ToHashSet();
            var cutBlocks = cutHours.Select(h => h / g).ToHashSet();
            long gridRows = 0, gridBlocks = 0, gridHours = 0;
            lock (server)
            {
                foreach (var blockGroup in server.HourBuckets.GroupBy(x => x.Key / g))
                {
                    var sets = blockGroup.Select(x => (x.Value.ClosedFor(windows[0].ScanStart, windows[0].ScanEnd) ? 1 : 0) | (x.Value.ClosedFor(windows[1].ScanStart, windows[1].ScanEnd) ? 2 : 0)).Distinct().ToList();
                    if (cutBlocks.Contains(blockGroup.Key) || sets.Count != 1 || sets[0] == 0 || blockGroup.Count() < 2)
                    {
                        gridRows += blockGroup.Sum(x => x.Value.Rows.Count);
                        gridHours += blockGroup.Count();
                        continue;
                    }

                    gridBlocks++;
                    gridRows += blockGroup.SelectMany(x => x.Value.Rows).Select(p => (p.Db, p.QueryId, p.QueryHash, p.PlanId, p.Role, p.PlanHash)).Distinct().Count();
                }
            }

            var total = Kept(serverId);
            var before = total.DayRows + total.HourRows;
            var after = total.DayRows + gridRows;
            Keep(string.Create(CultureInfo.InvariantCulture, $"grid fold of {g}-hour blocks, server {serverId}: {before} rows to {after} ({100.0 * (before - after) / before:F1}% fewer), {gridBlocks} blocks and {gridHours} hours kept per hour"));
        }

        var dayRows = Kept(serverId).DayRows;
        var now = dayRows + hourRows;
        Keep(string.Create(CultureInfo.InvariantCulture,
            $"best-case fold of server {serverId} (anchor {Anchor:HH:mm}): kept {now} rows now (day {dayRows}, hour {hourRows} of which lookahead day {lookaheadRows}, closed for no window {dropped}); folded {dayRows + folded} ({100.0 * (now - dayRows - folded) / now:F1}% fewer, {blocks} blocks), lookahead kept per hour {dayRows + foldedKeepLookahead} ({100.0 * (now - dayRows - foldedKeepLookahead) / now:F1}% fewer)"));
    }

    [Fact]
    public async Task TheCacheOfTwoBusyServers_RowsBytesWarmAndCompare()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var keys = EnvInt("PM_FOLD_KEYS", 46_600);
        var seeding = Stopwatch.StartNew();
        Seed(keys);
        Keep($"seed: {ServerIds.Length} servers, {keys} keys a day, {seeding.Elapsed.TotalSeconds:F0} s, cap {DuckDbFactCollector.BucketMaxRows} rows");

        GC.Collect();
        GC.WaitForPendingFinalizers();
        var memoryBefore = GC.GetTotalMemory(true);
        long keptSoFar = 0;
        foreach (var serverId in ServerIds)
        {
            var c = await CompareOfAsync(serverId, TimeSpan.Zero);
            var warm = Stopwatch.StartNew();
            await _collector.BuildPlanRegressionBucketsAsync(c.First, c.Second);
            var warmMs = warm.Elapsed.TotalMilliseconds;
            var storeRows = DuckDbFactCollector.KeptRowsForTests(_duckDb);
            var (dayRows, hourRows, days, hours) = Kept(serverId);
            Keep(string.Create(CultureInfo.InvariantCulture, $"server {serverId}: warm {warmMs:F0} ms, kept rows {dayRows + hourRows} (day buckets {days} with {dayRows} rows, hour buckets {hours} with {hourRows} rows), store rows now {storeRows} (grew {storeRows - keptSoFar})"));
            keptSoFar = storeRows;
        }

        foreach (var serverId in ServerIds.Take(1)) await ReportBestCaseFoldAsync(serverId);

        GC.Collect();
        GC.WaitForPendingFinalizers();
        var bytes =GC.GetTotalMemory(true) - memoryBefore;
        Keep(string.Create(CultureInfo.InvariantCulture, $"cache after both warms: {keptSoFar} rows, managed growth {bytes / 1024 / 1024} MiB ({(keptSoFar == 0 ? 0 : bytes / keptSoFar)} bytes a row)"));

        if (Environment.GetEnvironmentVariable("PM_FOLD_SKIP_COMPARE") == "1") return;
        foreach (var (label, shift) in new[] { ("compare as built", TimeSpan.Zero), ("compare one hour on", TimeSpan.FromHours(1)) })
        {
            foreach (var serverId in ServerIds)
            {
                var c = await CompareOfAsync(serverId, shift);
                var times = new List<double>();
                var sums = new HashSet<string>();
                var inline = false;
                for (var i = 0; i < Rounds; i++)
                {
                    var t = Stopwatch.StartNew();
                    var (rows, time) = await _collector.ReadPlanRegressionPairByBucketsAsync(c.First, c.Plan, c.Both, c.FirstScan, c.SecondScan);
                    times.Add(t.Elapsed.TotalMilliseconds);
                    inline |= time.BuildTooLarge;
                    sums.Add(Checksum(rows));
                }

                Keep($"server {serverId}: {label}: {Median(times)}, answered through the keyed read {(inline ? "yes" : "no")}, answer {string.Join(" / ", sums)}, store rows after {DuckDbFactCollector.KeptRowsForTests(_duckDb)}");
            }
        }
    }
}
