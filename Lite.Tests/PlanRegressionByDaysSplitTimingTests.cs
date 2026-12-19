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
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994: the time of a compare's read by day split into its parts, on a store seeded to the shape of a busy server's Query Store: about
/// <c>PM_QS_KEYS</c> plan keys (default 46,600), each active in 6 hours of a day, so about 280,000 intervals and 600,000 snapshots a day, over
/// <c>PM_QS_DAYS</c> days (default 18) with <c>PM_QS_HOT_HOURS</c> hours (default 6) still in the hot table. The read is the compare of the last 24
/// hours against the last 48 hours. Each try prints the hold list, the time outside the holds, the day files' prepare and sum times, and a hash of
/// the reply. It runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>. <c>PM_QS_DIR</c> keeps the seeded store between runs, so each run is a fresh
/// process over the same store; <c>PM_RUNS</c> is the tries in one process (default 5), <c>PM_QS_DROP_DAY_FILES</c> the newest closed days whose day
/// file is deleted (read as intervals), and <c>PM_QS_KEYED=1</c> also times the keyed read and compares its reply.
/// </summary>
[Collection("timing")]
public sealed class PlanRegressionByDaysSplitTimingTests : IDisposable
{
    private const int ServerId = 9994;
    private const string ServerName = "SplitSrv";
    private readonly string? _keepDir;
    private readonly string _tempDir;
    private DuckDbInitializer? _store;

    public PlanRegressionByDaysSplitTimingTests()
    {
        _keepDir = Environment.GetEnvironmentVariable("PM_QS_DIR");
        _tempDir = !string.IsNullOrEmpty(_keepDir) ? _keepDir : Path.Combine(Path.GetTempPath(), "LiteSplit_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
    }

    private void RestoreHidden(DuckDbInitializer store)
    {
        var hiddenDir = Path.Combine(_tempDir, "hidden_day_files");
        if (!Directory.Exists(hiddenDir) || string.IsNullOrEmpty(store.ArchivePath)) return;
        foreach (var file in Directory.GetFiles(hiddenDir)) File.Move(file, Path.Combine(QueryStoreDayFiles.FolderFor(store.ArchivePath), Path.GetFileName(file)), true);
    }

    public void Dispose()
    {
        if (_store is not null) RestoreHidden(_store);
        _store?.Dispose();
        try
        {
            if (string.IsNullOrEmpty(_keepDir) && Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* best-effort cleanup */
        }
    }

    private static int EnvInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var n) && n >= 0 ? n : fallback;

    private static void Keep(string line)
    {
        Console.WriteLine("KEEP: " + line);
        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, "KEEP: " + line + "\n");
    }

    private static async Task ExecuteAsync(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static string Ts(DateTime t) => t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>The seed's end (its clock when it ran), kept beside the store so every run over the kept store reads the same windows.</summary>
    private async Task<DateTime> SeedAsync(int days, int keys, int hotHours)
    {
        var nowFile = Path.Combine(_tempDir, "seed-now.txt");
        var storePath = Path.Combine(_tempDir, "test.duckdb");
        if (!string.IsNullOrEmpty(_keepDir) && File.Exists(storePath) && File.Exists(nowFile))
        {
            _store = new DuckDbInitializer(storePath);
            await _store.InitializeAsync();
            await _store.CreateArchiveViewsAsync();
            return DateTime.ParseExact(File.ReadAllText(nowFile).Trim(), "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        }

        _store = new DuckDbInitializer(storePath);
        await _store.InitializeFromTemplateAsync();
        var raw = DateTime.UtcNow;
        var now = new DateTime(raw.Ticks - (raw.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
        File.WriteAllText(nowFile, Ts(now));
        var firstDay = now.Date.AddDays(-(days - 1));
        var dataEnd = Ts(now.AddMinutes(-10));
        var archiveEnd = Ts(now.AddHours(-hotHours));
        var archive = Path.Combine(_tempDir, "archive");
        for (var d = 0; d < days; d++)
        {
            var day = firstDay.AddDays(d);
            var dayText = Ts(day);
            using var readLock = _store.AcquireReadLock();
            using var connection = _store.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            await ExecuteAsync(connection, InsertSql(d, days, dayText, keys, dataEnd));
            var file = Path.Combine(archive, day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
            await ExecuteAsync(connection, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")} WHERE collection_time <= TIMESTAMP '{archiveEnd}') TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
            await ExecuteAsync(connection, $"DELETE FROM query_store_stats WHERE collection_time <= TIMESTAMP '{archiveEnd}'");
        }

        await _store.CreateArchiveViewsAsync();
        await QueryStoreIntervalNewest.RefreshAsync(_store, TimeSpan.FromSeconds(120), null, TestContext.Current.CancellationToken);
        var reconcile = await QueryStoreDerivedFiles.ReconcileAsync(_store.ArchivePath, null, TestContext.Current.CancellationToken);
        var drop = EnvInt("PM_QS_DROP_DAY_FILES", 0);
        foreach (var (day, path) in QueryStoreDayFiles.CurrentDays(_store.ArchivePath!).OrderByDescending(x => x.Day).Take(drop).ToList())
        {
            File.Delete(path);
            Keep($"dropped the day file of {day}");
        }

        Keep($"seed: {days} days, {keys} keys, hot hours {hotHours}, archive files {Directory.GetFiles(archive, "*.parquet").Length}, day files {QueryStoreDayFiles.CurrentDays(_store.ArchivePath!).Count}");
        _ = reconcile;
        return now;
    }

    /// <summary>One plan key (p) is active in 6 hours of a day, and a key-hour has about 2.2 snapshots. A tenth of a percent of queries cost far more in the last two days.</summary>
    private static string InsertSql(int d, int days, string dayText, int keys, string dataEnd) => $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash,
     execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count)
SELECT CAST({d} AS BIGINT) * 1000000000 + (h * 4 + c) * 10000000 + p, ts, {ServerId}, '{ServerName}', 'Db' || (p % 5), p // 3 + 1, p + 1, 'Regular',
       date_trunc('hour', ts), ts - to_minutes((p * 13 + c) % 14), date_trunc('hour', ts) + INTERVAL 1 HOUR,
       CAST(epoch(date_trunc('hour', ts)) // 3600 AS BIGINT),
       'SELECT o.OrderId FROM dbo.Orders AS o WHERE o.Q = ' || (p // 3 + 1) || ' /* ' || repeat('x', 60) || ' */',
       '0xQH' || (p // 3 + 1),
       CASE WHEN ((p // 3 + 1) % 250 = 0 AND p % 3 = 2 AND {d} >= {days - 2}) THEN 5000 ELSE 20 + ((p * 7) % 200) * (1 + c % 4) END,
       1000 + (p * 31) % 900 + CASE WHEN ((p // 3 + 1) % 250 = 0 AND p % 3 = 2 AND {d} >= {days - 2}) THEN 5000 ELSE 0 END,
       2000 + (p * 37) % 3000, 100 + (p % 40), '0xPLAN' || p, false, 0
FROM (SELECT p, h, c, TIMESTAMP '{dayText}' + to_hours(h) + to_minutes(c * 15) AS ts
      FROM range(0, {keys}) AS pp(p) CROSS JOIN range(0, 24) AS hh(h) CROSS JOIN range(0, 4) AS cc(c)
      WHERE ((p * 7 + h * 13 + {d}) % 24) < 6 AND (c = (p + h) % 4 OR ((p + c) % 5) < 2)
      AND NOT ((p // 3 + 1) % 250 = 0 AND ((p % 3 = 0 AND {d} >= {days - 2}) OR (p % 3 = 1) OR (p % 3 = 2 AND {d} < {days - 2})))) s
WHERE ts <= TIMESTAMP '{dataEnd}'";

    private static AnalysisContext Context(DateTime end, int hours) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-hours),
        TimeRangeEnd = end,
    };

    private static string Hash(IEnumerable<object> rows)
    {
        var text = string.Join("\n", rows.Select(r => JsonSerializer.Serialize(r)));
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..16] + "/" + rows.Count();
    }

    private static long Median(List<long> values) => values.OrderBy(v => v).ElementAt(values.Count / 2);

    [Fact]
    public async Task TheReadByDay_OfALargeStore_IsTimedPartByPart()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var now = await SeedAsync(EnvInt("PM_QS_DAYS", 18), EnvInt("PM_QS_KEYS", 46_600), EnvInt("PM_QS_HOT_HOURS", 6));
        var store = _store!;
        /* PM_QS_HIDE_DAY_FILES=n moves the n newest closed days' files aside for this process, so one kept store prices any number of unfiled days. */
        RestoreHidden(store);
        var hide = EnvInt("PM_QS_HIDE_DAY_FILES", 0);
        var hiddenDir = Path.Combine(_tempDir, "hidden_day_files");
        Directory.CreateDirectory(hiddenDir);
        foreach (var hidePath in Directory.GetFiles(QueryStoreDayFiles.FolderFor(store.ArchivePath!), "*.parquet").OrderByDescending(f => Path.GetFileName(f), StringComparer.Ordinal).Take(hide).ToList())
        {
            File.Move(hidePath, Path.Combine(hiddenDir, Path.GetFileName(hidePath)), true);
            Keep($"hidden the day file {Path.GetFileName(hidePath)}");
        }

        var first = Context(now, 24);
        var second = Context(now, 48);
        var runs = EnvInt("PM_RUNS", 5);
        var keyed = Environment.GetEnvironmentVariable("PM_QS_KEYED") == "1";
        var totals = new List<long>();
        string? firstHash = null;
        for (var run = 0; run < runs; run++)
        {
            var holds = new List<string>();
            var hold = Environment.GetEnvironmentVariable("PM_HOLD_TARGET_MIN");
            var extra = Environment.GetEnvironmentVariable("PM_DAY_EXTRA");
            DuckDbFactCollector.DayFileSumsThreadsForTests = int.TryParse(Environment.GetEnvironmentVariable("PM_SUM_THREADS"), out var threads) ? threads : null;
            var steps = new List<string>();
            var collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
            collector.HoldTimingForTests = h => holds.Add(string.Create(CultureInfo.InvariantCulture, $"{h.Kind} {(long)h.Held.TotalMilliseconds} ms {h.Rows} rows (priced {h.Priced})"));
            if (int.TryParse(hold, out var minutes)) collector.PlanRegressionHoldTargetForTests = TimeSpan.FromMinutes(minutes);
            if (!string.IsNullOrEmpty(extra)) collector.DayRangeExtraForTests = extra;
            if (Environment.GetEnvironmentVariable("PM_PREPASS") == "1") collector.DayPrePassForTests = (n, t) => steps.Add(string.Create(CultureInfo.InvariantCulture, $"prepass {(long)t.TotalMilliseconds} ({n} multi)"));
            collector.StepTimingForTests = s => steps.Add(string.Create(CultureInfo.InvariantCulture, $"{s.Name} {(long)s.Elapsed.TotalMilliseconds}"));
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            Assert.True(await collector.ReadPlanRegressionCostForBothAsync(first, second));
            var total = (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            Assert.True(collector.PlanRegressionDayHoldsForTests > 0, "the read by day did not answer the pair");
            totals.Add(total);
            var time = collector.LastByDaysTimeForTests;
            var (fromFiles, asIntervals) = collector.PlanRegressionDaysForTests;

            var rows = new List<object>();
            foreach (var context in new[] { first, second })
            {
                var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
                var (fromDays, _) = await collector.ReadPlanRegressionCostAsync(context, plan);
                rows.AddRange(fromDays.Cast<object>());
            }

            var hash = Hash(rows);
            firstHash ??= hash;
            Keep(string.Create(CultureInfo.InvariantCulture, $"try {run + 1}: {total} ms, days {fromFiles} files {asIntervals} intervals, reply {hash}"));
            Keep("  holds " + string.Join("; ", holds.Select(h => h.Replace(" rows (priced", "r (p").Replace(" ms ", "ms "))));
            Keep("  steps " + string.Join("; ", steps));
            Keep(string.Create(CultureInfo.InvariantCulture, $"  prepare {(long)time.DayFilesPrepare.TotalMilliseconds} sums {(long)time.DayFileSums.TotalMilliseconds} outside {(long)time.OutsideHolds.TotalMilliseconds} wait {(long)time.Wait.TotalMilliseconds} stmts {(long)time.Statement.TotalMilliseconds}"));
            Assert.Equal(firstHash, hash);
        }

        Keep($"by-day read median {Median(totals)} ms of {runs} tries (first {totals[0]} ms)");

        if (keyed)
        {
            var oracle = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            Assert.True(await oracle.ReadPlanRegressionCostForBothAsync(first, second));
            var keyedMs = (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            var rows = new List<object>();
            foreach (var context in new[] { first, second })
            {
                var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
                var (fromKeyed, _) = await oracle.ReadPlanRegressionCostAsync(context, plan);
                rows.AddRange(fromKeyed.Cast<object>());
            }

            Keep($"keyed read {keyedMs} ms, reply {Hash(rows)}");
            Assert.Equal(firstHash, Hash(rows));
        }
    }
}
