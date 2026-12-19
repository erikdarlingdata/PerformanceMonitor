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
/// hours against the last 48 hours. The cheap plan of a flagged query runs through the day before the last and the costly plan from that day on, so
/// both plans are in a 24 or 48 hour window, and the plans of one query share a database (the compare pairs plans of one database and query), so the compare has candidates. The timing fact runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>. <c>PM_QS_DIR</c> keeps the seeded store between runs, so each run is a fresh
/// process over the same store; <c>PM_RUNS</c> is the tries in one process (default 5), <c>PM_QS_MODE</c> is <c>before</c> (the day files built from the hot rows are moved aside and the read does not build) or <c>after</c> (they are built first and kept).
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
        /* #9994: the rows above went into query_store_stats without the collector's append to the pending table, so the store (ready since it was made
           from the template) holds no newest row for the hot part and the reduced source the cost read takes shows none of it: no day after the archive's
           last file, hence no plan regression. Marking the store not ready makes the refresh rebuild the newest tables from the hot rows. */
        global::Lite.Tests.RawQueryStoreReads.Mark(_store);
        var refreshed = await QueryStoreIntervalNewest.RefreshAsync(_store, TimeSpan.FromSeconds(120), null, TestContext.Current.CancellationToken);
        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Rebuilt, refreshed);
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
SELECT CAST({d} AS BIGINT) * 1000000000 + (h * 4 + c) * 10000000 + p, ts, {ServerId}, '{ServerName}', 'Db' || ((p // 3) % 5), p // 3 + 1, p + 1, 'Regular',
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
      AND NOT ((p // 3 + 1) % 250 = 0 AND ((p % 3 = 0 AND {d} >= {days - 1}) OR (p % 3 = 1) OR (p % 3 = 2 AND {d} < {days - 2})))) s
WHERE ts <= TIMESTAMP '{dataEnd}'";

    private static AnalysisContext Context(DateTime end, int hours) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-hours),
        TimeRangeEnd = end,
    };

    private static async Task<string> DescribeAsync(DuckDbInitializer store)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT plan_id, database_name, count(*), min(last_execution_time), max(last_execution_time), sum(execution_count), avg(avg_cpu_time_us)::BIGINT FROM v_query_store_stats WHERE query_id IN (250, 500) GROUP BY ALL ORDER BY 1";
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var lines = new List<string>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            lines.Add(string.Join(",", Enumerable.Range(0, 7).Select(i => Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        return string.Join(" | ", lines);
    }

    private sealed record Answer(List<string> Rows, int DaysFromFiles, int DaysAsIntervals, long Ms);

    /// <summary>The compare's pair read of the last 24 and 48 hours, then each window's rows, from one collector: the first call of a process when the store was just opened.</summary>
    private static async Task<Answer> ReadAsync(DuckDbInitializer store, DateTime now, Action<DuckDbFactCollector> configure, int firstHours = 24, int secondHours = 48)
    {
        var token = TestContext.Current.CancellationToken;
        var first = Context(now, firstHours);
        var second = Context(now, secondHours);
        var collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        configure(collector);
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        Assert.True(await collector.ReadPlanRegressionCostForBothAsync(first, second));
        var ms = (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        var days = collector.PlanRegressionDaysForTests;
        var rows = new List<string>();
        foreach (var context in new[] { first, second })
        {
            var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (read, _) = await collector.ReadPlanRegressionCostAsync(context, plan);
            rows.Add("window " + context.TimeRangeStart.ToString("o", CultureInfo.InvariantCulture));
            rows.AddRange(read.Select(r => JsonSerializer.Serialize((object)r)));
        }

        return new Answer(rows, days.FromFiles, days.AsIntervals, ms);
    }

    /// <summary>The rows of each window of an answer: the rows between its "window" header lines.</summary>
    private static List<int> RowsPerWindow(Answer answer)
    {
        var counts = new List<int>();
        foreach (var row in answer.Rows)
        {
            if (row.StartsWith("window ", StringComparison.Ordinal)) counts.Add(0);
            else counts[^1]++;
        }

        return counts;
    }

    private static string Hash(List<string> rows) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join("\n", rows))))[..16] + "/" + rows.Count;

    private static bool IsHotFile(string path) => Path.GetFileName(path).Split('.').Length == 5;

    /// <summary>
    /// #9994: on a seed whose flagged queries have both a cheap and a costly plan inside a 24 or 48 hour window (the compare has candidates), the read
    /// by day with the files built from the hot rows returns the rows of the read of the days as intervals and of the keyed read, row for row, for both windows.
    /// </summary>
    [Fact]
    public async Task TheReadByDayWithHotDayFilesBuilt_OnASeedWithCandidates_GivesTheRowsOfTheIntervalReadAndOfTheKeyedRead()
    {
        Assert.SkipWhen(!string.IsNullOrEmpty(_keepDir), "PM_QS_DIR keeps a seeded store of another size: this fact seeds its own.");
        var now = await SeedAsync(days: 8, keys: 1500, hotHours: 150);
        var store = _store!;
        var asIntervals = await ReadAsync(store, now, c => c.PlanRegressionHotDayFilesOffForTests = true);
        Assert.True(RowsPerWindow(asIntervals).All(n => n > 0), $"the seed has no regression candidates in a window: {string.Join("/", RowsPerWindow(asIntervals))} rows in the 24 and 48 hour windows");

        var built = await QueryStoreHotDayFiles.BuildAsync(store, store.ArchivePath!, null, maxDays: 30, waitForGate: true, today: null, TestContext.Current.CancellationToken);
        Assert.True(built >= 2, $"{built} hot day files were built");

        var fromFiles = await ReadAsync(store, now, _ => { });
        var keyed = await ReadAsync(store, now, c => c.PlanRegressionByDaysOffForTests = true);
        Assert.True(fromFiles.DaysFromFiles > asIntervals.DaysFromFiles, $"no day moved to a file: {asIntervals.DaysFromFiles} before, {fromFiles.DaysFromFiles} after");
        Assert.Equal(asIntervals.Rows, fromFiles.Rows);
        Assert.Equal(keyed.Rows, fromFiles.Rows);
        Assert.True(RowsPerWindow(fromFiles).All(n => n > 0), "the read from the day files returned no candidate in a window");
    }

    private static async Task<List<string>> RowsAsync(DuckDbInitializer store, string sql)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var lines = new List<string>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            lines.Add(string.Join(",", Enumerable.Range(0, reader.FieldCount).Select(i => Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        return lines;
    }

    [Fact]
    public async Task DiagnoseTheGates()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_DIAG") == "1", "diag");
        var now = await SeedAsync(8, EnvInt("PM_QS_KEYS", 1500), 150);
        var store = _store!;
        foreach (var hours in new[] { 24, 48 })
        {
            var start = Ts(now.AddHours(-hours).AddDays(-14));
            var end = Ts(now);
            var b = $"FROM v_query_store_stats WHERE server_id = {ServerId} AND execution_type_desc = 'Regular' AND last_execution_time >= TIMESTAMP '{start}' AND collection_time <= TIMESTAMP '{end}'";
            Keep($"window {hours} h scan {start}..{end}");
            Keep("gate1 queries with two plan hashes: " + string.Join(" | ", await RowsAsync(store, $"SELECT count(*), count(*) FILTER (WHERE query_id IN (250, 500)) FROM (SELECT database_name, query_id {b} GROUP BY 1, 2 HAVING min(query_plan_hash) <> max(query_plan_hash))")));
            var dd = $"SELECT database_name, query_id, plan_id, arg_max(query_plan_hash, (collection_time, execution_count, collection_id)) query_plan_hash, arg_max(execution_count, (collection_time, execution_count, collection_id)) execution_count, arg_max(avg_cpu_time_us, (collection_time, execution_count, collection_id)) avg_cpu_time_us, arg_max(avg_duration_us, (collection_time, execution_count, collection_id)) avg_duration_us, max(last_execution_time) last_execution_time {b} AND query_id IN (250, 500) GROUP BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time";
            Keep("deduped per plan: " + string.Join(" | ", await RowsAsync(store, $"SELECT query_id, plan_id, database_name, count(*), sum(execution_count), min(last_execution_time), max(last_execution_time) FROM ({dd}) GROUP BY ALL ORDER BY 1, 2")));
            var pa = $"SELECT database_name, query_id, query_plan_hash, sum(execution_count) execs, sum(avg_cpu_time_us * execution_count) / nullif(sum(execution_count), 0) cpu_per_exec, sum(avg_duration_us * execution_count) / nullif(sum(execution_count), 0) dur_per_exec, max(last_execution_time) last_exec FROM ({dd}) GROUP BY ALL HAVING sum(execution_count) >= 25";
            var rk = $"SELECT *, row_number() OVER (PARTITION BY database_name, query_id ORDER BY last_exec DESC, query_plan_hash DESC) recency, row_number() OVER (PARTITION BY database_name, query_id ORDER BY cpu_per_exec ASC, query_plan_hash) cheapness FROM ({pa})";
            Keep("compared: " + string.Join(" | ", await RowsAsync(store, $"WITH r AS ({rk}) SELECT l.query_id, l.query_plan_hash, b.query_plan_hash, l.execs, l.cpu_per_exec, b.cpu_per_exec, l.cpu_per_exec / nullif(b.cpu_per_exec, 0) factor, l.execs * l.cpu_per_exec total_cpu, (l.cpu_per_exec - b.cpu_per_exec) * l.execs lost FROM r l JOIN r b ON b.database_name = l.database_name AND b.query_id = l.query_id AND b.cheapness = 1 WHERE l.recency = 1 AND l.query_plan_hash <> b.query_plan_hash")));
        }

        var first = Context(now, 24);
        var collector = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        collector.PlanRegressionByDaysOffForTests = true;
        var plan = await store.PlanArchiveReadAsync("query_store_stats", "last_execution_time", first.TimeRangeStart.AddDays(-15), TestContext.Current.CancellationToken);
        var (read, time) = await collector.ReadPlanRegressionCostAsync(first, plan);
        Keep($"keyed cost read 24 h (one window, by-days off): {read.Count} rows");
        using (var readLock = store.AcquireReadLock())
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            var direct = await DuckDbFactCollector.ReadPlanRegressionCandidatesAsync(connection, first, plan, DuckDbFactCollector.PlanRegressionCostSql);
            Keep($"the statement run directly over every database: {direct.Count} rows");
            var scan = new DuckDbFactCollector.PlanRegressionCostWindow(first.TimeRangeStart.AddDays(-14), first.TimeRangeEnd);
            var listed = await DuckDbFactCollector.ReadPlanRegressionDatabasesAsync(connection, first, plan, scan, null, DuckDbFactCollector.PlanRegressionPriceableCpuMicroseconds);
            var viaSource = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId, [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)],
                src => DuckDbFactCollector.ReadRankedPlanRegressionCandidatesAsync(connection, first, plan, DuckDbFactCollector.PlanRegressionCostSql, null, scan, src), TestContext.Current.CancellationToken);
            Keep($"the statement over the reduced source, every database: {viaSource.Count} rows");
            var viaSourceDb4 = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId, [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)],
                src => DuckDbFactCollector.ReadRankedPlanRegressionCandidatesAsync(connection, first, plan, DuckDbFactCollector.PlanRegressionCostSql, ["Db4"], scan, src), TestContext.Current.CancellationToken);
            Keep($"the statement over the reduced source, Db4 only: {viaSourceDb4.Count} rows");
            string inSource; try { inSource = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId, [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)],
                async src =>
                {
                    using var q = connection.CreateCommand();
                    q.CommandText = "SELECT plan_id, count(*), sum(execution_count), min(last_execution_time), max(last_execution_time), min(collection_time), max(collection_time) FROM /*QSS*/v_query_store_stats WHERE server_id = " + ServerId + " AND query_id = 250 AND execution_type_desc = 'Regular' GROUP BY 1 ORDER BY 1";
                    q.Parameters.Add(new DuckDBParameter { Value = ServerId });
                    q.CommandText = src.Apply(q, q.CommandText);
                    using var r = await q.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                    var lines = new List<string>();
                    while (await r.ReadAsync(TestContext.Current.CancellationToken)) lines.Add(string.Join(",", Enumerable.Range(0, r.FieldCount).Select(i => Convert.ToString(r.GetValue(i), CultureInfo.InvariantCulture))));
                    return $"hotRaw {src.HotIsRaw} rawFiles {src.RawArchiveFiles} readsRaw {src.ReadsRawArchiveFiles} :: " + string.Join(" | ", lines);
                }, TestContext.Current.CancellationToken); } catch (Exception ex) { inSource = "FAILED " + ex.GetType().Name + ": " + ex.Message.Replace("\n", " ").Substring(0, Math.Min(500, ex.Message.Length)); }
            Keep("query 250 in the reduced source: " + inSource);
            Keep($"databases listed with the priceable floor: {string.Join(",", listed.Select(x => x.ToString()))}");
        }
    }

    [Fact]
    public async Task TheReadByDay_OfALargeStore_IsTimedBeforeAndAfterTheHotDayFiles()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var now = await SeedAsync(EnvInt("PM_QS_DAYS", 18), EnvInt("PM_QS_KEYS", 46_600), EnvInt("PM_QS_HOT_HOURS", 150));
        var store = _store!;
        RestoreHidden(store);
        var folder = QueryStoreDayFiles.FolderFor(store.ArchivePath!);
        var mode = Environment.GetEnvironmentVariable("PM_QS_MODE") ?? "after";
        if (mode == "build")
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var built = await QueryStoreHotDayFiles.BuildAsync(store, store.ArchivePath!, null, maxDays: 30, waitForGate: true, today: null, TestContext.Current.CancellationToken);
            Keep($"build: {built} hot day files in {(long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds} ms, files {Directory.GetFiles(folder).Count(IsHotFile)}");
            return;
        }

        var hiddenDir = Path.Combine(_tempDir, "hidden_day_files");
        Directory.CreateDirectory(hiddenDir);
        var before = mode == "before";
        if (before)
        {
            foreach (var hot in Directory.GetFiles(folder, "*.parquet").Where(IsHotFile).ToList()) File.Move(hot, Path.Combine(hiddenDir, Path.GetFileName(hot)), true);
        }

        var answer = await ReadAsync(store, now, c => c.PlanRegressionHotDayFilesOffForTests = before);
        Keep(string.Create(CultureInfo.InvariantCulture, $"{mode}: first by-day read {answer.Ms} ms, days {answer.DaysFromFiles} files {answer.DaysAsIntervals} intervals, hot day files {Directory.GetFiles(folder).Count(IsHotFile)}, reply {Hash(answer.Rows)}"));
    }
}
