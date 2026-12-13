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
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: the object stats anomaly detector read <c>v_index_object_stats</c> three times (the snapshot finder, then growth and
/// contention) and the field measurement put it at the slowest part of the anomaly pass. This harness seeds a busy server's daily
/// snapshots (many databases, objects and indexes) across several archive files and the hot table, then times each step of the
/// detector's shapes on a cold archive span and on a repeat. It asserts no defect and seeds a large store, so it runs only when
/// PM_TIMING_HARNESS=1. PM_OBJ_DBS, PM_OBJ_OBJECTS, PM_OBJ_INDEXES and PM_OBJ_FILES shape the store, PM_OBJ_RUNS the repeats,
/// PM_PHASE_OUT a file the report is appended to.
/// </summary>
[Collection("timing")]
public sealed class ObjectStatsAnomalyTimingTests : IDisposable
{
    private const int ServerId = -112_461;
    private const string ServerName = "object-stats-timing";
    private const int ArchivedDays = 28;
    private const int HotDays = 7;

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public ObjectStatsAnomalyTimingTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static int Env(string name, int fallback) => int.TryParse(Environment.GetEnvironmentVariable(name), out var n) && n > 0 ? n : fallback;

    /// <summary>One snapshot per day, k days before <paramref name="baseTime"/>.</summary>
    private static string SnapshotSql(DateTime baseTime, int fromK, int toK, int dbs, int objects, int indexes)
    {
        var t0 = baseTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        return $@"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name, database_id,
    schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows, user_seeks, user_scans,
    user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count, key_columns, included_columns)
SELECT -3000000000 - k * 1000000 - (d * {objects} + o) * {indexes} - i, TIMESTAMP '{t0}' - to_days(k), {ServerId}, '{ServerName}', TIMESTAMP '{t0}' - to_days(60),
       'Db' || d, d + 5, 'dbo', 1000 + o, 'Table' || o, i + 1, 'IX' || i, 'NONCLUSTERED',
       100.0 + o + (35 - k) * 0.5 + CASE WHEN d = 3 AND o = 7 AND k % 7 = 0 THEN 5000 ELSE 0 END, 90.0, 1000000 + o, 100, 10, 5, 200,
       (35 - k) * 10 + CASE WHEN d = 2 AND o = 3 AND i = 0 AND k % 7 = 0 THEN 90000 ELSE 0 END, (35 - k),
       'KeyColumnOne, KeyColumnTwo, KeyColumnThree' || o, 'IncludedColumnOne, IncludedColumnTwo, IncludedColumnThree, IncludedColumnFour' || o
FROM range({fromK}, {toK}) AS kk(k) CROSS JOIN range(0, {dbs}) AS dd(d) CROSS JOIN range(0, {objects}) AS oo(o) CROSS JOIN range(0, {indexes}) AS ii(i)";
    }

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedAsync(DateTime baseTime)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var dbs = Env("PM_OBJ_DBS", 40);
        var objects = Env("PM_OBJ_OBJECTS", 250);
        var indexes = Env("PM_OBJ_INDEXES", 4);
        var files = Env("PM_OBJ_FILES", 4);

        /* The archive pass exports every row older than the hot window and names the file for the pass's day, so each chunk is archived
           with the day its newest snapshot's pass would run (seven days after the snapshot). */
        var archiver = new ArchiveService(_duckDb, _archiveDir);
        var perFile = Math.Max(1, ArchivedDays / files);
        for (var f = 0; f < files; f++)
        {
            var newestK = HotDays + 1 + (files - 1 - f) * perFile;
            var oldestK = f == 0 ? HotDays + ArchivedDays : newestK + perFile - 1;
            await ExecAsync(SnapshotSql(baseTime, newestK, oldestK + 1, dbs, objects, indexes));
            archiver.TimestampForTests = baseTime.AddDays(-newestK + 7).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture);
            Assert.True(await archiver.ArchiveOldDataAsync(hotDataDays: 7), "the archive pass did not run");
        }

        await ExecAsync(SnapshotSql(baseTime, 0, HotDays + 1, dbs, objects, indexes));
        /* The baseline gate reads wait_stats and cpu_utilization_stats; a few rows in every era let the end-to-end pass run. */
        await ExecAsync($@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization,
    other_process_cpu_utilization)
SELECT -4000000000 - h, TIMESTAMP '{baseTime:yyyy-MM-dd HH:mm:ss}' - to_hours(h), {ServerId}, '{ServerName}', TIMESTAMP '{baseTime:yyyy-MM-dd HH:mm:ss}' - to_hours(h), 20, 2
FROM range(0, {(ArchivedDays + HotDays) * 24}) AS hh(h)");
    }

    private sealed record Window(string Name, DateTime End);

    private async Task<(long Ms, string Facts)> RunDetectorAsync(DateTime end)
    {
        var detector = new AnomalyDetector(_duckDb, new BaselineProvider(_duckDb));
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = end.AddHours(-168),
            TimeRangeEnd = end,
            CancellationToken = TestContext.Current.CancellationToken
        };
        AppLogger.DrainBufferedLines();
        var started = Stopwatch.GetTimestamp();
        var facts = await detector.DetectAnomaliesAsync(context);
        var elapsed = (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        var objectLine = AppLogger.DrainBufferedLines().FirstOrDefault(l => l.Contains("DetectObjectStatsAnomalies took", StringComparison.Ordinal));
        var ms = objectLine is null ? -1 : (long)double.Parse(objectLine.Split("took ")[1].Split(" ms")[0], CultureInfo.InvariantCulture);
        var fingerprint = string.Join("|", facts.Where(f => f.Key.StartsWith("ANOMALY_OBJECT", StringComparison.Ordinal))
            .Select(f => string.Create(CultureInfo.InvariantCulture, $"{f.Key}:{f.DatabaseName}:{f.ObjectName}:{f.Value:F3}")));
        return (ms < 0 ? elapsed : ms, fingerprint);
    }

    /// <summary>One statement under DuckDB's JSON operator profile: a line per operator (name, rows, ms, scan filters).</summary>
    private async Task<string> ProfileAsync(DuckDBConnection connection, string label, string sql, int serverId, DateTime latest, DateTime prior)
    {
        var ct = TestContext.Current.CancellationToken;
        var path = Path.Combine(_tempDir, label.Replace(' ', '_') + ".json").Replace('\\', '/');
        async Task SetAsync(string text)
        {
            using var set = connection.CreateCommand();
            set.CommandText = text;
            await set.ExecuteNonQueryAsync(ct);
        }
        await SetAsync("SET enable_profiling = 'json'");
        await SetAsync($"SET profiling_output = '{path}'");
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = sql;
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = latest });
            cmd.Parameters.Add(new DuckDBParameter { Value = prior });
            using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) { }
        }
        await SetAsync("PRAGMA disable_profiling");
        var text = new StringBuilder($"profile {label}:");
        using var doc = System.Text.Json.JsonDocument.Parse(File.ReadAllText(path));
        void Walk(System.Text.Json.JsonElement node)
        {
            string Str(string name) => node.TryGetProperty(name, out var p) ? p.ToString() : "";
            var name = Str("operator_type") is { Length: > 0 } t ? t : Str("operator_name");
            if (name.Length > 0 && name != "EXPLAIN_ANALYZE")
            {
                var filters = node.TryGetProperty("extra_info", out var extra) && extra.ValueKind == System.Text.Json.JsonValueKind.Object && extra.TryGetProperty("Filters", out var f) ? f.ToString().Replace("\n", " ") : "";
                text.Append(string.Create(CultureInfo.InvariantCulture, $" [{name} rows={Str("operator_cardinality")} ms={(double.TryParse(Str("operator_timing"), NumberStyles.Float, CultureInfo.InvariantCulture, out var s) ? s * 1000 : -1):F0}{(filters.Length > 0 ? " filters=" + filters : "")}]"));
            }
            if (node.TryGetProperty("children", out var kids))
                foreach (var kid in kids.EnumerateArray()) Walk(kid);
        }
        Walk(doc.RootElement);
        return text.ToString();
    }

    /// <summary>The shapes' own steps, on one connection: each returns the step's milliseconds.</summary>
    private async Task<string> ShapesAsync(Window window, string pass, int runs)
    {
        var report = new StringBuilder();
        var ct = TestContext.Current.CancellationToken;
        for (var run = 0; run < runs; run++)
        {
            /* A cold span: the generation moves, so the cached span is read again. */
            if (run == 0) _duckDb.BumpArchiveViewGeneration();
            var generation = _duckDb.ArchiveViewGeneration;
            var watch = Stopwatch.StartNew();
            var span = await _duckDb.GetArchiveSpanAsync("index_object_stats", "collection_time", ct);
            var spanMs = watch.ElapsedMilliseconds;

            using var readLock = _duckDb.AcquireReadLock(ct);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(ct);

            async Task<List<DateTime>> TimesAsync(string source)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "SELECT DISTINCT collection_time FROM " + source
                    + " WHERE server_id = $1 AND collection_time < $2 ORDER BY collection_time DESC LIMIT 2";
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = window.End });
                var times = new List<DateTime>();
                using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) times.Add(reader.GetDateTime(0));
                return times;
            }

            watch.Restart();
            var hotTimes = await TimesAsync("index_object_stats");
            var hotMs = watch.ElapsedMilliseconds;
            var archiveCannotBeNewer = hotTimes.Count == 2 && span is { } s && (s.Newest is not DateTime n || n <= hotTimes[1]);
            watch.Restart();
            var times = archiveCannotBeNewer ? hotTimes : await TimesAsync("v_index_object_stats");
            var viewMs = watch.ElapsedMilliseconds;
            if (times.Count < 2) { report.AppendLine($"{pass} {window.Name}: fewer than two snapshots"); return report.ToString(); }
            var (latest, prior) = (times[0], times[1]);

            async Task<long> RunAsync(string sql)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = latest });
                cmd.Parameters.Add(new DuckDBParameter { Value = prior });
                var w = Stopwatch.StartNew();
                using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) { }
                return w.ElapsedMilliseconds;
            }

            string Growth(string src) => $@"
WITH cur AS (SELECT database_name, object_id, MAX(schema_name) schema_name, MAX(table_name) table_name, SUM(reserved_mb) mb
        FROM {src} WHERE server_id = $1 AND collection_time = $2 GROUP BY database_name, object_id),
prv AS (SELECT database_name, object_id, SUM(reserved_mb) mb FROM {src} WHERE server_id = $1 AND collection_time = $3 GROUP BY database_name, object_id)
SELECT cur.database_name, cur.mb - prv.mb AS growth_mb FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id
WHERE cur.mb - prv.mb >= 1024 ORDER BY growth_mb DESC LIMIT 1";
            string Contention(string src) => $@"
WITH cur AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms FROM {src} WHERE server_id = $1 AND collection_time = $2),
prv AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms FROM {src} WHERE server_id = $1 AND collection_time = $3)
SELECT cur.database_name, cur.ms - prv.ms AS ms_delta FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
WHERE cur.ms >= prv.ms ORDER BY ms_delta DESC LIMIT 1";

            /* Shape 1: today's growth and contention over the view. */
            var g1 = await RunAsync(Growth("v_index_object_stats"));
            var c1 = await RunAsync(Contention("v_index_object_stats"));

            /* Shape 2: one read of the pair's rows into a temp table, both checks over it. */
            watch.Restart();
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = @"CREATE OR REPLACE TEMP TABLE pair_rows AS
SELECT server_id, collection_time, database_name, object_id, index_id, schema_name, table_name, reserved_mb, row_lock_wait_in_ms
FROM v_index_object_stats WHERE server_id = $1 AND collection_time IN ($2, $3)";
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = latest });
                cmd.Parameters.Add(new DuckDBParameter { Value = prior });
                await cmd.ExecuteNonQueryAsync(ct);
            }
            var read2 = watch.ElapsedMilliseconds;
            var g2 = await RunAsync(Growth("pair_rows"));
            var c2 = await RunAsync(Contention("pair_rows"));

            /* Shape 3: the hot table and only the archive files that can hold the pair, by the names of the day files. */
            watch.Restart();
            var files = _duckDb.ArchiveFilesFrom("index_object_stats", prior);
            var listMs = watch.ElapsedMilliseconds;
            const string cols = "server_id, collection_time, database_name, object_id, index_id, schema_name, table_name, reserved_mb, row_lock_wait_in_ms";
            var cut = files.Count == 0
                ? $"(SELECT {cols} FROM index_object_stats)"
                : $"(SELECT {cols} FROM index_object_stats UNION ALL BY NAME SELECT {cols} FROM read_parquet({DuckDbInitializer.ParquetSourceSql(files.Select(f => f.Path).ToList())}, union_by_name=true))";
            var g3 = await RunAsync(Growth(cut));
            var c3 = await RunAsync(Contention(cut));

            /* #11246 candidates, on the relation the detector would pick: S4 growth from one scan of both snapshots (conditional
               aggregation), S5 one statement with one scan of the pair feeding growth and contention. */
            var src = archiveCannotBeNewer && (span!.Value.Newest is not DateTime archivedNewest || archivedNewest < prior) ? "index_object_stats" : "v_index_object_stats";
            string GrowthOne(string s) => $@"
SELECT database_name, MAX(schema_name) FILTER (WHERE collection_time = $2) schema_name, MAX(table_name) FILTER (WHERE collection_time = $2) table_name,
       SUM(reserved_mb) FILTER (WHERE collection_time = $3) prior_mb, SUM(reserved_mb) FILTER (WHERE collection_time = $2) current_mb
FROM {s} WHERE server_id = $1 AND collection_time IN ($2, $3) GROUP BY database_name, object_id
HAVING COUNT(*) FILTER (WHERE collection_time = $2) > 0 AND COUNT(*) FILTER (WHERE collection_time = $3) > 0
   AND SUM(reserved_mb) FILTER (WHERE collection_time = $2) - SUM(reserved_mb) FILTER (WHERE collection_time = $3) >= 1024
ORDER BY SUM(reserved_mb) FILTER (WHERE collection_time = $2) - SUM(reserved_mb) FILTER (WHERE collection_time = $3) DESC LIMIT 1";
            string Combined(string s) => $@"
WITH pair AS MATERIALIZED (SELECT collection_time, database_name, object_id, index_id, schema_name, table_name, reserved_mb, COALESCE(row_lock_wait_in_ms,0) ms
        FROM {s} WHERE server_id = $1 AND collection_time IN ($2, $3)),
growth AS (SELECT database_name, SUM(reserved_mb) FILTER (WHERE collection_time = $2) - SUM(reserved_mb) FILTER (WHERE collection_time = $3) AS v
        FROM pair GROUP BY database_name, object_id
        HAVING COUNT(*) FILTER (WHERE collection_time = $2) > 0 AND COUNT(*) FILTER (WHERE collection_time = $3) > 0 AND v >= 1024 ORDER BY v DESC LIMIT 1),
contention AS (SELECT cur.database_name, cur.ms - prv.ms AS v FROM pair cur JOIN pair prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
        WHERE cur.collection_time = $2 AND prv.collection_time = $3 AND cur.ms >= prv.ms ORDER BY v DESC LIMIT 1)
SELECT 'g', database_name, v FROM growth UNION ALL SELECT 'c', database_name, v FROM contention";
            var g4 = await RunAsync(GrowthOne(src));
            var c4 = await RunAsync(Contention(src));
            var s5 = await RunAsync(Combined(src));

            if (run == runs - 1 && Environment.GetEnvironmentVariable("PM_OBJ_PROFILE") == "1")
            {
                foreach (var (label, sql) in new[] { ("growth view", Growth("v_index_object_stats")), ("growth hot", Growth("index_object_stats")),
                                                     ("contention hot", Contention("index_object_stats")), ("growth-one", GrowthOne(src)), ("combined", Combined(src)) })
                    report.AppendLine(await ProfileAsync(connection, label, sql, ServerId, latest, prior));
            }

            report.AppendLine(string.Create(CultureInfo.InvariantCulture,
                $"{pass} {window.Name} run {run}: span {spanMs} ms (gen {generation}), hot probe {hotMs}, view probe {viewMs} (used {(archiveCannotBeNewer ? "hot only" : "view")}, src {src}) | " +
                $"S1 growth {g1} + contention {c1} = {g1 + c1} | S2 read {read2} + growth {g2} + contention {c2} = {read2 + g2 + c2} | " +
                $"S3 list {listMs} ({files.Count} files) growth {g3} + contention {c3} = {listMs + g3 + c3} | " +
                $"S4 growth-one {g4} + contention {c4} = {g4 + c4} | S5 combined {s5}"));
        }
        return report.ToString();
    }

    [Fact]
    public async Task ObjectStatsAnomaly_StepTimes()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        var baseTime = DateTime.UtcNow.AddHours(-1);
        baseTime = new DateTime(baseTime.Ticks - baseTime.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        await SeedAsync(baseTime);

        var report = new StringBuilder();
        report.AppendLine($"archive files: {_duckDb.ArchiveParquetFileCount("index_object_stats")} ({string.Join(", ", _duckDb.ArchiveParquetFiles("index_object_stats").Select(f => f.Name))})");
        var runs = Env("PM_OBJ_RUNS", 7);
        var levelBefore = AppLogger.MinimumLevel;
        AppLogger.SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Debug);
        try
        {
            var windows = new[]
            {
                new Window("now", DateTime.UtcNow.AddMinutes(1)),
                new Window("as_of in archive", baseTime.AddDays(-14).AddHours(5)),
                new Window("as_of at the archive edge", baseTime.AddDays(-7).AddHours(5))
            };
            foreach (var window in windows)
            {
                report.Append(await ShapesAsync(window, "shapes", runs));
                string? first = null;
                for (var run = 0; run < runs; run++)
                {
                    if (run == 0) _duckDb.BumpArchiveViewGeneration();
                    var (ms, facts) = await RunDetectorAsync(window.End);
                    first ??= facts;
                    Assert.Equal(first, facts);
                    report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"detector {window.Name} run {run}: DetectObjectStatsAnomalies {ms} ms, facts {facts}"));
                }
            }
        }
        finally
        {
            AppLogger.SetMinimumLevel(levelBefore);
        }

        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }
}
