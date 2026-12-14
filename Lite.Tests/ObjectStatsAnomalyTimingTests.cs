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
    /* PM_OBJ_ARCHIVED_DAYS spreads the archive over more months, so each monthly file holds its own snapshots. */
    private static readonly int ArchivedDays = Env("PM_OBJ_ARCHIVED_DAYS", 28);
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
       100.0 + o + ({ArchivedDays + HotDays} - k) * 0.5 + CASE WHEN d = 3 AND o = 7 AND k % 7 = 0 THEN 5000 ELSE 0 END, 90.0, 1000000 + o, 100, 10, 5, 200,
       ({ArchivedDays + HotDays} - k) * 10 + CASE WHEN d = 2 AND o = 3 AND i = 0 AND k % 7 = 0 THEN 90000 ELSE 0 END, ({ArchivedDays + HotDays} - k),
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

        /* PM_OBJ_HOT_SNAPSHOTS=1 leaves the hot table one snapshot, so the pair always straddles the stores. */
        await ExecAsync(SnapshotSql(baseTime, 0, Env("PM_OBJ_HOT_SNAPSHOTS", HotDays + 1), dbs, objects, indexes));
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
            var opMs = double.TryParse(Str("operator_timing"), NumberStyles.Float, CultureInfo.InvariantCulture, out var opSec) ? opSec * 1000 : -1;
            if (name.Length > 0 && name != "EXPLAIN_ANALYZE" && opMs >= 5)
            {
                text.Append(string.Create(CultureInfo.InvariantCulture, $" [{name} rows={Str("operator_cardinality")} ms={opMs:F0}]"));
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

            /* Shape 1: the statements before #11518, over the view. */
            var g1 = await RunAsync(Growth("v_index_object_stats"));
            var c1 = await RunAsync(Contention("v_index_object_stats"));

            /* The relation the detector picks for this pair. */
            var src = archiveCannotBeNewer && (span!.Value.Newest is not DateTime archivedNewest || archivedNewest < prior) ? "index_object_stats" : "v_index_object_stats";
            var srcLabel = src == "index_object_stats" ? "hot" : "view";

            /* Dev's statements on that relation. */
            var g0 = await RunAsync(Growth(src));
            var c0 = await RunAsync(Contention(src));

            /* NEW: a view pair is read once into a temp table that both statements read (the hot pair keeps DEV's statements). */
            long newMs = g0 + c0;
            var newDetail = "";
            if (src == "v_index_object_stats")
            {
                var watchNew = Stopwatch.StartNew();
                await RunAsync(@"CREATE OR REPLACE TEMP TABLE object_stats_pair AS
SELECT server_id, collection_time, database_name, object_id, index_id, schema_name, table_name, index_name, reserved_mb,
       row_lock_wait_in_ms, index_lock_promotion_count
FROM v_index_object_stats WHERE server_id = $1 AND collection_time IN ($2, $3)");
                var createMs = watchNew.ElapsedMilliseconds;
                var ng = await RunAsync(Growth("object_stats_pair"));
                var nc = await RunAsync(Contention("object_stats_pair"));
                newMs = watchNew.ElapsedMilliseconds;
                newDetail = $"create{createMs}+g{ng}+c{nc}";
            }

            /* S6: one statement, the pair in a materialized CTE with the names, both checks' full predicates. */
            long s6 = -1;
            if (src == "v_index_object_stats")
            {
                using var cmd6 = connection.CreateCommand();
                cmd6.CommandText = @"
WITH pair AS MATERIALIZED (SELECT collection_time, database_name, object_id, index_id, schema_name, table_name, index_name, reserved_mb,
        COALESCE(row_lock_wait_in_ms,0) ms, COALESCE(index_lock_promotion_count,0) esc
        FROM v_index_object_stats WHERE server_id = $1 AND collection_time IN ($2, $3)),
gcur AS (SELECT database_name, object_id, MAX(schema_name) schema_name, MAX(table_name) table_name, SUM(reserved_mb) mb FROM pair WHERE collection_time = $2 GROUP BY database_name, object_id),
gprv AS (SELECT database_name, object_id, SUM(reserved_mb) mb FROM pair WHERE collection_time = $3 GROUP BY database_name, object_id),
growth AS (SELECT gcur.database_name, gcur.schema_name, gcur.table_name, gprv.mb pmb, gcur.mb cmb, gcur.mb - gprv.mb AS v
        FROM gcur JOIN gprv ON gcur.database_name = gprv.database_name AND gcur.object_id = gprv.object_id
        WHERE gcur.mb - gprv.mb >= 100 AND (gprv.mb <= 0 OR (gcur.mb - gprv.mb) * 100.0 / NULLIF(gprv.mb, 0) >= 20) ORDER BY v DESC LIMIT 1),
contention AS (SELECT c.database_name, c.schema_name, c.table_name, c.index_name, c.ms - p.ms AS v, c.esc - p.esc AS e
        FROM pair c JOIN pair p ON c.database_name = p.database_name AND c.object_id = p.object_id AND c.index_id = p.index_id
        WHERE c.collection_time = $2 AND p.collection_time = $3 AND c.ms >= p.ms AND c.ms - p.ms >= 60000 ORDER BY v DESC LIMIT 1)
SELECT 'g', database_name, schema_name, table_name, NULL, pmb, cmb, v FROM growth
UNION ALL SELECT 'c', database_name, schema_name, table_name, index_name, e, NULL, v FROM contention";
                cmd6.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd6.Parameters.Add(new DuckDBParameter { Value = latest });
                cmd6.Parameters.Add(new DuckDBParameter { Value = prior });
                var w6 = Stopwatch.StartNew();
                using var reader6 = await cmd6.ExecuteReaderAsync(ct);
                while (await reader6.ReadAsync(ct)) { }
                s6 = w6.ElapsedMilliseconds;
            }

            /* V1: growth without the string aggregates, the winner's names read after. V3: contention with the floor on the current side. */
            string GrowthNumbers(string s) => $@"
WITH cur AS (SELECT database_name, object_id, SUM(reserved_mb) mb FROM {s} WHERE server_id = $1 AND collection_time = $2 GROUP BY database_name, object_id),
prv AS (SELECT database_name, object_id, SUM(reserved_mb) mb FROM {s} WHERE server_id = $1 AND collection_time = $3 GROUP BY database_name, object_id)
SELECT cur.database_name, cur.object_id, cur.mb - prv.mb AS growth_mb FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id
WHERE cur.mb - prv.mb >= 1024 ORDER BY growth_mb DESC LIMIT 1";
            string GrowthNames(string s) => $@"SELECT MAX(schema_name), MAX(table_name) FROM {s} WHERE server_id = $1 AND collection_time = $2 AND database_name = 'Db3' AND object_id = 1007 AND $3 IS NOT NULL";
            string ContentionFloor(string s) => $@"
WITH cur AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms FROM {s} WHERE server_id = $1 AND collection_time = $2 AND COALESCE(row_lock_wait_in_ms,0) >= 60000),
prv AS (SELECT database_name, object_id, index_id, COALESCE(row_lock_wait_in_ms,0) ms FROM {s} WHERE server_id = $1 AND collection_time = $3)
SELECT cur.database_name, cur.ms - prv.ms AS ms_delta FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
WHERE cur.ms >= prv.ms AND cur.ms - prv.ms >= 60000 ORDER BY ms_delta DESC LIMIT 1";
            string Combined(string s) => $@"
WITH pair AS MATERIALIZED (SELECT collection_time, database_name, object_id, index_id, reserved_mb, COALESCE(row_lock_wait_in_ms,0) ms
        FROM {s} WHERE server_id = $1 AND collection_time IN ($2, $3)),
cur AS (SELECT database_name, object_id, SUM(reserved_mb) mb FROM pair WHERE collection_time = $2 GROUP BY database_name, object_id),
prv AS (SELECT database_name, object_id, SUM(reserved_mb) mb FROM pair WHERE collection_time = $3 GROUP BY database_name, object_id),
growth AS (SELECT cur.database_name, cur.mb - prv.mb AS v FROM cur JOIN prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id WHERE cur.mb - prv.mb >= 1024 ORDER BY v DESC LIMIT 1),
contention AS (SELECT cur.database_name, cur.ms - prv.ms AS v FROM pair cur JOIN pair prv ON cur.database_name = prv.database_name AND cur.object_id = prv.object_id AND cur.index_id = prv.index_id
        WHERE cur.collection_time = $2 AND prv.collection_time = $3 AND cur.ms >= 60000 AND cur.ms >= prv.ms AND cur.ms - prv.ms >= 60000 ORDER BY v DESC LIMIT 1)
SELECT 'g', database_name, v FROM growth UNION ALL SELECT 'c', database_name, v FROM contention";
            string GrowthIds(string s) => GrowthNumbers(s).Replace("database_name", "database_id", StringComparison.Ordinal);
            var g1n = await RunAsync(GrowthNumbers(src));
            var gnm = await RunAsync(GrowthNames(src));
            var c3 = await RunAsync(ContentionFloor(src));
            var s5 = await RunAsync(Combined(src));
            var gid = await RunAsync(GrowthIds(src));

            if (run == runs - 1 && Environment.GetEnvironmentVariable("PM_OBJ_PROFILE") == "1")
            {
                foreach (var (label, sql) in new[] { ("growth dev " + srcLabel, Growth(src)), ("growth numbers " + srcLabel, GrowthNumbers(src)), ("contention dev " + srcLabel, Contention(src)) })
                    report.AppendLine(await ProfileAsync(connection, label, sql, ServerId, latest, prior));
            }

            report.AppendLine(string.Create(CultureInfo.InvariantCulture,
                $"{window.Name} r{run}: span {spanMs} probe {hotMs}/{viewMs} {srcLabel} | PRE g{g1}+c{c1}={g1 + c1} | DEV g{g0}+c{c0}={g0 + c0} | NEW {newMs} {newDetail} | S6 {s6} | V1 g{g1n}+n{gnm}={g1n + gnm} V3 c{c3} V6ids g{gid} | S5 {s5}"));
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
                    report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"{window.Name} r{run}: DETECTOR {ms} ms"));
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
