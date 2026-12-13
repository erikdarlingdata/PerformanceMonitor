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
using System.Text.Json;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: <c>get_query_store_regressions</c> was slow right after Lite archived its store and reset it, when the history came from
/// archive Parquet files. This builds an archive of that size (about a month of Query Store snapshots, written by
/// <see cref="ArchiveService"/> as daily files) and times the read, its statement under EXPLAIN ANALYZE, and the other Query Store
/// reads over the same archive. No assertion reads a time. It asserts that every timed call of the tool answers with the count and the rows of the
/// store read it times, so a wrong answer fails the run. It runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>.
/// <c>PM_QS_ROWS</c> is the rows per collection (default 3000), <c>PM_QS_DAYS</c> the days of history (default 10) and
/// <c>PM_TIMING_OUT</c> a file the report is written to.
/// </summary>
[Collection("timing")]
public sealed class QueryStoreRegressionsArchiveSizeTimingTests : IDisposable
{
    private const string ServerName = "RegressionsArchiveSrv";

    private readonly string? _keepDir;
    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly string _configDir;
    private DuckDbInitializer? _duckDb;

    public QueryStoreRegressionsArchiveSizeTimingTests()
    {
        /* PM_QS_DIR: a directory that keeps a seeded store between runs (the seed takes minutes at field size). It is seeded when it holds no
           store and read as it is otherwise; it is never deleted. */
        _keepDir = Environment.GetEnvironmentVariable("PM_QS_DIR");
        _tempDir = !string.IsNullOrEmpty(_keepDir) ? _keepDir : Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        _configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(_archiveDir);
        Directory.CreateDirectory(_configDir);
    }

    public void Dispose()
    {
        _duckDb?.Dispose();
        try
        {
            if (string.IsNullOrEmpty(_keepDir) && Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static int EnvInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var n) && n > 0 ? n : fallback;

    /// <summary>One day of snapshots per archive file: a collection every 15 minutes, each holding the plans that ran in the current
    /// hourly interval (cumulative counts that grow through the hour), spread over five databases with three plans per query.
    /// Each day is inserted, copied to its own <c>yyyyMMdd_query_store_stats.parquet</c> with the archive's COPY options and
    /// emptied, so no day overwrites another. A few fresh rows stay in the store.</summary>
    private async Task SeedArchiveAsync(int serverId, int days, int rowsPerCollection, StringBuilder report)
    {
        var storePath = Path.Combine(_tempDir, "test.duckdb");
        if (!string.IsNullOrEmpty(_keepDir) && File.Exists(storePath))
        {
            _duckDb = new DuckDbInitializer(storePath);
            await _duckDb.InitializeAsync();
            await _duckDb.CreateArchiveViewsAsync();
            report.AppendLine("seed: reused the kept store in " + _keepDir);
            return;
        }

        _duckDb = new DuckDbInitializer(storePath);
        await _duckDb.InitializeFromTemplateAsync();
        var now = DateTime.UtcNow;
        var firstDay = now.Date.AddDays(-(days - 1));
        /* PM_QS_HOT_HOURS: the archive ends where the hot table begins, as a store's does after an archive pass moves its rows out (the hot
           rows are the ones the pass has not moved yet), so no row of the hot table is also in an archive file. */
        var hotHoursSeed = EnvInt("PM_QS_HOT_HOURS", 0);
        var nowText = (hotHoursSeed > 0 ? now.AddHours(-hotHoursSeed).AddMinutes(-1) : now.AddMinutes(-10)).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var hotEndText = now.AddMinutes(-10).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        for (var d = 0; d < days; d++)
        {
            var day = firstDay.AddDays(d);
            var dayText = day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            var file = Path.Combine(_archiveDir, day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            await ExecuteAsync(connection, InsertSql(d, days, serverId,
                $"SELECT c, r, TIMESTAMP '{dayText}' + to_minutes(c * 15) AS ts, (r * 5 + {Shift}) % {PlanPool} AS p FROM range(0, 96) AS cc(c) CROSS JOIN range(0, {rowsPerCollection}) AS rr(r) WHERE TIMESTAMP '{dayText}' + to_minutes(c * 15) <= TIMESTAMP '{nowText}'"));
            /* PM_QS_REPEAT_PCT: this percent of the earlier days' rows is held again, a snapshot of the same interval collected a day later and
               stored in this day's file, so a key is held in two derived files (twice the percent of the rows are in a repeated key), and a fifth of
               those is held in a third file. A real archive has these where the collector re-fetched an interval an archive pass cut in two. */
            var repeatPct = EnvInt("PM_QS_REPEAT_PCT", 0);
            if (repeatPct > 0)
            {
                foreach (var (back, every, offset, shift) in new[] { (1, 100 / repeatPct, 0L, 20), (2, 500 / repeatPct, 0L, 44) })
                {
                    if (d < back) continue;
                    var earlier = Path.Combine(_archiveDir, firstDay.AddDays(d - back).ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
                    await ExecuteAsync(connection, $@"INSERT INTO query_store_stats BY NAME
SELECT * REPLACE (collection_id + {500_000_000_000L + offset + back * 100_000_000_000L} AS collection_id, collection_time + to_hours({shift}) AS collection_time)
FROM read_parquet('{earlier}', union_by_name=true)
WHERE collection_id < 100000000000 AND collection_id % {every} = 0 AND collection_time + to_hours({shift}) <= TIMESTAMP '{nowText}'");
                }
            }

            await ExecuteAsync(connection, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
            await ExecuteAsync(connection, "DELETE FROM query_store_stats");
        }

        /* A few fresh hot rows: one collection two minutes ago. */
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            var hotText = now.AddMinutes(-2).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            await ExecuteAsync(connection, InsertSql(days, days, serverId,
                $"SELECT 0 AS c, r, TIMESTAMP '{hotText}' AS ts, (r * 5) % {PlanPool} AS p FROM range(0, 200) AS rr(r)"));

            /* PM_QS_HOT_HOURS: hours of full collections kept in the hot table, as the hours since the store's last archive pass leave there. */
            var hotHours = EnvInt("PM_QS_HOT_HOURS", 0);
            if (hotHours > 0)
            {
                var hotFrom = now.AddHours(-hotHours).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
                await ExecuteAsync(connection, InsertSql(days + 1, days, serverId,
                    $"SELECT c, r, TIMESTAMP '{hotFrom}' + to_minutes(c * 15) AS ts, (r * 5 + {Shift}) % {PlanPool} AS p FROM range(0, {hotHours * 4}) AS cc(c) CROSS JOIN range(0, {rowsPerCollection}) AS rr(r) WHERE TIMESTAMP '{hotFrom}' + to_minutes(c * 15) <= TIMESTAMP '{hotEndText}'"));
            }
        }

        /* PM_QS_REPEAT_PCT: the hot table holds a later snapshot of some of the last day's keys, as the rows an archive pass has not moved yet. */
        if (EnvInt("PM_QS_REPEAT_PCT", 0) > 0 && days > 0)
        {
            var lastFile = Path.Combine(_archiveDir, firstDay.AddDays(days - 1).ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            await ExecuteAsync(connection, $@"INSERT INTO query_store_stats BY NAME
SELECT * REPLACE (collection_id + 700000000000 AS collection_id, collection_time + to_hours(1) AS collection_time)
FROM read_parquet('{lastFile}', union_by_name=true)
WHERE collection_id < 100000000000 AND collection_id % {50 / EnvInt("PM_QS_REPEAT_PCT", 1) + 1} = 0 AND collection_time + to_hours(1) <= TIMESTAMP '{hotEndText}'");
        }

        await _duckDb.CreateArchiveViewsAsync();
        var files = Directory.GetFiles(_archiveDir, "*_query_store_stats*.parquet");
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"archive: {files.Length} query_store_stats files, {files.Sum(f => new FileInfo(f).Length) / 1024 / 1024} MB"));
    }

    /// <summary>
    /// The seed's plans of one query differ by under 2x, so the plan-regression cost read finds no candidate in it. This adds one more
    /// archive file (a month part file, which the archive's views and the derived files take like any other) holding 60 queries of two
    /// plans each: the cheap plan ran five days ago and the plan six times as costly in the last hours, 5,000 executions each, so the cost read's 10 CPU-second floor passes. A kept store keeps the file.
    /// </summary>
    private async Task EnsureCostRegressionFileAsync(int serverId, StringBuilder report)
    {
        var file = Path.Combine(_archiveDir, DateTime.UtcNow.ToString("yyyyMM", CultureInfo.InvariantCulture) + "_query_store_stats_pt002.parquet").Replace('\\', '/');
        if (File.Exists(file)) return;
        using (var readLock = _duckDb!.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            var now = DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            await ExecuteAsync(connection, $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash,
     execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count)
SELECT CAST(9000000000000 AS BIGINT) + q * 100 + v * 10 + c, last_exec + to_minutes(1), {serverId}, '{ServerName}', 'Db0', 900001 + q, 900001 + q * 2 + v, 'Regular',
       date_trunc('hour', last_exec), last_exec, date_trunc('hour', last_exec) + INTERVAL 1 HOUR,
       CAST(epoch(date_trunc('hour', last_exec)) // 3600 AS BIGINT), 'SELECT 1 /* cost regression ' || q || ' */', '0xCQH' || q,
       5000, CASE WHEN v = 0 THEN 1000 ELSE 6000 END, 2000, 100, '0xCPLAN' || (q * 2 + v), false, 0
FROM (SELECT q, v, c, CASE WHEN v = 0 THEN TIMESTAMP '{now}' - INTERVAL 5 DAY + to_minutes(c) ELSE TIMESTAMP '{now}' - INTERVAL 3 HOUR - to_minutes(c) END AS last_exec
      FROM range(0, 60) AS qq(q) CROSS JOIN range(0, 2) AS vv(v) CROSS JOIN range(0, 4) AS cc(c)) s");
            await ExecuteAsync(connection, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")} WHERE query_id > 900000) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
            await ExecuteAsync(connection, "DELETE FROM query_store_stats WHERE query_id > 900000");
        }

        await _duckDb.CreateArchiveViewsAsync();
        report.AppendLine("seed: added the cost regression file " + Path.GetFileName(file));
    }

    private const int PlanPool = 15_000;

    /* PM_QS_REPEAT=1: the collections of one hour hold the same plans, as the collector's re-fetch of an open interval stores them (four
       snapshots of each key, the counts growing), where the default shape gives each key one snapshot. */
    private static string Shift => Environment.GetEnvironmentVariable("PM_QS_REPEAT") == "1" ? "(c // 4) * 37" : "c * 37";

    private static async Task ExecuteAsync(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The seed statement. Every plan of one query in 250 (twenty queries over the five databases) runs slower in the last two days, so the window holds about twenty regressions, as a busy server's read returns.</summary>
    private static string InsertSql(int d, int days, int serverId, string source) => $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash,
     execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count)
SELECT CAST({d} AS BIGINT) * 1000000000 + c * 100000 + r, ts, {serverId}, '{ServerName}', 'Db' || (p % 5), (p // 5) // 3 + 1, p // 5 + 1,
       CASE WHEN r % 211 = 0 THEN 'Exception' WHEN r % 97 = 0 THEN 'Aborted' ELSE 'Regular' END,
       date_trunc('hour', ts), ts - to_minutes((r * 13 + c) % 14), date_trunc('hour', ts) + INTERVAL 1 HOUR,
       CAST(epoch(date_trunc('hour', ts)) // 3600 AS BIGINT),
       'SELECT o.OrderId, o.Total FROM dbo.Orders AS o JOIN dbo.Customers AS cu ON cu.CustomerId = o.CustomerId WHERE o.Region = @r AND o.Q = ' || ((p // 5) // 3 + 1) || ' /* ' || repeat('x', 120) || ' */',
       '0xQH' || (p % 5) || '_' || ((p // 5) // 3 + 1),
       20 + ((r * 7) % 200) * (1 + c % 4), 1000 + (p * 31) % 900 + CASE WHEN ((p // 5) // 3) % 250 = 0 AND {d} >= {days - 2} THEN 4000 ELSE 0 END,
       2000 + (p * 37) % 3000 + CASE WHEN ((p // 5) // 3) % 250 = 0 AND {d} >= {days - 2} THEN 9000 ELSE 0 END, 100 + (p % 40),
       '0xPLAN' || p, false, 0
FROM ({source}) s";

    [Fact]
    public async Task ArchivedQueryStore_RegressionsReadAtFieldSize()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");

        var report = new StringBuilder();
        var serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

        var seedStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"seed took {(long)System.Diagnostics.Stopwatch.GetElapsedTime(seedStarted).TotalSeconds} s"));

        var service = new LocalDataService(_duckDb!);

        const int hoursBack = 168;

        /* The tool at 168 hours, first call and repeat. This host has no monitored instance, so its live plan fetch waits out the 3 s
           budget: a second pair of calls replaces the fetch with one that answers at once, which leaves the store's own time. */
        var toolAnswers = new List<string>();
        var readAnswers = new List<string>();
        foreach (var call in new[] { "first", "repeat" })
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var json = await McpQueryTools.GetQueryStoreRegressions(service, serverManager, ServerName, hoursBack);
            var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"tool {call}: {(long)elapsed.TotalMilliseconds} ms, {json.Length} chars, regression_count {Between(json, "\"regression_count\":", ",")}"));
            toolAnswers.Add(Answer(json));
        }

        LiveQueryStorePlanFetch instant = (_, _, _) => Task.FromResult(new LiveQueryStorePlans(
            new Dictionary<(string DatabaseName, long PlanId), string>(), new Dictionary<string, string>()));
        foreach (var call in new[] { "first", "repeat" })
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var json = await McpQueryTools.GetQueryStoreRegressionsAsync(service, serverManager, ServerName, hoursBack, null, 30, false, null,
                McpDataDetail.Full, instant, TimeSpan.FromSeconds(3));
            var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"tool without the live fetch {call}: {(long)elapsed.TotalMilliseconds} ms, regression_count {Between(json, "\"regression_count\":", ",")}"));
            toolAnswers.Add(Answer(json));
        }

        /* The phases of that call, each apart. */
        foreach (var call in new[] { "first", "repeat" })
        {
            var phases = new ReadPhaseSplit();
            var windowEnd = DateTime.UtcNow;
            var baselineStart = windowEnd.AddHours(-hoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
            var dropped = await phases.TimeAsync("dropped databases", () => service.GetDroppedDatabasesAsync(serverId, asOfUtc: null, windowStartUtc: baselineStart));
            var floor = await phases.TimeAsync("window floor", () => service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStart, windowEnd));
            var (rows, _, _) = await phases.TimeAsync("regressions read", () => service.GetQueryStoreRegressionsWithCoverageAsync(
                serverId, hoursBack, 31, null, asOfUtc: windowEnd, excludedDatabases: dropped?.ToList(), dataStartUtc: McpQueryTools.EffectiveWindowStart(floor, baselineStart)));
            var shown = rows.Take(30).Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList();
            await phases.TimeAsync("recent plans", () => service.GetQueryStoreRecentPlansAsync(serverId, shown, hoursBack, windowEnd));
            report.AppendLine($"phases {call}: rows {rows.Count}, {phases.Describe(phases.Total)}");
            readAnswers.Add(AnswerOf(Math.Max(rows[0].TotalCount, rows.Count), rows.Take(30).Select(r => (r.DatabaseName, r.QueryId))));
        }

        /* The answer the timing is of: the seed makes about twenty queries regress, and every timed call of the tool, with the live fetch
           and without it, answers with the rows and the count the store read answers with, so a wrong answer fails this run instead of
           reading as a fast one. */
        Assert.False(readAnswers[0].StartsWith("0|", StringComparison.Ordinal), "the seed produced no regression: " + readAnswers[0]);
        Assert.Equal(readAnswers[0], readAnswers[1]);
        foreach (var answer in toolAnswers)
            Assert.Equal(readAnswers[0], answer);

        /* The statement as the read builds it over the archive view, profiled: one line per operator, the slowest first. */
        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-hoursBack);
            var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
            var sql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            sql = LocalDataService.SwapArchiveView(sql, "query_store_stats", "v_query_store_stats");
            var profilePath = Path.Combine(_tempDir, "profile.json").Replace('\\', '/');
            using var readLock = _duckDb!.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);

            /* The statement alone, four times in a row: the spread of one build machine run, to read a change against. */
            var runs = new List<long>();
            for (var rep = 0; rep < 4; rep++)
            {
                var started = System.Diagnostics.Stopwatch.GetTimestamp();
                using var timed = connection.CreateCommand();
                timed.CommandText = sql;
                timed.Parameters.Add(new DuckDBParameter { Value = serverId });
                timed.Parameters.Add(new DuckDBParameter { Value = start });
                timed.Parameters.Add(new DuckDBParameter { Value = end });
                timed.Parameters.Add(new DuckDBParameter { Value = baselineStart });
                timed.Parameters.Add(new DuckDBParameter { Value = 31 });
                using var timedReader = await timed.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                while (await timedReader.ReadAsync(TestContext.Current.CancellationToken)) { }
                runs.Add((long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }

            report.AppendLine($"statement alone, ms per run: {string.Join(", ", runs)}");

            await ExecuteAsync(connection, "PRAGMA enable_profiling = 'json'");
            await ExecuteAsync(connection, $"PRAGMA profiling_output = '{profilePath}'");
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = start });
                cmd.Parameters.Add(new DuckDBParameter { Value = end });
                cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
                using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                while (await reader.ReadAsync(TestContext.Current.CancellationToken)) { }
            }
            await ExecuteAsync(connection, "PRAGMA disable_profiling");

            var operators = new List<(string Name, long Rows, double Seconds)>();
            using (var profile = JsonDocument.Parse(File.ReadAllText(profilePath)))
                CollectOperators(profile.RootElement, operators);
            report.AppendLine($"slowest operators of the statement ({operators.Count} in all): name, rows, seconds");
            foreach (var op in operators.OrderByDescending(o => o.Seconds).Take(15))
                report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  {op.Name} | {op.Rows} rows | {op.Seconds:F3} s"));
        }

        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.WriteAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }

    /// <summary>
    /// #11245: the regressions statement as the read runs it, over the derived files and the hot table (PM_QS_HOT_HOURS of full
    /// collections), under EXPLAIN ANALYZE: the slowest operators, and the statement's time on its own, four runs.
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_DerivedStatementProfile()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        Keep(string.Create(CultureInfo.InvariantCulture, $"store: rows per collection {EnvInt("PM_QS_ROWS", 3000)}, days {EnvInt("PM_QS_DAYS", 10)}, hot hours {EnvInt("PM_QS_HOT_HOURS", 0)}, {report.ToString().Trim()}"));

        var end = DateTime.UtcNow;
        var start = end.AddHours(-168);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var sql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, token);
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var profilePath = Path.Combine(_tempDir, "profile2.json").Replace('\\', '/');
        var runs = new List<long>();
        var operators = new List<(string Name, long Rows, double Seconds)>();
        for (var rep = 0; rep < 5; rep++)
        {
            var profiled = rep == 4;
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
            if (profiled)
            {
                await ExecuteAsync(connection, "PRAGMA enable_profiling = 'json'");
                await ExecuteAsync(connection, $"PRAGMA profiling_output = '{profilePath}'");
            }

            await QueryStoreReducedSource.RunAsync(
                connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    runs.Add(await TimeAsync(async () =>
                    {
                        using var reader = await cmd.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token)) { }
                    }));
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions);
            if (profiled) await ExecuteAsync(connection, "PRAGMA disable_profiling");
        }

        Keep("derived statement alone, ms per run: " + string.Join(", ", runs));
        using (var profile = JsonDocument.Parse(File.ReadAllText(profilePath)))
            CollectOperators(profile.RootElement, operators);
        foreach (var op in operators.OrderByDescending(o => o.Seconds).Take(8))
            Keep(string.Create(CultureInfo.InvariantCulture, $"  {op.Name} | {op.Rows} rows | {op.Seconds:F3} s"));
    }

    /// <summary>
    /// #11245: where the regressions read's time goes on the seeded store: the whole read, the statement alone through the source, and the
    /// rest (the query text of the returned rows), <c>PM_RUNS</c> times (default 7), and the text statements' own count of runs.
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_RegressionsReadSplit()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(new ServerConnection { Id = "x", ServerName = ServerName }));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        Keep(string.Create(CultureInfo.InvariantCulture, $"store: rows per collection {EnvInt("PM_QS_ROWS", 3000)}, days {EnvInt("PM_QS_DAYS", 10)}, hot hours {EnvInt("PM_QS_HOT_HOURS", 0)}, {report.ToString().Trim()}"));

        var service = new LocalDataService(_duckDb!);
        var fullMs = new List<long>();
        var statementMs = new List<long>();
        var rowCounts = new List<int>();
        for (var rep = 0; rep < EnvInt("PM_RUNS", 7); rep++)
        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-168);
            var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
            fullMs.Add(await TimeAsync(async () => rowCounts.Add((await service.GetQueryStoreRegressionsWithCoverageAsync(serverId, 168, 31, null, asOfUtc: end, dataStartUtc: baselineStart)).Rows.Count)));

            var sql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, token);
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(token);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
            await QueryStoreReducedSource.RunAsync(
                connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    statementMs.Add(await TimeAsync(async () =>
                    {
                        using var reader = await cmd.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token)) { }
                    }));
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions);
        }

        Keep("whole read: " + Spread(fullMs) + "; runs " + string.Join(",", fullMs) + "; rows " + string.Join(",", rowCounts));
        Keep("statement alone: " + Spread(statementMs) + "; runs " + string.Join(",", statementMs));
    }

    /// <summary>#11245: the steps of the regressions read, each timed apart, <c>PM_RUNS</c> times: the archive plan, the source build, the statement, the query text by key.</summary>
    [Fact]
    public async Task ArchivedQueryStore_RegressionsReadSteps()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(new ServerConnection { Id = "x", ServerName = ServerName }));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        var service = new LocalDataService(_duckDb!);
        var names = new[] { "plan", "open", "begin+build", "statement", "text", "text days" };
        var times = names.ToDictionary(n => n, _ => new List<long>());
        for (var rep = 0; rep < EnvInt("PM_RUNS", 7); rep++)
        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-168);
            var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
            ArchiveReadPlan? plan = null;
            times["plan"].Add(await TimeAsync(async () => plan = await service.PlanArchiveReadAsync(token, new ArchiveWindow("query_store_stats", "collection_time", baselineStart))));
            LockedConnection? connection = null;
            times["open"].Add(await TimeAsync(async () => connection = await service.OpenConnectionAsync()));
            using var held = connection!;
            using var cmd = held.CreateCommand();
            cmd.CommandText = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
            var textKeys = new List<(long, DateTime)>();
            var began = System.Diagnostics.Stopwatch.GetTimestamp();
            await QueryStoreReducedSource.RunAsync(
                held.Connection, _duckDb, plan!, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    times["begin+build"].Add((long)System.Diagnostics.Stopwatch.GetElapsedTime(began).TotalMilliseconds);
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    times["statement"].Add(await TimeAsync(async () =>
                    {
                        using var reader = await cmd.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token))
                            if (!reader.IsDBNull(39) && !reader.IsDBNull(14) && !reader.IsDBNull(16))
                                textKeys.Add((reader.GetInt64(14), reader.GetDateTime(16)));
                    }));
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions);
            times["text"].Add(await TimeAsync(async () => await LocalDataService.ReadQueryStoreTextByRowAsync(held, serverId, textKeys, plan!.SourceFor("query_store_stats"))));
            times["text days"].Add(textKeys.Select(k => k.Item2.Date).Distinct().Count());
        }

        foreach (var name in names)
            Keep($"{name}: {Spread(times[name])}; runs {string.Join(",", times[name])}");
    }

    /// <summary>#11245: the by-key text statement of the regressions read, as the read runs it and over the hot view alone, and its profile.</summary>
    [Fact]
    public async Task ArchivedQueryStore_TextStatementProfile()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(new ServerConnection { Id = "x", ServerName = ServerName }));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        var service = new LocalDataService(_duckDb!);
        var end = DateTime.UtcNow;
        var start = end.AddHours(-168);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var (rows, _, _) = await service.GetQueryStoreRegressionsWithCoverageAsync(serverId, 168, 31, null, asOfUtc: end, dataStartUtc: baselineStart);
        var plan = await service.PlanArchiveReadAsync(token, new ArchiveWindow("query_store_stats", "collection_time", baselineStart));
        var relation = plan.SourceFor("query_store_stats");
        Keep("relation: " + relation.Replace('\n', ' ')[..Math.Min(300, relation.Length)]);

        /* The winner keys, as the statement hands them to the text read. */
        using var held = await service.OpenConnectionAsync();
        var keys = new List<(long, DateTime)>();
        using (var cmd = held.CreateCommand())
        {
            cmd.CommandText = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
            await QueryStoreReducedSource.RunAsync(held.Connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    using var reader = await cmd.ExecuteReaderAsync(token);
                    while (await reader.ReadAsync(token))
                        if (!reader.IsDBNull(39) && !reader.IsDBNull(14) && !reader.IsDBNull(16))
                            keys.Add((reader.GetInt64(14), reader.GetDateTime(16)));
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions);
        }

        Keep($"keys {keys.Count}, collection_time {keys.Min(k => k.Item2):HH:mm:ss} to {keys.Max(k => k.Item2):HH:mm:ss}, hot rows {HotRows()}");
        foreach (var (name, rel) in new[] { ("as the read runs it", relation), ("hot view only", LiteTextDimensions.HotSource("query_store_stats")) })
        {
            var ms = new List<long>();
            var found = 0;
            for (var rep = 0; rep < 5; rep++)
                ms.Add(await TimeAsync(async () => found = (await LocalDataService.ReadQueryStoreTextByRowAsync(held, serverId, keys, rel)).Count));
            Keep($"text {name}: {Spread(ms)}; found {found}");
        }

        var profilePath = Path.Combine(_tempDir, "profile3.json").Replace('\\', '/');
        await ExecuteAsync(held.Connection, "PRAGMA enable_profiling = 'json'");
        await ExecuteAsync(held.Connection, $"PRAGMA profiling_output = '{profilePath}'");
        await LocalDataService.ReadQueryStoreTextByRowAsync(held, serverId, keys, relation);
        await ExecuteAsync(held.Connection, "PRAGMA disable_profiling");
        var operators = new List<(string Name, long Rows, double Seconds)>();
        using (var profile = JsonDocument.Parse(File.ReadAllText(profilePath)))
            CollectOperators(profile.RootElement, operators);
        foreach (var op in operators.OrderByDescending(o => o.Seconds).Take(8))
            Keep(string.Create(CultureInfo.InvariantCulture, $"  {op.Name} | {op.Rows} rows | {op.Seconds:F3} s"));

        long HotRows()
        {
            using var count = held.CreateCommand();
            count.CommandText = "SELECT count(*) FROM query_store_stats";
            return Convert.ToInt64(count.ExecuteScalar(), CultureInfo.InvariantCulture);
        }
    }

    /// <summary>
    /// #11245: the by-key text step and the whole regressions read with the per-day statements over the archive view (before) and over only the
    /// files that can hold each day (after), interleaved, <c>PM_RUNS</c> rounds. The first call and the next one are both timed. DuckDB's own caches stay warm in one process, so a fresh process costs more on both sides.
    /// Every round asserts both sides return the same texts.
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_TextFilePruning_BeforeAndAfter()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(new ServerConnection { Id = "x", ServerName = ServerName }));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        var service = new LocalDataService(_duckDb!);
        var end = DateTime.UtcNow;
        var start = end.AddHours(-168);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var plan = await service.PlanArchiveReadAsync(token, new ArchiveWindow("query_store_stats", "collection_time", baselineStart));
        var relation = plan.SourceFor("query_store_stats");

        using var held = await service.OpenConnectionAsync();
        var keys = new List<(long, DateTime)>();
        using (var cmd = held.CreateCommand())
        {
            cmd.CommandText = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
            await QueryStoreReducedSource.RunAsync(held.Connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    using var reader = await cmd.ExecuteReaderAsync(token);
                    while (await reader.ReadAsync(token))
                        if (!reader.IsDBNull(39) && !reader.IsDBNull(14) && !reader.IsDBNull(16))
                            keys.Add((reader.GetInt64(14), reader.GetDateTime(16)));
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions);
        }

        /* The regressions read's winners are the newest rows, usually one UTC day. The field read had four days, so a second key set takes eight rows
           of each of the window's four newest days from the archive view. */
        var keys4 = new List<(long, DateTime)>();
        for (var d = 0; d < 4; d++)
        {
            using var pick = held.CreateCommand();
            pick.CommandText = "SELECT collection_id, collection_time FROM v_query_store_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 LIMIT 8";
            pick.Parameters.Add(new DuckDBParameter { Value = serverId });
            pick.Parameters.Add(new DuckDBParameter { Value = end.Date.AddDays(-d - 1) });
            pick.Parameters.Add(new DuckDBParameter { Value = end.Date.AddDays(-d) });
            using var picked = await pick.ExecuteReaderAsync(token);
            while (await picked.ReadAsync(token))
                keys4.Add((picked.GetInt64(0), picked.GetDateTime(1)));
        }

        Keep($"keys {keys.Count} over {keys.Select(k => k.Item2.Date).Distinct().Count()} days, 4-day keys {keys4.Count} over {keys4.Select(k => k.Item2.Date).Distinct().Count()} days, archive files {_duckDb!.ArchiveParquetFiles("query_store_stats").Count}");
        var keySets = new[] { ("text", keys), ("text4", keys4) };
        var names = keySets.Select(k => k.Item1).Concat(["whole"])
            .SelectMany(n => new[] { $"{n} before cold", $"{n} before repeat", $"{n} after cold", $"{n} after repeat" }).ToArray();
        var times = names.ToDictionary(n => n, _ => new List<long>());
        var reference = new Dictionary<string, List<KeyValuePair<(long, DateTime), string?>>>();
        try
        {
            for (var rep = 0; rep < EnvInt("PM_RUNS", 7); rep++)
            {
                foreach (var after in rep % 2 == 0 ? new[] { false, true } : new[] { true, false })
                {
                    var side = after ? "after" : "before";
                    QueryStoreTextFiles.Enabled = after;
                    foreach (var (setName, setKeys) in keySets)
                    {
                        foreach (var phase in new[] { "cold", "repeat" })
                        {
                            Dictionary<(long CollectionId, DateTime CollectionTime), string?>? texts = null;
                            times[$"{setName} {side} {phase}"].Add(await TimeAsync(async () =>
                                texts = await LocalDataService.ReadQueryStoreTextByRowAsync(held, serverId, setKeys, relation, _duckDb)));
                            var ordered = texts!.OrderBy(kv => kv.Key.CollectionId).ThenBy(kv => kv.Key.CollectionTime)
                                .Select(kv => KeyValuePair.Create((kv.Key.CollectionId, kv.Key.CollectionTime), kv.Value)).ToList();
                            /* The first answer of the run, from either side, is the reference every other answer must equal. */
                            if (!reference.TryGetValue(setName, out var first)) reference[setName] = first = ordered;
                            Assert.Equal(first, ordered);
                        }
                    }

                    foreach (var phase in new[] { "cold", "repeat" })
                    {
                        times[$"whole {side} {phase}"].Add(await TimeAsync(async () =>
                            await service.GetQueryStoreRegressionsWithCoverageAsync(serverId, 168, 31, null, asOfUtc: end, dataStartUtc: baselineStart)));
                    }
                }
            }
        }
        finally
        {
            QueryStoreTextFiles.Enabled = true;
        }

        foreach (var name in names)
            Keep($"{name}: {Spread(times[name])}; runs {string.Join(",", times[name])}");
    }

    /* Appends one line to PM_TIMING_OUT only (no stdout), for a long report the run prints with sed. */
    private static void Note(string line)
    {
        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, line + "\n");
    }

    /// <summary>#11245: why a by-key text statement of one UTC day scans files outside its day: the same statement over the view, over the files directly, with literals and with parameters, under EXPLAIN ANALYZE.</summary>
    [Fact]
    public async Task ArchivedQueryStore_TextPushdownDiagnosis()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(new ServerConnection { Id = "x", ServerName = ServerName }));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var keys = new List<(long Id, DateTime Time)>();
        foreach (var back in new[] { 9, 6, 3, 1 })
        {
            var day = DateTime.UtcNow.Date.AddDays(-back);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT collection_id, collection_time FROM v_query_store_stats WHERE collection_time >= $1 AND collection_time < $2 AND query_id = 5 ORDER BY collection_id LIMIT 8";
            cmd.Parameters.Add(new DuckDBParameter { Value = day });
            cmd.Parameters.Add(new DuckDBParameter { Value = day.AddDays(1) });
            using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token)) keys.Add((reader.GetInt64(0), reader.GetDateTime(1)));
        }

        static string Ts(DateTime t) => "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";
        var byDay = keys.GroupBy(k => k.Time.Date).OrderBy(g => g.Key).ToList();
        var allIds = string.Join(",", keys.Select(k => k.Id));
        var head = "SELECT collection_id, collection_time, query_text FROM v_query_store_stats WHERE server_id = " + serverId;
        Note($"keys {keys.Count} over {byDay.Count} days, files {Directory.GetFiles(_archiveDir, "*.parquet").Length}, {report.ToString().Trim().Replace('\n', ' ')}");
        var variants = new (string Name, List<string> Sql)[]
        {
            ("P per-day statements (today)", byDay.Select(g => $"{head} AND collection_time >= {Ts(g.Min(k => k.Time))} AND collection_time <= {Ts(g.Max(k => k.Time))} AND collection_id IN ({string.Join(",", g.Select(k => k.Id))})").ToList()),
            ("Q one statement, one time span", [$"{head} AND collection_time >= {Ts(keys.Min(k => k.Time))} AND collection_time <= {Ts(keys.Max(k => k.Time))} AND collection_id IN ({allIds})"]),
            ("R one statement, a time range per day", [$"{head} AND ({string.Join(" OR ", byDay.Select(g => $"(collection_time >= {Ts(g.Min(k => k.Time))} AND collection_time <= {Ts(g.Max(k => k.Time))})"))}) AND collection_id IN ({allIds})"]),
            ("S one statement, ids only", [$"{head} AND collection_id IN ({allIds})"]),
            ("T one statement, key tuples", [$"{head} AND (collection_id, collection_time) IN ({string.Join(",", keys.Select(k => $"({k.Id}, {Ts(k.Time)})"))})"]),
        };
        string? expected = null;
        foreach (var (name, statements) in variants)
        {
            var ms = new List<long>();
            string answer = "";
            for (var rep = 0; rep < 3; rep++)
                ms.Add(await TimeAsync(async () =>
                {
                    var found = new SortedDictionary<long, string?>();
                    foreach (var sql in statements)
                    {
                        using var cmd = connection.CreateCommand();
                        cmd.CommandText = sql;
                        using var reader = await cmd.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token)) found[reader.GetInt64(0)] = reader.IsDBNull(2) ? null : reader.GetString(2);
                    }

                    answer = found.Count + "|" + string.Join(",", found.Select(f => f.Key + ":" + (f.Value?.Length ?? -1)));
                }));
            expected ??= answer;
            Note($"== {name}: {string.Join(", ", ms)} ms, {statements.Count} statement(s), same answer as P: {answer == expected}");
            var profilePath = Path.Combine(_tempDir, "pushdown.json").Replace('\\', '/');
            foreach (var sql in statements)
            {
                await ExecuteAsync(connection, "PRAGMA enable_profiling = 'json'");
                await ExecuteAsync(connection, $"PRAGMA profiling_output = '{profilePath}'");
                using (var cmd = connection.CreateCommand())
                {
                    cmd.CommandText = sql;
                    using var reader = await cmd.ExecuteReaderAsync(token);
                    while (await reader.ReadAsync(token)) { }
                }

                await ExecuteAsync(connection, "PRAGMA disable_profiling");
                using var profile = JsonDocument.Parse(File.ReadAllText(profilePath));
                DescribeNodes(profile.RootElement, 0);
            }
        }
    }

    private static void DescribeNodes(JsonElement node, int depth)
    {
        if (node.TryGetProperty("operator_type", out var type) && type.GetString() == "TABLE_SCAN"
            && node.TryGetProperty("extra_info", out var info) && info.ValueKind == JsonValueKind.Object && info.TryGetProperty("Function", out _))
        {
            var rows = node.TryGetProperty("operator_cardinality", out var r) ? r.GetInt64() : -1;
            var scanned = node.TryGetProperty("operator_rows_scanned", out var sc) ? sc.GetInt64() : -1;
            var seconds = node.TryGetProperty("operator_timing", out var t) ? t.GetDouble() : -1;
            var peak = node.TryGetProperty("system_peak_buffer_memory", out var pk) ? pk.GetInt64() : -1;
            Note(string.Create(CultureInfo.InvariantCulture, $"    scan out {rows}, scanned {scanned}, {seconds:F3} s cpu, peak buffer {peak}"));
        }

        if (node.TryGetProperty("children", out var children))
            foreach (var child in children.EnumerateArray())
                DescribeNodes(child, depth + 1);
    }

    /// <summary>#11245: ways to rank the newest snapshot per interval over the regressions source, alternating, on the seeded store.</summary>
    [Fact]
    public async Task ArchivedQueryStore_DedupeVariants()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        var end = DateTime.UtcNow;
        var start = end.AddHours(-168);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, token);

        const string keys = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";
        const string cols = "collection_id, collection_time, database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time, runtime_stats_interval_id, first_execution_time, replica_role";
        const string where = "WHERE server_id = $1 AND $2 IS NOT NULL AND collection_time >= $4 AND collection_time <= $3";
        var src = $"(SELECT {cols} FROM /*QSS*/v_query_store_stats {where})";
        var variants = new (string Name, string Sql)[]
        {
            ("window", $"SELECT count(*), sum(execution_count), sum(collection_id) FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY collection_time DESC, execution_count DESC) AS rn FROM {src}) WHERE rn = 1"),
            ("key count only", $"SELECT count(*) FROM (SELECT {keys} FROM {src} GROUP BY {keys})"),
            ("dup keys only", $"SELECT count(*) FROM (SELECT {keys} FROM {src} GROUP BY {keys} HAVING count(*) > 1)"),
            ("arg_max struct", $"SELECT count(*), sum(newest.execution_count), sum(newest.collection_id) FROM (SELECT arg_max({{'collection_id': collection_id, 'collection_time': collection_time, 'execution_count': execution_count, 'avg_duration_us': avg_duration_us, 'avg_cpu_time_us': avg_cpu_time_us, 'last_execution_time': last_execution_time}}, (collection_time, COALESCE(execution_count, -1))) AS newest FROM {src} GROUP BY {keys})"),
            ("dup keys then window on dups", $@"WITH s AS MATERIALIZED (SELECT * FROM {src}),
d AS (SELECT {keys} FROM s GROUP BY {keys} HAVING count(*) > 1)
SELECT count(*), sum(execution_count), sum(collection_id) FROM
(
    SELECT s.* FROM s ANTI JOIN d ON s.database_name IS NOT DISTINCT FROM d.database_name AND s.query_id IS NOT DISTINCT FROM d.query_id AND s.plan_id IS NOT DISTINCT FROM d.plan_id
        AND s.runtime_stats_interval_id IS NOT DISTINCT FROM d.runtime_stats_interval_id AND s.first_execution_time IS NOT DISTINCT FROM d.first_execution_time
        AND s.execution_type_desc IS NOT DISTINCT FROM d.execution_type_desc AND s.replica_role IS NOT DISTINCT FROM d.replica_role
    UNION ALL
    SELECT {cols} FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY collection_time DESC, execution_count DESC) AS rn FROM
        (SELECT s.* FROM s SEMI JOIN d ON s.database_name IS NOT DISTINCT FROM d.database_name AND s.query_id IS NOT DISTINCT FROM d.query_id AND s.plan_id IS NOT DISTINCT FROM d.plan_id
            AND s.runtime_stats_interval_id IS NOT DISTINCT FROM d.runtime_stats_interval_id AND s.first_execution_time IS NOT DISTINCT FROM d.first_execution_time
            AND s.execution_type_desc IS NOT DISTINCT FROM d.execution_type_desc AND s.replica_role IS NOT DISTINCT FROM d.replica_role)) WHERE rn = 1
)"),
        };

        var times = variants.ToDictionary(v => v.Name, _ => new List<long>());
        var answers = variants.ToDictionary(v => v.Name, _ => "");
        var cpus = variants.ToDictionary(v => v.Name, _ => new List<long>());
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        for (var round = 0; round < 4; round++)
        {
            foreach (var (name, sql) in variants)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = start });
                cmd.Parameters.Add(new DuckDBParameter { Value = end });
                cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
                await QueryStoreReducedSource.RunAsync(
                    connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                    async source =>
                    {
                        cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                        var cpuBefore = System.Diagnostics.Process.GetCurrentProcess().TotalProcessorTime;
                        times[name].Add(await TimeAsync(async () =>
                        {
                            using var reader = await cmd.ExecuteReaderAsync(token);
                            var parts = new List<string>();
                            while (await reader.ReadAsync(token))
                                for (var i = 0; i < reader.FieldCount; i++) parts.Add(Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture) ?? "");
                            answers[name] = string.Join("|", parts);
                        }));
                        cpus[name].Add((long)(System.Diagnostics.Process.GetCurrentProcess().TotalProcessorTime - cpuBefore).TotalMilliseconds);
                        return 0;
                    }, token, QueryStoreReducedSource.Kind.Regressions);
            }
        }

        foreach (var (name, _) in variants)
            Keep($"{name}: {Spread(times[name])}; runs {string.Join(",", times[name])}; cpu ms {string.Join(",", cpus[name])}; answer {answers[name]}");
    }

    /// <summary>The repeat-only variant of the regressions statement's leading CTEs (#11245): the window ranks only the rows of keys that more than one source row holds.</summary>
    private const string RepeatOnlyLatestCte = @"WITH source_rows AS MATERIALIZED (
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        runtime_stats_interval_id,
        first_execution_time,
        replica_role
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time <= $3
),
/* #11245: the keys that more than one source row holds. Over the derived source almost every key has one row, and the window below
   sorts every row of its input, so only the rows of these keys go through it. */
repeated_keys AS (
    SELECT database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
    FROM source_rows
    GROUP BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
    HAVING COUNT(*) > 1
),
latest AS (
    /* LOAD-BEARING (correctness, not just perf) - #1841. Keep the LATEST cumulative snapshot per
       interval before aggregating; see the file header for why this read is the most exposed to it. Every outcome is
       kept (#6268): the Regular cost below and the Aborted and Exception counts are separate FILTERs over this set.
       #7875: ONE dedupe over the whole span, baseline start to window end. Two arms, each deduping inside its own
       collection_time range, kept an interval that has a snapshot on each side of the window start as the latest of the
       baseline AND the latest of the recent window, counting its executions in both. The interval's latest snapshot is
       now assigned to one side by its last_execution_time, the line Darling's read splits on (#6750).
       #11245: a key held once is its own latest row (rn 1). A key held more than once is ranked by the window, with the
       original order. The join to the repeated keys treats NULL as equal (a key column can be NULL), as the PARTITION BY does. */
    SELECT
        s.collection_id,
        s.collection_time,
        s.database_name,
        s.query_id,
        s.plan_id,
        s.execution_type_desc,
        s.execution_count,
        s.avg_duration_us,
        s.avg_cpu_time_us,
        s.last_execution_time,
        CAST(1 AS BIGINT) AS rn
    FROM source_rows AS s
    ANTI JOIN repeated_keys AS r
        ON  s.database_name IS NOT DISTINCT FROM r.database_name
        AND s.query_id IS NOT DISTINCT FROM r.query_id
        AND s.plan_id IS NOT DISTINCT FROM r.plan_id
        AND s.runtime_stats_interval_id IS NOT DISTINCT FROM r.runtime_stats_interval_id
        AND s.first_execution_time IS NOT DISTINCT FROM r.first_execution_time
        AND s.execution_type_desc IS NOT DISTINCT FROM r.execution_type_desc
        AND s.replica_role IS NOT DISTINCT FROM r.replica_role
    UNION ALL
    SELECT
        collection_id,
        collection_time,
        database_name,
        query_id,
        plan_id,
        execution_type_desc,
        execution_count,
        avg_duration_us,
        avg_cpu_time_us,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM
    (
        SELECT s.*
        FROM source_rows AS s
        SEMI JOIN repeated_keys AS r
            ON  s.database_name IS NOT DISTINCT FROM r.database_name
            AND s.query_id IS NOT DISTINCT FROM r.query_id
            AND s.plan_id IS NOT DISTINCT FROM r.plan_id
            AND s.runtime_stats_interval_id IS NOT DISTINCT FROM r.runtime_stats_interval_id
            AND s.first_execution_time IS NOT DISTINCT FROM r.first_execution_time
            AND s.execution_type_desc IS NOT DISTINCT FROM r.execution_type_desc
            AND s.replica_role IS NOT DISTINCT FROM r.replica_role
    ) AS repeated_rows
),
";

    /// <summary>
    /// #11245: the regressions statement with the window over every row (today) against the window over the rows of repeated keys only, over the
    /// derived source, interleaved: the statement alone, <c>PM_RUNS</c> rounds (default 7), the order alternating each round, and which one runs first in the
    /// process set by <c>PM_QS_FIRST</c> (<c>old</c> or <c>new</c>), so the cold run of each can be had from one process each. Seed repeats with
    /// <c>PM_QS_REPEAT_PCT</c> (4 puts about 8 percent of the rows in a repeated key). <c>PM_QS_DELETE=1</c> removes a kept store at the end. Each
    /// round checks that both answer the same rows.
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_RepeatOnlyWindow()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        var end = DateTime.UtcNow;
        var start = end.AddHours(-168);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, token);

        async Task<(long Ms, string Answer)> RunAsync(string sql)
        {
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(token);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = start });
            cmd.Parameters.Add(new DuckDBParameter { Value = end });
            cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
            var result = (Ms: 0L, Answer: "");
            await QueryStoreReducedSource.RunAsync(
                connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    var parts = new List<string>();
                    result.Ms = await TimeAsync(async () =>
                    {
                        using var reader = await cmd.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token))
                            for (var i = 0; i < reader.FieldCount; i++) parts.Add(Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture) ?? "");
                    });
                    result.Answer = string.Join("|", parts);
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions);
            return result;
        }

        const string keys = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";
        var shape = await RunAsync($"SELECT count(*) AS rows_in_window, coalesce(sum(n) FILTER (WHERE n > 1), 0) AS rows_in_repeated_keys, count(*) FILTER (WHERE n = 2) AS keys_with_2, count(*) FILTER (WHERE n = 3) AS keys_with_3, count(*) FILTER (WHERE n > 3) AS keys_with_more FROM (SELECT count(*) AS n FROM /*QSS*/v_query_store_stats WHERE server_id = $1 AND $2 IS NOT NULL AND collection_time >= $4 AND collection_time <= $3 GROUP BY {keys}) WHERE $5 IS NOT NULL");
        Keep("source shape (keys: rows in keys with n copies): " + shape.Answer);

        /* Today's statement, and the same statement with its latest CTE replaced by the repeat-only window (a variant, not the shipped read). */
        var oldSql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
        var cut = oldSql.IndexOf("deduped_baseline AS (", StringComparison.Ordinal);
        var head = oldSql.IndexOf("WITH latest AS (", StringComparison.Ordinal);
        Assert.True(head >= 0 && cut > head);
        var newSql = oldSql[..head] + RepeatOnlyLatestCte + oldSql[cut..];
        var oldMs = new List<long>(); var newMs = new List<long>();
        var newFirst = Environment.GetEnvironmentVariable("PM_QS_FIRST") == "new";
        for (var round = 0; round < EnvInt("PM_RUNS", 7); round++)
        {
            var oldBefore = (round % 2 == 0) != newFirst;
            (long Ms, string Answer) o, n;
            if (oldBefore) { o = await RunAsync(oldSql); n = await RunAsync(newSql); }
            else { n = await RunAsync(newSql); o = await RunAsync(oldSql); }
            Assert.Equal(o.Answer, n.Answer);
            oldMs.Add(o.Ms); newMs.Add(n.Ms);
        }

        Keep($"regressions statement, window over every row (today), first process run {(newFirst ? "second" : "first")}: run 1 {oldMs[0]} ms; later runs {Spread(oldMs.Skip(1).ToList())}; runs {string.Join(",", oldMs)}");
        Keep($"regressions statement, window over repeated keys only, first process run {(newFirst ? "first" : "second")}: run 1 {newMs[0]} ms; later runs {Spread(newMs.Skip(1).ToList())}; runs {string.Join(",", newMs)}");

        if (Environment.GetEnvironmentVariable("PM_QS_DELETE") == "1" && !string.IsNullOrEmpty(_keepDir))
        {
            _duckDb.Dispose();
            _duckDb = null;
            Directory.Delete(_keepDir, recursive: true);
        }
    }

    private static string Median(IReadOnlyList<long> ms) => ms.OrderBy(m => m).ElementAt(ms.Count / 2).ToString(CultureInfo.InvariantCulture);

    /// <summary>"median ms (min-max, n runs)" of a list of timings.</summary>
    private static string Spread(IReadOnlyList<long> ms) =>
        string.Create(CultureInfo.InvariantCulture, $"{Median(ms)} ms (range {ms.Min()}-{ms.Max()}, {ms.Count} runs)");

    /* One printed line of the report. The build machine's runner shows only lines that start with "KEEP: ", so the lines are also appended to PM_TIMING_OUT. */
    private static void Keep(string line)
    {
        Console.WriteLine("KEEP: " + line);
        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, "KEEP: " + line + "\n");
    }

    private static long Time(Action work)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        work();
        return (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds;
    }

    private static async Task<long> TimeAsync(Func<Task> work)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        await work();
        return (long)System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds;
    }

    /// <summary>
    /// #11245: the statement, the read, the tool call and the cost read, alternating the old read and the new one on one seeded store
    /// (PM_QS_ROUNDS rounds, default 3), the rebuild cost of the derived files, and the reads while no derived file is built. "Old" is the
    /// statement the read ran before the change (over the raw archive view) and, for the whole read, the read with the derived folder moved
    /// aside, which reads every archived source raw. Every number is printed as a KEEP: line. It asserts that the old and the new read
    /// answer with the same rows, so a faster wrong answer fails.
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_OldAndNewAlternated_AndTheRebuildCost()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var rounds = EnvInt("PM_QS_ROUNDS", 3);
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]); /* a kept store dir keeps its config, which already holds the server */
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await EnsureCostRegressionFileAsync(serverId, report);
        var service = new LocalDataService(_duckDb!);
        const int hoursBack = 168;

        var folder = QueryStoreDerivedFiles.FolderFor(_duckDb!.ArchivePath);
        var aside = folder + "_aside";
        if (Directory.Exists(aside)) Directory.Delete(aside, recursive: true);
        if (Directory.Exists(folder)) Directory.Delete(folder, recursive: true);
        var sources = QueryStoreDerivedFiles.SourceFiles(_duckDb.ArchivePath);
        var sourceBytes = sources.Sum(s => new FileInfo(s).Length);
        Keep(string.Create(CultureInfo.InvariantCulture, $"store: {sources.Count} archive sources, {sourceBytes / 1024 / 1024} MB, rows per collection {EnvInt("PM_QS_ROWS", 3000)}, days {EnvInt("PM_QS_DAYS", 10)}"));

        /* ---- 3. The rebuild cost: each source built as v4 (a row per type) and as v3 (Regular only), alternating, twice. ---- */
        var scratch = Path.Combine(_tempDir, "build_scratch");
        Directory.CreateDirectory(scratch);
        var v4Total = new long[2];
        var v3Total = new long[2];
        foreach (var source in sources)
        {
            var v4 = new List<long>();
            var v3 = new List<long>();
            long v4Bytes = 0, v3Bytes = 0;
            for (var round = 0; round < 2; round++)
            {
                v4.Add(BuildOnce(source, Path.Combine(scratch, "v4.parquet"), allTypes: true, out v4Bytes));
                v3.Add(BuildOnce(source, Path.Combine(scratch, "v3.parquet"), allTypes: false, out v3Bytes));
            }

            v4Total[0] += v4[0]; v4Total[1] += v4[1];
            v3Total[0] += v3[0]; v3Total[1] += v3[1];
            Keep(string.Create(CultureInfo.InvariantCulture,
                $"build {Path.GetFileName(source)} ({new FileInfo(source).Length / 1024 / 1024} MB): v4 {v4[0]}/{v4[1]} ms ({v4Bytes / 1024} KB), v3 {v3[0]}/{v3[1]} ms ({v3Bytes / 1024} KB)"));
        }

        Keep(string.Create(CultureInfo.InvariantCulture, $"build total of the per-source builds, round 1/round 2: v4 {v4Total[0]}/{v4Total[1]} ms, v3 {v3Total[0]}/{v3Total[1]} ms"));

        /* The real pass over the archive (the production path, one source at a time under the shared limiter): builds every v4 file. */
        QueryStoreDerivedFiles.ReconcileResult reconciled = default;
        var reconcileMs = await TimeAsync(async () => reconciled = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb.ArchivePath, logger: null, token));
        var derivedBytes = Directory.GetFiles(folder).Sum(f => new FileInfo(f).Length);
        Keep(string.Create(CultureInfo.InvariantCulture, $"reconcile pass over the whole archive (v4, builds {reconciled.Built}, failed {reconciled.Failed}): {reconcileMs} ms, derived files {derivedBytes / 1024} KB"));
        var again = new QueryStoreDerivedFiles.ReconcileResult();
        var secondMs = await TimeAsync(async () => again = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb.ArchivePath, logger: null, token));
        Keep($"reconcile pass when every file is built: {secondMs} ms, built {again.Built}");

        /* ---- 2 and 4. Old and new, alternating. ---- */
        var end = DateTime.UtcNow;
        var start = end.AddHours(-hoursBack);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var floor = await service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStart, end);
        var dataStart = McpQueryTools.EffectiveWindowStart(floor, baselineStart);
        var dropped = (await service.GetDroppedDatabasesAsync(serverId, asOfUtc: null, windowStartUtc: baselineStart))?.ToList();
        LiveQueryStorePlanFetch instant = (_, _, _) => Task.FromResult(new LiveQueryStorePlans(
            new Dictionary<(string DatabaseName, long PlanId), string>(), new Dictionary<string, string>()));
        var costNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

        var oldStatement = new List<long>(); var newStatement = new List<long>(); var newRunAsync = new List<long>();
        var fallbackRead = new List<long>(); var builtRead = new List<long>();
        var fallbackTool = new List<long>(); var builtTool = new List<long>();
        var fallbackCost = new List<long>(); var builtCost = new List<long>();
        string? readAnswer = null; string? costAnswer = null; string? toolAnswer = null;

        void Aside() => Directory.Move(folder, aside);
        void Restore() => Directory.Move(aside, folder);

        async Task<string> ReadOnceAsync(List<long> into)
        {
            var result = (Rows: new List<QueryStoreRegressionRow>(), HasBaseline: false, HasRecent: false);
            into.Add(await TimeAsync(async () => result = await service.GetQueryStoreRegressionsWithCoverageAsync(
                serverId, hoursBack, 31, null, asOfUtc: end, excludedDatabases: dropped, dataStartUtc: dataStart)));
            return AnswerOf(Math.Max(result.Rows[0].TotalCount, result.Rows.Count), result.Rows.Take(30).Select(r => (r.DatabaseName, r.QueryId)));
        }

        async Task<string> ToolOnceAsync(List<long> into)
        {
            var json = "";
            into.Add(await TimeAsync(async () => json = await McpQueryTools.GetQueryStoreRegressionsAsync(service, serverManager, ServerName, hoursBack, null, 30, false, null,
                McpDataDetail.Full, instant, TimeSpan.FromSeconds(3))));
            return Answer(json);
        }

        async Task<string> CostOnceAsync(List<long> into)
        {
            var collector = new DuckDbFactCollector(_duckDb!);
            var context = new PerformanceMonitor.Analysis.AnalysisContext
            {
                ServerId = serverId, ServerName = ServerName, TimeRangeStart = costNow.AddHours(-48), TimeRangeEnd = costNow,
            };
            var plan = await _duckDb!.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14), token);
            List<DuckDbFactCollector.PlanRegressionCandidate> rows = [];
            into.Add(await TimeAsync(async () => rows = (await collector.ReadPlanRegressionCostAsync(context, plan)).Candidates));
            return string.Create(CultureInfo.InvariantCulture, $"{rows.Count}|{string.Join(",", rows.Select(r => $"{r.DatabaseName}:{r.QueryId}:{r.LatestCpu:F0}:{r.BestCpu:F0}"))}");
        }

        async Task<long[]> StatementAsync(bool derived)
        {
            var sql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            using var readLock = _duckDb!.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(token);
            using var cmd = connection.CreateCommand();
            void Params(DuckDBCommand c)
            {
                c.Parameters.Add(new DuckDBParameter { Value = serverId });
                c.Parameters.Add(new DuckDBParameter { Value = start });
                c.Parameters.Add(new DuckDBParameter { Value = end });
                c.Parameters.Add(new DuckDBParameter { Value = baselineStart });
                c.Parameters.Add(new DuckDBParameter { Value = 31 });
            }

            if (!derived)
            {
                cmd.CommandText = LocalDataService.SwapArchiveView(sql, "query_store_stats", "v_query_store_stats");
                Params(cmd);
                var ms = await TimeAsync(async () =>
                {
                    using var reader = await cmd.ExecuteReaderAsync(token);
                    while (await reader.ReadAsync(token)) { }
                });
                return [ms, ms];
            }

            cmd.CommandText = sql;
            Params(cmd);
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, token);
            long inner = 0;
            var total = await TimeAsync(async () => await QueryStoreReducedSource.RunAsync(
                connection, _duckDb, plan, serverId, [new QueryStoreReducedSource.Window(baselineStart, end)],
                async source =>
                {
                    cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                    inner = await TimeAsync(async () =>
                    {
                        using var reader = await cmd.ExecuteReaderAsync(token);
                        while (await reader.ReadAsync(token)) { }
                    });
                    return 0;
                }, token, QueryStoreReducedSource.Kind.Regressions));
            return [inner, total];
        }

        /* One warm-up of each, so the first round does not carry the operating system's cold file cache. */
        await StatementAsync(false); await StatementAsync(true);
        Aside(); try { await ReadOnceAsync([]); await CostOnceAsync([]); } finally { Restore(); }
        await ReadOnceAsync([]); await CostOnceAsync([]);

        for (var round = 0; round < rounds; round++)
        {
            oldStatement.Add((await StatementAsync(false))[0]);
            var n = await StatementAsync(true);
            newStatement.Add(n[0]); newRunAsync.Add(n[1]);

            Aside();
            try
            {
                var a = await ReadOnceAsync(fallbackRead);
                var t = await ToolOnceAsync(fallbackTool);
                var c = await CostOnceAsync(fallbackCost);
                readAnswer ??= a; toolAnswer ??= t; costAnswer ??= c;
                Assert.Equal(readAnswer, a); Assert.Equal(toolAnswer, t); Assert.Equal(costAnswer, c);
            }
            finally { Restore(); }

            var a2 = await ReadOnceAsync(builtRead);
            var t2 = await ToolOnceAsync(builtTool);
            var c2 = await CostOnceAsync(builtCost);
            Assert.Equal(readAnswer, a2); Assert.Equal(toolAnswer, t2); Assert.Equal(costAnswer, c2);
        }

        Assert.False(readAnswer!.StartsWith("0|", StringComparison.Ordinal), "the seed produced no regression: " + readAnswer);
        Assert.False(costAnswer!.StartsWith("0|", StringComparison.Ordinal), "the seed produced no plan regression candidate: " + costAnswer);
        Keep(string.Create(CultureInfo.InvariantCulture, $"answers: regressions read {readAnswer.Split('|')[0]} rows counted, cost read {costAnswer.Split('|')[0]} candidates, identical on every round with and without the v4 files"));
        Keep("statement alone, old (raw archive view): " + Spread(oldStatement) + "; runs " + string.Join(",", oldStatement));
        Keep("statement alone, new (derived files, statement only): " + Spread(newStatement) + "; runs " + string.Join(",", newStatement));
        Keep("statement with its source build, new: " + Spread(newRunAsync) + "; runs " + string.Join(",", newRunAsync));
        Keep("regressions read, no v4 file (raw fallback): " + Spread(fallbackRead) + "; runs " + string.Join(",", fallbackRead));
        Keep("regressions read, every v4 file built: " + Spread(builtRead) + "; runs " + string.Join(",", builtRead));
        Keep("tool call without the live fetch, no v4 file: " + Spread(fallbackTool) + "; runs " + string.Join(",", fallbackTool));
        Keep("tool call without the live fetch, every v4 file built: " + Spread(builtTool) + "; runs " + string.Join(",", builtTool));
        Keep("plan-regression cost read, no v4 file (raw fallback): " + Spread(fallbackCost) + "; runs " + string.Join(",", fallbackCost));
        Keep("plan-regression cost read, every v4 file built: " + Spread(builtCost) + "; runs " + string.Join(",", builtCost));
    }

    /// <summary>
    /// #11388: the startup pass on a store whose derived files are missing, as after a format change. Per round: the two reads a Query Store
    /// open runs (the regressions read and the plan-regression cost read) with no derived file, which is what dev does until the hourly pass; the
    /// startup pass itself (<see cref="ArchiveService.ReconcileQueryStoreDerivedFilesAtStartupAsync"/>); the same reads after it; and the same reads
    /// started while the pass runs, which is the worst a user's first open can meet. Every number is a KEEP: line (PM_QS_ROUNDS rounds, default 3).
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_StartupPass_AndTheFirstReadsWithAndWithoutIt()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var rounds = EnvInt("PM_QS_ROUNDS", 3);
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await EnsureCostRegressionFileAsync(serverId, report);
        var service = new LocalDataService(_duckDb!);
        var archive = new ArchiveService(_duckDb!, _duckDb!.ArchivePath);
        const int hoursBack = 168;
        var folder = QueryStoreDerivedFiles.FolderFor(_duckDb.ArchivePath);
        var end = DateTime.UtcNow;
        var baselineStart = end.AddHours(-hoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
        var floor = await service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStart, end);
        var dataStart = McpQueryTools.EffectiveWindowStart(floor, baselineStart);
        var dropped = (await service.GetDroppedDatabasesAsync(serverId, asOfUtc: null, windowStartUtc: baselineStart))?.ToList();
        var costNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

        async Task<(long RegressionsMs, long CostMs, int Candidates)> FirstReadsAsync()
        {
            var regressions = await TimeAsync(async () => await service.GetQueryStoreRegressionsWithCoverageAsync(
                serverId, hoursBack, 31, null, asOfUtc: end, excludedDatabases: dropped, dataStartUtc: dataStart));
            var collector = new DuckDbFactCollector(_duckDb!);
            var context = new PerformanceMonitor.Analysis.AnalysisContext
            {
                ServerId = serverId, ServerName = ServerName, TimeRangeStart = costNow.AddHours(-48), TimeRangeEnd = costNow,
            };
            var plan = await _duckDb!.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14), token);
            var candidates = 0;
            var cost = await TimeAsync(async () => candidates = (await collector.ReadPlanRegressionCostAsync(context, plan)).Candidates.Count);
            return (regressions, cost, candidates);
        }

        void DropDerivedFiles()
        {
            if (Directory.Exists(folder)) Directory.Delete(folder, recursive: true);
        }

        DropDerivedFiles();
        await FirstReadsAsync();
        var withoutRegressions = new List<long>(); var withoutCost = new List<long>(); var passMs = new List<long>();
        var afterRegressions = new List<long>(); var afterCost = new List<long>();
        var duringRegressions = new List<long>(); var duringCost = new List<long>(); var duringPassMs = new List<long>();
        var candidatesSeen = new HashSet<int>();
        for (var round = 0; round < rounds; round++)
        {
            DropDerivedFiles();
            var without = await FirstReadsAsync();
            withoutRegressions.Add(without.RegressionsMs); withoutCost.Add(without.CostMs); candidatesSeen.Add(without.Candidates);

            var ran = false;
            passMs.Add(await TimeAsync(async () => ran = await archive.ReconcileQueryStoreDerivedFilesAtStartupAsync(token)));
            Assert.True(ran);
            var after = await FirstReadsAsync();
            afterRegressions.Add(after.RegressionsMs); afterCost.Add(after.CostMs); candidatesSeen.Add(after.Candidates);

            DropDerivedFiles();
            var pass = Task.Run(() => TimeAsync(async () => await archive.ReconcileQueryStoreDerivedFilesAtStartupAsync(token)), token);
            var during = await FirstReadsAsync();
            duringRegressions.Add(during.RegressionsMs); duringCost.Add(during.CostMs); candidatesSeen.Add(during.Candidates);
            duringPassMs.Add(await pass);
        }

        Assert.Single(candidatesSeen);
        Assert.True(candidatesSeen.Single() > 0, "the seed produced no plan regression candidate");
        Keep($"cost read answered {candidatesSeen.Single()} candidates in every round, with no file, after the pass and during it");
        Keep("startup pass over the archive (nothing built before): " + Spread(passMs) + "; runs " + string.Join(",", passMs));
        Keep("startup pass while the two reads run: " + Spread(duringPassMs) + "; runs " + string.Join(",", duringPassMs));
        Keep("regressions read, no derived file (dev until the hourly pass): " + Spread(withoutRegressions) + "; runs " + string.Join(",", withoutRegressions));
        Keep("regressions read, after the startup pass: " + Spread(afterRegressions) + "; runs " + string.Join(",", afterRegressions));
        Keep("regressions read, started while the pass runs: " + Spread(duringRegressions) + "; runs " + string.Join(",", duringRegressions));
        Keep("cost read, no derived file (dev until the hourly pass): " + Spread(withoutCost) + "; runs " + string.Join(",", withoutCost));
        Keep("cost read, after the startup pass: " + Spread(afterCost) + "; runs " + string.Join(",", afterCost));
        Keep("cost read, started while the pass runs: " + Spread(duringCost) + "; runs " + string.Join(",", duringCost));
    }

    /// <summary>One build of a source's derived rows to <paramref name="output"/>, on a private connection with the build's pragma, as
    /// <c>QueryStoreDerivedFiles.Build</c> does. The source's columns are the seed's, which are all the columns the derived file reads.</summary>
    private long BuildOnce(string source, string output, bool allTypes, out long outputBytes)
    {
        if (File.Exists(output)) File.Delete(output);
        var spill = Path.Combine(_tempDir, "duckdb_tmp");
        Directory.CreateDirectory(spill);
        var path = DuckDbInitializer.EscapeSqlPath(source.Replace("\\", "/"));
        var sql = $"COPY ({QueryStoreIntervalNewestSql.AggregateSql($"(SELECT * FROM read_parquet('{path}'))", allTypes)}\nORDER BY server_id, database_name, collection_time) " +
                  $"TO '{DuckDbInitializer.EscapeSqlPath(output.Replace("\\", "/"))}' ({ParquetCompaction.BuildArchiveCopyOptions(QueryStoreDerivedFiles.RowGroupSize)})";
        var ms = Time(() =>
        {
            using var con = new DuckDBConnection("DataSource=:memory:");
            con.Open();
            using (var pragma = con.CreateCommand())
            {
                pragma.CommandText = ParquetCompaction.BuildPragma("1GB", 1, spill.Replace("\\", "/"));
                pragma.ExecuteNonQuery();
            }

            using var cmd = con.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        });
        outputBytes = new FileInfo(output).Length;
        return ms;
    }

    private static void CollectOperators(JsonElement node, List<(string Name, long Rows, double Seconds)> into)
    {
        if (node.TryGetProperty("operator_timing", out var timing) && node.TryGetProperty("operator_type", out var type))
        {
            var name = type.GetString() ?? "?";
            if (node.TryGetProperty("extra_info", out var info) && info.ValueKind == JsonValueKind.Object)
            {
                if (info.TryGetProperty("Function", out var function)) name += " " + function;
                else if (info.TryGetProperty("Table", out var table)) name += " " + table;
            }

            into.Add((name, node.TryGetProperty("operator_cardinality", out var rows) ? rows.GetInt64() : 0, timing.GetDouble()));
        }

        if (node.TryGetProperty("children", out var children))
            foreach (var child in children.EnumerateArray())
                CollectOperators(child, into);
    }

    /// <summary>The count and the shown rows of one answer as one string, so two answers compare in one assert.</summary>
    private static string AnswerOf(long count, IEnumerable<(string Database, long QueryId)> rows) =>
        string.Create(CultureInfo.InvariantCulture, $"{count}|{string.Join(",", rows.Select(r => $"{r.Database}:{r.QueryId}"))}");

    private static string Answer(string json)
    {
        var root = JsonDocument.Parse(json).RootElement;
        return AnswerOf(root.GetProperty("regression_count").GetInt64(),
            root.GetProperty("regressions").EnumerateArray().Select(r => (r.GetProperty("database_name").GetString() ?? "", r.GetProperty("query_id").GetInt64())));
    }

    private static string Between(string text, string after, string before)
    {
        var i = text.IndexOf(after, StringComparison.Ordinal);
        if (i < 0) return "?";
        i += after.Length;
        var j = text.IndexOf(before, i, StringComparison.Ordinal);
        return j < 0 ? "?" : text[i..j];
    }
    /// <summary>
    /// #11245: the recent-plan pick, the statement as it ran over <c>v_query_store_stats</c> (old) against the read over the derived files (new),
    /// interleaved <c>PM_RUNS</c> times (default 7), on the seeded store with its derived files built. Every run checks that both answer the same
    /// plans. The window floor and the regressions read, which this change leaves as they are, are timed beside them.
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_RecentPlansOldAgainstNew()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        Keep(string.Create(CultureInfo.InvariantCulture, $"store: rows per collection {EnvInt("PM_QS_ROWS", 3000)}, days {EnvInt("PM_QS_DAYS", 10)}, hot hours {EnvInt("PM_QS_HOT_HOURS", 0)}, {report.ToString().Trim()}"));

        var service = new LocalDataService(_duckDb!);
        const int hoursBack = 168;
        var windowEnd = DateTime.UtcNow;
        var baselineStart = windowEnd.AddHours(-hoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
        var floorMs = new List<long>();
        var readMs = new List<long>();
        var oldMs = new List<long>();
        var newMs = new List<long>();
        List<QueryStoreRegressionRow> rows = [];
        DateTime? floor = null;
        for (var rep = 0; rep < EnvInt("PM_RUNS", 7); rep++)
        {
            floorMs.Add(await TimeAsync(async () => floor = await service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStart, windowEnd)));
            readMs.Add(await TimeAsync(async () => (rows, _, _) = await service.GetQueryStoreRegressionsWithCoverageAsync(
                serverId, hoursBack, 31, null, asOfUtc: windowEnd, dataStartUtc: McpQueryTools.EffectiveWindowStart(floor, baselineStart))));
            var groups = rows.Take(30).Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList();
            Dictionary<(string, long), long> oldPlans = [];
            Dictionary<(string, long), long> newPlans = [];
            var oldFirst = rep % 2 == 0;
            for (var turn = 0; turn < 2; turn++)
            {
                if ((turn == 0) == oldFirst)
                    oldMs.Add(await TimeAsync(async () => oldPlans = await OldRecentPlansAsync(serverId, groups, hoursBack, windowEnd)));
                else
                    newMs.Add(await TimeAsync(async () => newPlans = (await service.GetQueryStoreRecentPlansAsync(serverId, groups, hoursBack, windowEnd))
                        .ToDictionary(kv => (kv.Key.DatabaseName, kv.Key.QueryId), kv => kv.Value.PlanId)));
            }

            Assert.NotEmpty(oldPlans);
            Assert.Equal(oldPlans.OrderBy(kv => kv.Key).ToList(), newPlans.OrderBy(kv => kv.Key).ToList());
        }

        string Stat(List<long> v) { var o = v.OrderBy(x => x).ToList(); return $"median {o[o.Count / 2]} ms, range {o[0]}-{o[^1]} ({string.Join(", ", v)})"; }
        Keep("window floor (unchanged): " + Stat(floorMs));
        Keep("regressions read (unchanged): " + Stat(readMs));
        Keep("recent plans OLD: " + Stat(oldMs));
        Keep("recent plans NEW: " + Stat(newMs));
    }

    /// <summary>
    /// #11245 part 2: what the first Query Store read after a process start pays for the archive's bounds. Per run, on a fresh in-memory
    /// connection each (so no footer is cached): the per-file bounds statements the read ran before (<c>min_let</c> and <c>max_let</c> scanned for
    /// their NULLs), the same bounds from the row-group statistics in one statement, the footers alone, and the archive span statement. Then
    /// the real calls with the derived files' write times moved on (which drops the kept bounds) and the span cache dropped: the span read and
    /// the recent-plan read, cold and repeated. The statement variants answer the same bounds on every run. <c>PM_RUNS</c> runs (default 7).
    /// </summary>
    [Fact]
    public async Task ArchivedQueryStore_ColdBoundsAndSpan()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");
        var token = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        var freshConfig = Path.Combine(Path.GetTempPath(), "LiteTestsCfg_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(freshConfig);
        var serverManager = new ServerManager(freshConfig);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedArchiveAsync(serverId, EnvInt("PM_QS_DAYS", 10), EnvInt("PM_QS_ROWS", 3000), report);
        await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, token);
        var folder = QueryStoreDerivedFiles.FolderFor(_duckDb.ArchivePath);
        var derived = Directory.GetFiles(folder, "*.parquet").Select(f => f.Replace('\\', '/')).OrderBy(f => f, StringComparer.Ordinal).ToList();
        var rawGlobs = _duckDb.ArchiveParquetGlobs("query_store_stats");
        Keep(string.Create(CultureInfo.InvariantCulture, $"store: {derived.Count} derived files, {_duckDb.ArchiveParquetFileCount("query_store_stats")} raw files, rows per collection {EnvInt("PM_QS_ROWS", 3000)}"));
        string Paths(IEnumerable<string> files) => "[" + string.Join(", ", files.Select(f => $"'{DuckDbInitializer.EscapeSqlPath(f)}'")) + "]";

        const string OldBounds = "SELECT min(first_ct), max(collection_time), min(min_let), coalesce(bool_or(min_let IS NULL), false), max(max_let), coalesce(bool_or(max_let IS NULL), false)";
        string StatsSql() => $@"SELECT file_name, path_in_schema, min(TRY_CAST(stats_min_value AS TIMESTAMP)), max(TRY_CAST(stats_max_value AS TIMESTAMP)),
    coalesce(sum(stats_null_count), 0), count(*) FILTER (WHERE (TRY_CAST(stats_min_value AS TIMESTAMP) IS NULL OR TRY_CAST(stats_max_value AS TIMESTAMP) IS NULL OR stats_null_count IS NULL) AND coalesce(stats_null_count, 0) < num_values)
FROM parquet_metadata({Paths(derived)}) WHERE path_in_schema IN ('first_ct', 'collection_time', 'min_let', 'max_let') GROUP BY file_name, path_in_schema ORDER BY file_name, path_in_schema";

        DuckDBConnection Cold()
        {
            var con = new DuckDBConnection("DataSource=:memory:");
            con.Open();
            return con;
        }

        string Answer(DuckDBConnection con, string sql)
        {
            using var cmd = con.CreateCommand();
            cmd.CommandText = sql;
            using var reader = cmd.ExecuteReader();
            var text = new StringBuilder();
            while (reader.Read())
            {
                for (var i = 0; i < reader.FieldCount; i++) text.Append(reader.IsDBNull(i) ? "~" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)).Append('|');
                text.Append('\n');
            }

            return text.ToString();
        }

        /* What the probe shows: a statistic's text, and the columns the footer holds. */
        using (var probe = Cold())
        {
            foreach (var line in Answer(probe, $"SELECT path_in_schema, type, stats_min_value, stats_max_value, stats_null_count, num_values FROM parquet_metadata('{DuckDbInitializer.EscapeSqlPath(derived[0])}') WHERE row_group_id = 0 AND path_in_schema IN ('first_ct', 'collection_time', 'min_let', 'max_let')")
                .Split('\n', StringSplitOptions.RemoveEmptyEntries))
                Keep("probe: " + line);
        }

        var perFileFirst = new List<long>();
        var oldMs = new List<long>(); var statsMs = new List<long>(); var footerMs = new List<long>(); var spanMs = new List<long>();
        var scanOneMs = new List<long>(); var spanStatsMs = new List<long>();
        var runs = EnvInt("PM_RUNS", 7);
        for (var run = 0; run < runs; run++)
        {
            var order = new[] { "old", "stats", "footers", "span", "scan1", "spanstats" };
            if (run % 2 == 1) Array.Reverse(order);
            var oldAnswer = ""; var statsAnswer = ""; var scanOneAnswer = ""; var spanScanAnswer = ""; var spanStatsAnswer = "";
            foreach (var variant in order)
            {
                using var con = Cold();
                switch (variant)
                {
                    case "old":
                        oldMs.Add(Time(() =>
                        {
                            var all = new StringBuilder();
                            foreach (var file in derived)
                            {
                                var one = Time(() => all.Append(Answer(con, $"{OldBounds} FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(file)}')")));
                                if (run == 0) perFileFirst.Add(one);
                            }

                            oldAnswer = all.ToString();
                        }));
                        break;
                    case "stats":
                        statsMs.Add(Time(() => statsAnswer = Answer(con, StatsSql())));
                        break;
                    case "footers":
                        footerMs.Add(Time(() => Answer(con, $"SELECT count(*) FROM parquet_metadata({Paths(derived)})")));
                        break;
                    case "scan1":
                        scanOneMs.Add(Time(() => scanOneAnswer = Answer(con, $"SELECT min(first_ct), max(collection_time), min(min_let), coalesce(bool_or(min_let IS NULL), false), max(max_let), coalesce(bool_or(max_let IS NULL), false) FROM read_parquet({Paths(derived)}, filename=true) GROUP BY filename ORDER BY filename")));
                        break;
                    case "spanstats":
                        spanStatsMs.Add(Time(() => spanStatsAnswer = Answer(con, $"SELECT min(TRY_CAST(stats_min_value AS TIMESTAMP)), max(TRY_CAST(stats_max_value AS TIMESTAMP)), 0 FROM parquet_metadata({DuckDbInitializer.ParquetSourceSql(rawGlobs)}) WHERE path_in_schema = 'collection_time'")));
                        break;
                    default:
                        spanMs.Add(Time(() => spanScanAnswer = Answer(con, $"SELECT MIN(collection_time), MAX(collection_time) FROM read_parquet({DuckDbInitializer.ParquetSourceSql(rawGlobs)}, union_by_name=true)")));
                        break;
                }
            }

            Assert.Equal(oldAnswer, scanOneAnswer);
            Assert.StartsWith(spanScanAnswer.TrimEnd('|', '\n'), spanStatsAnswer);
            /* The statistics hold the same bounds as the scan: the lowest and highest values, and a NULL count that is nonzero exactly when a NULL exists. */
            var scanned = oldAnswer.Split('\n', StringSplitOptions.RemoveEmptyEntries);
            var stated = statsAnswer.Split('\n', StringSplitOptions.RemoveEmptyEntries)
                .Select(l => l.Split('|')).GroupBy(f => f[0], StringComparer.OrdinalIgnoreCase)
                .OrderBy(g => g.Key, StringComparer.Ordinal).Select(g => g.ToDictionary(f => f[1])).ToList();
            Assert.Equal(derived.Count, scanned.Length);
            Assert.Equal(derived.Count, stated.Count);
            for (var i = 0; i < scanned.Length; i++)
            {
                var f = scanned[i].Split('|');
                Assert.Equal(f[0], stated[i]["first_ct"][2]);
                Assert.Equal(f[1], stated[i]["collection_time"][3]);
                Assert.Equal(f[2], stated[i]["min_let"][2]);
                Assert.Equal(f[3] == "True", stated[i]["min_let"][4] != "0");
                Assert.Equal(f[4], stated[i]["max_let"][3]);
                Assert.Equal(f[5] == "True", stated[i]["max_let"][4] != "0");
                Assert.All(new[] { "first_ct", "collection_time", "min_let", "max_let" }, c => Assert.Equal("0", stated[i][c][5]));
            }
        }

        Keep("per-file bounds statement, first run, ms: " + string.Join(",", perFileFirst));
        Keep("bounds, one statement per file (the read before): " + Spread(oldMs) + "; runs " + string.Join(",", oldMs));
        Keep("bounds, one statement over the statistics: " + Spread(statsMs) + "; runs " + string.Join(",", statsMs));
        Keep("derived files' footers alone: " + Spread(footerMs) + "; runs " + string.Join(",", footerMs));
        Keep("archive span statement (scan): " + Spread(spanMs) + "; runs " + string.Join(",", spanMs));
        Keep("archive span statement (statistics): " + Spread(spanStatsMs) + "; runs " + string.Join(",", spanStatsMs));
        Keep("bounds, one scan statement over all files: " + Spread(scanOneMs) + "; runs " + string.Join(",", scanOneMs));

        /* The real calls. Moving each derived file's write time on drops its kept bounds, and rebuilding the archive views drops the kept span. */
        var service = new LocalDataService(_duckDb!);
        const int hoursBack = 168;
        var windowEnd = DateTime.UtcNow;
        var baselineStart = windowEnd.AddHours(-hoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
        var floor = await service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStart, windowEnd);
        var (regressionRows, _, _) = await service.GetQueryStoreRegressionsWithCoverageAsync(
            serverId, hoursBack, 31, null, asOfUtc: windowEnd, dataStartUtc: McpQueryTools.EffectiveWindowStart(floor, baselineStart));
        var groups = regressionRows.Take(30).Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList();
        var coldSpan = new List<long>(); var coldPlans = new List<long>(); var repeatSpan = new List<long>(); var repeatPlans = new List<long>();
        string? answer = null;
        for (var run = 0; run < runs; run++)
        {
            var bump = TimeSpan.FromSeconds(run + 1);
            foreach (var file in derived) File.SetLastWriteTimeUtc(file, File.GetLastWriteTimeUtc(file) + bump);
            await _duckDb.CreateArchiveViewsAsync();
            ArchiveSpan? span = null;
            coldSpan.Add(await TimeAsync(async () => span = await _duckDb.GetArchiveSpanAsync("query_store_stats", "collection_time", token)));
            Assert.NotNull(span);
            Dictionary<(string, long), long> plans = [];
            coldPlans.Add(await TimeAsync(async () => plans = (await service.GetQueryStoreRecentPlansAsync(serverId, groups, hoursBack, windowEnd))
                .ToDictionary(kv => (kv.Key.DatabaseName, kv.Key.QueryId), kv => kv.Value.PlanId)));
            repeatSpan.Add(await TimeAsync(async () => await _duckDb.GetArchiveSpanAsync("query_store_stats", "collection_time", token)));
            repeatPlans.Add(await TimeAsync(async () => await service.GetQueryStoreRecentPlansAsync(serverId, groups, hoursBack, windowEnd)));
            var now = string.Join(";", plans.OrderBy(kv => kv.Key).Select(kv => kv.Key + "=" + kv.Value)) + "|" + span!.Value.Oldest + "|" + span.Value.Newest;
            answer ??= now;
            Assert.Equal(answer, now);
            Assert.NotEmpty(plans);
        }

        Keep("span read, cold: " + Spread(coldSpan) + "; runs " + string.Join(",", coldSpan));
        Keep("span read, repeat: " + Spread(repeatSpan) + "; runs " + string.Join(",", repeatSpan));
        Keep("recent plans, bounds not kept (cold): " + Spread(coldPlans) + "; runs " + string.Join(",", coldPlans));
        Keep("recent plans, repeat: " + Spread(repeatPlans) + "; runs " + string.Join(",", repeatPlans));
    }

    /// <summary>The recent-plan statement as it read before #11245, over the whole archive view.</summary>
    private async Task<Dictionary<(string, long), long>> OldRecentPlansAsync(int serverId, List<(string DatabaseName, long QueryId)> groups, int hoursBack, DateTime windowEnd)
    {
        var start = windowEnd.AddHours(-hoursBack);
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = start });
        command.Parameters.Add(new DuckDBParameter { Value = windowEnd });
        var dbList = new List<string>();
        foreach (var name in groups.Select(g => g.DatabaseName).Distinct())
        {
            command.Parameters.Add(new DuckDBParameter { Value = name });
            dbList.Add("$" + command.Parameters.Count);
        }

        var idList = new List<string>();
        foreach (var id in groups.Select(g => g.QueryId).Distinct())
        {
            command.Parameters.Add(new DuckDBParameter { Value = id });
            idList.Add("$" + command.Parameters.Count);
        }

        command.CommandText = @"
WITH picked AS
(
    SELECT database_name, query_id, plan_id
    FROM
    (
        SELECT database_name, query_id, plan_id,
            ROW_NUMBER() OVER (PARTITION BY database_name, query_id ORDER BY last_execution_time DESC, plan_id DESC) AS rn
        FROM v_query_store_stats
        WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3 AND last_execution_time >= $2 AND plan_id IS NOT NULL
        AND   database_name IN (" + string.Join(", ", dbList) + @")
        AND   query_id IN (" + string.Join(", ", idList) + @")
    )
    WHERE rn = 1
)
SELECT p.database_name, p.query_id, p.plan_id,
    (SELECT t.query_plan_text FROM v_query_store_stats AS t
     WHERE t.server_id = $1 AND t.database_name = p.database_name AND t.query_id = p.query_id AND t.plan_id = p.plan_id
     AND t.collection_time >= $2 AND t.collection_time <= $3 AND t.query_plan_text IS NOT NULL
     ORDER BY t.collection_time DESC LIMIT 1) AS query_plan_text
FROM picked AS p";
        var wanted = groups.ToHashSet();
        var found = new Dictionary<(string, long), long>();
        using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            var key = (reader.GetString(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
            if (wanted.Contains(key)) found[key] = Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
        }

        return found;
    }
}
