/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using DuckDB.NET.Data;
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
/// reads over the same archive. No assertion reads a time. It runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>.
/// <c>PM_QS_ROWS</c> is the rows per collection (default 3000), <c>PM_QS_DAYS</c> the days of history (default 10) and
/// <c>PM_TIMING_OUT</c> a file the report is written to.
/// </summary>
[Collection("timing")]
public sealed class QueryStoreRegressionsArchiveSizeTimingTests : IDisposable
{
    private const string ServerName = "RegressionsArchiveSrv";

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly string _configDir;
    private DuckDbInitializer? _duckDb;

    public QueryStoreRegressionsArchiveSizeTimingTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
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
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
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
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        var now = DateTime.UtcNow;
        var firstDay = now.Date.AddDays(-(days - 1));
        const int planPool = 15_000;
        var nowText = now.AddMinutes(-10).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        for (var d = 0; d < days; d++)
        {
            var day = firstDay.AddDays(d);
            var dayText = day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            var file = Path.Combine(_archiveDir, day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            await ExecuteAsync(connection, InsertSql(d, days, serverId,
                $"SELECT c, r, TIMESTAMP '{dayText}' + to_minutes(c * 15) AS ts, (r * 5 + c * 37) % {PlanPool} AS p FROM range(0, 96) AS cc(c) CROSS JOIN range(0, {rowsPerCollection}) AS rr(r) WHERE TIMESTAMP '{dayText}' + to_minutes(c * 15) <= TIMESTAMP '{nowText}'"));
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
        }

        await _duckDb.CreateArchiveViewsAsync();
        var files = Directory.GetFiles(_archiveDir, "*_query_store_stats*.parquet");
        report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"archive: {files.Length} query_store_stats files, {files.Sum(f => new FileInfo(f).Length) / 1024 / 1024} MB"));
        foreach (var f in files.OrderBy(f => f))
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"  {Path.GetFileName(f)} {new FileInfo(f).Length / 1024 / 1024} MB"));
    }

    private const int PlanPool = 15_000;

    private static async Task ExecuteAsync(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The seed statement. Plans from the last two days run slower for one plan in fifty, so the window holds regressions.</summary>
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
       20 + ((r * 7) % 200) * (1 + c % 4), 1000 + (p * 31) % 900 + CASE WHEN p % 50 = 0 AND {d} >= {days - 2} THEN 4000 ELSE 0 END,
       2000 + (p * 37) % 3000 + CASE WHEN p % 50 = 0 AND {d} >= {days - 2} THEN 9000 ELSE 0 END, 100 + (p % 40),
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

        /* The tool at 168 hours, first call and repeat. */
        foreach (var call in new[] { "first", "repeat" })
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var json = await McpQueryTools.GetQueryStoreRegressions(service, serverManager, ServerName, hoursBack);
            var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"tool {call}: {(long)elapsed.TotalMilliseconds} ms, {json.Length} chars, regression_count {Between(json, "\"regression_count\":", ",")}"));
        }

        /* The phases of that call, each apart. */
        foreach (var call in new[] { "first", "repeat" })
        {
            var phases = new ReadPhaseSplit();
            var windowEnd = DateTime.UtcNow;
            var baselineStart = windowEnd.AddHours(-hoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
            var floor = await phases.TimeAsync("window floor", () => service.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, serverId, baselineStart, windowEnd));
            var (rows, _, _) = await phases.TimeAsync("regressions read", () => service.GetQueryStoreRegressionsWithCoverageAsync(
                serverId, hoursBack, 31, null, asOfUtc: windowEnd, excludedDatabases: null, dataStartUtc: McpQueryTools.EffectiveWindowStart(floor, baselineStart)));
            var shown = rows.Take(30).Select(r => (r.DatabaseName, r.QueryId)).Distinct().ToList();
            await phases.TimeAsync("recent plans", () => service.GetQueryStoreRecentPlansAsync(serverId, shown, hoursBack, windowEnd));
            report.AppendLine($"phases {call}: rows {rows.Count}, {phases.Describe(phases.Total)}");
        }

        /* The statement under EXPLAIN ANALYZE, as the read builds it over the archive view. */
        {
            var end = DateTime.UtcNow;
            var start = end.AddHours(-hoursBack);
            var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
            var sql = LocalDataService.RegressionsSql("", 4, "", "168", "168", "FALSE", "CAST($5 AS INTEGER)");
            sql = LocalDataService.SwapArchiveView(sql, "query_store_stats", "v_query_store_stats");
            using var readLock = _duckDb!.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            foreach (var call in new[] { "first", "repeat" })
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "EXPLAIN ANALYZE " + sql;
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = start });
                cmd.Parameters.Add(new DuckDBParameter { Value = end });
                cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = 31 });
                using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                {
                    report.AppendLine($"explain {call}: " + reader.GetString(1));
                }
            }
        }

        var path = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
        if (!string.IsNullOrEmpty(path)) File.WriteAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }

    private static string Between(string text, string after, string before)
    {
        var i = text.IndexOf(after, StringComparison.Ordinal);
        if (i < 0) return "?";
        i += after.Length;
        var j = text.IndexOf(before, i, StringComparison.Ordinal);
        return j < 0 ? "?" : text[i..j];
    }
}
