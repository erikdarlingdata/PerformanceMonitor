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
/// #11246: the PLAN_REGRESSION failures read over an archive of several Parquet files. The harness fact prints how much of each file the
/// statement scans, so a change to the statement's shape is measured and not guessed. It asserts nothing about time and runs only when
/// PM_TIMING_HARNESS=1.
/// </summary>
[Collection("timing")]
public sealed class PlanRegressionFailuresArchiveReadTests : IDisposable
{
    private const int ServerId = 77311;
    private const string ServerName = "FailArchiveSrv";

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public PlanRegressionFailuresArchiveReadTests()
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

    /// <summary>Chunk <c>i</c> of <c>files</c> holds one collection every 15 minutes of its slice of the 30 days before <paramref name="end"/>, then is reset to Parquet.</summary>
    private async Task SeedArchiveAsync(DateTime end, int files, int plansPerCollection, string failureRows)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var archiver = new ArchiveService(_duckDb, _archiveDir);
        for (var i = 0; i < files; i++)
        {
            var chunkEnd = end.AddDays(-30.0 * (files - 1 - i) / files);
            var t0 = chunkEnd.AddDays(-30.0 / files).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            var collections = (int)(30.0 / files * 24 * 4);
            using (var readLock = _duckDb.AcquireReadLock())
            using (var connection = _duckDb.CreateConnection())
            {
                await connection.OpenAsync(TestContext.Current.CancellationToken);
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
    query_plan_hash, is_forced_plan, force_failure_count)
SELECT {-1000000000L * (i + 1)} - (c * 100000 + q), TIMESTAMP '{t0}' + to_minutes(c * 15), {ServerId}, '{ServerName}', 'Db' || (q % 5), q / 3, q,
       {failureRows},
       TIMESTAMP '{t0}', TIMESTAMP '{t0}' + to_minutes(c * 15), 'SELECT 1', '0xQH' || q,
       100, 1000 + ((c * 7 + q) % 500), 2000 + ((c * 3 + q) % 700), '0xPLAN' || q, false, 0
FROM range(0, {collections}) AS cc(c) CROSS JOIN range(0, {plansPerCollection}) AS qq(q)";
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }

            Assert.True(await archiver.ArchiveAllAndResetAsync(), "the reset did not run");
        }
    }

    private static string Literal(DateTime at) => "TIMESTAMP '" + at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";

    [Fact]
    public async Task Harness_HowMuchOfTheArchiveTheFailuresStatementScans()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        var scenario = Environment.GetEnvironmentVariable("PM_FAIL_SCENARIO") ?? "none";
        var failureRows = scenario == "none"
            ? "'Regular'"
            : "CASE WHEN c % 500 = 3 AND q = 7 THEN 'Aborted' ELSE 'Regular' END";
        var end = DateTime.UtcNow.AddMinutes(-10);
        await SeedArchiveAsync(end, files: 6, plansPerCollection: 1500, failureRows);

        /* A 4 hour window about 21 hours back, as in the field. */
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = DateTime.UtcNow.AddHours(-25),
            TimeRangeEnd = DateTime.UtcNow.AddHours(-21),
        };
        var windowStart = context.TimeRangeStart.AddDays(-14);
        var recentStart = context.TimeRangeEnd.AddHours(-PlanRegressionFailureRule.RecentHours);
        var baselineHours = Math.Max(1.0, (recentStart - windowStart).TotalHours);

        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", windowStart, TestContext.Current.CancellationToken);
        var report = new StringBuilder();
        using var readLock = _duckDb.AcquireReadLock(TestContext.Current.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        foreach (var variant in new[] { "not-equal", "in-list", "not-equal", "in-list" })
        {
            foreach (var explain in new[] { false, true })
            {
                if (explain && variant == "not-equal" && report.Length > 0 && report.ToString().Contains("rows scanned not-equal")) continue;
                using var cmd = connection.CreateCommand();
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = windowStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = recentStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = PlanRegressionFailureRule.RecentHours });
                cmd.Parameters.Add(new DuckDBParameter { Value = baselineHours });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
                var sql = DuckDbFactCollector.PlanRegressionFailureSql;
                if (variant == "in-list")
                    sql = sql.Replace("execution_type_desc <> 'Regular'", "execution_type_desc IN ('Aborted', 'Exception')", StringComparison.Ordinal);
                sql = plan.Apply(SecondaryReplicaScope.Apply(sql, cmd, context, "PLAN_REGRESSION", "database_name", 7));
                cmd.CommandText = (explain ? "EXPLAIN ANALYZE " : "") + sql;
                var started = System.Diagnostics.Stopwatch.GetTimestamp();
                using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                var text = new StringBuilder();
                var rows = 0;
                while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                {
                    rows++;
                    if (explain) text.AppendLine(reader.GetString(1));
                }

                var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
                if (!explain)
                {
                    report.AppendLine($"{scenario} {variant}: {(long)elapsed.TotalMilliseconds} ms, {rows} rows");
                    continue;
                }

                report.AppendLine($"rows scanned {variant}: {string.Join(" | ", text.ToString().Split('\n').Where(l => l.Contains("rows", StringComparison.Ordinal) && l.Contains("READ_PARQUET", StringComparison.Ordinal)).Select(l => l.Trim()))}");
                var all = text.ToString().Split('\n').Select(l => l.Trim(' ', '\r', '│', '┌', '└', '┐', '┘', '─', '┬', '┴')).ToList();
                var scanAt = all.FindIndex(l => l.Contains("READ_PARQUET", StringComparison.Ordinal));
                foreach (var line in all.Where(l => l.Contains(" rows", StringComparison.Ordinal) && l.Length > 0).Where(l => System.Text.RegularExpressions.Regex.IsMatch(l, @"^[\d,]{4,} rows")).Take(3))
                    report.AppendLine("    scan-ish " + line);
            }
        }

        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }
}
