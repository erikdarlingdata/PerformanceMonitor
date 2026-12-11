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
/// #11246: <c>analyze_server</c> was slow minutes after Lite's size-triggered reset (<see cref="ArchiveService.ArchiveAllAndResetAsync"/>),
/// when the hot store held almost nothing and the window and the 30-day baseline were read from archive Parquet files. These tests
/// build that state (30 days of history and a busy window, all archived, a few fresh hot rows after the reset) and read the phase
/// split of each pass. The ordinary phase test seeds a hot store only and cannot show it.
/// It asserts no defect and seeds a large store, so it runs only when PM_TIMING_HARNESS=1.
/// </summary>
[Collection("timing")]
public sealed class AnalyzeServerArchivedPhaseTests : IDisposable
{
    private const int ServerId = TestDataSeeder.TestServerId;
    private const string ServerName = TestDataSeeder.TestServerName;

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public AnalyzeServerArchivedPhaseTests()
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

    /// <summary>The busy window (the seeder's "everything on fire" server, which holds many problems), 32 days of history behind it,
    /// then the reset that moves every row to Parquet, then a few minutes of fresh hot rows as the collectors write them.</summary>
    private async Task SeedArchivedStoreAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();
        using (var seeder = new TestDataSeeder(_duckDb))
            await seeder.SeedEverythingOnFireServerAsync();

        /* PM_PHASE_FILES=n splits the 32 days into n resets, so each archived table is n Parquet files and not one. */
        var files = int.TryParse(Environment.GetEnvironmentVariable("PM_PHASE_FILES"), out var n) && n > 1 ? n : 1;
        var archiver = new ArchiveService(_duckDb, _archiveDir);
        for (var i = 0; i < files; i++)
        {
            var chunkEnd = DateTime.UtcNow.AddMinutes(-10).AddDays(-32.0 * (files - 1 - i) / files);
            await AnalyzeServerAsOfPhaseTests.SeedHistoryAsync(_duckDb, ServerId, ServerName, chunkEnd, 32.0 / files, i * 10_000_000L);
            if (i == 0) await SeedQueryStoreHistoryAsync();
            Assert.True(await archiver.ArchiveAllAndResetAsync(), "the reset did not run");
        }

        Assert.Equal(0, await HotRowsAsync("wait_stats"));

        await AnalyzeServerAsOfPhaseTests.SeedHistoryAsync(_duckDb, ServerId, ServerName, DateTime.UtcNow, 10.0 / 1440, 5_000_000_000L);
        Assert.True(await HotRowsAsync("wait_stats") > 0, "the fresh rows were not written");
    }

    /// <summary>Query Store history, one collection every 15 minutes for the 32 days: the table the remediation state read scans for
    /// its 14-day lookback.</summary>
    private async Task SeedQueryStoreHistoryAsync()
    {
        var t0 = DateTime.UtcNow.AddDays(-32).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var collections = 32 * 24 * 4;
        var plansPerCollection = AnalyzeServerAsOfPhaseTests.CurrentScale().QueryRows * 3;
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
    query_plan_hash, is_forced_plan, force_failure_count)
SELECT -1800000000 - (c * 1000 + q), TIMESTAMP '{t0}' + to_minutes(c * 15), {ServerId}, '{ServerName}', 'Db' || (q % 5), q / 3, q, 'Regular',
       TIMESTAMP '{t0}', TIMESTAMP '{t0}' + to_minutes(c * 15), 'SELECT * FROM dbo.Orders WHERE CustomerId = @id AND Region = ' || q, '0xQH' || q,
       100, 1000 + ((c * 7 + q) % 500), 2000 + ((c * 3 + q) % 700), '0xPLAN' || q, false, 0
FROM range(0, {collections}) AS cc(c) CROSS JOIN range(0, {plansPerCollection}) AS qq(q)";
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The remediation state read the tool runs after the pass, for six targets, as the tool builds it from findings.</summary>
    private async Task<(TimeSpan Elapsed, int States)> ReadRemediationStateAsync()
    {
        var targets = Enumerable.Range(1, 6).Select(i => new ForcePlanTarget($"Db{i % 5}", i, i * 3)).ToArray();
        var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", Remediation = new RemediationAction("PLAN_REGRESSION", "force", targets) };
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var (states, reason) = await AnalysisService.ReadForcePlanTargetStatesAsync(_duckDb, ServerId, [finding], TestContext.Current.CancellationToken);
        var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
        Assert.True(states is not null, reason);
        return (elapsed, states.Count);
    }

    private async Task<long> HotRowsAsync(string table)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM {table} WHERE server_id = {ServerId}";
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    private async Task<(List<AnalysisFinding> Findings, AnalysisPhaseSplit Split, TimeSpan Total)> RunAsync(DateTime? asOf, int hoursBack)
    {
        var service = new AnalysisService(_duckDb, baselineCache: BaselineCache.For(_duckDb));
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var split = new AnalysisPhaseSplit();
        var findings = await service.AnalyzeAsync(ServerId, ServerName, hoursBack, TestContext.Current.CancellationToken, asOf, split);
        return (findings, split, System.Diagnostics.Stopwatch.GetElapsedTime(started));
    }

    /// <summary>Runs 168 h with no anchor and 24 h anchored in the busy window, first call and repeat, over the archived store, and
    /// sends each pass's phase split out as a diagnostic message and, when <c>PM_PHASE_OUT</c> is set, to that file. No assertion reads a time.</summary>
    [Fact]
    public async Task ArchivedStore_PhaseSplitOfTheOnDemandPass()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        await SeedArchivedStoreAsync();

        var report = new StringBuilder();
        foreach (var (hoursBack, asOf) in new (int, DateTime?)[] { (168, null), (24, TestDataSeeder.TestPeriodEnd) })
        {
            BaselineCache.For(_duckDb).Clear();
            foreach (var call in new[] { "first", "repeat" })
            {
                /* #11246: the drill-down times each enricher call at Debug, so the report carries the split of its phase. */
                AppLogger.SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Debug);
                AppLogger.DrainBufferedLines();
                var (findings, split, total) = await RunAsync(asOf, hoursBack);
                Assert.True(split.ReachedFindings);
                report.AppendLine(string.Create(CultureInfo.InvariantCulture,
                    $"archived {hoursBack} h {(asOf is null ? "now" : "as_of")} {call}: total {(long)total.TotalMilliseconds} ms, findings {findings.Count}, {split.Describe()}"));
                var drillLines = AppLogger.DrainBufferedLines().Where(l => l.Contains("DrillDownCollector", StringComparison.Ordinal) && l.Contains(" took ", StringComparison.Ordinal)).ToList();
                report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"    drill-down enricher calls: {drillLines.Count}, the 10 slowest:"));
                foreach (var line in drillLines.OrderByDescending(l => int.Parse(l.Split(" took ")[1].Split(' ')[0], CultureInfo.InvariantCulture)).Take(10))
                    report.AppendLine("    " + line[(line.IndexOf("] ", line.IndexOf("DrillDownCollector", StringComparison.Ordinal), StringComparison.Ordinal) + 2)..].Trim());
            }
        }

        foreach (var call in new[] { "first", "repeat" })
        {
            var (elapsed, states) = await ReadRemediationStateAsync();
            report.AppendLine(string.Create(CultureInfo.InvariantCulture, $"archived remediation state read {call}: {(long)elapsed.TotalMilliseconds} ms, states {states}"));
        }

        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }
}
