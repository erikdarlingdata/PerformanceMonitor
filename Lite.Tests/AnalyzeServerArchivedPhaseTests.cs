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
        await AnalyzeServerAsOfPhaseTests.SeedHistoryAsync(_duckDb, ServerId, ServerName, DateTime.UtcNow.AddMinutes(-10), 32, 0);

        Assert.True(await new ArchiveService(_duckDb, _archiveDir).ArchiveAllAndResetAsync(), "the reset did not run");
        Assert.Equal(0, await HotRowsAsync("wait_stats"));

        await AnalyzeServerAsOfPhaseTests.SeedHistoryAsync(_duckDb, ServerId, ServerName, DateTime.UtcNow, 10.0 / 1440, 100_000_000);
        Assert.True(await HotRowsAsync("wait_stats") > 0, "the fresh rows were not written");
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
        await SeedArchivedStoreAsync();

        var report = new StringBuilder();
        foreach (var (hoursBack, asOf) in new (int, DateTime?)[] { (168, null), (24, TestDataSeeder.TestPeriodEnd) })
        {
            BaselineCache.For(_duckDb).Clear();
            foreach (var call in new[] { "first", "repeat" })
            {
                var (findings, split, total) = await RunAsync(asOf, hoursBack);
                Assert.True(split.ReachedFindings);
                report.AppendLine(string.Create(CultureInfo.InvariantCulture,
                    $"archived {hoursBack} h {(asOf is null ? "now" : "as_of")} {call}: total {(long)total.TotalMilliseconds} ms, findings {findings.Count}, {split.Describe()}"));
            }
        }

        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }
}
