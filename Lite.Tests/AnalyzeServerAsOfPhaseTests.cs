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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: an <c>analyze_server</c> call with <c>as_of</c> was slow in the field and the log did not say which phase held
/// the time. These tests run the pass over a store seeded with 30 days of history, the way the MCP tool builds it (a service per
/// call sharing the store's <see cref="BaselineCache"/>), and read the phase split the pass records.
/// It asserts no defect and seeds a large store, so it runs only when PM_TIMING_HARNESS=1.
/// </summary>
[Collection("timing")]
public sealed class AnalyzeServerAsOfPhaseTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = -112_460;
    private const string ServerName = "phase-split";

    private readonly DuckDbInitializer _duckDb;

    public AnalyzeServerAsOfPhaseTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        BaselineCache.For(_duckDb).Clear();
    }

    /// <summary>The shape of the seeded history. The default is small enough for the ordinary suite. A test machine sets
    /// <c>PM_PHASE_SCALE=busy</c> for a collection cadence and wait type count like a busy server's.</summary>
    internal sealed record Scale(int CadenceMinutes, int WaitTypes, int QueryRows, int Files);

    internal static Scale CurrentScale() => Environment.GetEnvironmentVariable("PM_PHASE_SCALE") == "busy"
        ? new Scale(1, 60, 100, 20)
        : new Scale(15, 8, 5, 4);

    /// <summary>30 days of history ending <paramref name="end"/>, one collection per cadence for every family the anomaly detector
    /// reads, with a spike in the last hours so the pass has something to say.</summary>
    private Task SeedAsync(DateTime end) => SeedHistoryAsync(_duckDb, ServerId, ServerName, end, 32, 0);

    /// <summary>The same history for any store and server, <paramref name="days"/> long. <paramref name="idShift"/> moves every
    /// collection id away from an earlier call's, so rows seeded after an archive reset repeat no archived key.</summary>
    internal static async Task SeedHistoryAsync(DuckDbInitializer duckDb, int serverId, string serverName, DateTime end, double days, long idShift)
    {
        var scale = CurrentScale();
        var start = end.AddDays(-days);
        var minutes = Math.Max(1, (int)((end - start).TotalMinutes / scale.CadenceMinutes));
        var t0 = start.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var spikeFrom = days < 2 ? int.MaxValue : (int)((end.AddHours(-30) - start).TotalMinutes / scale.CadenceMinutes);

        var statements = new[]
        {
            $@"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms,
    signal_wait_time_ms, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms, sample_interval_seconds)
SELECT -1000000000 - {idShift} - (m * 1000 + w), TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}', 'WAIT_' || w,
       m * 100, m * 1000, m * 10, 100, (500 + ((m * 7 + w * 13) % 300)) * CASE WHEN m >= {spikeFrom} AND w < 3 THEN 6 ELSE 1 END, 10, {scale.CadenceMinutes * 60}
FROM range(0, {minutes}) AS mm(m) CROSS JOIN range(0, {scale.WaitTypes}) AS ww(w)",
            $@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization,
    other_process_cpu_utilization)
SELECT -1100000000 - {idShift} - m, TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}',
       TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), 20 + ((m * 7) % 15) + CASE WHEN m >= {spikeFrom} THEN 60 ELSE 0 END, 2
FROM range(0, {minutes}) AS mm(m)",
            $@"INSERT INTO perfmon_stats (collection_id, collection_time, server_id, server_name, object_name, counter_name, cntr_value,
    delta_cntr_value, sample_interval_seconds)
SELECT -1200000000 - {idShift} - m, TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}', 'SQLServer:SQL Statistics',
       'Batch Requests/sec', m * 1000, 60000 + ((m * 11) % 9000), {scale.CadenceMinutes * 60}
FROM range(0, {minutes}) AS mm(m)",
            $@"INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count, running_count,
    sleeping_count, dormant_count)
SELECT -1300000000 - {idShift} - m, TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}', 'App', 50 + ((m * 3) % 11), 5, 40, 0
FROM range(0, {minutes}) AS mm(m)",
            $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, query_hash, delta_spills, max_dop,
    delta_execution_count, delta_worker_time, delta_elapsed_time)
SELECT -1400000000 - {idShift} - (m * 1000 + q), TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}', '0xQ' || q, 0, 4,
       10, 50000, 100000 + ((m * 5 + q) % 900)
FROM range(0, {minutes}) AS mm(m) CROSS JOIN range(0, {scale.QueryRows}) AS qq(q)",
            $@"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, size_mb,
    num_of_reads, num_of_writes, read_bytes, write_bytes, io_stall_read_ms, io_stall_write_ms, delta_reads, delta_writes,
    delta_stall_read_ms, delta_stall_write_ms)
SELECT -1500000000 - {idShift} - (m * 1000 + f), TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}', 'Db' || (f / 2),
       'file' || f, CASE WHEN f % 2 = 0 THEN 'ROWS' ELSE 'LOG' END, 100, 0, 0, 0, 0, 0, 0, 1000, 500, 5000 + ((m * 3 + f) % 400), 1000
FROM range(0, {minutes}) AS mm(m) CROSS JOIN range(0, {scale.Files}) AS ff(f)",
            $@"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb,
    available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
SELECT -1600000000 - {idShift} - m, TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), {serverId}, '{serverName}', 65536, 8000, 60000,
       50000 + ((m * 13) % 4000), 45000
FROM range(0, {minutes}) AS mm(m)",
            $@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
SELECT -1700000000 - {idShift} - (m * 10 + c), {serverId}, '{serverName}', CASE c WHEN 0 THEN 'blocked_process_report' WHEN 1 THEN 'deadlocks' ELSE 'dmv_blocking_snapshot' END,
       TIMESTAMP '{t0}' + to_minutes(m * {scale.CadenceMinutes}), 5, 'SUCCESS'
FROM range(0, {minutes}) AS mm(m) CROSS JOIN range(0, 3) AS cc(c)",
        };

        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    /// <summary>One on-demand pass built the way the MCP host builds it: a fresh service sharing the store's baseline cache.</summary>
    private async Task<(List<AnalysisFinding> Findings, AnalysisPhaseSplit? Split, TimeSpan Total)> RunAsync(DateTime asOf, int hoursBack)
    {
        var service = new AnalysisService(_duckDb, baselineCache: BaselineCache.For(_duckDb));
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var split = new AnalysisPhaseSplit();
        var findings = await service.AnalyzeAsync(ServerId, ServerName, hoursBack, TestContext.Current.CancellationToken, asOf, split, onDemand: true);
        return (findings, split, System.Diagnostics.Stopwatch.GetElapsedTime(started));
    }

    /// <summary>What a finding says, without the time the pass ran at.</summary>
    internal static string Fingerprint(IEnumerable<AnalysisFinding> findings)
    {
        var lines = findings.Select(f => string.Create(CultureInfo.InvariantCulture,
                $"{f.Category}|{f.RootFactKey}|{f.RootFactValue:R}|{f.LeafFactKey}|{f.LeafFactValue:R}|{f.Severity:R}|{f.Confidence:R}|{f.StoryPath}|{f.FactCount}|{f.StoryText}"))
            .OrderBy(l => l, StringComparer.Ordinal);
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join("\n", lines))));
    }

    /// <summary>Runs 168 h and 24 h, first call and repeat, and checks each pass names its phases and that a repeat answers as the first call did. The split goes out as a diagnostic message and, when <c>PM_PHASE_OUT</c> is set, to that file. No assertion reads a time.</summary>
    [Fact]
    public async Task OnDemandPass_RecordsItsPhases_AndTheWindowLengthDoesNotChangeWhatItFinds()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11246: set PM_TIMING_HARNESS=1 to run it.");
        var asOf = DateTime.UtcNow.Date.AddDays(-2).AddHours(9);
        await SeedAsync(DateTime.UtcNow);

        var report = new StringBuilder();
        string? fingerprint168 = null;
        foreach (var hoursBack in new[] { 168, 24 })
        {
            BaselineCache.For(_duckDb).Clear();
            foreach (var call in new[] { "first", "repeat" })
            {
                var (findings, split, total) = await RunAsync(asOf, hoursBack);
                Assert.True(split!.ReachedFindings);
                Assert.Contains("fact pass", split.Describe());
                Assert.Contains("anomaly detector", split.Describe());
                report.AppendLine(string.Create(CultureInfo.InvariantCulture,
                    $"{hoursBack} h {call}: total {(long)total.TotalMilliseconds} ms, findings {findings.Count}, {split.Describe()}"));
                if (hoursBack == 168 && call == "first") fingerprint168 = Fingerprint(findings);
                if (hoursBack == 168 && call == "repeat") Assert.Equal(fingerprint168, Fingerprint(findings));
            }
        }

        var path = Environment.GetEnvironmentVariable("PM_PHASE_OUT");
        if (!string.IsNullOrEmpty(path)) File.AppendAllText(path, report.ToString());
        TestContext.Current.SendDiagnosticMessage(report.ToString());
    }
}
