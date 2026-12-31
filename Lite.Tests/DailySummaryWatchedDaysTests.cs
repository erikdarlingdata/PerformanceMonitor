/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13018: the daily summary says when the blocking or the deadlock collector watched only a part of a day.</summary>
[InMemoryCredentials]
public sealed class DailySummaryWatchedDaysTests : IDisposable
{
    private const string ServerName = "WatchedDaysServer";
    private static readonly string[] s_watchers = ["blocked_process_report", "dmv_blocking_snapshot", "deadlocks"];

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "WatchedDays_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly DateTime _today = DateTime.UtcNow.Date;
    private long _nextId = 1;

    public DailySummaryWatchedDaysTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    private async Task ExecAsync(string sql)
    {
        using var writeLock = _duckDb.AcquireWriteLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>One run every <paramref name="minutes"/> minutes from <paramref name="from"/> to <paramref name="to"/>, both included.</summary>
    private Task SeedAsync(string collector, DateTime from, DateTime to, int minutes = 5, string status = "SUCCESS", string? note = null, int rows = 0)
    {
        var count = (int)((to - from).TotalMinutes / minutes) + 1;
        var first = _nextId;
        _nextId += count;
        return ExecAsync($@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
SELECT {first} + m.range, {_serverId}, '{ServerName}', '{collector}', TIMESTAMP '{from:yyyy-MM-dd HH:mm:ss}' + to_minutes(CAST(m.range * {minutes} AS BIGINT)),
       10, '{status}', {(note is null ? "NULL" : $"'{note}'")}, {rows}
FROM range(0, {count}) AS m");
    }

    private async Task SeedAllAsync(DateTime from, DateTime to)
    {
        foreach (var collector in s_watchers)
        {
            await SeedAsync(collector, from, to);
        }
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement.Clone();

    /// <summary>#14310: a renewed certificate is a recovery, so the day counts only the fire.</summary>
    [Fact]
    public async Task ARenewedCertificate_IsNotCountedAsAnAlert()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var day = _today.AddDays(-3);
        foreach (var metric in new[] { "High CPU", "MCP TLS Certificate Renewed" })
        {
            await ExecAsync($@"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value)
VALUES (TIMESTAMP '{day:yyyy-MM-dd} 03:00:00', {_serverId}, '{ServerName}', '{metric}', 1, 1)");
        }

        Assert.Equal(1L, (long)(await new LocalDataService(_duckDb).GetDailySummaryAsync(_serverId, day))!.AlertCount);
    }

    [Fact]
    public async Task ADayWatchedInPart_SaysSo_AndUnderAnHourIsNeverHealthy()
    {
        await _duckDb.InitializeFromTemplateAsync();
        DateTime whole = _today.AddDays(-9), office = _today.AddDays(-6), tenMinutes = _today.AddDays(-3);
        await SeedAllAsync(whole, whole.AddMinutes(1435));
        await SeedAllAsync(office.AddHours(9), office.AddHours(17));
        await SeedAllAsync(tenMinutes.AddHours(9), tenMinutes.AddHours(9).AddMinutes(10));
        /* The session restarted in the pause, so the later run read none of it back. */
        await ExecAsync($"UPDATE collection_log SET error_message = '{XeShredGate.SessionRestartedMeasurement}=1' WHERE collection_time = TIMESTAMP '{tenMinutes:yyyy-MM-dd} 09:00:00'");
        var service = new LocalDataService(_duckDb);

        var range = Root(await McpHealthTools.GetDailySummaryRange(service, _serverManager, ServerName, 10));
        var days = range.GetProperty("days").EnumerateArray().ToDictionary(d => d.GetProperty("summary_date").GetString()!);
        Assert.Equal(3, range.GetProperty("collected_day_count").GetInt32());
        Assert.Equal(2, range.GetProperty("partly_watched_day_count").GetInt32());

        foreach (var (day, band, state, said) in new[]
        {
            (whole, "Healthy", "collected", (string?)null),
            (office, "Healthy", "partly_watched", $"Only {office:yyyy-MM-dd} 09:00:00 UTC to {office:yyyy-MM-dd} 17:00:00 UTC was watched."),
            (tenMinutes, "NoData", "partly_watched", $"Only {tenMinutes:yyyy-MM-dd} 09:00:00 UTC to {tenMinutes:yyyy-MM-dd} 09:10:00 UTC was watched."),
        })
        {
            var date = day.ToString("yyyy-MM-dd");
            foreach (var reply in new[] { days[date], Root(await McpHealthTools.GetDailySummary(service, _serverManager, ServerName, date)) })
            {
                Assert.Equal(band, reply.GetProperty("health_band").GetString());
                Assert.Equal(state, reply.GetProperty("data_state").GetString());
                var note = reply.GetProperty("data_note").GetString();
                if (said is null)
                {
                    Assert.Null(note);
                }
                else
                {
                    Assert.Contains(said, note, StringComparison.Ordinal);
                }
            }

            var tooltip = (await service.GetDailySummaryAsync(_serverId, day))!.SignalsTooltip;
            Assert.Equal(band == "Healthy", tooltip.StartsWith("No issues detected.", StringComparison.Ordinal));
            Assert.Equal(said is not null, tooltip.Contains("was watched.", StringComparison.Ordinal));
        }

        /* 200 deadlocks in the eight watched hours are 25 an hour, not 8.3. */
        await ExecAsync($@"
INSERT INTO deadlocks (deadlock_id, collection_time, deadlock_time, server_id, server_name)
SELECT 1 + m.range, TIMESTAMP '{office:yyyy-MM-dd} 10:00:00', TIMESTAMP '{office:yyyy-MM-dd} 10:00:00' + to_seconds(m.range), {_serverId}, '{ServerName}'
FROM range(0, 200) AS m");
        var stormy = (await service.GetDailySummaryAsync(_serverId, office))!;
        Assert.Equal("Critical", stormy.OverallHealth);
        Assert.Contains("200 deadlocks (25.0/hr)", stormy.SignalsTooltip, StringComparison.Ordinal);

        /* Ten minutes at each end of a day are not 24 hours. The restarted session keeps the deadlocks run from catching up on the gap. */
        var ends = _today.AddDays(-15);
        foreach (var collector in new[] { "dmv_blocking_snapshot", "deadlocks" })
        {
            await SeedAsync(collector, ends, ends.AddMinutes(10));
            await SeedAsync(collector, ends.AddMinutes(1430), ends.AddMinutes(1430), note: XeShredGate.SessionRestartedMeasurement + "=1");
            await SeedAsync(collector, ends.AddMinutes(1435), ends.AddMinutes(1435));
        }

        var bothEnds = Root(await McpHealthTools.GetDailySummary(service, _serverManager, ServerName, ends.ToString("yyyy-MM-dd")));
        Assert.Equal("NoData", bothEnds.GetProperty("health_band").GetString());
        Assert.Contains($"{ends.AddMinutes(10):yyyy-MM-dd HH:mm}", bothEnds.GetProperty("data_note").GetString(), StringComparison.Ordinal);

        /* A collector the engine does not run is nothing to fix, and says so. */
        var gatedDay = _today.AddDays(-12);
        await SeedAsync("dmv_blocking_snapshot", gatedDay, gatedDay.AddMinutes(1435));
        service.EngineGatedLookup = (id, collector) => id == _serverId && collector is ("deadlocks" or "blocked_process_report");
        var gated = Root(await McpHealthTools.GetDailySummary(service, _serverManager, ServerName, gatedDay.ToString("yyyy-MM-dd")));
        Assert.Equal("partly_watched", gated.GetProperty("data_state").GetString());
        Assert.Equal("Healthy", gated.GetProperty("health_band").GetString());
        Assert.EndsWith("Deadlocks: This server's engine does not run the deadlocks collector, so nothing was watched.",
            gated.GetProperty("data_note").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("Blocking: ", gated.GetProperty("data_note").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#13486: 60 blocking events in the two hours that their own collector watched are 30 an hour, also when the other collector
    /// watched the whole day and saw nothing.</summary>
    [Theory]
    [InlineData("blocked_process_report", "dmv_blocking_snapshot", "blocked_process_reports", "blocked_report_id")]
    [InlineData("dmv_blocking_snapshot", "blocked_process_report", "dmv_blocking_snapshots", "collection_id")]
    public async Task TheBlockingRate_DividesByTheHoursOfTheCollectorThatGaveTheCount(string counted, string quiet, string table, string idColumn)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var day = _today.AddDays(-6);
        await SeedAsync(counted, day.AddHours(9), day.AddHours(11));
        await SeedAsync(quiet, day, day.AddMinutes(1435));
        await SeedAsync("deadlocks", day, day.AddMinutes(1435));
        await ExecAsync($@"
INSERT INTO {table} ({idColumn}, collection_time, event_time, server_id, server_name, database_name, monitor_loop, wait_time_ms, blocked_spid, blocking_spid)
SELECT 1 + m.range, t, t, {_serverId}, '{ServerName}', 'db', 1, 1000, 100 + m.range, 51
FROM (SELECT range, TIMESTAMP '{day:yyyy-MM-dd} 09:10:00' + to_minutes(range) AS t FROM range(0, 60)) AS m");

        var row = (await new LocalDataService(_duckDb).GetDailySummaryAsync(_serverId, day))!;

        Assert.Equal(60, row.BlockingEvents);
        Assert.Equal(2.0, row.ToSignals().BlockingWatched?.TotalHours);
        Assert.Equal("Critical", row.OverallHealth);
        Assert.Null(row.Watch!.Sentence);
    }

    /// <summary>The read for many days gives each day and collector the facts that <see cref="LocalDataService.GetWatchedRangeAsync"/> gives,
    /// from the hot table and from the archive.</summary>
    [Fact]
    public async Task TheReadForManyDays_GivesTheFactsOfTheReadForOne()
    {
        await _duckDb.InitializeFromTemplateAsync();
        DateTime At(int day, double hour) => _today.AddDays(-day).AddHours(hour);
        await SeedAsync("deadlocks", At(30, 0), At(24, 0), minutes: 1);
        await SeedAsync("deadlocks", At(24, 6), At(24, 9));                                             // a gap that one run catches up on
        await SeedAsync("deadlocks", At(23, 8), At(23, 8.5), status: "SESSION_MISSING");                // a lost run between two good ones
        await SeedAsync("deadlocks", At(23, 9), At(23, 12));
        await SeedAsync("deadlocks", At(22, 5), At(22, 5), note: XeShredGate.SessionRestartedMeasurement + "=1");
        await SeedAsync("deadlocks", At(22, 5.5), At(22, 20), minutes: 30);
        await SeedAsync("deadlocks", At(20, 3), At(20, 9), status: "ERROR", note: "seeded failure");
        await SeedAsync("deadlocks", At(19, 7), At(19, 10));
        await SeedAsync("deadlocks", At(18, 8), At(18, 20));                                            // a late first run that catches up on the start
        await SeedAsync("deadlocks", At(4, 1), At(1, 23), minutes: 1, rows: 1);
        await SeedAsync("blocked_process_report", At(30, 0), At(0, 0), minutes: 1);
        await SeedAsync("dmv_blocking_snapshot", At(29, 7), At(29, 9));
        await SeedAsync("dmv_blocking_snapshot", At(29, 14), At(29, 19));
        await SeedAsync("dmv_blocking_snapshot", At(5, 22), At(4, 3), minutes: 60);
        var days = Enumerable.Range(1, 30).Select(back => _today.AddDays(-back)).ToList();

        await CompareAsync();

        var file = Path.Combine(_duckDb.ArchivePath, $"{At(10, 0):yyyyMM}_collection_log.parquet").Replace('\\', '/');
        var old = $"FROM collection_log WHERE collection_time < TIMESTAMP '{At(10, 0):yyyy-MM-dd HH:mm:ss}'";
        Directory.CreateDirectory(_duckDb.ArchivePath);
        await ExecAsync($"COPY (SELECT * {old}) TO '{file}' (FORMAT PARQUET)");
        await ExecAsync($"DELETE {old}");
        await _duckDb.CreateArchiveViewsAsync();
        await CompareAsync();

        async Task CompareAsync()
        {
            var service = new LocalDataService(_duckDb);
            var batch = await service.GetWatchedDaysAsync(_serverId, days, DateTime.UtcNow);
            Assert.Equal(90, batch.Count);
            Assert.Contains(batch, r => r.PriorOkUtc is not null);
            Assert.Contains(batch, r => r.LostRuns > 0);
            Assert.Contains(batch, r => r.FreshHoleCount > 0 || r.FirstOkFresh);
            foreach (var day in batch)
            {
                var one = await service.GetWatchedRangeAsync(_serverId, day.CollectorName, day.StartUtc, day.EndUtc);
                Assert.Equal(one! with { HeldFromUtc = day.HeldFromUtc }, day);
            }
        }
    }
}
