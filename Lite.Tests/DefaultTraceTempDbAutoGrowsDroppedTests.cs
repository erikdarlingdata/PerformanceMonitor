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
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10366, Lite's twin of Darling's live test: the collector keeps the newest 50 sub-second tempdb auto-grows of a cycle and counts the
/// rest only in that cycle's <c>collection_log</c> note, so <c>get_default_trace_events</c> must sum the note over the window and return
/// it beside the stored rows. A cycle that saw 60 grows stores 50 and drops 10, and the answer says 50 stored and 10 dropped.
/// </summary>
public sealed class DefaultTraceTempDbAutoGrowsDroppedTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "TempDbDroppedSrv";
    private const string OtherServerName = "TempDbDroppedOtherSrv";

    private readonly int _serverId;
    private readonly int _otherServerId;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public DefaultTraceTempDbAutoGrowsDroppedTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-tempdb-dropped-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        _serverId = AddServer(ServerName);
        _otherServerId = AddServer(OtherServerName);
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task SixtySubSecondTempDbGrowsInOneCycle_ReportsFiftyStoredAndTenDropped()
    {
        await SeedCycleAsync(_serverId, ServerName, DateTime.UtcNow.AddHours(-1), stored: 50, dropped: 10);

        var json = await McpDefaultTraceTools.GetDefaultTraceEvents(_dataService, _serverManager, ServerName);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.Equal(50, root.GetProperty("total_events").GetInt32());

        /* #11913: event_time is de-skewed to UTC (EventTimeUtc), so every event carries the Z. */
        Assert.All(root.GetProperty("events").EnumerateArray(), e => Assert.EndsWith("Z", e.GetProperty("event_time").GetString(), StringComparison.Ordinal));
        var byEvent = root.GetProperty("by_event").EnumerateArray().Single();
        Assert.Equal("Data File Auto Grow", byEvent.GetProperty("event_name").GetString());
        Assert.Equal(50, byEvent.GetProperty("count").GetInt32());
        Assert.Equal(10, root.GetProperty("tempdb_autogrows_dropped").GetInt64());
        Assert.Contains("capped at 50 per collection cycle", root.GetProperty("tempdb_autogrows_note").GetString());
    }

    [Fact]
    public async Task TheDroppedCount_SumsCyclesInTheWindow_AndLeavesOutAnotherServerAndAnOlderCycle()
    {
        var now = DateTime.UtcNow;
        await SeedCycleAsync(_serverId, ServerName, now.AddHours(-1), stored: 50, dropped: 10);
        await SeedCycleAsync(_serverId, ServerName, now.AddMinutes(-30), stored: 0, dropped: 7);
        /* Outside the 24 hour window, and another server's: neither is this answer's. */
        await SeedCycleAsync(_serverId, ServerName, now.AddHours(-30), stored: 0, dropped: 100);
        await SeedCycleAsync(_otherServerId, OtherServerName, now.AddHours(-1), stored: 0, dropped: 1000);

        var json = await McpDefaultTraceTools.GetDefaultTraceEvents(_dataService, _serverManager, ServerName);

        using var doc = JsonDocument.Parse(json);
        Assert.Equal(17, doc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
    }

    [Fact]
    public async Task ACycleThatDroppedNothing_ReportsZeroAndNoNote()
    {
        await SeedCycleAsync(_serverId, ServerName, DateTime.UtcNow.AddHours(-1), stored: 3, dropped: 0);

        var json = await McpDefaultTraceTools.GetDefaultTraceEvents(_dataService, _serverManager, ServerName);

        using var doc = JsonDocument.Parse(json);
        Assert.Equal(3, doc.RootElement.GetProperty("total_events").GetInt32());
        Assert.Equal(0, doc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("tempdb_autogrows_note").ValueKind);
    }

    [Fact]
    public async Task ADatabaseSelection_CountsTheDroppedGrowsOnlyWhenItReachesTempdb()
    {
        var cycle = DateTime.UtcNow.AddHours(-1);
        await SeedCycleAsync(_serverId, ServerName, cycle, stored: 50, dropped: 10);
        await SeedEventAsync(_serverId, ServerName, cycle, "AppDb", 9001);

        var appDb = await McpDefaultTraceTools.GetDefaultTraceEvents(_dataService, _serverManager, ServerName, database_name: "AppDb");
        var tempDb = await McpDefaultTraceTools.GetDefaultTraceEvents(_dataService, _serverManager, ServerName, database_name: "tempdb");

        using var appDoc = JsonDocument.Parse(appDb);
        using var tempDoc = JsonDocument.Parse(tempDb);
        Assert.Equal(0, appDoc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
        Assert.Equal(10, tempDoc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
    }

    /// <summary>
    /// The window is start exclusive and end inclusive, like every instant-row read here: a cycle stamped exactly on the start belongs to
    /// the window before it, and one stamped exactly on the end belongs to this one. The window is pinned through the tool's own
    /// <c>as_of</c>, so no clock read moves its edges.
    /// </summary>
    [Fact]
    public async Task ACycleOnTheWindowStart_IsLeftOut_AndOneOnTheWindowEnd_IsCounted()
    {
        var now = DateTime.UtcNow;
        var anchor = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        await SeedCycleAsync(_serverId, ServerName, anchor.AddHours(-4), stored: 0, dropped: 1000);
        await SeedCycleAsync(_serverId, ServerName, anchor, stored: 0, dropped: 10);
        /* Stored rows inside the window, so the answer is not the empty one that carries no count. */
        await SeedCycleAsync(_serverId, ServerName, anchor.AddHours(-1), stored: 3, dropped: 0);

        var json = await McpDefaultTraceTools.GetDefaultTraceEvents(
            _dataService, _serverManager, ServerName, hours_back: 4, as_of: anchor.ToString("o", CultureInfo.InvariantCulture));

        using var doc = JsonDocument.Parse(json);
        Assert.Equal(10, doc.RootElement.GetProperty("tempdb_autogrows_dropped").GetInt64());
    }

    /// <summary>
    /// #10520: <c>analyze_window</c> with area tempdb reads the stored growth rows too, so its coverage carries the same dropped count and
    /// note as <c>get_default_trace_events</c>. A cycle that saw 60 grows stores 50 and drops 10, and the coverage says 50 stored and 10
    /// dropped. A cycle outside the window, and another server's, are not in the count.
    /// </summary>
    [Fact]
    public async Task AnalyzeWindowTempDb_ReportsTheDroppedCountAndNote_InCoverage()
    {
        var now = DateTime.UtcNow;
        var anchor = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        await SeedCycleAsync(_serverId, ServerName, anchor.AddMinutes(-30), stored: 50, dropped: 10);
        await SeedCycleAsync(_serverId, ServerName, anchor.AddHours(-9), stored: 0, dropped: 100);
        await SeedCycleAsync(_otherServerId, OtherServerName, anchor.AddMinutes(-30), stored: 0, dropped: 1000);

        var json = await McpHotspotTools.AnalyzeWindow(
            _dataService, _serverManager, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(anchor.AddHours(-1)),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: ServerName);

        using var doc = JsonDocument.Parse(json);
        var coverage = doc.RootElement.GetProperty("coverage");
        Assert.Equal(50, coverage.GetProperty("default_trace_growth_events").GetInt32());
        Assert.Equal(10, coverage.GetProperty("default_trace_growth_events_dropped").GetInt64());
        var note = coverage.GetProperty("default_trace_growth_events_note").GetString();
        Assert.Contains("default_trace_growth_events_dropped", note);
        Assert.DoesNotContain("by_event", note);
    }

    [Fact]
    public async Task AnalyzeWindowTempDb_ACycleThatDroppedNothing_ReportsZeroAndNoNote()
    {
        var now = DateTime.UtcNow;
        var anchor = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        await SeedCycleAsync(_serverId, ServerName, anchor.AddMinutes(-30), stored: 3, dropped: 0);

        var json = await McpHotspotTools.AnalyzeWindow(
            _dataService, _serverManager, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(anchor.AddHours(-1)),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: ServerName);

        using var doc = JsonDocument.Parse(json);
        var coverage = doc.RootElement.GetProperty("coverage");
        Assert.Equal(0, coverage.GetProperty("default_trace_growth_events_dropped").GetInt64());
        Assert.Equal(JsonValueKind.Null, coverage.GetProperty("default_trace_growth_events_note").ValueKind);
    }

    private int AddServer(string name)
    {
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = name, IsEnabled = true };
        _serverManager.AddServer(server);
        return RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    /// <summary>One collection cycle: <paramref name="stored"/> tempdb auto-grow rows the cap kept, and the cycle's log row carrying the
    /// collector's own measurement for <paramref name="dropped"/> (none when 0), rendered by the same note grammar the runner writes.</summary>
    private async Task SeedCycleAsync(int serverId, string serverName, DateTime cycleUtc, int stored, int dropped)
    {
        for (var i = 0; i < stored; i++)
        {
            /* Distinct instants and sequences: the read collapses stored copies of one event. */
            await SeedEventAsync(serverId, serverName, cycleUtc.AddMilliseconds(i * 10), "tempdb", 1000L + i + (long)cycleUtc.Minute * 100);
        }

        var note = dropped > 0
            ? CollectorMeasurementNote.Render(new[]
            {
                new CollectorMeasurement(DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement, dropped),
            })
            : null;

        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message, rows_collected)
            VALUES ($1, $2, $3, $4, $5, 'SUCCESS', $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
        cmd.Parameters.Add(new DuckDBParameter { Value = DefaultTraceEventsCollector.Instance.Name });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(cycleUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)note ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = stored });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedEventAsync(int serverId, string serverName, DateTime eventTimeUtc, string databaseName, long sequence)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, duration_us, event_sequence)
VALUES ($1, $2, $3, $4, $5, 'Data File Auto Grow', 92, $6, $7, $8)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(eventTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseName });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseName == "tempdb" ? 25_000L : 2_000_000L });
        cmd.Parameters.Add(new DuckDBParameter { Value = sequence });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }
}
