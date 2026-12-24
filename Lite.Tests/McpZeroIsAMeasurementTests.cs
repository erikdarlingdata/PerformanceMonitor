/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Lite's half of #3541 A12 ("zero is a measurement"), against a real DuckDB, through the real tool methods —
/// the twin of Darling's <c>McpZeroIsAMeasurementLivePostgresTests</c>. The source-level census of both SKUs
/// lives in Darling.Tests (which reads Lite's files); this file is the one that EXECUTES Lite's ladder.
///
/// <para>The health-parser family is the weight-bearing case: eight of its nine reads answered a
/// never-read <c>system_health</c> session with the same <c>empty</c> a healthy quiet hour earns. The four
/// rungs are walked on <c>get_health_parser_memory_node_oom</c> — the rarest category, and therefore the one
/// where "never captured while the session IS being read" is most obviously the healthy measurement and most
/// obviously NOT <c>unavailable</c>.</para>
/// </summary>
public sealed class McpZeroIsAMeasurementTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "ZeroMeasureSrv";

    /* Lite derives the server id from the storage name (see SignificantWaitsToolTests), so seeded rows must
       be written under the same derived value the tool resolves to. */
    private readonly int _serverId;

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public McpZeroIsAMeasurementTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-zeromeasure-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    private static string LoadFixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name));

    /// <summary>A successful system_health_events run every five minutes over the last 25 hours.</summary>
    private async Task SeedSystemHealthRunsAsync()
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var readLock = _duckDb.AcquireReadLock();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 900000 + g.m, server_id, server_name, 'system_health_events', $1::TIMESTAMP - to_minutes(g.m * 5), 12, 'SUCCESS', 0
FROM range(0, 301) AS g(m), (SELECT DISTINCT server_id, server_name FROM system_health_events) AS s";
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
        await cmd.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task TheHealthParserLadder_FourRungs_OnlyTheDeadSessionIsUnavailable()
    {
        var service = new LocalDataService(_duckDb);

        /* Rung 4 — nothing of any type, ever: NOT a clean bill. This is the rung the other eight tools never
           had; before #3541 A12 this read answered "empty" here. */
        var dead = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 24, 50)).RootElement;
        Assert.Equal("unavailable", dead.GetProperty("status").GetString());
        Assert.False(dead.GetProperty("source_observed").GetBoolean());
        Assert.Equal(JsonValueKind.Null, dead.GetProperty("last_captured_at").ValueKind);
        Assert.Equal(0, dead.GetProperty("events_in_window").GetInt32());
        Assert.Contains("NOT an all-clear", dead.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.Contains("system_health session is started", dead.GetProperty("message").GetString()!, StringComparison.Ordinal);

        /* Rung 3 — the session IS being read (another category was stored), this category never: the
           healthy measurement. An OOM that never happened is not a blind spot. */
        var stored = Truncate(DateTime.UtcNow.AddMinutes(-30));
        await SeedEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_system.xml"), Truncate(DateTime.UtcNow.AddMinutes(-31)), stored);

        /* #12948: the collector ran through the whole window, which the measurement needs. */
        await SeedSystemHealthRunsAsync();

        var never = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 24, 50)).RootElement;
        Assert.Equal("empty", never.GetProperty("status").GetString());
        Assert.True(never.GetProperty("source_observed").GetBoolean());
        Assert.Equal(UtcText(stored), never.GetProperty("last_captured_at").GetString());
        Assert.Equal(JsonValueKind.Null, never.GetProperty("last_captured_of_type_at").ValueKind);
        Assert.Contains("the absence is a measurement", never.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", never.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("widen", never.GetProperty("message").GetString()!, StringComparison.Ordinal);

        /* Rung 2 — captured before, outside this window: quiet, and widening reaches it. */
        var oldOom = Truncate(DateTime.UtcNow.AddHours(-48));
        await SeedEventAsync(SystemHealthParser.MemoryNodeOomEvent, LoadFixture("memory_node_oom.xml"), oldOom, oldOom);

        var quiet = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 1, 50)).RootElement;
        Assert.Equal("empty", quiet.GetProperty("status").GetString());
        Assert.True(quiet.GetProperty("source_observed").GetBoolean());
        Assert.Equal(UtcText(oldOom), quiet.GetProperty("last_captured_of_type_at").GetString());
        Assert.Contains("widen hours_back", quiet.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", quiet.GetProperty("message").GetString()!, StringComparison.Ordinal);

        /* The data envelope carries the same witness pair beside its rows. */
        var hit = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 72, 50)).RootElement;
        Assert.Equal(ServerName, hit.GetProperty("server").GetString());
        Assert.True(hit.GetProperty("source_observed").GetBoolean());
        Assert.Equal(UtcText(stored), hit.GetProperty("last_captured_at").GetString());
        Assert.Equal(1, hit.GetProperty("event_count").GetInt32());

        /* Rung 1 — captured IN the window and gated out: the memory-conditions read over the same
           sp_server_diagnostics event, whose SYSTEM component is not a low-memory notification. Healthy, and
           the count of what WAS captured is published so the caller can see the gate did the work. */
        var gated = JsonDocument.Parse(await McpHealthParserTools.GetMemoryConditions(service, _serverManager, ServerName, 1, 50)).RootElement;
        Assert.Equal("empty", gated.GetProperty("status").GetString());
        Assert.Equal(1, gated.GetProperty("events_in_window").GetInt32());
        Assert.Contains("Events ARE being captured", gated.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("widen", gated.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10212, review: the collector's newest-run precondition answers only where the window holds no measured answer. Events of the asked type
    /// captured in the window are rung 1's measurement (the gate dropped them all), so a newest <c>PERMISSIONS</c> run does not replace the healthy
    /// answer with a <c>precondition</c>. Darling's twin is in <c>DarlingMcpHealthParserToolsTests</c>.
    /// </summary>
    [Fact]
    public async Task ARungOneAnswer_IsKept_WhenTheNewestSystemHealthRunWasRefused()
    {
        var service = new LocalDataService(_duckDb);
        var stored = Truncate(DateTime.UtcNow.AddMinutes(-30));
        await SeedEventAsync(SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_system.xml"), Truncate(DateTime.UtcNow.AddMinutes(-31)), stored);
        /* An earlier success keeps the server online (a server with no success on record answers unavailable for an empty ladder rung), so the newest run is the refusal.
           #12948: the successes cover the hour, which the healthy answer needs. */
        for (var minutes = 70; minutes >= 5; minutes -= 5)
        {
            await SeedRunAsync("system_health_events", DateTime.UtcNow.AddMinutes(-minutes), "SUCCESS", null);
        }

        await SeedRunAsync("system_health_events", DateTime.UtcNow.AddMinutes(-1), "PERMISSIONS", "The user does not have permission to perform this action.");

        var gated = JsonDocument.Parse(await McpHealthParserTools.GetMemoryConditions(service, _serverManager, ServerName, 1, 50)).RootElement;

        Assert.Equal("empty", gated.GetProperty("status").GetString());
        Assert.Equal(1, gated.GetProperty("events_in_window").GetInt32());
        Assert.Contains("Events ARE being captured", gated.GetProperty("message").GetString()!, StringComparison.Ordinal);

        /* The same newest run still answers a window that measured nothing: no event of the asked type was ever captured. */
        var never = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 1, 50)).RootElement;
        Assert.Equal("precondition", never.GetProperty("status").GetString());
    }

    /// <summary>
    /// #10235: the collector's newest-run precondition answers ahead of the rung that only says the asked type was captured before the window. An event
    /// of the type from outside the window measures nothing about the window, so a newest <c>PERMISSIONS</c> run names the refused grant instead of the
    /// quiet-window answer. Before that run exists the same read answers the quiet-window rung, so the order is the only thing that changes the answer.
    /// Darling's twin is in <c>DarlingMcpHealthParserToolsTests</c>.
    /// </summary>
    [Fact]
    public async Task ThePrecondition_AnswersAheadOfTheRung_ThatOnlySaysTheTypeWasCapturedBeforeTheWindow()
    {
        var service = new LocalDataService(_duckDb);
        var oldOom = Truncate(DateTime.UtcNow.AddHours(-48));
        await SeedEventAsync(SystemHealthParser.MemoryNodeOomEvent, LoadFixture("memory_node_oom.xml"), oldOom, oldOom);
        /* A success keeps the server online, so the newest run is what the rungs below it are asked about. */
        await SeedRunAsync("system_health_events", DateTime.UtcNow.AddMinutes(-10), "SUCCESS", null);

        var quiet = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 1, 50)).RootElement;
        Assert.Equal("empty", quiet.GetProperty("status").GetString());
        Assert.Equal(UtcText(oldOom), quiet.GetProperty("last_captured_of_type_at").GetString());

        await SeedRunAsync("system_health_events", DateTime.UtcNow.AddMinutes(-1), "PERMISSIONS", "The user does not have permission to perform this action.");

        var refused = JsonDocument.Parse(await McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, 1, 50)).RootElement;
        Assert.Equal("precondition", refused.GetProperty("status").GetString());
    }

    private async Task SeedRunAsync(string collector, DateTime collectionTimeUtc, string status, string? errorMessage)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message)
VALUES ($1, $2, $3, $4, $5, 5, $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = 10_212_000L + _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTimeUtc });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)errorMessage ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    /* #11216: the reply writes a stored capture time as a UTC instant ending in Z. */
    private static string UtcText(DateTime stored) =>
        DateTime.SpecifyKind(stored, DateTimeKind.Utc).ToString("o", System.Globalization.CultureInfo.InvariantCulture);

    private static DateTime Truncate(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    private async Task SeedEventAsync(string eventType, string eventXml, DateTime eventTimeUtc, DateTime collectionTimeUtc)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO system_health_events
    (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTimeUtc });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventTimeUtc });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventType });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventXml });
        await cmd.ExecuteNonQueryAsync();
    }
}
