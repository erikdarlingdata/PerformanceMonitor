/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11044: get_server_config_changes with no capture stored, Darling's twin. Every logged server_config run a TIMEOUT means nothing was
/// read from the server, so the answer is unavailable, not an empty all-clear. One SUCCESS run among them puts it back to empty: the
/// collector ran and stored nothing. Own <see cref="DuckDbInitializer"/> per test.
/// </summary>
public sealed class ServerConfigChangesFailedRunsLiteTests : IDisposable
{
    private const string ServerName = "ConfigFailedRunsServer";
    private const string AsOf = "2026-09-10T12:00:00Z";
    private static readonly DateTime Anchor = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Unspecified);

    private readonly int _serverId;
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private readonly ServerManager _serverManager;

    public ServerConfigChangesFailedRunsLiteTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "ServerConfigFailedRuns_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);

        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seed.Dispose();
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private async Task<JsonElement> CallAsync()
    {
        _seed.Flush();
        return JsonDocument.Parse(await McpConfigHistoryTools.GetServerConfigChanges(new LocalDataService(_duckDb), _serverManager, ServerName, 24, as_of: AsOf)).RootElement;
    }

    /// <summary>Three server_config runs, the oldest <paramref name="oldestStatus"/> and the two after it TIMEOUT, and a recent run of
    /// another collector, so the server is collecting now (not offline).</summary>
    private async Task SeedAsync(string oldestStatus)
    {
        await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $3, $4, 'server_config', $5, 30000, $8, 0),
       ($2, $3, $4, 'server_config', $6, 30000, 'TIMEOUT', 0),
       ($9, $3, $4, 'server_config', $7, 30000, 'TIMEOUT', 0),
       ($10, $3, $4, 'wait_stats', $11, 12, 'SUCCESS', 0)",
            1L, 2L, _serverId, ServerName, Anchor.AddHours(-3), Anchor.AddHours(-2), Anchor.AddHours(-1), oldestStatus, 3L, 4L, Anchor.AddMinutes(-1));
    }

    [Fact]
    public async Task ServerConfig_WithNoCaptureAndEveryRunTimedOut_IsUnavailable()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedAsync("TIMEOUT");

        var root = await CallAsync();

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Contains("Every server_config run in the retained collection log", root.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ServerConfig_WithNoCaptureAndOneSuccessfulRun_IsEmpty()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedAsync("SUCCESS");

        var root = await CallAsync();

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }
}
