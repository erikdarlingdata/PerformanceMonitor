/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10212, review: <c>get_client_timeouts</c> answers <c>empty</c> after ONE fresh successful attention run only when the window holds no count row.
/// A run that stored a count row measured something a single run cannot span, so calling the window a true negative would hide the timeouts it
/// counted. Darling's twin is <c>ClientTimeoutsToolLiveTests</c>.
/// </summary>
public sealed class ClientTimeoutsHealthyEmptyToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "TimeoutHealthyEmptyServer";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public ClientTimeoutsHealthyEmptyToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "ClientTimeoutsHealthyEmpty_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_configDir)) Directory.Delete(_configDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task ASingleFreshRun_WithNoCountRow_IsEmpty()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync(now, withCountRow: false);

        var json = await McpClientTimeoutTools.GetClientTimeouts(new LocalDataService(_duckDb), _serverManager, ServerName, 1, 20, now.ToString("o"));

        Assert.Equal("empty", StatusOf(json));
    }

    [Fact]
    public async Task ASingleFreshRun_ThatStoredACountRow_IsNotEmpty()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync(now, withCountRow: true);

        var json = await McpClientTimeoutTools.GetClientTimeouts(new LocalDataService(_duckDb), _serverManager, ServerName, 1, 20, now.ToString("o"));

        Assert.NotEqual("empty", StatusOf(json));
        Assert.Equal("unavailable", StatusOf(json));
    }

    private async Task SeedRunAsync(DateTime now, bool withCountRow)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await ExecAsync(connection,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ($1, $2, $3, $4, $5, 5, 'SUCCESS')",
            10_212_000L, _serverId, ServerName, AttentionWindowSql.CollectorName, now.AddSeconds(-20));
        if (withCountRow)
        {
            await ExecAsync(connection,
                "INSERT INTO attention_events (attention_event_id, collection_time, server_id, server_name, event_kind, attention_count) VALUES ($1, $2, $3, $4, 'count', 4)",
                10_212_100L, now.AddSeconds(-18), _serverId, ServerName);
        }
    }

    private static string StatusOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.GetProperty("status").GetString()!;
    }

    private static async Task ExecAsync(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
