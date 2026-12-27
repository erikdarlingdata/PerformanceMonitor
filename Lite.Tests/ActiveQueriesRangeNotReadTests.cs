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
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13720, Lite's half: a range in which every run of an Azure SQL Database server failed for the picked database is not empty.
/// </summary>
public sealed class ActiveQueriesRangeNotReadTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "ActiveRangeNotReadSrv";
    private const string Missed = "PmTwo";
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = 1;

    public ActiveQueriesRangeNotReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-active-range-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, DisplayName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    private static DateTime Ago(double minutes) => DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-minutes), DateTimeKind.Unspecified);

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values) command.Parameters.Add(new DuckDBParameter { Value = value });
        await command.ExecuteNonQueryAsync();
    }

    private Task LogAsync(double minutesAgo, string? note) => ExecAsync(
        "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1, $2, $3, 'query_snapshots', $4, 1000, 'SUCCESS', $5, 1)",
        _nextId++, _serverId, ServerName, Ago(minutesAgo), (object?)note ?? DBNull.Value);

    private async Task<JsonElement> AskAsync(string? database, string? wait = null) =>
        JsonDocument.Parse(await McpSessionTools.GetActiveQueries(_dataService, _serverManager, ServerName, database_name: database, wait_type: wait, related: wait != null)).RootElement.Clone();

    private static string? Incomplete(JsonElement answer) =>
        (answer.TryGetProperty("hints", out var hints) ? hints : answer).TryGetProperty("snapshot_incomplete", out var text) ? text.GetString() : null;

    [Fact]
    public async Task ARangeInWhichNoRunReadThePickedDatabase_IsUnavailable_AndOneRunThatDidMakesItEmpty()
    {
        await ExecAsync(
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES (1, $1, $2, $3, 'SQL Azure', '12.0.2000.8', 'RTM', 5, 0)",
            Ago(10), _serverId, ServerName);
        await ExecAsync(
            "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, total_elapsed_time_ms, request_id) VALUES (1, $1, $2, $3, 81, 'PmOne', 'SELECT 1', 'running', 0, 100, 4500, 0)",
            Ago(4), _serverId, ServerName);
        foreach (var minutesAgo in new[] { 5.0, 4.0, 3.0 })
            await LogAsync(minutesAgo, EnumeratedCollectorDriver.BuildPartialFailureNote(1, 3, [Missed], "timeout"));

        var none = await AskAsync(Missed);
        Assert.Equal("unavailable", none.GetProperty("status").GetString());
        Assert.Contains(Missed, Incomplete(none), StringComparison.Ordinal);
        Assert.Contains(Missed, none.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Null(Incomplete(await AskAsync("PmOne")));
        var rows = await AskAsync(null);
        Assert.Equal(1, rows.GetProperty("queries").GetArrayLength());
        Assert.Contains("3 of 3", Incomplete(rows), StringComparison.Ordinal);

        await LogAsync(1, null);
        var some = await AskAsync(Missed);
        Assert.Equal("empty", some.GetProperty("status").GetString());
        Assert.Contains("3 of 4", Incomplete(some), StringComparison.Ordinal);
        Assert.True(some.GetProperty("hints").TryGetProperty("window_truncated", out _));
        var drill = await AskAsync(null, "ASYNC_NETWORK_IO");
        Assert.Equal("empty", drill.GetProperty("status").GetString());
        Assert.Contains("3 of 4", Incomplete(drill), StringComparison.Ordinal);

        await ExecAsync("UPDATE server_properties SET engine_edition = 3 WHERE server_id = $1", _serverId);
        Assert.Null(Incomplete(await AskAsync(Missed)));
    }
}
