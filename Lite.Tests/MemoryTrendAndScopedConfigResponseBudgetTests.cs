/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Text;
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
/// #11243: <c>get_memory_trend</c> over a week and <c>get_database_scoped_config</c> over a server with many databases answered past the
/// 32,768-byte response budget with no <c>budget_truncated</c> and no <c>budget_note</c>. Each now keeps whole points (newest first kept) or
/// whole databases (name order, the last ones left off) and says so.
/// </summary>
public sealed class MemoryTrendAndScopedConfigResponseBudgetTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "ResponseBudgetSrv";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public MemoryTrendAndScopedConfigResponseBudgetTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-respbudget-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(),
            ServerName = ServerName,
            IsEnabled = true,
        };
        _serverManager.AddServer(server);

        /* Derived, not stored: seeding under a hardcoded id would write rows the tool looks past. */
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task MemoryTrend_AWeekOfHourlyPoints_IsHeldToTheBudget_KeepingTheNewest()
    {
        const int weekOfHours = 168;
        var end = DateTime.UtcNow.AddMinutes(-10);
        end = new DateTime(end.Ticks - (end.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
        var rows = new StringBuilder();
        for (var i = 0; i < weekOfHours - 2; i++)
        {
            if (i > 0) rows.Append(',');
            rows.Append(CultureInfo.InvariantCulture,
                $"({920000 + i}, TIMESTAMP '{end.AddHours(-i):yyyy-MM-dd HH:mm:ss}', {_serverId}, '{ServerName}', 65536.0, 8192.0, 49152.0, {40000.0 + i}, 35000.0, 5000.0)");
        }

        await ExecuteAsync(@"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name,
     total_physical_memory_mb, available_physical_memory_mb,
     target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, plan_cache_mb)
VALUES " + rows);

        var service = new LocalDataService(_duckDb);

        /* The hourly points are one a bucket at a 60-minute width, so the trend array holds one point per seeded hour. */
        var reply = await McpMemoryTools.GetMemoryTrend(service, _serverManager, ServerName, weekOfHours, bucket_minutes: 60);
        Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);

        var root = JsonDocument.Parse(reply).RootElement;
        var kept = root.GetProperty("trend").GetArrayLength();
        Assert.InRange(kept, 1, weekOfHours - 3);
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains($"only {kept} fit", note, StringComparison.Ordinal);
        Assert.Contains("as_of", note, StringComparison.Ordinal);
        Assert.True(
            note.Contains("bucket_minutes", StringComparison.Ordinal) || note.Contains("hours_back", StringComparison.Ordinal),
            "the note names the argument that narrows the read: " + note);

        var small = JsonDocument.Parse(await McpMemoryTools.GetMemoryTrend(service, _serverManager, ServerName, 6, bucket_minutes: 60)).RootElement;
        Assert.False(small.TryGetProperty("budget_truncated", out var smallCut) && smallCut.ValueKind == JsonValueKind.True);
    }

    [Fact]
    public async Task ScopedConfig_ManyDatabases_IsHeldToTheBudget_KeepingWholeDatabasesInNameOrder()
    {
        const int databaseCount = 120;
        string[] settings = ["MAXDOP", "LEGACY_CARDINALITY_ESTIMATION", "PARAMETER_SNIFFING", "QUERY_OPTIMIZER_HOTFIXES", "OPTIMIZE_FOR_AD_HOC_WORKLOADS", "LAST_QUERY_PLAN_STATS"];
        var at = DateTime.UtcNow.AddMinutes(-5);
        at = new DateTime(at.Ticks - (at.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);

        var rows = new StringBuilder();
        var id = 930000;
        for (var d = 0; d < databaseCount; d++)
        {
            foreach (var setting in settings)
            {
                if (rows.Length > 0) rows.Append(',');
                rows.Append(CultureInfo.InvariantCulture,
                    $"({id++}, TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}', {_serverId}, '{ServerName}', 'Tenant{d:D4}', '{setting}', '0', 'PRIMARY')");
            }
        }

        await ExecuteAsync(@"
INSERT INTO database_scoped_config
    (config_id, capture_time, server_id, server_name, database_name, configuration_name, value, value_for_secondary)
VALUES " + rows);

        var service = new LocalDataService(_duckDb);
        var reply = await McpConfigTools.GetDatabaseScopedConfig(service, _serverManager, ServerName);
        Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);

        var root = JsonDocument.Parse(reply).RootElement;
        var databases = root.GetProperty("databases");
        var kept = databases.GetArrayLength();
        Assert.InRange(kept, 1, databaseCount - 1);
        Assert.Equal(kept, root.GetProperty("database_count").GetInt32());
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains($"only {kept} fit", note, StringComparison.Ordinal);
        Assert.Contains("database_name", note, StringComparison.Ordinal);

        /* Whole databases, in name order from the first: every kept database still holds all its settings, and the first one left off is named. */
        Assert.Equal("Tenant0000", databases[0].GetProperty("database_name").GetString());
        Assert.Equal(settings.Length, databases[kept - 1].GetProperty("settings").GetArrayLength());
        Assert.Contains($"Tenant{kept:D4}", note, StringComparison.Ordinal);

        var one = JsonDocument.Parse(await McpConfigTools.GetDatabaseScopedConfig(service, _serverManager, ServerName, "Tenant0005")).RootElement;
        Assert.Equal(1, one.GetProperty("databases").GetArrayLength());
        Assert.False(one.TryGetProperty("budget_truncated", out var oneCut) && oneCut.ValueKind == JsonValueKind.True);
    }

    private async Task ExecuteAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }
}
