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
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14511: <c>get_collection_health</c> for one collector of one server, and the default answer that only names healthy
/// collectors. Lite's twin of Darling's <c>CollectionHealthOneCollectorLiveTests</c>.</summary>
public sealed class CollectionHealthOneCollectorToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "OneCollectorSrv";
    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;
    private readonly ITestOutputHelper _output;

    public CollectionHealthOneCollectorToolTests(SharedDuckDbFixture fixture, ITestOutputHelper output)
    {
        _output = output;
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-onecollector-" + Guid.NewGuid().ToString("N"));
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

    private static string[] Collectors() =>
        CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer)
            .Select(d => d.Name)
            .ToArray();

    private static string[] Names(JsonElement root, string key) =>
        root.GetProperty(key).EnumerateArray().Select(n => n.GetString()!).ToArray();

    /// <summary>Healthy throughout, except <paramref name="failing"/>. <paramref name="notLogged"/> has no run.</summary>
    private async Task SeedAsync(string? failing = null, string? notLogged = null)
    {
        foreach (var name in Collectors().Where(n => n != notLogged))
        {
            var zero = CollectorHealthClassifier.IsEventCollector(name) || CollectorHealthClassifier.IsZeroNormalCollector(name);
            await SeedRunsAsync(name, name == failing ? "ERROR" : "SUCCESS", name == failing || zero ? 0 : 40, name == failing ? "simulated failure" : null);
        }
    }

    private async Task<JsonElement> ReadAsync(string? collector = null, bool fullDetail = false)
    {
        var json = await McpHealthTools.GetCollectionHealth(
            new LocalDataService(_duckDb), _serverManager, ServerName, full_detail: fullDetail, collector_name: collector);
        _output.WriteLine($"collector_name={collector ?? "(none)"}, full_detail={fullDetail}, {Collectors().Length} collectors: {json.Length:N0} characters");
        return JsonDocument.Parse(json).RootElement;
    }

    [Fact]
    public async Task OneCollector_AnswersItsFullRow_AndNothingAboutTheOthers()
    {
        await SeedAsync(failing: "memory_stats");

        var root = await ReadAsync("wait_stats");
        Assert.Equal(["server", "server_connection", "service", "collectors"], root.EnumerateObject().Select(p => p.Name));
        var row = Assert.Single(root.GetProperty("collectors").EnumerateArray());
        Assert.Equal("wait_stats", row.GetProperty("collector").GetString());

        var all = await ReadAsync(fullDetail: true);
        var fullRows = all.GetProperty("collectors").EnumerateArray().ToArray();
        Assert.NotEmpty(fullRows);
        Assert.Equal(fullRows[0].EnumerateObject().Select(p => p.Name), row.EnumerateObject().Select(p => p.Name));
    }

    [Fact]
    public async Task AnUnknownCollector_IsRefusedWithTheClosestNames_AndOneThatNeverRanSaysSo()
    {
        await SeedAsync(notLogged: "tempdb_stats");

        var refused = await ReadAsync("wait_stat");
        Assert.Equal("invalid", refused.GetProperty("status").GetString());
        Assert.Contains("wait_stats", refused.GetProperty("message").GetString(), StringComparison.Ordinal);

        Assert.Equal("unavailable", (await ReadAsync("tempdb_stats")).GetProperty("status").GetString());

        /* A PostgreSQL collector never runs on SQL Server, so the answer gives the engine's reason. */
        var gated = Assert.Single((await ReadAsync("pg_database_stats")).GetProperty("collectors").EnumerateArray());
        Assert.Equal("not_collected", gated.GetProperty("status").GetString());
    }

    [Fact]
    public async Task AnEmptyLog_StillGivesTheAskedCollectorsOwnReason()
    {
        var gated = await ReadAsync("pg_database_stats");
        Assert.Equal(["server", "server_connection", "service", "collectors"], gated.EnumerateObject().Select(p => p.Name));
        var row = Assert.Single(gated.GetProperty("collectors").EnumerateArray());
        Assert.Equal("not_collected", row.GetProperty("status").GetString());
        Assert.Contains("PostgreSQL", row.GetProperty("message").GetString(), StringComparison.Ordinal);

        var never = await ReadAsync("wait_stats");
        Assert.Equal("unavailable", never.GetProperty("status").GetString());
        Assert.Contains("wait_stats", never.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.True(never.TryGetProperty("service", out _));
    }

    [Fact]
    public async Task AnAlwaysOnCollectorWithNoRow_SaysAlwaysOnIsOff()
    {
        await SeedAsync(notLogged: "ag_replica_states");
        await SeedAlwaysOnOffAsync();

        var root = await ReadAsync("ag_replica_states");
        Assert.True(root.TryGetProperty("collectors", out var rows), root.GetRawText());
        var row = Assert.Single(rows.EnumerateArray());
        Assert.Equal("not_collected", row.GetProperty("status").GetString());
        Assert.Equal(CollectorHealthClassifier.AlwaysOnOffMessage, row.GetProperty("message").GetString());
    }

    [Fact]
    public async Task AHealthyServer_AnswersUnder8000Characters_AndNamesEveryCollectorOnce()
    {
        await SeedAsync();

        var root = await ReadAsync();
        Assert.True(root.GetRawText().Length < 8_000, $"the default answer is {root.GetRawText().Length:N0} characters");
        Assert.Empty(root.GetProperty("collectors").EnumerateArray());
        Assert.Equal(
            Collectors().Order(StringComparer.Ordinal),
            Names(root, "healthy_collectors").Concat(Names(root, "healthy_zero_rows_collectors")).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task AFailingCollector_KeepsItsRow_AndIsInNoHealthyList()
    {
        await SeedAsync(failing: "memory_stats");

        var root = await ReadAsync();
        var row = Assert.Single(root.GetProperty("collectors").EnumerateArray());
        Assert.Equal("memory_stats", row.GetProperty("collector").GetString());
        Assert.NotEqual("HEALTHY", row.GetProperty("status").GetString());
        Assert.Equal(6, row.GetProperty("errors").GetInt32());
        Assert.Equal("simulated failure", row.GetProperty("last_error").GetString());
        Assert.DoesNotContain("memory_stats", Names(root, "healthy_collectors"));
        Assert.DoesNotContain("memory_stats", Names(root, "healthy_zero_rows_collectors"));
        Assert.Equal("ok", root.GetProperty("skipped_cycles").GetProperty("status").GetString());
    }

    private async Task SeedAlwaysOnOffAsync()
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= await OpenAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition,
     cpu_count, hyperthread_ratio, physical_memory_mb, is_hadr_enabled)
VALUES ($1, $2, $3, $4, 'Developer Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, FALSE)";
        cmd.Parameters.Add(new DuckDBParameter { Value = -_nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-1), DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedRunsAsync(string collector, string status, int rowsCollected, string? errorMessage)
    {
        var now = DateTime.UtcNow;
        for (var i = 0; i < 6; i++)
        {
            await SeedLogAsync(collector, now.AddMinutes(-i * 30 - 2), status, rowsCollected, errorMessage);
        }
    }

    private async Task SeedLogAsync(string collector, DateTime collectionTimeUtc, string status, int rowsCollected, string? errorMessage)
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= await OpenAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 50, $6, $7, $8, 40, 10)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)errorMessage ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = rowsCollected });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<DuckDBConnection> OpenAsync()
    {
        var connection = new DuckDBConnection(_duckDb.ConnectionString);
        await connection.OpenAsync();
        return connection;
    }
}
