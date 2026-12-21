/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12396: the availability group collectors and their distributed link collectors store nothing on a server without the
/// feature, and get_collection_health counted them among the collectors that need a look beside a HEALTHY band. They read as
/// an explained zero now, whole in the default call, a collector that stored rows and then stored none still reads as
/// stopped, and the default call cuts output_finding at a word boundary.
/// </summary>
public sealed class CollectionHealthDagLinkZeroToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "DagLinkZeroSrv";

    private static readonly string[] FeatureCollectors =
    {
        "ag_replica_states", "ag_database_replica_states", "dag_link_states", "dag_link_db_states",
    };

    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public CollectionHealthDagLinkZeroToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-daglinkzero-" + Guid.NewGuid().ToString("N"));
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

    [Fact]
    public async Task CollectorsOfAFeatureTheServerLacks_ReadAsAnExplainedZero_WholeInTheDefaultCall()
    {
        await SeedRunsAsync("wait_stats", 40);
        await SeedRunsAsync("running_jobs", 0);
        foreach (var name in FeatureCollectors)
        {
            await SeedRunsAsync(name, 0);
        }

        var cut = Rows(await ReadAsync(fullDetail: false));
        var whole = Rows(await ReadAsync(fullDetail: true));
        var established = whole["running_jobs"].GetProperty("output_finding").GetString();
        Assert.False(string.IsNullOrWhiteSpace(established));

        foreach (var name in FeatureCollectors)
        {
            Assert.Equal("HEALTHY", cut[name].GetProperty("status").GetString());
            Assert.Equal(established, whole[name].GetProperty("output_finding").GetString());
            Assert.Equal(established, cut[name].GetProperty("output_finding").GetString());
            Assert.False(cut[name].TryGetProperty("output_finding_truncated", out var truncated) && truncated.GetBoolean());
        }
    }

    [Theory]
    [InlineData("ag_replica_states")]
    [InlineData("ag_database_replica_states")]
    [InlineData("dag_link_states")]
    [InlineData("dag_link_db_states")]
    public async Task CollectorThatStoredRowsAndNowStoresNone_StillReadsAsStopped(string collector)
    {
        await SeedRunsAsync("wait_stats", 40);
        for (var i = 0; i < 4; i++)
        {
            await SeedLogAsync(collector, DateTime.UtcNow.AddMinutes(-310 - i * 30), 5);
        }

        await SeedRunsAsync(collector, 0);

        var row = Rows(await ReadAsync(fullDetail: false))[collector];

        Assert.NotEqual("HEALTHY", row.GetProperty("status").GetString());
        Assert.True(row.GetProperty("regressed_from_productive").GetBoolean());
    }

    [Fact]
    public async Task OutputFinding_CutByTheDefaultCall_EndsAtAWholeWord()
    {
        await SeedRunsAsync("wait_stats", 40);
        await SeedRunsAsync("database_scoped_config", 0);

        var cut = Rows(await ReadAsync(fullDetail: false))["database_scoped_config"];
        var shown = cut.GetProperty("output_finding").GetString()!;
        var full = Rows(await ReadAsync(fullDetail: true))["database_scoped_config"].GetProperty("output_finding").GetString()!;

        Assert.True(cut.GetProperty("output_finding_truncated").GetBoolean());
        var kept = 0;
        while (kept < shown.Length && kept < full.Length && shown[kept] == full[kept])
        {
            kept++;
        }

        Assert.InRange(kept, 1, full.Length - 1);
        Assert.True(char.IsWhiteSpace(full[kept]), "the cut text stops mid-word");
    }

    private static Dictionary<string, JsonElement> Rows(JsonElement root) =>
        root.GetProperty("collectors").EnumerateArray().ToDictionary(c => c.GetProperty("collector").GetString()!);

    private async Task<JsonElement> ReadAsync(bool fullDetail)
    {
        var json = await McpHealthTools.GetCollectionHealth(new LocalDataService(_duckDb), _serverManager, ServerName, fullDetail);
        return JsonDocument.Parse(json).RootElement;
    }

    private async Task SeedRunsAsync(string collector, int rowsCollected)
    {
        var now = DateTime.UtcNow;
        for (var i = 0; i < 6; i++)
        {
            await SeedLogAsync(collector, now.AddMinutes(-i * 30 - 2), rowsCollected);
        }
    }

    private async Task SeedLogAsync(string collector, DateTime collectionTimeUtc, int rowsCollected)
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= await OpenAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 50, 'SUCCESS', NULL, $6, 40, 10)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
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
