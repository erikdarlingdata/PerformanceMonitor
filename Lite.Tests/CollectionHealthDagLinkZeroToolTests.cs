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
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12396: the distributed availability group link collectors store nothing on a server with no distributed group, and
/// get_collection_health counted them among the collectors that need a look beside a HEALTHY band. They read as an
/// explained zero now, a link collector that stored rows and then stored none still reads as stopped, and the default
/// call cuts output_finding at a word boundary.
/// </summary>
public sealed class CollectionHealthDagLinkZeroToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "DagLinkZeroSrv";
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
    public async Task DagLinkCollectors_OnAServerWithNoDistributedGroup_AreNotCountedAsNeedingALook()
    {
        await SeedRunsAsync("wait_stats", 40);
        await SeedRunsAsync("dag_link_states", 0);
        await SeedRunsAsync("dag_link_db_states", 0);

        var root = await ReadAsync(fullDetail: false);
        var rows = root.GetProperty("collectors").EnumerateArray().ToDictionary(c => c.GetProperty("collector").GetString()!);
        var note = root.GetProperty("collector_detail_note").GetString()!;

        foreach (var name in new[] { "dag_link_states", "dag_link_db_states" })
        {
            Assert.Equal("HEALTHY", rows[name].GetProperty("status").GetString());
            Assert.False(string.IsNullOrWhiteSpace(rows[name].GetProperty("output_finding").GetString()));
        }

        Assert.Contains(" 0 need a look", note, StringComparison.Ordinal);
        Assert.Contains(" 2 are HEALTHY and stored nothing", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task DagLinkCollector_ThatStoredRowsAndNowStoresNone_StillReadsAsStopped()
    {
        await SeedRunsAsync("wait_stats", 40);
        for (var i = 0; i < 4; i++)
        {
            await SeedLogAsync("dag_link_states", DateTime.UtcNow.AddMinutes(-310 - i * 30), 5);
        }

        await SeedRunsAsync("dag_link_states", 0);

        var root = await ReadAsync(fullDetail: false);
        var rows = root.GetProperty("collectors").EnumerateArray().ToDictionary(c => c.GetProperty("collector").GetString()!);
        var note = root.GetProperty("collector_detail_note").GetString()!;

        var link = rows["dag_link_states"];
        Assert.NotEqual("HEALTHY", link.GetProperty("status").GetString());
        Assert.True(link.GetProperty("regressed_from_productive").GetBoolean());
        Assert.Contains(" 1 needs a look", note, StringComparison.Ordinal);
        Assert.DoesNotContain("stored nothing", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task OutputFinding_CutByTheDefaultCall_EndsAtAWholeWord()
    {
        await SeedRunsAsync("wait_stats", 40);
        await SeedRunsAsync("running_jobs", 0);

        var cut = (await ReadAsync(fullDetail: false)).GetProperty("collectors").EnumerateArray()
            .Single(c => c.GetProperty("collector").GetString() == "running_jobs");
        var whole = (await ReadAsync(fullDetail: true)).GetProperty("collectors").EnumerateArray()
            .Single(c => c.GetProperty("collector").GetString() == "running_jobs");

        Assert.True(cut.GetProperty("output_finding_truncated").GetBoolean());
        var shown = cut.GetProperty("output_finding").GetString()!;
        var kept = shown[..shown.IndexOf("...", StringComparison.Ordinal)];
        var full = whole.GetProperty("output_finding").GetString()!;
        Assert.StartsWith(kept, full, StringComparison.Ordinal);
        Assert.True(char.IsWhiteSpace(full[kept.Length]), "the cut text stops mid-word");
    }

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
