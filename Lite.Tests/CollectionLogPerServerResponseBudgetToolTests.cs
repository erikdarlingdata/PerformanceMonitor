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
using System.Text;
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
/// #4198's per-server pass, Lite's twin of <c>Darling.Tests/McpCollectionLogPerServerResponseBudgetLivePostgresTests</c>:
/// <c>get_collection_log</c>'s ONE-SERVER form at DEFAULT arguments stays under
/// <see cref="McpResponseBudget.DefaultBytes"/> on a store with more rows than the new default row count.
/// No rig: Lite's store is local DuckDB (<see cref="SharedDuckDbFixture"/>).
/// </summary>
public sealed class CollectionLogPerServerResponseBudgetToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "PerServerBudgetSrv";

    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public CollectionLogPerServerResponseBudgetToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-collogperserver-" + Guid.NewGuid().ToString("N"));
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
    public async Task PerServerDefaultCall_StaysUnderTheResponseBudget()
    {
        var service = new LocalDataService(_duckDb);

        for (var i = 0; i < 200; i++)
        {
            var when = DateTime.UtcNow.AddMinutes(-(i + 1));
            /* One in ten carries a moderate error_message, the same mix as Darling's twin. */
            var error = i % 10 == 0
                ? "Timeout expired. The timeout period elapsed prior to completion of the operation or the monitored-server round trip is not responding."
                : null;
            await SeedLogAsync(_serverId, ServerName, i % 3 == 0 ? "query_store" : "wait_stats", when, 100 + i, error);
        }

        var json = await McpHealthTools.GetCollectionLog(service, _serverManager, server_name: ServerName, hours_back: 24);
        var bytes = Encoding.UTF8.GetByteCount(json);
        Assert.True(bytes <= McpResponseBudget.DefaultBytes,
            $"Per-server default call was {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");
    }

    /// <summary>#6180: a caller who asks for limit 1000 on a store holding more runs than fit still gets an answer within the
    /// budget: whole runs, newest first, with the page fields describing what was served and a note saying how to read the rest.</summary>
    [Fact]
    public async Task PerServerLargeLimit_AnswersWithinTheBudget_AndSaysItWasCut()
    {
        var service = new LocalDataService(_duckDb);
        for (var i = 0; i < 300; i++)
        {
            await SeedLogAsync(_serverId, ServerName, i % 3 == 0 ? "query_store" : "wait_stats", DateTime.UtcNow.AddMinutes(-(i + 1)), 100 + i, null);
        }

        var json = await McpHealthTools.GetCollectionLog(service, _serverManager, server_name: ServerName, hours_back: 24, limit: 1000);
        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes,
            $"limit 1000 was {Encoding.UTF8.GetByteCount(json):N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

        using var doc = System.Text.Json.JsonDocument.Parse(json);
        var root = doc.RootElement;
        var returned = root.GetProperty("runs").GetArrayLength();
        Assert.True(root.GetProperty("truncated").GetBoolean());
        Assert.Equal(300, root.GetProperty("runs_total").GetInt32());
        Assert.Equal(returned, root.GetProperty("runs_returned").GetInt32());
        Assert.InRange(returned, 1, 299);
        Assert.Equal(returned, root.GetProperty("run_count").GetInt32());
        Assert.Contains("as_of", root.GetProperty("size_note").GetString(), StringComparison.Ordinal);

        /* A request that fits is not marked cut. */
        var small = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, server_name: ServerName, hours_back: 24, limit: 10));
        Assert.Equal(10, small.RootElement.GetProperty("runs").GetArrayLength());
        Assert.Equal(System.Text.Json.JsonValueKind.Null, small.RootElement.GetProperty("size_note").ValueKind);
    }

    /// <summary>#13456, Darling's twin: a duration floor ranks the runs slowest first, so the note names a filter that lists other runs and not the oldest time returned.</summary>
    [Fact]
    public async Task SlowestFirst_TheNoteListsOtherRuns()
    {
        var service = new LocalDataService(_duckDb);
        /* The older a run, the slower it is, so the oldest run is on the first page. */
        for (var i = 1; i <= 300; i++)
        {
            await SeedLogAsync(_serverId, ServerName, i % 3 == 0 ? "query_store" : "wait_stats", DateTime.UtcNow.AddMinutes(-i), 1000 + i, null);
        }

        foreach (var server in new[] { ServerName, "*" })
        {
            async Task<System.Text.Json.JsonElement> Read(string? collector = null) => System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(
                service, _serverManager, server_name: server, hours_back: 24, limit: 1000, min_duration_ms: 1, collector_name: collector)).RootElement.Clone();
            static string[] Times(System.Text.Json.JsonElement root) => root.GetProperty("runs").EnumerateArray().Select(r => r.GetProperty("collection_time").GetString()!).ToArray();

            var first = await Read();
            var note = first.GetProperty("size_note").GetString();
            Assert.DoesNotContain("oldest_returned_collection_time", note, StringComparison.Ordinal);
            Assert.Contains("collector_name", note, StringComparison.Ordinal);

            var one = await Read("query_store");
            Assert.NotEmpty(Times(one).Except(Times(first)));
            Assert.DoesNotContain("collector_name", one.GetProperty("size_note").GetString() ?? "", StringComparison.Ordinal);
        }
    }

    /// <summary>#8571 item 1, Darling's twin: runs_total is the count of the runs that matched in the window, not the page the limit left.</summary>
    [Fact]
    public async Task RunsTotal_IsTheMatchedCount_WhenTheLimitCutsThePage()
    {
        var service = new LocalDataService(_duckDb);
        for (var i = 0; i < 5; i++)
        {
            await SeedLogAsync(_serverId, ServerName, i < 3 ? "query_store" : "wait_stats", DateTime.UtcNow.AddMinutes(-(i + 1)), 100 + i, null);
        }

        using var cut = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, server_name: ServerName, hours_back: 24, limit: 2));
        Assert.True(cut.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal(2, cut.RootElement.GetProperty("runs_returned").GetInt32());
        Assert.Equal(5, cut.RootElement.GetProperty("runs_total").GetInt32());

        using var filtered = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, server_name: ServerName, hours_back: 24, limit: 1, collector_name: "query_store"));
        Assert.Equal(3, filtered.RootElement.GetProperty("runs_total").GetInt32());

        using var whole = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, server_name: ServerName, hours_back: 24, limit: 50));
        Assert.False(whole.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal(5, whole.RootElement.GetProperty("runs_total").GetInt32());
    }

    /// <summary>#8571 item 1, the fleet form: runs_total is the count of the runs that matched across every enabled server, not the over-fetched page.</summary>
    [Fact]
    public async Task FleetRunsTotal_IsTheMatchedCountAcrossServers_WhenTheLimitCutsThePage()
    {
        var service = new LocalDataService(_duckDb);

        const string secondName = "PerServerBudgetSrvTwo";
        var second = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = secondName, IsEnabled = true };
        _serverManager.AddServer(second);
        var secondId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(second));

        /* Three query_store and two wait_stats runs on each server: ten runs in all, six of them query_store. */
        for (var i = 0; i < 5; i++)
        {
            var collector = i < 3 ? "query_store" : "wait_stats";
            await SeedLogAsync(_serverId, ServerName, collector, DateTime.UtcNow.AddMinutes(-(i + 1)), 100 + i, null);
            await SeedLogAsync(secondId, secondName, collector, DateTime.UtcNow.AddMinutes(-(i + 1)), 200 + i, null);
        }

        using var cut = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, hours_back: 24, limit: 3));
        Assert.Equal("fleet", cut.RootElement.GetProperty("scope").GetString());
        Assert.True(cut.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal(3, cut.RootElement.GetProperty("runs_returned").GetInt32());
        Assert.Equal(10, cut.RootElement.GetProperty("runs_total").GetInt32());

        using var filtered = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, hours_back: 24, limit: 2, collector_name: "query_store"));
        Assert.Equal(6, filtered.RootElement.GetProperty("runs_total").GetInt32());

        using var whole = System.Text.Json.JsonDocument.Parse(await McpHealthTools.GetCollectionLog(service, _serverManager, hours_back: 24, limit: 50));
        Assert.False(whole.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal(10, whole.RootElement.GetProperty("runs_total").GetInt32());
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

    private async Task SeedLogAsync(int serverId, string serverName, string collector, DateTime collectionTimeUtc, double durationMs, string? errorMessage)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = durationMs });
        cmd.Parameters.Add(new DuckDBParameter { Value = errorMessage is null ? "SUCCESS" : "ERROR" });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)errorMessage ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = 10 });
        cmd.Parameters.Add(new DuckDBParameter { Value = durationMs * 0.8 });
        cmd.Parameters.Add(new DuckDBParameter { Value = durationMs * 0.2 });
        await cmd.ExecuteNonQueryAsync();
    }
}
