/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Darling.Tests;
using Lite.Tests;
using Microsoft.Extensions.DependencyInjection;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #14514: what Lite's MCP server answers about a server nothing has been collected from for weeks. Every call is a <c>tools/call</c>
/// through the host's own filter list. Darling's twin is <c>McpOfflineServerAnswersLiveTests</c>.
/// </summary>
public sealed class McpOfflineServerAnswersTests : IClassFixture<SharedDuckDbFixture>, IAsyncLifetime
{
    private static readonly string[] CollectedReads =
    [
        "get_wait_stats", "get_memory_stats", "get_perfmon_stats", "get_file_io_stats", "get_query_store_top", "get_object_locking", "get_server_config",
    ];

    /// <summary>They read the app's schedules and the investigation requests from services this host only stands in for.</summary>
    private static readonly string[] NotServedHere = ["get_collector_schedules", "list_investigation_requests"];

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), "pmlite-offlineanswers-" + Guid.NewGuid().ToString("N"));
    private readonly ServerManager _serverManager;
    private readonly LocalDataService _service;
    private McpInProcessHost? _host;
    private long _nextId = 1_000_000_000;

    public McpOfflineServerAnswersTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        _service = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(_service, _serverManager);
    }

    public async ValueTask InitializeAsync() =>
        _host = await McpInProcessHost.StartAsync(
            McpWholeNumberArgumentTests.LiteToolTypes(),
            type => McpServedSchema.IsServiceParameter(type) && type != typeof(McpToolGuideCatalog) && type != typeof(ModelContextProtocol.Server.McpServer),
            type => type == typeof(IInvestigationRequestStore)
                ? NotificationRoutesMcpTests.RouteUseStore.Create(new Dictionary<int, (int LastHour, int LastDay)>())
                : null,
            installGuard: false,
            TestContext.Current.CancellationToken,
            builder =>
            {
                builder.WithRequestFilters(filters => McpHostService.AddCallToolFiltersWithLookupDeadline(filters, TimeSpan.FromMinutes(2)));
                builder.Services.AddSingleton(_service);
                builder.Services.AddSingleton(_serverManager);
                builder.Services.AddSingleton(new AnalysisService(_duckDb));
            });

    public async ValueTask DisposeAsync()
    {
        if (_host is not null) await _host.DisposeAsync();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task AnOfflineServer_IsNamedOffline_ByEveryReadThatFoundNoCollectedData()
    {
        const string server = "OfflineGone";
        await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));

        var wrong = new List<string>();
        foreach (var tool in CollectedReads)
        {
            var answer = await CallAsync(tool, server);
            if (!SaysOffline(answer, server) || ((string?)answer["message"])!.Contains("may not", StringComparison.Ordinal))
            {
                wrong.Add($"{tool}: {Short(answer)}");
            }
        }

        var asked = 0;
        foreach (var tool in _host!.RegisteredTools.Select(t => t.ProtocolTool).Where(t => !McpWritePolicy.IsWrite(t.Name) && !NotServedHere.Contains(t.Name) && NeedsOnlyServerName(t.InputSchema)))
        {
            asked++;
            var answer = await CallAsync(tool.Name, server);
            if ((string?)answer["status"] == "error" || ((string?)answer["status"] == "unavailable" && !SaysOffline(answer, server)))
            {
                wrong.Add($"{tool.Name}: {Short(answer)}");
            }
        }

        Assert.True(asked > 50, $"only {asked} reads were asked");
        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    [Fact]
    public async Task AnOfflineServer_KeepsEmpty_ForReadsOfSettingsAndTheStoresOwnRecords()
    {
        const string server = "OfflineSettings";
        await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));

        foreach (var tool in new[] { "get_alert_history", "get_agent_permissions", "get_agent_permission_changes" })
        {
            var answer = await CallAsync(tool, server);
            Assert.True((string?)answer["status"] == "empty" && !SaysOfflineAnywhere(answer), $"{tool}: {Short(answer)}");
        }
    }

    [Fact]
    public async Task ARangeInsideCollectedHistory_AndAnOnlineServer_KeepTheReadsOwnAnswer()
    {
        const string gone = "OfflineHistory";
        const string online = "OnlineQuiet";
        var lastRun = DateTime.UtcNow.AddDays(-5);
        var goneId = await AddServerAsync(gone, lastRun);
        await AddServerAsync(online, DateTime.UtcNow);
        /* The connection fails from 5 minutes after the last good run on, which says nothing about a range that ended before. */
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $1 + t.i, $2, $3, 'wait_stats', $4 + to_minutes(5 + t.i * 60), 100, 'ERROR', 0 FROM range(0, 100) t(i)", NextIds(), goneId, gone, Naive(lastRun));

        foreach (var (tool, also) in new (string, (string, object)[])[]
                 {
                     ("get_wait_stats", [("hours_back", 4)]), ("get_query_store_top", [("hours_back", 4)]), ("get_deadlocks", [("hours_back", 4)]),
                     /* Its trend window ends now whatever as_of says; as_of is the end the call names. */
                     ("get_pvs_stats", [("trend_hours_back", 24)]),
                 })
        {
            foreach (var end in new[] { lastRun.AddHours(-2), lastRun.AddMinutes(1) })
            {
                var inside = await CallAsync(tool, gone, [.. also, ("as_of", AsOf(end))]);
                Assert.True((string?)inside["status"] is "empty" or "unavailable", $"{tool}: {Short(inside)}");
                Assert.False(SaysOfflineAnywhere(inside), $"{tool}: {Short(inside)}");
            }

            /* The same call past the last collection, so the range is what decides. */
            var past = await CallAsync(tool, gone, [.. also, ("as_of", AsOf(lastRun.AddDays(2)))]);
            Assert.True(SaysOffline(past, gone), $"{tool}: {Short(past)}");
        }

        foreach (var tool in CollectedReads)
        {
            var answer = await CallAsync(tool, online);
            Assert.True((string?)answer["status"] is "empty" or "unavailable", $"{tool}: {Short(answer)}");
            Assert.False(SaysOfflineAnywhere(answer), $"{tool}: {Short(answer)}");
        }
    }

    [Fact]
    public async Task AnOfflineCheckThatFails_LeavesTheAnswerAsItWas()
    {
        const string server = "OfflineUnread";
        await AddServerAsync(server, DateTime.UtcNow.AddDays(-20));
        _service.ServerDisplayNameLookup = _ => throw new InvalidOperationException("no name");

        var answer = await CallAsync("get_memory_stats", server);

        Assert.Equal("unavailable", (string?)answer["status"]);
        Assert.False(SaysOfflineAnywhere(answer), Short(answer));
    }

    /// <summary>A server whose collectors all ran without error each hour for the day ending at <paramref name="lastRunUtc"/> and found
    /// nothing, and then never ran again. It holds one index with no contention.</summary>
    private async Task<int> AddServerAsync(string name, DateTime lastRunUtc)
    {
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = name, IsEnabled = true };
        _serverManager.AddServer(server);
        var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        foreach (var collector in DuckDbSchemaGenerator.StoredCollectors.Select(c => c.Name))
        {
            await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $1 + t.i, $2, $3, $4, $5 - to_hours(t.i), 100, 'SUCCESS', 0 FROM range(0, 25) t(i)", NextIds(), id, name, collector, Naive(lastRunUtc));
        }

        await ExecuteAsync(@"
INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, object_id, schema_name, table_name, index_id, index_name, reserved_mb)
VALUES ($1, $2, $3, $4, 'QuietDb', 5, 1, 'dbo', 'QuietTable', 1, 'PK_QuietTable', 1)", NextIds(), Naive(lastRunUtc), id, name);
        return id;
    }

    private long NextIds() => _nextId += 1000;

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        using var writeLock = _duckDb.AcquireWriteLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values) command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task<JsonObject> CallAsync(string tool, string server, params (string Name, object Value)[] also)
    {
        var arguments = new Dictionary<string, object?> { ["server_name"] = server };
        foreach (var (name, value) in also) arguments[name] = value;
        var text = McpInProcessHost.TextOf(await _host!.Client.CallToolAsync(tool, arguments, cancellationToken: TestContext.Current.CancellationToken));
        try
        {
            return JsonNode.Parse(text) as JsonObject ?? new JsonObject { ["text"] = text };
        }
        catch (JsonException)
        {
            return new JsonObject { ["text"] = text };
        }
    }

    private static bool NeedsOnlyServerName(JsonElement schema) =>
        schema.TryGetProperty("properties", out var properties) && properties.TryGetProperty("server_name", out _)
        && (!schema.TryGetProperty("required", out var required) || required.EnumerateArray().All(r => r.GetString() == "server_name"));

    private static bool SaysOffline(JsonObject answer, string server) =>
        (string?)answer["status"] == "unavailable"
        && (string?)answer["message"] is { } message
        && message.StartsWith($"{server} is offline: ", StringComparison.Ordinal)
        && message.Split(" is offline: ").Length == 2
        && (bool?)answer["hints"]?["server_offline"] == true;

    private static bool SaysOfflineAnywhere(JsonObject answer)
    {
        var text = answer.ToJsonString();
        return text.Contains("is offline", StringComparison.Ordinal) || text.Contains("server_offline", StringComparison.Ordinal);
    }

    private static string Short(JsonObject answer)
    {
        var text = answer.ToJsonString();
        return text[..Math.Min(300, text.Length)];
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private static string AsOf(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}
