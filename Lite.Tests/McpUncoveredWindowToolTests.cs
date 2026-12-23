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
/// #12947: a windowed read that finds no row says whether anything was collected in the window. Older rows alone do not cover it:
/// a run of the collector inside the window does.
/// </summary>
public sealed class McpUncoveredWindowToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "UncoveredWindowSrv";
    private const int Hours = 4;

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = 910000;

    public McpUncoveredWindowToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-uncovered-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    /// <summary>The tool, the table and collector it reads, and the claim its <c>empty</c> sentence makes over a collected window (null: its answer makes none).</summary>
    public static TheoryData<string, string, string, string?> Tools() => new()
    {
        { "get_lock_wait_trend", "wait_stats", "wait_stats", "this window was quiet" },
        { "get_wait_types", "wait_stats", "wait_stats", "this window was quiet" },
        { "get_wait_stats", "wait_stats", "wait_stats", null },
        { "get_wait_trend", "wait_stats", "wait_stats", null },
        { "get_current_waits_trend", "waiting_tasks", "waiting_tasks", "genuine all-clear" },
        { "get_file_io_trend", "file_io_stats", "file_io_stats", "genuinely quiet" },
        { "get_file_io_trend one database", "file_io_stats", "file_io_stats", "No read or write activity was recorded" },
        { "get_memory_trend", "memory_stats", "memory_stats", "genuinely quiet" },
        { "get_resource_semaphore", "memory_grant_stats", "memory_grant_stats", null },
        { "get_memory_grants", "memory_grant_stats", "memory_grant_stats", null },
        { "get_client_timeouts", "attention_events", "attention", null },
        { "get_cpu_utilization", "cpu_utilization_stats", "cpu_utilization", null },
        { "get_cpu_scheduler_pressure", "cpu_scheduler_stats", "cpu_scheduler_stats", null },
        { "get_latch_stats", "latch_stats", "latch_stats", null },
        { "get_spinlock_stats", "spinlock_stats", "spinlock_stats", null },
        { "get_perfmon_trend", "perfmon_stats", "perfmon_stats", null },
        { "get_plan_cache_bloat", "plan_cache_stats", "plan_cache_stats", null },
        { "get_tempdb_trend", "tempdb_stats", "tempdb_stats", null },
        { "find_hotspots", "tempdb_stats", "tempdb_stats", null },
        { "analyze_window", "tempdb_stats", "tempdb_stats", null },
        { "get_query_duration_trend", "query_stats", "query_stats", "genuinely quiet" },
        { "get_procedure_duration_trend", "procedure_stats", "procedure_stats", "genuinely quiet" },
        { "get_query_store_duration_trend", "query_store_stats", "query_store", "genuinely quiet" },
        { "get_query_trend", "query_stats", "query_stats", null },
        { "get_top_queries_by_cpu", "query_stats", "query_stats", null },
        { "get_top_queries_by_cpu parallel_only", "query_stats", "query_stats", "the window's answer" },
        { "get_top_queries_by_cpu tag", "query_stats", "query_stats", "The tag filter was applied" },
        { "get_top_procedures_by_cpu", "procedure_stats", "procedure_stats", null },
        { "get_top_procedures_by_cpu tag", "procedure_stats", "procedure_stats", "The tag filter was applied" },
        { "get_query_store_top", "query_store_stats", "query_store", null },
        { "get_query_store_top tag", "query_store_stats", "query_store", "The tag filter was applied" },
    };

    [Theory]
    [MemberData(nameof(Tools))]
    public async Task OlderRows_AndNoRunInTheWindow_SaysNothingWasCollected(string tool, string table, string collector, string? claim)
    {
        var now = DateTime.UtcNow;
        await SeedRowAsync(table, now.AddHours(-48));
        await SeedRunsAsync(collector, now.AddHours(-49), now.AddHours(-48));
        /* Another collector ran a minute ago, so the server is online and the offline answer does not replace this one. */
        await SeedRunsAsync("server_properties", now.AddMinutes(-1), now.AddMinutes(-1));

        var root = JsonDocument.Parse(await CallAsync(tool, now)).RootElement;

        var status = root.GetProperty("status").GetString();
        Assert.Contains(status, new[] { "empty", "unavailable" });
        Assert.True(WindowTruncated(root), root.ToString());
        if (status == "empty")
        {
            Assert.Contains("Nothing was read", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        }

        if (claim is not null)
        {
            /* Nobody watched the window, so the answer says that and is no all-clear (#12948). */
            Assert.Equal("unavailable", status);
            Assert.Contains("so nothing was watched", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
            Assert.DoesNotContain(claim, root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        }
    }

    /// <summary>#12948: a server sampled before, whose every run in the window failed, is not a quiet one.</summary>
    [Theory]
    [InlineData("get_query_duration_trend", "query_stats", "query_stats")]
    [InlineData("get_procedure_duration_trend", "procedure_stats", "procedure_stats")]
    [InlineData("get_query_store_duration_trend", "query_store_stats", "query_store")]
    public async Task OlderRows_AndOnlyFailedRunsInTheWindow_AnswersUnavailable(string tool, string table, string collector)
    {
        var now = DateTime.UtcNow;
        await SeedRowAsync(table, now.AddHours(-48));
        await SeedRunsAsync(collector, now.AddHours(-49), now.AddHours(-48));
        await SeedRunsAsync(collector, now.AddHours(-25), now.AddMinutes(-1), status: "ERROR");
        await SeedRunsAsync("server_properties", now.AddMinutes(-1), now.AddMinutes(-1));

        var root = JsonDocument.Parse(await CallAsync(tool, now)).RootElement;

        Assert.Contains("no run succeeded", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Equal("every_run_failed", root.GetProperty("window_state").GetString());
    }

    [Theory]
    [MemberData(nameof(Tools))]
    public async Task OlderRows_AndRunsAcrossTheWindow_KeepsItsAnswer(string tool, string table, string collector, string? claim)
    {
        var now = DateTime.UtcNow;
        await SeedRowAsync(table, now.AddHours(-48));
        await SeedRunsAsync(collector, now.AddHours(-49), now.AddMinutes(-1));

        var root = JsonDocument.Parse(await CallAsync(tool, now)).RootElement;

        Assert.False(WindowTruncated(root), root.ToString());
        var message = root.GetProperty("message").GetString()!;
        Assert.DoesNotContain("Nothing was read", message, StringComparison.Ordinal);
        if (claim is not null)
        {
            Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.Contains(claim, message, StringComparison.Ordinal);
        }
    }

    /// <summary>#12959: a window wholly before the first kept row, over a collector that stored rows back then, names where the data starts.</summary>
    [Fact]
    public async Task CurrentWaitsTrend_AWindowBeforeTheFirstKeptRow_NamesWhereTheDataStarts()
    {
        var now = DateTime.UtcNow;
        var firstKept = now.AddMinutes(-150);
        await SeedRowAsync("waiting_tasks", firstKept);
        await SeedRunsAsync("waiting_tasks", now.AddHours(-9), now.AddHours(-8), rows: 5);
        await SeedRunsAsync("server_properties", now.AddMinutes(-181), now.AddMinutes(-181));

        var root = JsonDocument.Parse(await McpHealthTools.GetCurrentWaitsTrend(
            new LocalDataService(_duckDb), _serverManager, ServerName, Hours, as_of: now.AddHours(-3).ToString("o"))).RootElement;

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Contains("the store's data for this read starts at effective_start", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        var hints = root.GetProperty("hints");
        Assert.True(hints.GetProperty("window_truncated").GetBoolean());
        Assert.StartsWith(firstKept.ToString("yyyy-MM-ddTHH:mm:ss"), hints.GetProperty("effective_start").GetString()!, StringComparison.Ordinal);
        Assert.Contains("aged out", hints.GetProperty("truncation_note").GetString()!, StringComparison.Ordinal);
    }

    private static bool WindowTruncated(JsonElement root) =>
        (root.TryGetProperty("window_truncated", out var top) ? top : root.GetProperty("hints").GetProperty("window_truncated")).GetBoolean();

    private async Task<string> CallAsync(string tool, DateTime now)
    {
        var s = new LocalDataService(_duckDb);
        var m = _serverManager;
        var tag = "Unused" + Guid.NewGuid().ToString("N")[..8];
        if (tool.EndsWith(" tag", StringComparison.Ordinal))
        {
            await s.CreateQueryTagAsync(tag, null);
        }

        return await (tool switch
        {
            "get_lock_wait_trend" => McpBlockingTools.GetLockWaitTrend(s, m, ServerName, Hours),
            "get_wait_types" => McpWaitTools.GetWaitTypes(s, m, ServerName, Hours),
            "get_wait_stats" => McpWaitTools.GetWaitStats(s, m, ServerName, Hours),
            "get_wait_trend" => McpWaitTools.GetWaitTrend(s, m, "CXPACKET", ServerName, Hours),
            "get_current_waits_trend" => McpHealthTools.GetCurrentWaitsTrend(s, m, ServerName, Hours),
            "get_file_io_trend" => McpIoTools.GetFileIoTrend(s, m, ServerName, Hours),
            "get_file_io_trend one database" => McpIoTools.GetFileIoTrend(s, m, ServerName, Hours, database_name: "AppDb"),
            "get_memory_trend" => McpMemoryTools.GetMemoryTrend(s, m, ServerName, Hours),
            "get_resource_semaphore" => McpMemoryTools.GetResourceSemaphore(s, m, ServerName, Hours),
            "get_memory_grants" => McpMemoryTools.GetMemoryGrants(s, m, ServerName, Hours),
            "get_client_timeouts" => McpClientTimeoutTools.GetClientTimeouts(s, m, ServerName, Hours),
            "get_cpu_utilization" => McpCpuTools.GetCpuUtilization(s, m, ServerName, Hours),
            "get_cpu_scheduler_pressure" => McpPlanCacheSchedulerTools.GetCpuSchedulerPressure(s, m, ServerName, Hours),
            "get_latch_stats" => McpLatchSpinlockTools.GetLatchStats(s, m, ServerName, Hours),
            "get_spinlock_stats" => McpLatchSpinlockTools.GetSpinlockStats(s, m, ServerName, Hours),
            "get_perfmon_trend" => McpPerfmonTools.GetPerfmonTrend(s, m, "Batch Requests/sec", ServerName, Hours),
            "get_plan_cache_bloat" => McpPlanCacheSchedulerTools.GetPlanCacheBloat(s, m, ServerName, Hours),
            "get_tempdb_trend" => McpTempDbTools.GetTempDbTrend(s, m, ServerName, Hours),
            "find_hotspots" => McpHotspotTools.FindHotspots(s, m, "tempdb", ServerName, Hours),
            "analyze_window" => McpHotspotTools.AnalyzeWindow(s, m, "tempdb", now.AddHours(-Hours).ToString("o"), now.ToString("o"), ServerName),
            "get_query_duration_trend" => McpQueryTools.GetQueryDurationTrend(s, m, ServerName, Hours),
            "get_procedure_duration_trend" => McpQueryTools.GetProcedureDurationTrend(s, m, ServerName, Hours),
            "get_query_store_duration_trend" => McpQueryTools.GetQueryStoreDurationTrend(s, m, ServerName, Hours),
            "get_query_trend" => McpQueryTools.GetQueryTrend(s, m, "0xNOSUCH", "AppDb", ServerName, Hours),
            "get_top_queries_by_cpu" => McpQueryTools.GetTopQueriesByCpu(s, m, ServerName, Hours),
            "get_top_queries_by_cpu parallel_only" => McpQueryTools.GetTopQueriesByCpu(s, m, ServerName, Hours, parallel_only: true),
            "get_top_queries_by_cpu tag" => McpQueryTools.GetTopQueriesByCpu(s, m, ServerName, Hours, tag: tag),
            "get_top_procedures_by_cpu" => McpQueryTools.GetTopProceduresByCpu(s, m, ServerName, Hours),
            "get_top_procedures_by_cpu tag" => McpQueryTools.GetTopProceduresByCpu(s, m, ServerName, Hours, tag: tag),
            "get_query_store_top" => McpQueryTools.GetQueryStoreTop(s, m, ServerName, Hours),
            "get_query_store_top tag" => McpQueryTools.GetQueryStoreTop(s, m, ServerName, Hours, tag: tag),
            _ => throw new ArgumentOutOfRangeException(nameof(tool), tool, "unknown tool"),
        });
    }

    /// <summary>One row of <paramref name="table"/> at <paramref name="at"/>: the keys, and a filler value in every other required column.</summary>
    private async Task SeedRowAsync(string table, DateTime at)
    {
        var stamp = $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'";
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        var names = new List<string>();
        var values = new List<string>();
        using (var columns = connection.CreateCommand())
        {
            columns.CommandText = $"SELECT column_name, data_type, is_nullable FROM duckdb_columns() WHERE table_name = '{table}' AND NOT internal ORDER BY column_index";
            using var reader = await columns.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var name = reader.GetString(0);
                var type = reader.GetString(1);
                var value = name switch
                {
                    "collection_time" => stamp,
                    "server_id" => _serverId.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    "server_name" => $"'{ServerName}'",
                    _ when reader.GetBoolean(2) => null,
                    _ when type.StartsWith("TIMESTAMP", StringComparison.Ordinal) => stamp,
                    _ when type == "VARCHAR" => "'x'",
                    _ when type == "BOOLEAN" => "false",
                    _ => "1",
                };
                if (value is not null)
                {
                    names.Add(name);
                    values.Add(value);
                }
            }
        }

        using var insert = connection.CreateCommand();
        insert.CommandText = $"INSERT INTO {table} ({string.Join(", ", names)}) VALUES ({string.Join(", ", values)})";
        Assert.Equal(1, await insert.ExecuteNonQueryAsync());
    }

    /// <summary>A successful run of <paramref name="collector"/> that stored <paramref name="rows"/> rows, every 10 minutes.</summary>
    private async Task SeedRunsAsync(string collector, DateTime first, DateTime last, int rows = 0, string status = "SUCCESS")
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT {_nextId} + row_number() OVER (), {_serverId}, '{ServerName}', '{collector}', g.t, 12, '{status}', {rows}
FROM generate_series(TIMESTAMP '{last:yyyy-MM-dd HH:mm:ss}', TIMESTAMP '{first:yyyy-MM-dd HH:mm:ss}', INTERVAL (-10) MINUTE) AS g(t)";
        await command.ExecuteNonQueryAsync();
        _nextId += 10_000;
    }
}
