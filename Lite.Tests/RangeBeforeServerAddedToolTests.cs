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
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13756: a range that ends before the server was added says when it was added, and names no collection fault.</summary>
public sealed class RangeBeforeServerAddedToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "AddedLaterSrv";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly DateTime _added;
    private long _nextId = 1375600;

    public RangeBeforeServerAddedToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-addedlater-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        _added = DateTime.UtcNow.Date.AddDays(-5).AddHours(10);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true, CreatedDate = _added.ToLocalTime() };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    public static TheoryData<string, bool> Reads
    {
        get
        {
            var data = new TheoryData<string, bool>();
            foreach (var read in new[]
            {
                "get_deadlocks", "get_blocked_process_xml", "get_lock_wait_trend", "get_blocking_trend", "get_deadlock_trend", "get_blocking_stats", "get_wait_types", "get_current_waits_trend",
                "get_daily_summary", "get_daily_summary_range", "get_collection_log", "get_file_io_trend", "get_memory_trend", "get_query_duration_trend",
                "get_procedure_duration_trend", "get_query_heatmap", "get_query_store_regressions", "get_cpu_scheduler_pressure", "get_perfmon_trend",
                "get_analysis_facts", "get_database_sizes", "get_health_parser_system_health", "get_health_parser_severe_errors",
                "get_health_parser_io_issues", "get_health_parser_scheduler_issues", "get_health_parser_memory_conditions", "get_health_parser_cpu_tasks",
                "get_health_parser_memory_broker", "get_health_parser_memory_node_oom", "get_health_parser_significant_waits",
            })
            {
                data.Add(read, false);
                data.Add(read, true);
            }

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(Reads))]
    public async Task ARangeBeforeTheServerWasAdded_SaysWhenItWasAdded(string read, bool hasRows)
    {
        if (hasRows)
        {
            await SeedRowsAsync(_added.AddDays(2));
        }

        var line = WatchedRange.AddedAfterRange(WatchedRange.DefaultTime(_added));
        var before = _added.AddDays(-10);
        var early = await AskAsync(read, before, _added);
        Assert.Equal("unavailable", early.GetProperty("status").GetString());
        Assert.Equal(line, early.GetProperty("message").GetString());
        Assert.Equal("not_watched", early.GetProperty("hints").GetProperty("window_state").GetString());

        if (read == "get_daily_summary")
        {
            Assert.Equal(line, MessageOf(await AskAsync(read, before.AddYears(-3), _added)));
        }

        Assert.NotEqual(line, MessageOf(await AskAsync(read, _added.AddHours(2), _added)));
        Assert.NotEqual(line, MessageOf(await AskAsync(read, _added.AddDays(4), _added)));
        /* The analysis reads take the added time straight off the server list, so it is always known there. */
        if (read != "get_analysis_facts")
        {
            Assert.NotEqual(line, MessageOf(await AskAsync(read, before, null)));
        }

        /* Removed and added again: the server ran in the range. */
        await SeedRunsAsync(before.AddHours(-1));
        Assert.NotEqual(line, MessageOf(await AskAsync(read, before, _added)));
    }

    [Fact]
    public async Task AnEventTheFirstRunReadFromBeforeTheServerWasAdded_StaysCounted()
    {
        await SeedRunsAsync(_added.AddMinutes(5));
        await ExecAsync("INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml) "
            + "VALUES ($1, $2, $3, $4, $5, $6, $7)",
            _nextId++, _added.AddMinutes(5), _serverId, ServerName, _added.AddHours(-3), SystemHealthParser.ErrorReportedEvent,
            "<event name=\"error_reported\"><data name=\"severity\"><value>10</value></data></event>");

        var answer = await AskAsync("get_health_parser_severe_errors", _added.AddHours(-1), _added);

        Assert.Equal(1, answer.GetProperty("events_in_window").GetInt32());
        Assert.NotEqual(WatchedRange.AddedAfterRange(WatchedRange.DefaultTime(_added)), MessageOf(answer));
    }

    private static string? MessageOf(JsonElement answer) =>
        answer.TryGetProperty("message", out var message) ? message.GetString() : null;

    private async Task<JsonElement> AskAsync(string read, DateTime end, DateTime? added)
    {
        var s = new LocalDataService(_duckDb);
        ServerResolver.WireOfflineLookups(s, _serverManager);
        s.RegisteredAtUtcLookup = _ => added;
        var m = _serverManager;
        var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        var answer = read switch
        {
            "get_deadlocks" => await McpBlockingTools.GetDeadlocks(s, m, ServerName, 24, as_of: asOf),
            "get_blocked_process_xml" => await McpBlockingTools.GetBlockedProcessXml(s, m, ServerName, 24, as_of: asOf),
            "get_lock_wait_trend" => await McpBlockingTools.GetLockWaitTrend(s, m, ServerName, 24, as_of: asOf),
            "get_blocking_trend" => await McpBlockingTools.GetBlockingTrend(s, m, ServerName, 24, as_of: asOf),
            "get_deadlock_trend" => await McpBlockingTools.GetDeadlockTrend(s, m, ServerName, 24, as_of: asOf),
            "get_blocking_stats" => await McpHealthTools.GetBlockingStats(s, m, ServerName, 24, as_of: asOf),
            "get_wait_types" => await McpWaitTools.GetWaitTypes(s, m, ServerName, 24, as_of: asOf),
            "get_current_waits_trend" => await McpHealthTools.GetCurrentWaitsTrend(s, m, ServerName, 24, as_of: asOf),
            "get_daily_summary" => await McpHealthTools.GetDailySummary(s, m, ServerName, end.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)),
            "get_daily_summary_range" => await McpHealthTools.GetDailySummaryRange(s, m, ServerName, 3, as_of: asOf),
            "get_collection_log" => await McpHealthTools.GetCollectionLog(s, m, ServerName, 24, as_of: asOf),
            "get_file_io_trend" => await McpIoTools.GetFileIoTrend(s, m, ServerName, 24, as_of: asOf),
            "get_memory_trend" => await McpMemoryTools.GetMemoryTrend(s, m, ServerName, 24, as_of: asOf),
            "get_query_duration_trend" => await McpQueryTools.GetQueryDurationTrend(s, m, ServerName, 24, as_of: asOf),
            "get_procedure_duration_trend" => await McpQueryTools.GetProcedureDurationTrend(s, m, ServerName, 24, as_of: asOf),
            "get_query_heatmap" => await McpQueryTools.GetQueryHeatmap(s, m, ServerName, 24, as_of: asOf),
            "get_query_store_regressions" => await McpQueryTools.GetQueryStoreRegressions(s, m, ServerName, 24, as_of: asOf),
            "get_cpu_scheduler_pressure" => await McpPlanCacheSchedulerTools.GetCpuSchedulerPressure(s, m, ServerName, 24, as_of: asOf),
            "get_perfmon_trend" => await McpPerfmonTools.GetPerfmonTrend(s, m, "Batch Requests/sec", ServerName, 24, as_of: asOf),
            "get_analysis_facts" => await McpAnalysisTools.GetAnalysisFacts(new AnalysisService(_duckDb) { MinimumDataHours = 0 }, m, ServerName, 24, as_of: asOf),
            "get_database_sizes" => await McpServerInfoTools.GetDatabaseSizes(s, m, ServerName, as_of: asOf),
            "get_health_parser_system_health" => await McpHealthParserTools.GetSystemHealth(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_severe_errors" => await McpHealthParserTools.GetSevereErrors(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_io_issues" => await McpHealthParserTools.GetIOIssues(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_scheduler_issues" => await McpHealthParserTools.GetSchedulerIssues(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_memory_conditions" => await McpHealthParserTools.GetMemoryConditions(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_cpu_tasks" => await McpHealthParserTools.GetCPUTasks(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_memory_broker" => await McpHealthParserTools.GetMemoryBroker(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_memory_node_oom" => await McpHealthParserTools.GetMemoryNodeOOM(s, m, ServerName, 24, as_of: asOf),
            "get_health_parser_significant_waits" => await McpHealthParserTools.GetSignificantWaits(s, m, ServerName, 24, as_of: asOf),
            _ => throw new ArgumentOutOfRangeException(nameof(read), read, null),
        };
        return JsonDocument.Parse(answer).RootElement.Clone();
    }

    private async Task SeedRunsAsync(DateTime at)
    {
        foreach (var collector in new[]
        {
            "wait_stats", "memory_stats", "query_stats", "query_store", "waiting_tasks", "file_io_stats", "blocked_process_report", "deadlocks",
            "system_health_events", "cpu_scheduler_stats", "perfmon_stats", "procedure_stats", "database_size_stats",
        })
        {
            await SeedRunAsync(collector, at);
        }
    }

    private async Task SeedRowsAsync(DateTime at)
    {
        await SeedRunsAsync(at);
        await ExecAsync("INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type) VALUES ($1, $2, $3, $4, 'SOS_SCHEDULER_YIELD')",
            _nextId++, at, _serverId, ServerName);
        await ExecAsync("INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, "
            + "target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, plan_cache_mb) VALUES ($1, $2, $3, $4, 65536, 8192, 49152, 40000, 35000, 5000)",
            _nextId++, at, _serverId, ServerName);
        await ExecAsync("INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, last_execution_time, "
            + "delta_execution_count, delta_worker_time, delta_elapsed_time, query_text) VALUES ($1, $2, $3, $4, 'AppDb', '0xH', '0xS', $2, 10, 10000, 20000, 'SELECT 1')",
            _nextId++, at, _serverId, ServerName);
    }

    private Task SeedRunAsync(string collector, DateTime at) =>
        ExecAsync("INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, $3, $4, $5, 10, 'SUCCESS', 1)",
            _nextId++, _serverId, ServerName, collector, at);

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value is DateTime time ? DateTime.SpecifyKind(time, DateTimeKind.Unspecified) : value });
        }

        await command.ExecuteNonQueryAsync();
    }
}
