/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.TestShared;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10204, Lite's half of the status word differential: the shared oracle (<see cref="StatusWordParity"/>, one file both suites compile)
/// names the stored states, the tools and the word each answers. This suite seeds those states into a temp DuckDB store, calls each tool,
/// and fails when a word differs. Darling.Tests runs the same table against a PostgreSQL store, so a gap on either side fails its own suite.
/// </summary>
public sealed class StatusWordParityLiteTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly ServerManager _serverManager;
    private long _nextId = -1;

    public StatusWordParityLiteTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);

        _tempDir = Path.Combine(Path.GetTempPath(), "StatusWordParity_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _serverManager = new ServerManager(_tempDir);
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task EveryStoredState_AnswersTheSharedOraclesWord()
    {
        foreach (var state in Enum.GetValues<ParityState>())
        {
            var server = new ServerConnection { ServerName = StatusWordParity.ServerName(state), DisplayName = StatusWordParity.ServerName(state) };
            _serverManager.AddServer(server);
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

            await SeedServerPropertiesAsync(serverId, server.ServerName, StatusWordParity.EngineEdition(state));
            foreach (var row in StatusWordParity.StoredRows(state))
            {
                await SeedCollectionLogAsync(serverId, server.ServerName, row);
            }
        }

        await StatusWordParity.CheckAsync(ParitySku.Lite, (tool, state) => CallAsync(tool, StatusWordParity.ServerName(state)));
    }

    /// <summary>One call per shared tool, with the arguments the oracle names and nothing else.</summary>
    private Task<string> CallAsync(ParityTool tool, string server)
    {
        tool.Args.TryGetValue("database_name", out var database);
        tool.Args.TryGetValue("counter_name", out var counter);
        var d = _dataService;
        var m = _serverManager;

        return tool.Name switch
        {
            "get_file_io_stats" => McpIoTools.GetFileIoStats(d, m, server),
            "get_memory_clerks" => McpMemoryTools.GetMemoryClerks(d, m, server),
            "get_memory_grants" => McpMemoryTools.GetMemoryGrants(d, m, server),
            "get_memory_pressure_events" => McpMemoryTools.GetMemoryPressureEvents(d, m, server),
            "get_memory_stats" => McpMemoryTools.GetMemoryStats(d, m, server),
            "get_perfmon_stats" => McpPerfmonTools.GetPerfmonStats(d, m, server),
            "get_plan_corrections" => McpPlanCorrectionTools.GetPlanCorrections(d, m, server),
            "get_query_store_health" => McpConfigTools.GetQueryStoreHealth(d, m, new McpCollectorRunTimes(null, m), server),
            "get_resource_semaphore" => McpMemoryTools.GetResourceSemaphore(d, m, server),
            "get_server_config" => McpConfigTools.GetServerConfig(d, m, server),
            "get_session_stats" => McpSessionTools.GetSessionStats(d, m, server),
            "get_deadlocks" => McpBlockingTools.GetDeadlocks(d, m, server),
            "get_blocked_process_xml" => McpBlockingTools.GetBlockedProcessXml(d, m, server),
            "get_client_timeouts" => McpClientTimeoutTools.GetClientTimeouts(d, m, server),
            "get_default_trace_events" => McpDefaultTraceTools.GetDefaultTraceEvents(d, m, server),
            "get_long_query_completions" => McpLongQueryTools.GetLongQueryCompletions(d, m, server),
            "get_query_store_top" => McpQueryTools.GetQueryStoreTop(d, m, server),
            "get_running_jobs" => McpJobTools.GetRunningJobs(d, m, server),
            "get_tempdb_trend" => McpTempDbTools.GetTempDbTrend(d, m, server),
            "get_object_usage" => McpObjectUsageTools.GetObjectUsage(d, m, server, database_name: database),
            "get_index_usage" => McpObjectStatsTools.GetIndexUsage(d, m, server, database_name: database),
            "get_table_index_sizes" => McpObjectStatsTools.GetTableIndexSizes(d, m, server, database_name: database),
            "get_current_waits_trend" => McpHealthTools.GetCurrentWaitsTrend(d, m, server),
            "get_query_heatmap" => McpQueryTools.GetQueryHeatmap(d, m, server),
            "get_object_locking" => McpObjectStatsTools.GetObjectLocking(d, m, server, database_name: database),
            "get_query_store_duration_trend" => McpQueryTools.GetQueryStoreDurationTrend(d, m, server),
            "get_query_duration_trend" => McpQueryTools.GetQueryDurationTrend(d, m, server),
            "get_procedure_duration_trend" => McpQueryTools.GetProcedureDurationTrend(d, m, server),
            "get_query_store_regressions" => McpQueryTools.GetQueryStoreRegressions(d, m, server),
            "get_blocking_stats" => McpHealthTools.GetBlockingStats(d, m, server),
            "get_cpu_scheduler_pressure" => McpPlanCacheSchedulerTools.GetCpuSchedulerPressure(d, m, server),
            "get_cpu_utilization" => McpCpuTools.GetCpuUtilization(d, m, server),
            "get_file_io_trend" => McpIoTools.GetFileIoTrend(d, m, server),
            "get_health_parser_significant_waits" => McpHealthParserTools.GetSignificantWaits(d, m, server),
            "get_latch_stats" => McpLatchSpinlockTools.GetLatchStats(d, m, server),
            "get_lock_wait_trend" => McpBlockingTools.GetLockWaitTrend(d, m, server),
            "get_memory_trend" => McpMemoryTools.GetMemoryTrend(d, m, server),
            "get_perfmon_trend" => McpPerfmonTools.GetPerfmonTrend(d, m, counter!, server),
            "get_plan_cache_bloat" => McpPlanCacheSchedulerTools.GetPlanCacheBloat(d, m, server),
            "get_spinlock_stats" => McpLatchSpinlockTools.GetSpinlockStats(d, m, server),
            "get_top_procedures_by_cpu" => McpQueryTools.GetTopProceduresByCpu(d, m, server),
            "get_top_queries_by_cpu" => McpQueryTools.GetTopQueriesByCpu(d, m, server),
            "get_wait_stats" => McpWaitTools.GetWaitStats(d, m, server),
            "get_wait_types" => McpWaitTools.GetWaitTypes(d, m, server),
            "get_blocking_trend" => McpBlockingTools.GetBlockingTrend(d, m, server),
            "get_cpu_by_database" => McpWhoDroveItTools.GetCpuByDatabase(d, m, server),
            "get_database_config" => McpConfigTools.GetDatabaseConfig(d, m, server),
            "get_database_config_changes" => McpConfigHistoryTools.GetDatabaseConfigChanges(d, m, server),
            "get_database_scoped_config" => McpConfigTools.GetDatabaseScopedConfig(d, m, server),
            "get_database_sizes" => McpServerInfoTools.GetDatabaseSizes(d, m, server),
            "get_deadlock_detail" => McpBlockingTools.GetDeadlockDetail(d, m, server),
            _ => throw new InvalidOperationException($"the oracle names {tool.Name}, which this suite does not call"),
        };
    }

    private async Task SeedServerPropertiesAsync(int serverId, string serverName, int engineEdition)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition,
     cpu_count, hyperthread_ratio, physical_memory_mb, is_hadr_enabled)
VALUES ($1, $2, $3, $4, 'Parity Edition', '16.0.4150.1', 'RTM', $5, 8, 1, 16384, NULL)";
        command.Parameters.Add(new DuckDBParameter { Value = _nextId-- });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified) });
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = serverName });
        command.Parameters.Add(new DuckDBParameter { Value = engineEdition });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedCollectionLogAsync(int serverId, string serverName, ParityLogRow row)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 0, $6, $7, 0, 0, 0)";
        command.Parameters.Add(new DuckDBParameter { Value = _nextId-- });
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = serverName });
        command.Parameters.Add(new DuckDBParameter { Value = row.Collector });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Unspecified) });
        command.Parameters.Add(new DuckDBParameter { Value = row.Status });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)row.Note ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
