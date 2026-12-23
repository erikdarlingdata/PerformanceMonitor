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
using PerformanceMonitorLite.Analysis;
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

    /// <summary>#12948: a range in which the tool's collector did not run is never called quiet.</summary>
    [Fact]
    public async Task ACollectorThatStoppedBeforeTheRange_IsNeverAnAllClear()
    {
        await SeedServerAsync(StatusWordParity.StoppedServerName, StatusWordParity.OnPremisesEdition, StatusWordParity.StoppedRows());
        await StatusWordParity.CheckStoppedAsync(ParitySku.Lite, CallAsync);
    }

    /// <summary>
    /// #10204 review round 1: a named skip on the newest perfmon_stats run answers `precondition` only for a counter the skip could be
    /// hiding. Page Life Expectancy (permanent) and a counter the window does not hold (the caller's input) keep the answer they give
    /// without the skip, so a fixable-sounding word never replaces a permanent or an input answer.
    /// </summary>
    [Fact]
    public async Task GetPerfmonTrend_OnANamedSkip_KeepsThePermanentAndTheInputAnswers()
    {
        var skipRows = StatusWordParity.StoredRows(ParityState.LastRunNamedSkip);
        var skipWithRows = await SeedServerAsync("swp-trend-skip-rows", StatusWordParity.OnPremisesEdition, skipRows);
        var openWithRows = await SeedServerAsync("swp-trend-open-rows", StatusWordParity.OnPremisesEdition, []);
        var skipNoRows = await SeedServerAsync("swp-trend-skip-empty", StatusWordParity.OnPremisesEdition, skipRows);
        await SeedPerfmonAsync(skipWithRows, "swp-trend-skip-rows", "Batch Requests/sec");
        await SeedPerfmonAsync(openWithRows, "swp-trend-open-rows", "Batch Requests/sec");

        async Task<string> TrendAsync(string server, string counter) =>
            StatusWordParity.StatusOf(await McpPerfmonTools.GetPerfmonTrend(_dataService, _serverManager, counter, server));

        /* (a) Page Life Expectancy: permanent, the same word with and without the skip. */
        var pleOpen = await TrendAsync("swp-trend-open-rows", "Page life expectancy");
        Assert.Equal("not_collected", pleOpen);
        Assert.Equal(pleOpen, await TrendAsync("swp-trend-skip-rows", "Page life expectancy"));

        /* (b) A counter the window does not hold, over a window that holds others: the caller's input, the same word with and without the skip. */
        var unknownOpen = await TrendAsync("swp-trend-open-rows", "No Such Counter");
        Assert.Equal("not_collected", unknownOpen);
        Assert.Equal(unknownOpen, await TrendAsync("swp-trend-skip-rows", "No Such Counter"));

        /* (c) A valid counter with nothing collected in the window: the skip is the answer. */
        Assert.Equal("precondition", await TrendAsync("swp-trend-skip-empty", "Batch Requests/sec"));
    }

    /// <summary>
    /// #10204 review round 1: a `precondition` answer from a read that takes database_name carries the database echo, the key a data
    /// answer and every other miss answer carries, for the read that wraps the engine gate and the precondition together (file I/O) and
    /// the one that wraps the precondition alone (database config changes).
    /// </summary>
    [Fact]
    public async Task PreconditionAnswers_OfReadsThatTakeADatabase_CarryTheDatabaseEcho()
    {
        await SeedServerAsync("swp-echo-skip", StatusWordParity.OnPremisesEdition, StatusWordParity.StoredRows(ParityState.LastRunNamedSkip));
        await SeedServerAsync("swp-echo-ok", StatusWordParity.OnPremisesEdition, StatusWordParity.StoredRows(ParityState.LastRunSucceeded));

        var skipIo = await McpIoTools.GetFileIoStats(_dataService, _serverManager, "swp-echo-skip", "ParityDb");
        var okIo = await McpIoTools.GetFileIoStats(_dataService, _serverManager, "swp-echo-ok", "ParityDb");
        Assert.Equal("precondition", StatusWordParity.StatusOf(skipIo));
        Assert.Equal("ParityDb", DatabaseEchoOf(skipIo));
        Assert.Equal(DatabaseEchoOf(okIo), DatabaseEchoOf(skipIo));

        var skipConfig = await McpConfigHistoryTools.GetDatabaseConfigChanges(_dataService, _serverManager, "swp-echo-skip", database_name: "ParityDb");
        var okConfig = await McpConfigHistoryTools.GetDatabaseConfigChanges(_dataService, _serverManager, "swp-echo-ok", database_name: "ParityDb");
        Assert.Equal("precondition", StatusWordParity.StatusOf(skipConfig));
        Assert.Equal("ParityDb", DatabaseEchoOf(skipConfig));
        Assert.Equal(DatabaseEchoOf(okConfig), DatabaseEchoOf(skipConfig));
    }

    /// <summary>The answer's top-level database_name, or null when the key is missing or null.</summary>
    private static string? DatabaseEchoOf(string json)
    {
        using var document = System.Text.Json.JsonDocument.Parse(json);
        return document.RootElement.TryGetProperty("database_name", out var echo) && echo.ValueKind == System.Text.Json.JsonValueKind.String
            ? echo.GetString()
            : null;
    }

    /// <summary>Registers a server with its engine edition and collection_log rows, and returns its store id.</summary>
    private async Task<int> SeedServerAsync(string name, int engineEdition, System.Collections.Generic.IReadOnlyList<ParityLogRow> rows)
    {
        var server = new ServerConnection { ServerName = name, DisplayName = name };
        _serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await SeedServerPropertiesAsync(serverId, name, engineEdition);
        foreach (var row in rows)
        {
            await SeedCollectionLogAsync(serverId, name, row);
        }

        return serverId;
    }

    /// <summary>One perfmon_stats row for a counter, half an hour old, so the window holds the counter.</summary>
    private async Task SeedPerfmonAsync(int serverId, string serverName, string counter)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name,
     cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', $5, '', 100, 10, 60)";
        command.Parameters.Add(new DuckDBParameter { Value = _nextId-- });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-30), DateTimeKind.Unspecified) });
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = serverName });
        command.Parameters.Add(new DuckDBParameter { Value = counter });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>One call per shared tool, with the arguments the oracle names and nothing else.</summary>
    private Task<string> CallAsync(ParityTool tool, string server)
    {
        tool.Args.TryGetValue("database_name", out var database);
        tool.Args.TryGetValue("counter_name", out var counter);
        tool.Args.TryGetValue("wait_type", out var waitType);
        var d = _dataService;
        var m = _serverManager;

        return tool.Name switch
        {
            "audit_config" => McpAnalysisTools.AuditConfig(new AnalysisService(_duckDb), d, m, server),
            "get_pvs_stats" => McpPvsTools.GetPvsStats(d, m, server),
            "get_query_pileups" => McpWhoDroveItTools.GetQueryPileups(d, m, server),
            "get_load_by_caller" => McpWhoDroveItTools.GetLoadByCaller(d, m, server),
            "get_trace_flags" => McpConfigTools.GetTraceFlags(d, m, server),
            "get_active_queries" => McpSessionTools.GetActiveQueries(d, m, server),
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
            "get_waiting_tasks" => McpWaitTools.GetWaitingTasks(d, m, server),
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
            "get_server_config_changes" => McpConfigHistoryTools.GetServerConfigChanges(d, m, server),
            "get_trace_flag_changes" => McpConfigHistoryTools.GetTraceFlagChanges(d, m, server),
            "get_database_scoped_config" => McpConfigTools.GetDatabaseScopedConfig(d, m, server),
            "get_database_sizes" => McpServerInfoTools.GetDatabaseSizes(d, m, server),
            "get_deadlock_detail" => McpBlockingTools.GetDeadlockDetail(d, m, server),
            "get_deadlock_trend" => McpBlockingTools.GetDeadlockTrend(d, m, server),
            "get_wait_trend" => McpWaitTools.GetWaitTrend(d, m, waitType!, server),
            "get_health_parser_cpu_tasks" => McpHealthParserTools.GetCPUTasks(d, m, server),
            "get_health_parser_io_issues" => McpHealthParserTools.GetIOIssues(d, m, server),
            "get_health_parser_memory_broker" => McpHealthParserTools.GetMemoryBroker(d, m, server),
            "get_health_parser_memory_conditions" => McpHealthParserTools.GetMemoryConditions(d, m, server),
            "get_health_parser_memory_node_oom" => McpHealthParserTools.GetMemoryNodeOOM(d, m, server),
            "get_health_parser_scheduler_issues" => McpHealthParserTools.GetSchedulerIssues(d, m, server),
            "get_health_parser_severe_errors" => McpHealthParserTools.GetSevereErrors(d, m, server),
            "get_health_parser_system_health" => McpHealthParserTools.GetSystemHealth(d, m, server),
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
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(DateTime.UtcNow - row.Age, DateTimeKind.Unspecified) });
        command.Parameters.Add(new DuckDBParameter { Value = row.Status });
        command.Parameters.Add(new DuckDBParameter { Value = (object?)row.Note ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
