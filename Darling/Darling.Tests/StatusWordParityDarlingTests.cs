using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.TestShared;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10204, Darling's half of the status word differential: the shared oracle (<see cref="StatusWordParity"/>, one file both suites compile)
/// names the stored states, the tools and the word each answers. This suite seeds those states into a live PostgreSQL store, calls each
/// tool, and fails when a word differs. Lite.Tests runs the same table against a DuckDB store, so a gap on either side fails its own suite.
/// </summary>
public sealed class StatusWordParityDarlingTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task EveryStoredState_AnswersTheSharedOraclesWord()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live status word test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            foreach (var state in Enum.GetValues<ParityState>())
            {
                var name = StatusWordParity.ServerName(state);
                var serverId = ServerIdHelper.GetDeterministicHashCode(name);
                await RegisterAsync(connection, ct, serverId, name, StatusWordParity.EngineEdition(state));
                foreach (var row in StatusWordParity.StoredRows(state))
                {
                    await LogAsync(connection, ct, serverId, name, row);
                }
            }

            await StatusWordParity.CheckAsync(ParitySku.Darling, (tool, state) => CallAsync(postgres, tool, StatusWordParity.ServerName(state)));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One call per shared tool, with the arguments the oracle names and nothing else.</summary>
    private static Task<string> CallAsync(NpgsqlDataSource postgres, ParityTool tool, string server)
    {
        tool.Args.TryGetValue("database_name", out var database);
        tool.Args.TryGetValue("counter_name", out var counter);

        return tool.Name switch
        {
            "get_file_io_stats" => DarlingMcpDataTools.GetFileIoStats(postgres, server),
            "get_memory_clerks" => DarlingMcpDataTools.GetMemoryClerks(postgres, server),
            "get_memory_grants" => DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, server),
            "get_memory_pressure_events" => DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(postgres, server),
            "get_memory_stats" => DarlingMcpDataTools.GetMemoryStats(postgres, server),
            "get_perfmon_stats" => DarlingMcpDataTools.GetPerfmonStats(postgres, server),
            "get_plan_corrections" => DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, server),
            "get_query_store_health" => DarlingMcpConfigHistoryTools.GetQueryStoreHealth(postgres, server),
            "get_resource_semaphore" => DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, server),
            "get_server_config" => DarlingMcpConfigTools.GetServerConfig(postgres, server),
            "get_session_stats" => DarlingMcpSessionTools.GetSessionStats(postgres, server),
            "get_deadlocks" => DarlingMcpBlockingTools.GetDeadlocks(postgres, server),
            "get_blocked_process_xml" => DarlingMcpBlockingTools.GetBlockedProcessXml(postgres, server),
            "get_client_timeouts" => DarlingMcpClientTimeoutTools.GetClientTimeouts(postgres, server),
            "get_default_trace_events" => DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(postgres, server),
            "get_long_query_completions" => DarlingMcpLongQueryTools.GetLongQueryCompletions(postgres, server),
            "get_query_store_top" => DarlingMcpDataTools.GetQueryStoreTop(postgres, server),
            "get_running_jobs" => DarlingMcpJobTools.GetRunningJobs(postgres, server),
            "get_tempdb_trend" => DarlingMcpDataTools.GetTempDbTrend(postgres, server),
            "get_object_usage" => DarlingMcpObjectUsageTools.GetObjectUsage(postgres, server, database_name: database),
            "get_index_usage" => DarlingMcpObjectStatsTools.GetIndexUsage(postgres, server, database_name: database),
            "get_table_index_sizes" => DarlingMcpObjectStatsTools.GetTableIndexSizes(postgres, server, database_name: database),
            "get_current_waits_trend" => DarlingMcpDataTools.GetCurrentWaitsTrend(postgres, server),
            "get_query_heatmap" => DarlingMcpQueryHeatmapTools.GetQueryHeatmap(postgres, server),
            "get_object_locking" => DarlingMcpObjectStatsTools.GetObjectLocking(postgres, server, database_name: database),
            "get_query_store_duration_trend" => DarlingMcpTrendTools.GetQueryStoreDurationTrend(postgres, server),
            "get_query_duration_trend" => DarlingMcpTrendTools.GetQueryDurationTrend(postgres, server),
            "get_procedure_duration_trend" => DarlingMcpTrendTools.GetProcedureDurationTrend(postgres, server),
            "get_query_store_regressions" => DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(postgres, server),
            "get_blocking_stats" => DarlingMcpDataTools.GetBlockingStats(postgres, server),
            "get_cpu_scheduler_pressure" => DarlingMcpPlanCacheSchedulerTools.GetCpuSchedulerPressure(postgres, server),
            "get_cpu_utilization" => DarlingMcpDataTools.GetCpuUtilization(postgres, server),
            "get_file_io_trend" => DarlingMcpTrendTools.GetFileIoTrend(postgres, server),
            "get_health_parser_significant_waits" => DarlingMcpHealthParserTools.GetSignificantWaits(postgres, server),
            "get_latch_stats" => DarlingMcpLatchSpinlockTools.GetLatchStats(postgres, server),
            "get_lock_wait_trend" => DarlingMcpBlockingTools.GetLockWaitTrend(postgres, server),
            "get_memory_trend" => DarlingMcpTrendTools.GetMemoryTrend(postgres, server),
            "get_perfmon_trend" => DarlingMcpTrendTools.GetPerfmonTrend(postgres, counter!, server),
            "get_plan_cache_bloat" => DarlingMcpPlanCacheSchedulerTools.GetPlanCacheBloat(postgres, server),
            "get_spinlock_stats" => DarlingMcpLatchSpinlockTools.GetSpinlockStats(postgres, server),
            "get_top_procedures_by_cpu" => DarlingMcpDataTools.GetTopProceduresByCpu(postgres, server),
            "get_top_queries_by_cpu" => DarlingMcpDataTools.GetTopQueriesByCpu(postgres, server),
            "get_wait_stats" => DarlingMcpDataTools.GetWaitStats(postgres, server),
            "get_wait_types" => DarlingMcpDataTools.GetWaitTypes(postgres, server),
            "get_blocking_trend" => DarlingMcpBlockingTools.GetBlockingTrend(postgres, server),
            "get_cpu_by_database" => DarlingMcpWhoDroveItTools.GetCpuByDatabase(postgres, server),
            "get_database_config" => DarlingMcpConfigTools.GetDatabaseConfig(postgres, server),
            "get_database_config_changes" => DarlingMcpConfigHistoryTools.GetDatabaseConfigChanges(postgres, server),
            "get_database_scoped_config" => DarlingMcpConfigHistoryTools.GetDatabaseScopedConfig(postgres, server),
            "get_database_sizes" => DarlingMcpObjectStatsTools.GetDatabaseSizes(postgres, server),
            "get_deadlock_detail" => DarlingMcpBlockingTools.GetDeadlockDetail(postgres, server),
            _ => throw new InvalidOperationException($"the oracle names {tool.Name}, which this suite does not call"),
        };
    }

    private static Task RegisterAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, int engineEdition) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, $4, 15, 'sqlserver', $5, $5)",
            serverId, serverName, serverName, engineEdition, DarlingMcpTestData.Naive(DateTime.UtcNow));

    private static Task LogAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string serverName, ParityLogRow row) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1,$2,$3,$4,$5,0,$6,$7,0,0,0)",
            CollectionIdGenerator.Next(), serverId, serverName, row.Collector,
            DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-1)), row.Status, row.Note);
}
