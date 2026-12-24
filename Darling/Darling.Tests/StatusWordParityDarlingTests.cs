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

    /// <summary>#12948: a range in which the tool's collector did not run is never called quiet.</summary>
    [Fact]
    public Task ACollectorThatStoppedBeforeTheRange_IsNeverAnAllClear() =>
        WithStoreAsync(async (connection, postgres, ct) =>
        {
            await SeedServerAsync(connection, ct, StatusWordParity.StoppedServerName, StatusWordParity.OnPremisesEdition, StatusWordParity.StoppedRows());
            await StatusWordParity.CheckStoppedAsync(ParitySku.Darling, (tool, server) => CallAsync(postgres, tool, server));
        });

    /// <summary>
    /// #10204 review round 1: a named skip on the newest perfmon_stats run answers `precondition` only for a counter the skip could be
    /// hiding. Page Life Expectancy (permanent) and a counter the window does not hold (the caller's input) keep the answer they give
    /// without the skip, so a fixable-sounding word never replaces a permanent or an input answer.
    /// </summary>
    [Fact]
    public async Task GetPerfmonTrend_OnANamedSkip_KeepsThePermanentAndTheInputAnswers()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            var skipRows = StatusWordParity.StoredRows(ParityState.LastRunNamedSkip);
            await SeedServerAsync(connection, ct, "swp-trend-skip-rows", StatusWordParity.OnPremisesEdition, skipRows);
            await SeedServerAsync(connection, ct, "swp-trend-open-rows", StatusWordParity.OnPremisesEdition, []);
            await SeedServerAsync(connection, ct, "swp-trend-skip-empty", StatusWordParity.OnPremisesEdition, skipRows);
            await SeedPerfmonAsync(connection, ct, "swp-trend-skip-rows", "Batch Requests/sec");
            await SeedPerfmonAsync(connection, ct, "swp-trend-open-rows", "Batch Requests/sec");

            async Task<string> TrendAsync(string server, string counter) =>
                StatusWordParity.StatusOf(await DarlingMcpTrendTools.GetPerfmonTrend(postgres, counter, server));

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
        });
    }

    /// <summary>
    /// #10204 review round 1: the memory grant reads ask the engine gate before the collector's named skip. A PostgreSQL target never runs
    /// the memory_grant_stats collector, so a skip stored for that collector on such a target is the gate's `not_collected` on all three
    /// callers of the shared miss helper (the grants list, its chart and the resource semaphore), while the same skip on a SQL Server target
    /// answers `precondition`.
    /// </summary>
    [Fact]
    public async Task MemoryGrantReads_WithAGateAndANamedSkip_AnswerTheGatesWord()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            var skipRows = StatusWordParity.StoredRows(ParityState.LastRunNamedSkip);
            await SeedServerAsync(connection, ct, "swp-grant-sqlserver", StatusWordParity.OnPremisesEdition, skipRows);
            await SeedServerAsync(connection, ct, "swp-grant-postgres", StatusWordParity.OnPremisesEdition, skipRows);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerIdHelper.GetDeterministicHashCode("swp-grant-postgres"));

            /* The control: without the gate, the skip is the answer on each of the three. */
            Assert.Equal("precondition", StatusWordParity.StatusOf(await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, "swp-grant-sqlserver")));
            Assert.Equal("precondition", StatusWordParity.StatusOf(await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, "swp-grant-sqlserver", chart: true)));
            Assert.Equal("precondition", StatusWordParity.StatusOf(await DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, "swp-grant-sqlserver")));

            Assert.Equal("not_collected", StatusWordParity.StatusOf(await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, "swp-grant-postgres")));
            Assert.Equal("not_collected", StatusWordParity.StatusOf(await DarlingMcpMemoryGrantTools.GetMemoryGrants(postgres, "swp-grant-postgres", chart: true)));
            Assert.Equal("not_collected", StatusWordParity.StatusOf(await DarlingMcpMemoryGrantTools.GetResourceSemaphore(postgres, "swp-grant-postgres")));
        });
    }

    /// <summary>
    /// #10204 review round 1: a `precondition` answer from a read that takes database_name carries the database echo, the key every other
    /// miss answer carries, for file I/O and for plan corrections (which wrap the gate and the precondition together).
    /// </summary>
    [Fact]
    public async Task PreconditionAnswers_OfReadsThatTakeADatabase_CarryTheDatabaseEcho()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            await SeedServerAsync(connection, ct, "swp-echo-skip", StatusWordParity.OnPremisesEdition, StatusWordParity.StoredRows(ParityState.LastRunNamedSkip));
            await SeedServerAsync(connection, ct, "swp-echo-ok", StatusWordParity.OnPremisesEdition, StatusWordParity.StoredRows(ParityState.LastRunSucceeded));

            var skipIo = await DarlingMcpDataTools.GetFileIoStats(postgres, "swp-echo-skip", "ParityDb");
            var okIo = await DarlingMcpDataTools.GetFileIoStats(postgres, "swp-echo-ok", "ParityDb");
            Assert.Equal("precondition", StatusWordParity.StatusOf(skipIo));
            Assert.Equal("ParityDb", DatabaseEchoOf(skipIo));
            Assert.Equal(DatabaseEchoOf(okIo), DatabaseEchoOf(skipIo));

            var skipPlans = await DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, "swp-echo-skip", database_name: "ParityDb");
            var okPlans = await DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, "swp-echo-ok", database_name: "ParityDb");
            Assert.Equal("precondition", StatusWordParity.StatusOf(skipPlans));
            Assert.Equal("ParityDb", DatabaseEchoOf(skipPlans));
            Assert.Equal(DatabaseEchoOf(okPlans), DatabaseEchoOf(skipPlans));
        });
    }

    /// <summary>The answer's top-level database_name, or null when the key is missing or null.</summary>
    private static string? DatabaseEchoOf(string json)
    {
        using var document = System.Text.Json.JsonDocument.Parse(json);
        return document.RootElement.TryGetProperty("database_name", out var echo) && echo.ValueKind == System.Text.Json.JsonValueKind.String
            ? echo.GetString()
            : null;
    }

    /// <summary>Runs <paramref name="body"/> against a migrated scratch store, and cleans it up once the body has passed.</summary>
    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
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

            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Registers a server with its engine edition and collection_log rows.</summary>
    private static async Task SeedServerAsync(
        NpgsqlConnection connection, CancellationToken ct, string name, int engineEdition, System.Collections.Generic.IReadOnlyList<ParityLogRow> rows)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await RegisterAsync(connection, ct, serverId, name, engineEdition);
        foreach (var row in rows)
        {
            await LogAsync(connection, ct, serverId, name, row);
        }
    }

    /// <summary>One perfmon_stats row for a counter, half an hour old, so the window holds the counter.</summary>
    private static Task SeedPerfmonAsync(NpgsqlConnection connection, CancellationToken ct, string serverName, string counter) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO perfmon_stats (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-30)), ServerIdHelper.GetDeterministicHashCode(serverName), serverName,
            "SQLServer:SQL Statistics", counter, "", 100L, 10L);

    /// <summary>One call per shared tool, with the arguments the oracle names and nothing else.</summary>
    private static Task<string> CallAsync(NpgsqlDataSource postgres, ParityTool tool, string server)
    {
        tool.Args.TryGetValue("database_name", out var database);
        tool.Args.TryGetValue("counter_name", out var counter);
        tool.Args.TryGetValue("wait_type", out var waitType);

        return tool.Name switch
        {
            "audit_config" => DarlingMcpTools.AuditConfig(new PerformanceMonitor.Darling.Analysis.DarlingAnalysisService(postgres).WithNoStageBudgets(), postgres, server),
            "get_pvs_stats" => DarlingMcpPvsTools.GetPvsStats(postgres, server),
            "get_query_pileups" => DarlingMcpWhoDroveItTools.GetQueryPileups(postgres, server),
            "get_load_by_caller" => DarlingMcpWhoDroveItTools.GetLoadByCaller(postgres, server),
            "get_trace_flags" => DarlingMcpConfigTools.GetTraceFlags(postgres, server),
            "get_active_queries" => DarlingMcpSessionTools.GetActiveQueries(postgres, server),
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
            "get_waiting_tasks" => DarlingMcpSessionTools.GetWaitingTasks(postgres, server),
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
            "get_server_config_changes" => DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, server),
            "get_trace_flag_changes" => DarlingMcpConfigHistoryTools.GetTraceFlagChanges(postgres, server),
            "get_database_scoped_config" => DarlingMcpConfigHistoryTools.GetDatabaseScopedConfig(postgres, server),
            "get_database_sizes" => DarlingMcpObjectStatsTools.GetDatabaseSizes(postgres, server),
            "get_deadlock_detail" => DarlingMcpBlockingTools.GetDeadlockDetail(postgres, server),
            "get_deadlock_trend" => DarlingMcpBlockingTools.GetDeadlockTrend(postgres, server),
            "get_wait_trend" => DarlingMcpDataTools.GetWaitTrend(postgres, waitType!, server),
            "get_health_parser_cpu_tasks" => DarlingMcpHealthParserTools.GetCPUTasks(postgres, server),
            "get_health_parser_io_issues" => DarlingMcpHealthParserTools.GetIOIssues(postgres, server),
            "get_health_parser_memory_broker" => DarlingMcpHealthParserTools.GetMemoryBroker(postgres, server),
            "get_health_parser_memory_conditions" => DarlingMcpHealthParserTools.GetMemoryConditions(postgres, server),
            "get_health_parser_memory_node_oom" => DarlingMcpHealthParserTools.GetMemoryNodeOOM(postgres, server),
            "get_health_parser_scheduler_issues" => DarlingMcpHealthParserTools.GetSchedulerIssues(postgres, server),
            "get_health_parser_severe_errors" => DarlingMcpHealthParserTools.GetSevereErrors(postgres, server),
            "get_health_parser_system_health" => DarlingMcpHealthParserTools.GetSystemHealth(postgres, server),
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
            DarlingMcpTestData.Naive(DateTime.UtcNow - row.Age), row.Status, row.Note);
}
