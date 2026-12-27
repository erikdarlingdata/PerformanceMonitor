/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>#13756: a SQL Server read over a range that ends before the server was added says when it was added, and names no fault in collection.</summary>
[Collection("live-postgres")]
public sealed class McpSqlRangeBeforeAddedLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly string[] Tables = ["wait_stats", "memory_stats", "perfmon_stats"];

    /// <summary>With <paramref name="hasRowsNow"/> the server has stored rows since it was added. A range that the added time falls in, a run in the
    /// range (removed and added again) and an added time that is not known keep the read's own answer.</summary>
    [Theory]
    [InlineData("get_blocking_trend", false)]
    [InlineData("get_deadlock_trend", false)]
    [InlineData("get_deadlocks", false)]
    [InlineData("get_blocked_process_xml", false)]
    [InlineData("get_lock_wait_trend", false)]
    [InlineData("get_lock_wait_trend", true)]
    [InlineData("get_current_waits_trend", false)]
    [InlineData("get_wait_types", false)]
    [InlineData("get_wait_types", true)]
    [InlineData("get_server_trend", false)]
    [InlineData("get_server_trend", true)]
    [InlineData("get_memory_trend", false)]
    [InlineData("get_memory_trend", true)]
    [InlineData("get_perfmon_trend", false)]
    [InlineData("get_perfmon_trend", true)]
    [InlineData("get_file_io_trend", false)]
    [InlineData("get_query_duration_trend", false)]
    [InlineData("get_procedure_duration_trend", false)]
    [InlineData("get_query_store_duration_trend", false)]
    [InlineData("get_cpu_scheduler_pressure", false)]
    [InlineData("get_analysis_facts", false)]
    [InlineData("get_analysis_facts", true)]
    [InlineData("get_query_heatmap", false)]
    [InlineData("get_query_store_regressions", false)]
    [InlineData("get_collection_log", false)]
    [InlineData("get_daily_summary", false)]
    [InlineData("get_daily_summary_range", false)]
    [InlineData("get_database_sizes", false)]
    [InlineData("get_health_parser_system_health", false)]
    [InlineData("get_health_parser_severe_errors", false)]
    [InlineData("get_health_parser_io_issues", false)]
    [InlineData("get_health_parser_scheduler_issues", false)]
    [InlineData("get_health_parser_memory_conditions", false)]
    [InlineData("get_health_parser_cpu_tasks", false)]
    [InlineData("get_health_parser_memory_broker", false)]
    [InlineData("get_health_parser_memory_node_oom", false)]
    [InlineData("get_health_parser_significant_waits", false)]
    public async Task ARangeBeforeTheServerWasAdded_SaysWhenItWasAdded_AgainstDevPostgres(string read, bool hasRowsNow)
    {
        const string Name = "sql13756-added.example";
        var id = ServerIdHelper.GetDeterministicHashCode(Name);
        var ct = TestContext.Current.CancellationToken;
        await WindowFloorLiveHarness.RunAsync(ConnectionString, [], [Name], Tables, async (c, ds, now) =>
        {
            var added = now.AddDays(-5);
            await WindowFloorLiveHarness.SeedServerAsync(c, Name, added, "wait_stats", added.AddMinutes(5), 60, DateTime.UtcNow.AddMinutes(-1), Tables, ct);
            if (hasRowsNow)
            {
                var at = DarlingMcpTestData.Naive(added.AddDays(3));
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms) VALUES ($1, $2, $3, $4, 'LCK_M_X', 5, 50)",
                    CollectionIdGenerator.Next(), at, id, Name);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_server_memory_mb, target_server_memory_mb) VALUES ($1, $2, $3, $4, 5000, 8000)",
                    CollectionIdGenerator.Next(), at, id, Name);
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO perfmon_stats (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds) VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', 100, 100, 60)",
                    CollectionIdGenerator.Next(), at, id, Name);
            }

            async Task<JsonElement> AskAsync(DateTime end) =>
                WindowFloorLiveHarness.Parse(await ReadAsync(ds, read, Name, end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture)));

            /* Midday: a tool that takes a day gets this date only, and a run an hour earlier must be on the same day. */
            var before = added.Date.AddDays(-10).AddHours(12);
            var line = WatchedRange.AddedAfterRange(added.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC");
            void KeepsItsOwnAnswer(JsonElement answer) =>
                Assert.NotEqual(line, answer.TryGetProperty("message", out var message) ? message.GetString() : null);

            var early = await AskAsync(before);
            Assert.Equal(line, early.GetProperty("message").GetString());
            Assert.Equal("unavailable", early.GetProperty("status").GetString());
            Assert.Equal("not_watched", early.GetProperty("hints").GetProperty("window_state").GetString());
            if (early.TryGetProperty("window_truncated", out var truncated))
            {
                Assert.True(truncated.GetBoolean());
                Assert.Equal("not_watched", early.GetProperty("window_state").GetString());
                Assert.Equal(JsonValueKind.Null, early.GetProperty("effective_start").ValueKind);
            }

            if (read == "get_daily_summary")
            {
                Assert.Equal(line, (await AskAsync(before.AddYears(-3))).GetProperty("message").GetString());
            }

            KeepsItsOwnAnswer(await AskAsync(added.AddHours(2)));

            foreach (var collector in new[] { "wait_stats", "memory_stats" })
            {
                await WindowFloorLiveHarness.SeedRunAsync(c, Name, collector, "SUCCESS", before.AddHours(-1), ct);
            }

            KeepsItsOwnAnswer(await AskAsync(before));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collection_log WHERE server_id = $1 AND collection_time < $2", id, DarlingMcpTestData.Naive(added));

            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET created_date = NULL WHERE server_id = $1", id);
            KeepsItsOwnAnswer(await AskAsync(before));
        });
    }

    private static Task<string> ReadAsync(NpgsqlDataSource ds, string read, string name, string asOf)
    {
        var ct = TestContext.Current.CancellationToken;
        return read switch
        {
            "get_blocking_trend" => DarlingMcpBlockingTools.GetBlockingTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_deadlock_trend" => DarlingMcpBlockingTools.GetDeadlockTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_deadlocks" => DarlingMcpBlockingTools.GetDeadlocks(ds, name, as_of: asOf, cancellationToken: ct),
            "get_blocked_process_xml" => DarlingMcpBlockingTools.GetBlockedProcessXml(ds, name, as_of: asOf, cancellationToken: ct),
            "get_lock_wait_trend" => DarlingMcpBlockingTools.GetLockWaitTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_current_waits_trend" => DarlingMcpDataTools.GetCurrentWaitsTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_wait_types" => DarlingMcpDataTools.GetWaitTypes(ds, name, as_of: asOf, cancellationToken: ct),
            "get_server_trend" => DarlingMcpServerTrendTools.GetServerTrend(ds, "total_waits", name, as_of: asOf, cancellationToken: ct),
            "get_memory_trend" => DarlingMcpTrendTools.GetMemoryTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_perfmon_trend" => DarlingMcpTrendTools.GetPerfmonTrend(ds, "Batch Requests/sec", name, as_of: asOf, cancellationToken: ct),
            "get_file_io_trend" => DarlingMcpTrendTools.GetFileIoTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_query_duration_trend" => DarlingMcpTrendTools.GetQueryDurationTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_procedure_duration_trend" => DarlingMcpTrendTools.GetProcedureDurationTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_query_store_duration_trend" => DarlingMcpTrendTools.GetQueryStoreDurationTrend(ds, name, as_of: asOf, cancellationToken: ct),
            "get_cpu_scheduler_pressure" => DarlingMcpPlanCacheSchedulerTools.GetCpuSchedulerPressure(ds, name, as_of: asOf, cancellationToken: ct),
            "get_analysis_facts" => DarlingMcpTools.GetAnalysisFacts(new DarlingAnalysisService(ds), ds, name, as_of: asOf, cancellationToken: ct),
            "get_query_heatmap" => DarlingMcpQueryHeatmapTools.GetQueryHeatmap(ds, name, as_of: asOf, cancellationToken: ct),
            "get_query_store_regressions" => DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(ds, name, as_of: asOf, cancellationToken: ct),
            "get_collection_log" => DarlingMcpDataTools.GetCollectionLog(ds, name, as_of: asOf, cancellationToken: ct),
            "get_daily_summary" => DarlingMcpHealthTools.GetDailySummary(ds, name, summary_date: asOf[..10], cancellationToken: ct),
            "get_daily_summary_range" => DarlingMcpHealthTools.GetDailySummaryRange(ds, name, days_back: 2, as_of: asOf, cancellationToken: ct),
            "get_database_sizes" => DarlingMcpObjectStatsTools.GetDatabaseSizes(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_system_health" => DarlingMcpHealthParserTools.GetSystemHealth(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_severe_errors" => DarlingMcpHealthParserTools.GetSevereErrors(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_io_issues" => DarlingMcpHealthParserTools.GetIOIssues(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_scheduler_issues" => DarlingMcpHealthParserTools.GetSchedulerIssues(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_memory_conditions" => DarlingMcpHealthParserTools.GetMemoryConditions(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_cpu_tasks" => DarlingMcpHealthParserTools.GetCPUTasks(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_memory_broker" => DarlingMcpHealthParserTools.GetMemoryBroker(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_memory_node_oom" => DarlingMcpHealthParserTools.GetMemoryNodeOOM(ds, name, as_of: asOf, cancellationToken: ct),
            "get_health_parser_significant_waits" => DarlingMcpHealthParserTools.GetSignificantWaits(ds, name, as_of: asOf, cancellationToken: ct),
            _ => throw new ArgumentOutOfRangeException(nameof(read), read, null),
        };
    }
}
