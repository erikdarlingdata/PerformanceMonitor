/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13036: an answer over a range whose rows are purged opens with that fact, never with a claim about the server.</summary>
[Collection("live-postgres")]
public sealed class PurgedRangeOpeningWatchedRangeLiveTests
{
    /// <summary>The end of every purged range, past each table's retention: the watched-range rule reads a purge from the retention edge.</summary>
    private const int DaysBack = 400;
    private const string NeverStored = "has not stored a cycle";
    private static readonly string[] Tables =
        ["waiting_tasks", "attention_events", "plan_correction", "pg_database_stats", "pg_statement_stats", "pg_io_stats", "query_store_stats", "wait_stats", "memory_clerks"];

    [Theory]
    [InlineData("waiting_tasks", "waiting_tasks", false)]
    [InlineData("pg_database_trend", "pg_database_stats", true)]
    [InlineData("pg_database_trend_named", "pg_database_stats", true)]
    [InlineData("pg_query_duration_trend", "pg_statement_stats", true)]
    [InlineData("pg_query_duration_trend_named", "pg_statement_stats", true)]
    [InlineData("pg_io_trend", "pg_io_stats", true)]
    [InlineData("client_timeouts", "attention", false)]
    [InlineData("plan_corrections", "plan_correction", false)]
    public async Task APurgedRange_OpensWithTheCollector_AgainstDevPostgres(string tool, string collector, bool postgresTarget) =>
        await RunAsync("purged-" + tool, collector, "purged", async (postgres, connection, name, end, ct) =>
        {
            if (postgresTarget)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_name = $1", name);
            }

            if (tool == "plan_corrections")
            {
                await SeedPlanCorrectionAsync(connection, name, end.AddDays(DaysBack - 1), ct);
            }

            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ");
            var json = tool switch
            {
                "waiting_tasks" => await DarlingMcpSessionTools.GetWaitingTasks(postgres, name, 24, as_of: asOf, cancellationToken: ct),
                "pg_database_trend" => await DarlingMcpPgTrendTools.GetPgDatabaseTrend(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct),
                "pg_database_trend_named" => await DarlingMcpPgTrendTools.GetPgDatabaseTrend(postgres, name, database: "appdb", hours_back: 24, as_of: asOf, cancellationToken: ct),
                "pg_query_duration_trend_named" => await DarlingMcpPgTrendTools.GetPgQueryDurationTrend(postgres, name, queryid: "42", hours_back: 24, as_of: asOf, cancellationToken: ct),
                "pg_query_duration_trend" => await DarlingMcpPgTrendTools.GetPgQueryDurationTrend(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct),
                "pg_io_trend" => await DarlingMcpPgTrendTools.GetPgIoTrend(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct),
                "client_timeouts" => await DarlingMcpClientTimeoutTools.GetClientTimeouts(postgres, name, 24, as_of: asOf, cancellationToken: ct),
                _ => await DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, name, 24, as_of: asOf, cancellationToken: ct),
            };
            var message = Message(json);
            Assert.Contains("no longer stored", message, StringComparison.Ordinal);
            Assert.StartsWith("The ", message, StringComparison.Ordinal);
        });

    /// <summary>A trend over a range watched only in part keeps its own text and says after it what was watched.</summary>
    [Theory]
    [InlineData("pg_database_stats")]
    [InlineData("pg_statement_stats")]
    public async Task ATrendOverAPartlyWatchedRange_SaysSoAfterItsText_AgainstDevPostgres(string collector) =>
        await RunAsync("partly-" + collector, collector, "stopped", async (postgres, connection, name, end, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_name = $1", name);
            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ");
            var message = Message(collector == "pg_database_stats"
                ? await DarlingMcpPgTrendTools.GetPgDatabaseTrend(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct)
                : await DarlingMcpPgTrendTools.GetPgQueryDurationTrend(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct));
            Assert.StartsWith("No ", message, StringComparison.Ordinal);
            Assert.Contains(" was watched", message, StringComparison.Ordinal);
        });

    /// <summary>"Has not stored a cycle" is said of a server with no row at all, and of no other.</summary>
    [Fact]
    public async Task PlanCorrections_SaysNoCycleWasStored_OnlyWithoutAnyRow_AgainstDevPostgres() =>
        await RunAsync("plans-never", "plan_correction", "failed", async (postgres, connection, name, end, ct) =>
        {
            var asOf = end.AddMinutes(-5).ToString("yyyy-MM-ddTHH:mm:ssZ");
            Assert.Contains(NeverStored, Message(await DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, name, 12, as_of: asOf, cancellationToken: ct)), StringComparison.Ordinal);

            await SeedPlanCorrectionAsync(connection, name, end, ct);
            var stored = Message(await DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, name, 12, as_of: asOf, cancellationToken: ct));
            Assert.DoesNotContain(NeverStored, stored, StringComparison.Ordinal);
            Assert.Contains("no run succeeded", stored, StringComparison.Ordinal);

            var byQuery = Message(await DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, name, 12, as_of: asOf, query_id: 42, cancellationToken: ct));
            Assert.DoesNotContain("No plan correction rows matched", byQuery, StringComparison.Ordinal);
            Assert.Contains("no run succeeded", byQuery, StringComparison.Ordinal);
            Assert.DoesNotContain(NeverStored, byQuery, StringComparison.Ordinal);
        });

    /// <summary>A range with no good run opens with that fact, and the count of failed runs follows it. A range with no run at all says only that.</summary>
    [Fact]
    public async Task WaitingTasks_OverARangeWithNoGoodRun_OpensWithThat_AndKeepsTheFailedCount_AgainstDevPostgres() =>
        await RunAsync("waits-unwatched", "waiting_tasks", "failed", async (postgres, connection, name, end, ct) =>
        {
            var asOf = end.AddHours(-1).ToString("yyyy-MM-ddTHH:mm:ssZ");
            var failed = Message(await DarlingMcpSessionTools.GetWaitingTasks(postgres, name, 12, as_of: asOf, cancellationToken: ct));
            Assert.StartsWith("The ", failed, StringComparison.Ordinal);
            Assert.InRange(failed.IndexOf("no run succeeded", StringComparison.Ordinal), 0, failed.IndexOf("did not succeed", StringComparison.Ordinal));

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "DELETE FROM collection_log WHERE server_id = $1 AND collector_name = 'waiting_tasks' AND collection_time BETWEEN $2 AND $3",
                ServerIdHelper.GetDeterministicHashCode(name), DarlingMcpTestData.Naive(end.AddHours(-20)), DarlingMcpTestData.Naive(end.AddMinutes(-30)));
            Assert.Equal(
                "The waiting_tasks collector did not run in this range, so nothing was watched.",
                Message(await DarlingMcpSessionTools.GetWaitingTasks(postgres, name, 12, as_of: asOf, cancellationToken: ct)));
        });

    /// <summary>The service and the Viewer say the same of an overhead block whose waits and clerk captures are purged beside database rows.</summary>
    [Fact]
    public async Task ClutterOverhead_WithPurgedWaitsAndClerk_SaysSo_AgainstDevPostgres() =>
        await RunAsync("clutter", "wait_stats", "purged", async (postgres, connection, name, end, ct) =>
        {
            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ");
            var id = ServerIdHelper.GetDeterministicHashCode(name);
            for (var hour = 24; hour >= 0; hour--)
            {
                await WindowFloorLiveHarness.SeedRunAsync(connection, name, "memory_clerks", "SUCCESS", end.AddHours(-hour), ct, rows: 5);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.query_store_stats
                    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash, query_id, plan_id, execution_type_desc,
                     replica_role, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
                SELECT 1303600 + row_number() OVER (), t, $1, $2, 'ClutterDb', 'dbo.p', md5(t::text), 100, 1000, 'Regular', 'PRIMARY', 77, t, t, 10, 500, 300, 900, 700
                FROM generate_series($3::timestamp, $4::timestamp, interval '1 hour') AS t
                """, id, name, DarlingMcpTestData.Naive(end.AddHours(-20)), DarlingMcpTestData.Naive(end.AddHours(-1)));

            var overhead = WindowFloorLiveHarness.Parse(await DarlingMcpQueryStoreClutterTools.GetQueryStoreClutter(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct)).GetProperty("qs_overhead");
            var window = overhead.GetProperty("wait_stats").GetProperty("window");
            Assert.Equal("not_held", window.GetProperty("state").GetString());
            Assert.Contains("no longer stored", window.GetProperty("note").GetString(), StringComparison.Ordinal);
            Assert.Contains("no longer stored", overhead.GetProperty("memory_clerk").GetProperty("note").GetString(), StringComparison.Ordinal);

            await using var viewer = new ViewerDataService(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!);
            var seen = (await viewer.GetQueryStoreClutterAsync(id, end.AddHours(-24), end, cancellationToken: ct)).Overhead;
            Assert.Contains("no longer stored", seen.WaitsNote, StringComparison.Ordinal);
            Assert.Contains("no longer stored", seen.MemoryClerk, StringComparison.Ordinal);

            /* The web table leaves a wait that did not grow out, so a row with zero deltas is still "nothing found". */
            Task SeedWaitAsync(long collectionId, long delta, int hoursAgo) => DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms,
                    signal_wait_time_ms, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms, sample_interval_seconds)
                VALUES ($4, $3, $1, $2, 'QDS_LOADDB', 10, 100, 0, $5, $5, 0, 60)
                """, id, name, DarlingMcpTestData.Naive(end.AddHours(-hoursAgo)), collectionId, delta);

            await SeedWaitAsync(1303603, 0, 3);
            overhead = WindowFloorLiveHarness.Parse(await DarlingMcpQueryStoreClutterTools.GetQueryStoreClutter(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct)).GetProperty("qs_overhead");
            Assert.Equal(1, overhead.GetProperty("wait_stats").GetProperty("included_count").GetInt32());
            Assert.Equal(JsonValueKind.String, overhead.GetProperty("wait_stats").GetProperty("window").GetProperty("note").ValueKind);
            Assert.NotNull((await viewer.GetQueryStoreClutterAsync(id, end.AddHours(-24), end, cancellationToken: ct)).Overhead.WaitsNote);

            await SeedWaitAsync(1303601, 1, 2);
            overhead = WindowFloorLiveHarness.Parse(await DarlingMcpQueryStoreClutterTools.GetQueryStoreClutter(postgres, name, hours_back: 24, as_of: asOf, cancellationToken: ct)).GetProperty("qs_overhead");
            Assert.Equal(JsonValueKind.Null, overhead.GetProperty("wait_stats").GetProperty("window").ValueKind);
            Assert.Null((await viewer.GetQueryStoreClutterAsync(id, end.AddHours(-24), end, cancellationToken: ct)).Overhead.WaitsNote);
        });

    private static string Message(string json) => WindowFloorLiveHarness.Parse(json).GetProperty("message").GetString()!;

    private static Task SeedPlanCorrectionAsync(NpgsqlConnection connection, string name, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name, force_last_good_plan_desired_state, force_last_good_plan_actual_state) VALUES (1303602, $3, $1, $2, 'AppDb', 'ON', 'ON')",
            ServerIdHelper.GetDeterministicHashCode(name), name, DarlingMcpTestData.Naive(at));

    /// <summary>One server whose collector ran over the 24 hours to the end in <paramref name="state"/>.</summary>
    private static async Task RunAsync(
        string caseName, string collector, string state, Func<NpgsqlDataSource, NpgsqlConnection, string, DateTime, CancellationToken, Task> body)
    {
        var name = "darling-13036-" + caseName;
        await WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), [collector], [name], Tables, async (connection, postgres, _) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var end = WindowFloorLiveHarness.AnchorNow().AddDays(state == "purged" ? -DaysBack : 0);
            await WindowFloorLiveHarness.SeedWatchStateAsync(connection, name, collector, state, end, Tables, ct);
            await WindowFloorLiveHarness.SeedRunAsync(connection, name, "cpu_utilization", "SUCCESS", end.AddMinutes(-1), ct);
            await body(postgres, connection, name, end, ct);
        });
    }
}
