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
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

public sealed class FinOpsOptimizationViewTests
{
    [Fact]
    public void ServedHead_NamesTheView_AndStaysUnderTheTarget()
    {
        var served = McpToolGuideTests.Served("get_finops");
        Assert.Contains("optimization:", served.Served, StringComparison.Ordinal);
        Assert.True(served.Served.Length <= 620, $"served head is {served.Served.Length}");
        Assert.True(DarlingMcpFinOpsTools.OptimizationViewLine.Length <= 80);
    }

    [Fact]
    public void GuideTail_CarriesTheViewsKeyFacts()
    {
        var tail = McpToolGuideTests.Served("get_finops").Tail;
        Assert.NotNull(tail);
        Assert.Contains("window_days 7; hours_back does not move it", tail, StringComparison.Ordinal);
        Assert.Contains("the monitored server's own clock, not UTC", tail, StringComparison.Ordinal);
        Assert.Contains("printed yyyy-MM-ddTHH:mm:ss with no Z", tail, StringComparison.Ordinal);
        Assert.Contains("ordered by total_size_mb descending then database_name", tail, StringComparison.Ordinal);
        Assert.Contains("up to 500 rows with database_count and truncated", tail, StringComparison.Ordinal);
        Assert.Contains("a fixed 24 hours (window_hours 24)", tail, StringComparison.Ordinal);
        Assert.Contains("ordered by total_wait_time_ms descending then category", tail, StringComparison.Ordinal);
        Assert.Contains("ordered by total_cpu_ms descending then database_name then query_preview", tail, StringComparison.Ordinal);
        Assert.Contains("limit is the top-N here (1-50, default 10; the desktop shows 20)", tail, StringComparison.Ordinal);
        Assert.Contains("which of several statements tied at the top-N cut is returned is the engine's choice", tail, StringComparison.Ordinal);
        Assert.Contains("or by CPU among all queries of the window, listed or not", tail, StringComparison.Ordinal);
        Assert.Contains("an attribution of the window's budget, not a measured cost", tail, StringComparison.Ordinal);
        Assert.Contains("where the budget covers only the hours from cost_start on (effective_start, or the first good run of the query_stats collector when that is later, or the first stored sample when no run is logged; a gap after it stays in the budget)", tail, StringComparison.Ordinal);
        Assert.Contains("a mix of gated and empty sections returns the payload", tail, StringComparison.Ordinal);
        Assert.Contains("rounded to 2 places", tail, StringComparison.Ordinal);
        Assert.Contains("'monthly cost not set'", tail, StringComparison.Ordinal);
        Assert.DoesNotContain("get_plan_xml", tail, StringComparison.Ordinal);
        Assert.Contains("ordered by day ascending", tail, StringComparison.Ordinal);
    }

    [Fact]
    public void ViewsAllowList_ContainsTheView() =>
        Assert.Contains("optimization", DarlingMcpFinOpsTools.Views);

    private static WaitCategorySummary Wait(string category, long total) => new(category, total, 1, 1m, "W", total);

    private static ExpensiveQuery Query(string db, string preview, long cpu) =>
        new(db, cpu, 1m, 1, 1, 1, preview, preview, null);

    [Fact]
    public void OrderWaitCategories_BreaksATieByCategory_FromAReversedInput()
    {
        var expected = new[] { Wait("Cpu", 900), Wait("Locks", 700), Wait("Memory", 700), Wait("Other", 100) };
        var ordered = DarlingMcpFinOpsTools.OrderWaitCategories(expected.Reverse());
        Assert.Equal(new[] { "Cpu", "Locks", "Memory", "Other" }, ordered.Select(r => r.Category).ToArray());
    }

    [Fact]
    public void OrderExpensiveQueries_BreaksTiesByDatabase_ThenByPreview_FromAReversedInput()
    {
        /* Alpha/zz and Beta/aa tie on CPU and differ by database (the preview order would reverse them); Gamma/aa and Gamma/bb tie on both. */
        var expected = new[]
        {
            Query("AlphaDb", "zz", 5000), Query("BetaDb", "aa", 5000),
            Query("GammaDb", "aa", 4000), Query("GammaDb", "bb", 4000),
            Query("AlphaDb", "aa", 10),
        };
        var ordered = DarlingMcpFinOpsTools.OrderExpensiveQueries(expected.Reverse());
        Assert.Equal(new[] { "AlphaDb/zz", "BetaDb/aa", "GammaDb/aa", "GammaDb/bb", "AlphaDb/aa" },
            ordered.Select(r => r.DatabaseName + "/" + r.QueryPreview).ToArray());
    }

    [Fact]
    public void OrderIdleDatabases_BreaksASizeTieByName_FromAReversedInput()
    {
        var expected = new[]
        {
            new IdleDatabase("Zeta", 900m, 1, null), new IdleDatabase("Alpha", 500m, 1, null), new IdleDatabase("Bravo", 500m, 1, null),
        };
        var ordered = DarlingMcpFinOpsTools.OrderIdleDatabases(expected.Reverse());
        Assert.Equal(new[] { "Zeta", "Alpha", "Bravo" }, ordered.Select(r => r.DatabaseName).ToArray());
    }

    [Fact]
    public void CostShare_IsTheDesktopsFigure_AgainstLiteralDollars()
    {
        /* 1000 a month over 24 hours is a 32.876712... budget: 9000 of 24000 is 12.33, 6000 is 8.22, 4000 is 5.48. */
        Assert.Equal(12.33m, DarlingMcpFinOpsTools.OptimizationCostShare(9000, 24000, 1000m, 24));
        Assert.Equal(8.22m, DarlingMcpFinOpsTools.OptimizationCostShare(6000, 24000, 1000m, 24));
        Assert.Equal(5.48m, DarlingMcpFinOpsTools.OptimizationCostShare(4000, 24000, 1000m, 24));
        /* A midpoint rounds away from zero: half of a 0.05 budget is 0.025, which is 0.03 (to even it would be 0.02). */
        Assert.Equal(0.03m, DarlingMcpFinOpsTools.OptimizationCostShare(1, 2, 0.05m, 730));
        /* No cost, a zero cost, or rows that total 0 give no figure. */
        Assert.Null(DarlingMcpFinOpsTools.OptimizationCostShare(9000, 24000, 0m, 24));
        Assert.Null(DarlingMcpFinOpsTools.OptimizationCostShare(0, 0, 1000m, 24));
    }

    [Fact]
    public void WaitCategoryRows_CarryTheShareOfTheReturnedRows_AndNullWithoutACost()
    {
        var rows = new[] { Wait("Locks", 700), Wait("Cpu", 2300) };
        var withCost = System.Text.Json.JsonSerializer.Serialize(DarlingMcpFinOpsTools.WaitCategoryRows(rows, 1000m, 24));
        using (var doc = JsonDocument.Parse(withCost))
        {
            var first = doc.RootElement[0];
            Assert.Equal("Cpu", first.GetProperty("category").GetString());
            /* 2300 of 3000 of the 32.876712... budget. */
            Assert.Equal(25.21m, first.GetProperty("est_cost_usd").GetDecimal());
            Assert.Equal(7.67m, doc.RootElement[1].GetProperty("est_cost_usd").GetDecimal());
        }
        var noCost = System.Text.Json.JsonSerializer.Serialize(DarlingMcpFinOpsTools.WaitCategoryRows(rows, 0m, 24));
        using (var doc = JsonDocument.Parse(noCost))
            Assert.All(doc.RootElement.EnumerateArray(), r => Assert.Equal(JsonValueKind.Null, r.GetProperty("est_cost_usd").ValueKind));
    }
}

/* #1776 own-store: each fact seeds its own scratch database, so nothing here shares rows with another test. */
public sealed class FinOpsOptimizationViewLiveTests
{
    private const string ServerName = "darling-finops-optview-a";
    private const string EmptyServerName = "darling-finops-optview-b";
    private const string PostgresServerName = "darling-finops-optview-c";
    private const string TempdbOnlyServerName = "darling-finops-optview-d";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int EmptyServerId = ServerIdHelper.GetDeterministicHashCode(EmptyServerName);
    private static readonly int PostgresServerId = ServerIdHelper.GetDeterministicHashCode(PostgresServerName);
    private static readonly int TempdbOnlyServerId = ServerIdHelper.GetDeterministicHashCode(TempdbOnlyServerName);

    private static string? Cs()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live optimization view test.");
        return cs;
    }

    private async Task<ScratchPostgres> SeedAsync(string cs, CancellationToken ct, decimal? monthlyCost = 1000m)
    {
        /* The memory-grant days are yesterday and today (UTC); keep clear of the last minutes of the day. */
        Assert.SkipWhen(DateTime.UtcNow.TimeOfDay > new TimeSpan(23, 45, 0), "The seeded grant days need the clock before 23:45 UTC.");
        var scratch = await ScratchPostgres.CreateAsync(cs, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, EmptyServerId, EmptyServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, TempdbOnlyServerId, TempdbOnlyServerName, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(c, PostgresServerId, PostgresServerName, MonitoredEngineKind.Postgres, 16, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET monthly_cost_usd = $2 WHERE server_id = $1", ServerId, (object?)monthlyCost ?? DBNull.Value);
        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);

        /* Sizes: the latest snapshot. IdleBig has two files; master is a system database and is left out. */
        await Size(c, ct, now.AddHours(-3), "IdleBig", 300.5m);
        await Size(c, ct, now.AddHours(-3), "IdleBig", 200.25m);
        await Size(c, ct, now.AddHours(-3), "IdleSmall", 64m);
        await Size(c, ct, now.AddHours(-3), "BusyDb", 900m);
        await Size(c, ct, now.AddHours(-3), "master", 5000m);

        /* Activity: BusyDb ran in the window. IdleBig has rows that ran nothing, and a server-local last execution well before the 7 days. */
        /* 22 seconds past the two hours, so no cost share is near a rounding edge in the minute after the seed. */
        var firstSample = now.AddHours(-2).AddSeconds(-22);
        await Run(c, ct, now.AddDays(-2), 2);
        await Run(c, ct, firstSample, 4);
        await Query(c, ct, now.AddDays(-2), "BusyDb", "0xB0", "SELECT busy", 1_000_000, 5, 100, new DateTime(2026, 10, 1, 9, 0, 0), null);
        await Query(c, ct, now.AddDays(-2), "IdleBig", "0xB1", "SELECT idle", 0, 0, 0, new DateTime(2026, 9, 20, 3, 4, 5), null);

        /* Idle needs 7 days of watching (#5492): the oldest query-stats sample at or before now - 7 days and a sample on each complete UTC day
           D-7..D-1. The coverage samples carry a database nobody lists and run nothing, so IdleBig and IdleSmall stay idle and no query row or
           cost share moves. Without them the idle section reads "empty" (idle cannot be judged yet), which is the rule, not a fault. */
        await FinOpsIdleCoverageSeed.SeedAsync(c, ct, ServerId, ServerName, now);

        /* Expensive statements. Beta and Gamma tie on CPU; Alpha has a plan; Delta's text is 260 characters. */
        await Query(c, ct, firstSample, "AlphaDb", "0xE1", "SELECT alpha", 9_000_000, 30, 1000, null, "<ShowPlanXML />");
        await Query(c, ct, firstSample, "DeltaDb", "0xE4", "SELECT " + new string('d', 260), 6_000_000, 3, 50, null, null);
        await Query(c, ct, firstSample, "BetaDb", "0xE2", "SELECT beta", 4_000_000, 8, 300, null, null);
        await Query(c, ct, firstSample, "GammaDb", "0xE3", "SELECT gamma", 4_000_000, 8, 200, null, null);

        /* tempdb: the 30-hour-old sample is outside the 24-hour peak. */
        await Tempdb(c, ct, ServerId, ServerName, now.AddHours(-30), 9000m, 9000m, 9000m, 27000m);
        await Tempdb(c, ct, ServerId, ServerName, now.AddHours(-10), 1500.5m, 300m, 2500m, 4300.5m);
        await Tempdb(c, ct, ServerId, ServerName, now.AddHours(-1), 800m, 1200.25m, 100m, 2100.25m);
        await Tempdb(c, ct, TempdbOnlyServerId, TempdbOnlyServerName, now.AddHours(-1), 800m, 1200.25m, 100m, 2100.25m);

        /* Waits: Locks and Memory tie on 700. Other holds 100 inside 24 hours and 5100 inside 48. */
        await Wait(c, ct, now.AddHours(-2), "CXPACKET", 1000, 10);
        await Wait(c, ct, now.AddHours(-3), "CXPACKET ", 500, 5);
        /* The hash waits belong to Parallelism too (#5633 item 22): 1500 + 300 + 200 + 100 = 2100. */
        await Wait(c, ct, now.AddHours(-2), "HTBUILD", 300, 3);
        await Wait(c, ct, now.AddHours(-2), "HTREPARTITION", 200, 2);
        await Wait(c, ct, now.AddHours(-2), "HTDELETE", 100, 1);
        await Wait(c, ct, now.AddHours(-2), "SOS_SCHEDULER_YIELD", 800, 20);
        await Wait(c, ct, now.AddHours(-2), "PAGEIOLATCH_SH", 700, 7);
        await Wait(c, ct, now.AddHours(-2), "WRITELOG", 300, 3);
        await Wait(c, ct, now.AddHours(-2), "LCK_M_X", 700, 7);
        await Wait(c, ct, now.AddHours(-2), "RESOURCE_SEMAPHORE", 700, 9);
        await Wait(c, ct, now.AddHours(-2), "BROKER_TASK_STOP", 100, 1);
        await Wait(c, ct, now.AddHours(-30), "OUTSIDE_WAIT", 5000, 50);

        /* Memory grants: two samples yesterday, one today. */
        var today = now.Date;
        await Grant(c, ct, today.AddMinutes(-10), 2000m, 1500m, 3, 1, 2, 1);
        await Grant(c, ct, today.AddMinutes(-5), 1000m, 500m, 3, 2, 3, 0);
        await Grant(c, ct, today.AddMinutes(5), 800m, 200m, 4, 0, 0, 7);
        return scratch;
    }

    private static Task Size(NpgsqlConnection c, CancellationToken ct, DateTime at, string db, decimal sizeMb) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, sizeMb);

    private static Task Run(NpgsqlConnection c, CancellationToken ct, DateTime at, int rows, string collector = "query_stats", string status = "SUCCESS") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, $3, $4, $5, 5, $6, $7)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, at, status, rows);

    private static Task Query(NpgsqlConnection c, CancellationToken ct, DateTime at, string db, string handle, string text,
        long cpuUs, long exec, long logical, DateTime? lastExecution, string? planXml) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                query_text, delta_worker_time, delta_execution_count, delta_logical_reads, sample_interval_seconds,
                last_execution_time, query_plan_xml)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, "0xQ" + handle, handle, text, cpuUs, exec, logical,
            60, lastExecution, planXml);

    private static Task Tempdb(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, DateTime at, decimal user,
        decimal internalObjects, decimal versionStore, decimal total) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, user_object_reserved_mb,
                internal_object_reserved_mb, version_store_reserved_mb, total_reserved_mb)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            CollectionIdGenerator.Next(), at, serverId, serverName, user, internalObjects, versionStore, total);

    private static Task Wait(NpgsqlConnection c, CancellationToken ct, DateTime at, string type, long waitMs, long tasks) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_wait_time_ms, delta_waiting_tasks)
              VALUES ($1,$2,$3,$4,$5,$6,$7)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, type, waitMs, tasks);

    private static Task Grant(NpgsqlConnection c, CancellationToken ct, DateTime at, decimal granted, decimal used,
        int grantees, int waiters, long timeoutDelta, long forcedDelta) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb, max_target_memory_mb, total_memory_mb, available_memory_mb, granted_memory_mb, used_memory_mb, grantee_count, waiter_count, timeout_error_count, forced_grant_count, timeout_error_count_delta, forced_grant_count_delta)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, (short)0, 2, 8000m, 12000m, 8000m, 8000m - granted, granted, used,
            grantees, waiters, 4L, 2L, timeoutDelta, forcedDelta);

    private static async Task<JsonDocument> ToolAsync(NpgsqlDataSource ds, string server, int hours, int limit, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(ds, "optimization", server, hours, limit, cancellationToken: ct));

    private static JsonElement Section(JsonDocument doc, string name) => doc.RootElement.GetProperty(name);

    [Fact]
    public async Task OneRowPerSection_ReadsFieldByField_AgainstLiteralValues()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        var before = DateTime.UtcNow;
        using var tool = await ToolAsync(ds, ServerName, 24, 10, ct);
        var after = DateTime.UtcNow;
        var root = tool.RootElement;

        Assert.Equal(ServerName, root.GetProperty("server").GetString());
        Assert.Equal(24, root.GetProperty("hours_back").GetInt32());
        Assert.Equal(1000m, root.GetProperty("monthly_cost_usd").GetDecimal());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("cost_reason").ValueKind);

        var idle = Section(tool, "idle_databases");
        Assert.Equal("ok", idle.GetProperty("status").GetString());
        Assert.Equal(7, idle.GetProperty("window_days").GetInt32());
        Assert.Equal(2, idle.GetProperty("database_count").GetInt32());
        Assert.False(idle.GetProperty("truncated").GetBoolean());
        var big = idle.GetProperty("rows")[0];
        Assert.Equal("IdleBig", big.GetProperty("database_name").GetString());
        Assert.Equal(500.75m, big.GetProperty("total_size_mb").GetDecimal());
        Assert.Equal(2, big.GetProperty("file_count").GetInt32());
        Assert.Equal("2026-09-20T03:04:05", big.GetProperty("last_execution_server_local").GetString());
        Assert.Equal("IdleSmall", idle.GetProperty("rows")[1].GetProperty("database_name").GetString());
        Assert.Equal(JsonValueKind.Null, idle.GetProperty("rows")[1].GetProperty("last_execution_server_local").ValueKind);

        var tempdb = Section(tool, "tempdb_pressure");
        Assert.Equal("ok", tempdb.GetProperty("status").GetString());
        Assert.Equal(24, tempdb.GetProperty("window_hours").GetInt32());
        Assert.Equal(new[] { "User Objects", "Internal Objects", "Version Store", "Total Reserved" },
            tempdb.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("metric").GetString()).ToArray());
        var version = tempdb.GetProperty("rows")[2];
        Assert.Equal("Version Store", version.GetProperty("metric").GetString());
        Assert.Equal(100m, version.GetProperty("current_mb").GetDecimal());
        Assert.Equal(2500m, version.GetProperty("peak_24h_mb").GetDecimal());
        Assert.Equal("Version store pressure: check long-running transactions", version.GetProperty("warning").GetString());
        Assert.Equal("", tempdb.GetProperty("rows")[3].GetProperty("warning").GetString());

        var waits = Section(tool, "wait_categories");
        Assert.Equal("ok", waits.GetProperty("status").GetString());
        Assert.Equal(24, waits.GetProperty("window_hours").GetInt32());
        /* CXPACKET (1500) and the HT* waits are Parallelism, not CPU or Other: CPU holds only SOS_SCHEDULER_YIELD (800) (#5633 item 22). */
        Assert.Equal(new[] { "Parallelism", "Storage", "CPU", "Locks", "Memory", "Other" },
            waits.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("category").GetString()).ToArray());
        var parallelism = waits.GetProperty("rows")[0];
        Assert.Equal(2100L, parallelism.GetProperty("total_wait_time_ms").GetInt64());
        Assert.Equal(21L, parallelism.GetProperty("waiting_tasks").GetInt64());
        Assert.Equal(38.9m, parallelism.GetProperty("pct_of_total").GetDecimal());
        Assert.Equal("CXPACKET", parallelism.GetProperty("top_wait_type").GetString());
        Assert.Equal(1500L, parallelism.GetProperty("top_wait_time_ms").GetInt64());
        Assert.Equal(12.79m, parallelism.GetProperty("est_cost_usd").GetDecimal());
        var cpu = waits.GetProperty("rows")[2];
        Assert.Equal(800L, cpu.GetProperty("total_wait_time_ms").GetInt64());
        Assert.Equal("SOS_SCHEDULER_YIELD", cpu.GetProperty("top_wait_type").GetString());
        Assert.Equal(4.26m, waits.GetProperty("rows")[3].GetProperty("est_cost_usd").GetDecimal());

        var queries = Section(tool, "expensive_queries");
        Assert.Equal("ok", queries.GetProperty("status").GetString());
        Assert.Equal(24, queries.GetProperty("window_hours").GetInt32());
        var start = queries.GetProperty("effective_start").GetString()!;
        Assert.EndsWith("Z", start, StringComparison.Ordinal);
        var startInstant = DateTime.Parse(start, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        Assert.InRange(startInstant, before.AddHours(-24), after.AddHours(-24));
        Assert.Equal(McpHelpers.FormatEffectiveStart(startInstant), start);
        Assert.Equal(4, queries.GetProperty("rows").GetArrayLength());
        var alpha = queries.GetProperty("rows")[0];
        Assert.Equal("AlphaDb", alpha.GetProperty("database_name").GetString());
        Assert.Equal(9000L, alpha.GetProperty("total_cpu_ms").GetInt64());
        Assert.Equal(300m, alpha.GetProperty("avg_cpu_ms_per_exec").GetDecimal());
        Assert.Equal(1000L, alpha.GetProperty("total_reads").GetInt64());
        Assert.Equal(33.33m, alpha.GetProperty("avg_reads_per_exec").GetDecimal());
        Assert.Equal(30L, alpha.GetProperty("executions").GetInt64());
        Assert.Equal("SELECT alpha", alpha.GetProperty("query_preview").GetString());
        Assert.True(alpha.GetProperty("has_plan").GetBoolean());
        /* The first logged run is 2 hours old: the queries share the budget of 2 hours, not of 24. */
        Assert.InRange(alpha.GetProperty("est_cost_usd").GetDecimal(), 1.08m, 1.12m);
        Assert.False(alpha.TryGetProperty("full_query_text", out _));
        Assert.False(alpha.TryGetProperty("query_plan_xml", out _));
        var delta = queries.GetProperty("rows")[1];
        Assert.Equal(200, delta.GetProperty("query_preview").GetString()!.Length);
        Assert.False(delta.GetProperty("has_plan").GetBoolean());
        Assert.InRange(delta.GetProperty("est_cost_usd").GetDecimal(), 0.72m, 0.75m);
        Assert.Equal(new[] { "BetaDb", "GammaDb" },
            new[] { queries.GetProperty("rows")[2], queries.GetProperty("rows")[3] }.Select(r => r.GetProperty("database_name").GetString()).ToArray());

        var grants = Section(tool, "memory_grant_efficiency");
        Assert.Equal("ok", grants.GetProperty("status").GetString());
        Assert.Equal(24, grants.GetProperty("window_hours").GetInt32());
        Assert.Equal(2, grants.GetProperty("rows").GetArrayLength());
        var yesterday = grants.GetProperty("rows")[0];
        Assert.Equal(DateTime.UtcNow.Date.AddDays(-1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), yesterday.GetProperty("day").GetString());
        Assert.Equal(1500m, yesterday.GetProperty("avg_granted_mb").GetDecimal());
        Assert.Equal(1000m, yesterday.GetProperty("avg_used_mb").GetDecimal());
        Assert.Equal(66.7m, yesterday.GetProperty("efficiency_pct").GetDecimal());
        Assert.Equal(2000m, yesterday.GetProperty("peak_granted_mb").GetDecimal());
        Assert.Equal(500m, yesterday.GetProperty("wasted_mb").GetDecimal());
        Assert.Equal(6L, yesterday.GetProperty("total_grantees").GetInt64());
        Assert.Equal(3L, yesterday.GetProperty("total_waiters").GetInt64());
        Assert.Equal(5L, yesterday.GetProperty("timeout_errors").GetInt64());
        Assert.Equal(1L, yesterday.GetProperty("forced_grants").GetInt64());
        Assert.Equal(7L, grants.GetProperty("rows")[1].GetProperty("forced_grants").GetInt64());
    }

    [Fact]
    public async Task Sections_EqualTheReadersRows_ThroughTheRowFunctions()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var tool = await ToolAsync(ds, ServerName, 24, 10, ct);
        /* The tool's own clock, so both shares cover the same hours. */
        var now = DateTime.Parse(Section(tool, "expensive_queries").GetProperty("effective_start").GetString()!, CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal).AddHours(24);
        var (textStart, _) = RetentionTierRouter.ClampToTextHorizon(now, now.AddHours(-24));

        var idle = await DarlingFinOpsOptimizationReader.GetIdleDatabasesAsync(ds, ServerId, now.AddDays(-7), 60, ct);
        var tempdb = await DarlingFinOpsOptimizationReader.GetTempdbSummaryAsync(ds, ServerId, now.AddHours(-24), 60, ct);
        var waits = await DarlingFinOpsOptimizationReader.GetWaitCategorySummaryAsync(ds, ServerId, now.AddHours(-24), 60, ct);
        var queries = await DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(ds, ServerId, textStart, 10, 60, ct);
        var grants = await DarlingFinOpsUtilizationReader.GetMemoryGrantEfficiencyAsync(ds, ServerId, 24, 60, ct);

        string Json(object o) => JsonSerializer.Serialize(o, McpHelpers.JsonOptions);
        Assert.Equal(Json(DarlingMcpFinOpsTools.OrderIdleDatabases(idle).Select(DarlingMcpFinOpsTools.IdleDatabaseRow).ToList()), Section(tool, "idle_databases").GetProperty("rows").GetRawText());
        Assert.Equal(Json(tempdb.Select(DarlingMcpFinOpsTools.TempdbRow).ToList()), Section(tool, "tempdb_pressure").GetProperty("rows").GetRawText());
        Assert.Equal(Json(DarlingMcpFinOpsTools.WaitCategoryRows(waits, 1000m, 24)), Section(tool, "wait_categories").GetProperty("rows").GetRawText());
        Assert.Equal(Json(DarlingMcpFinOpsTools.ExpensiveQueryRows(queries, 1000m, 24, now)), Section(tool, "expensive_queries").GetProperty("rows").GetRawText());
        Assert.Equal(Json(DarlingMcpFinOpsTools.MemoryGrantRows(grants)), Section(tool, "memory_grant_efficiency").GetProperty("rows").GetRawText());
    }

    [Fact]
    public async Task Limit_CapsOnlyTheExpensiveQueries_AndLeavesTheirCostShare()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var tool = await ToolAsync(ds, ServerName, 24, 2, ct);

        var queries = Section(tool, "expensive_queries");
        Assert.Equal(2, queries.GetProperty("rows").GetArrayLength());
        Assert.Equal("AlphaDb", queries.GetProperty("rows")[0].GetProperty("database_name").GetString());
        Assert.Equal("DeltaDb", queries.GetProperty("rows")[1].GetProperty("database_name").GetString());
        /* 9000 and 6000 of the window's 23000 ms, the unlisted statements included (#13509). */
        Assert.InRange(queries.GetProperty("rows")[0].GetProperty("est_cost_usd").GetDecimal(), 1.08m, 1.12m);
        Assert.InRange(queries.GetProperty("rows")[1].GetProperty("est_cost_usd").GetDecimal(), 0.72m, 0.75m);
        Assert.Equal(2, Section(tool, "idle_databases").GetProperty("rows").GetArrayLength());
        /* Six categories since the hash waits joined CXPACKET as Parallelism (#5633 item 22). */
        Assert.Equal(6, Section(tool, "wait_categories").GetProperty("rows").GetArrayLength());
    }

    /// <summary>#13509: runs that found no query store no row. They are read hours: the budget starts at the first of them, not at the first sample.
    /// A failed run and another collector's run read no queries.</summary>
    [Fact]
    public async Task ExpensiveQueries_AfterAQuietStart_ShareTheBudgetFromTheFirstRunOn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await Run(c, ct, now.AddHours(-23), 0, status: "ERROR");
            await Run(c, ct, now.AddHours(-22), 3, collector: "wait_stats");
            await Run(c, ct, now.AddHours(-20), 0);
            await Run(c, ct, now.AddHours(-10), 0);
        }
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var tool = await ToolAsync(ds, ServerName, 24, 10, ct);

        /* 9000 of 23000 ms, and the budget of 20 hours. */
        var section = Section(tool, "expensive_queries");
        Assert.InRange(section.GetProperty("rows")[0].GetProperty("est_cost_usd").GetDecimal(), 10.71m, 10.80m);
        var costStart = DateTime.Parse(section.GetProperty("cost_start").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        Assert.InRange(DateTime.UtcNow - costStart, TimeSpan.FromHours(20), TimeSpan.FromHours(20.25));
    }

    /// <summary>#13509: a window that starts before the first collection shares out only the budget from that run on, the gap after it included.</summary>
    [Fact]
    public async Task ExpensiveQueries_OverSevenDays_ShareTheBudgetFromTheFirstCollectionOn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var tool = await ToolAsync(ds, ServerName, 168, 10, ct);

        /* The first run stored BusyDb's 1000 ms, two days back: 9000 of 24000 ms, and the budget of 48 hours. */
        var section = Section(tool, "expensive_queries");
        var alpha = section.GetProperty("rows")[0];
        Assert.Equal(9000L, alpha.GetProperty("total_cpu_ms").GetInt64());
        Assert.InRange(alpha.GetProperty("est_cost_usd").GetDecimal(), 24.65m, 24.80m);
        var costStart = DateTime.Parse(section.GetProperty("cost_start").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        Assert.InRange(DateTime.UtcNow - costStart, TimeSpan.FromHours(48), TimeSpan.FromHours(48.25));
    }

    [Fact]
    public async Task HoursBack_WidensWaitsAndQueries_AndLeavesTheFixedSectionsAlone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var day = await ToolAsync(ds, ServerName, 24, 10, ct);
        using var two = await ToolAsync(ds, ServerName, 48, 10, ct);

        long Other(JsonDocument d) => Section(d, "wait_categories").GetProperty("rows").EnumerateArray()
            .Single(r => r.GetProperty("category").GetString() == "Other").GetProperty("total_wait_time_ms").GetInt64();
        Assert.Equal(100L, Other(day));
        Assert.Equal(5100L, Other(two));
        Assert.Equal(48, Section(two, "wait_categories").GetProperty("window_hours").GetInt32());
        Assert.Equal(48, Section(two, "expensive_queries").GetProperty("window_hours").GetInt32());
        Assert.Equal(Section(day, "idle_databases").GetRawText(), Section(two, "idle_databases").GetRawText());
        Assert.Equal(Section(day, "tempdb_pressure").GetRawText(), Section(two, "tempdb_pressure").GetRawText());
        Assert.Equal(Section(day, "memory_grant_efficiency").GetRawText(), Section(two, "memory_grant_efficiency").GetRawText());

        /* A week asks for more query text than is retained: the start is clamped to the retention horizon (3 days). */
        var before = DateTime.UtcNow;
        using var week = await ToolAsync(ds, ServerName, 168, 10, ct);
        var after = DateTime.UtcNow;
        var start = DateTime.Parse(Section(week, "expensive_queries").GetProperty("effective_start").GetString()!,
            CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);
        Assert.InRange(start, before.AddDays(-3), after.AddDays(-3));
        Assert.Equal(168, Section(week, "expensive_queries").GetProperty("window_hours").GetInt32());
    }

    [Fact]
    public async Task ServerWithNoRows_IsUnavailable_BecauseNothingCoveredTheSpan()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* #7010: the answer carries the window notice under hints. #7459: a server the store holds no collection for is not a true negative,
           so it says unavailable, the word its idle_databases section would give. */
        var body = await DarlingMcpFinOpsTools.GetFinOps(ds, "optimization", EmptyServerName, 24, 10, cancellationToken: ct);
        using var doc = JsonDocument.Parse(body);
        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("No idle-database, tempdb, wait, query or memory-grant data was found for this server in the windows read, so there is no optimization data to show.",
            doc.RootElement.GetProperty("message").GetString());
        Assert.True(doc.RootElement.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
    }

    /// <summary>#7010: a window that starts before the first wait or query row says so, and a window the rows cover does not.</summary>
    [Fact]
    public async Task WindowPastTheData_SaysWindowTruncated()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(ds, "optimization", ServerName, 24, 10, cancellationToken: ct));
        Assert.True(doc.RootElement.GetProperty("window_truncated").GetBoolean());
        Assert.StartsWith("The window reaches further back", doc.RootElement.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
        Assert.True(DateTime.Parse(doc.RootElement.GetProperty("effective_start").GetString()!, System.Globalization.CultureInfo.InvariantCulture).ToUniversalTime()
            > DateTime.UtcNow.AddHours(-24).AddMinutes(90));
    }

    [Fact]
    public async Task PostgresServer_IsNotCollected_OnlyBecauseEverySectionIsGated()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        var body = await DarlingMcpFinOpsTools.GetFinOps(ds, "optimization", PostgresServerName, 24, 10, cancellationToken: ct);
        using var doc = JsonDocument.Parse(body);
        Assert.Equal("not_collected", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.TryGetProperty("idle_databases", out _));
        Assert.Equal(
            await DarlingEngineCapability.NotCollectedStatusAsync(ds, PostgresServerId, PostgresServerName, "database_size_stats", ct),
            body);
    }

    [Fact]
    public void MixedGatedAndEmptySections_KeepThePayload_AndOnlyAnUngatedEmptyAnswerIsBare()
    {
        var gate = McpHelpers.Status("not_collected", "gated");
        var none = new[] { 0, 0, 0, 0, 0 };

        Assert.True(DarlingMcpFinOpsTools.IsBareEmpty(none, new string?[] { null, null, null, null, null }));
        /* Some gated, the rest empty: not bare, so each section says which it is. */
        Assert.False(DarlingMcpFinOpsTools.IsBareEmpty(none, new string?[] { gate, null, null, gate, null }));
        Assert.False(DarlingMcpFinOpsTools.IsBareEmpty(none, new string?[] { null, null, null, null, gate }));
        /* Any rows at all keep the payload. */
        Assert.False(DarlingMcpFinOpsTools.IsBareEmpty(new[] { 0, 1, 0, 0, 0 }, new string?[] { null, null, null, null, null }));
    }

    [Fact]
    public async Task ServerWithOnlyTempdbRows_ReturnsThePayload_WithTheOtherSectionsEmpty()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        using var tool = await ToolAsync(ds, TempdbOnlyServerName, 24, 10, ct);
        Assert.Equal("ok", Section(tool, "tempdb_pressure").GetProperty("status").GetString());
        Assert.Equal(4, Section(tool, "tempdb_pressure").GetProperty("rows").GetArrayLength());
        /* #7459: this server has no query-stats coverage, so idle_databases cannot say which databases are idle. */
        Assert.Equal("unavailable", Section(tool, "idle_databases").GetProperty("status").GetString());
        Assert.Equal(0, Section(tool, "idle_databases").GetProperty("rows").GetArrayLength());
        foreach (var name in new[] { "wait_categories", "expensive_queries", "memory_grant_efficiency" })
        {
            Assert.Equal("empty", Section(tool, name).GetProperty("status").GetString());
            Assert.Equal(0, Section(tool, name).GetProperty("rows").GetArrayLength());
        }
        Assert.Equal(JsonValueKind.Null, tool.RootElement.GetProperty("monthly_cost_usd").ValueKind);
        Assert.Equal("monthly cost not set", tool.RootElement.GetProperty("cost_reason").GetString());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NoCostSet_LeavesEveryCostNull_AndSaysWhy(bool zero)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct, zero ? 0m : null);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        using var tool = await ToolAsync(ds, ServerName, 24, 10, ct);
        Assert.Equal(JsonValueKind.Null, tool.RootElement.GetProperty("monthly_cost_usd").ValueKind);
        Assert.Equal("monthly cost not set", tool.RootElement.GetProperty("cost_reason").GetString());
        var rows = Section(tool, "wait_categories").GetProperty("rows").EnumerateArray()
            .Concat(Section(tool, "expensive_queries").GetProperty("rows").EnumerateArray()).ToList();
        Assert.Equal(10, rows.Count); // six wait categories (Parallelism is its own since #5633 item 22) and four queries
        Assert.All(rows, r => Assert.Equal(JsonValueKind.Null, r.GetProperty("est_cost_usd").ValueKind));
    }

    [Fact]
    public async Task ReadRoute_ReturnsTheToolsBody()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(Cs()!, ct);
        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
            WebRootPath = "wwwroot",
        });
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(ds);
        await using var app = builder.Build();
        FixedJudgeSweep.UseForNextMapAll();
        DarlingWebEndpoints.MapAll(app, ds, new CollectorRuntimeState(), new CapturingTestLogger());
        await app.StartAsync(ct);
        using var server = app.GetTestServer();
        var context = await server.SendAsync(request =>
        {
            request.Request.Method = "GET";
            request.Request.Path = "/api/read/get_finops";
            request.Request.QueryString = new QueryString($"?server={ServerName}&view=optimization&hours=24");
            request.Request.Headers.Host = "localhost";
        });
        using var reader = new StreamReader(context.Response.Body);
        var body = await reader.ReadToEndAsync(ct);
        /* The tool is read after the route, so a clock tick between the two cannot move a window start past the route's. */
        var tool = await DarlingMcpFinOpsTools.GetFinOps(ds, "optimization", ServerName, 24, 10, cancellationToken: ct);

        Assert.Equal(StatusCodes.Status200OK, context.Response.StatusCode);
        using var expected = JsonDocument.Parse(tool);
        using var actual = JsonDocument.Parse(body);
        /* effective_start carries the read's own clock, so it is compared to the second and the rest exactly. */
        var a = actual.RootElement.GetProperty("expensive_queries").GetProperty("effective_start").GetString()!;
        var e = expected.RootElement.GetProperty("expensive_queries").GetProperty("effective_start").GetString()!;
        Assert.True((DateTime.Parse(e, CultureInfo.InvariantCulture) - DateTime.Parse(a, CultureInfo.InvariantCulture)).Duration() < TimeSpan.FromSeconds(10));
        Assert.Equal(StripStart(expected.RootElement.GetRawText()), StripStart(actual.RootElement.GetRawText()));
    }

    private static string StripStart(string json) =>
        System.Text.RegularExpressions.Regex.Replace(json, "\"effective_start\":\"[^\"]+\"", "\"effective_start\":\"-\"");

    /// <summary>
    /// #8076: a store whose raw query_stats tier is shorter than the 7-day idle window (the Timescale raw retention is 4 days) still
    /// judges idle databases, from the hourly per-database rollup for every whole hour and raw only past the rollup's materialization
    /// watermark. Ten days of samples are seeded and materialized into both hourly relations, then the raw rows older than 4 days are
    /// dropped as retention would drop them. The oldest raw sample is then inside the window, yet the section answers ok with coverage
    /// true and the one database that ran nothing, because the rollup holds every day the claim needs.
    /// </summary>
    [Fact]
    public async Task IdleDatabases_AreJudgedFromTheHourlyRollup_WhenRawRetentionIsShorterThanTheWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Cs()!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        var timescale = await TimescaleSupport.TryEnableAsync(c, null, ct);
        Assert.SkipWhen(!timescale, "The rollup route reads a continuous aggregate: TimescaleDB is required.");
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        Assert.True(await TimescaleSupport.EnsureContinuousAggregatesAsync(c, null, ct) > 0);

        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        await Size(c, ct, now.AddHours(-3), "IdleBig", 300.5m);
        await Size(c, ct, now.AddHours(-3), "BusyDb", 900m);
        await Size(c, ct, now.AddHours(-3), "RollupOnlyDb", 450m);

        /* A zero-execution sample at noon on each of the last ten complete UTC days, so every day the claim needs holds one and the oldest
           is well past 7 days. BusyDb ran two days ago, inside raw. RollupOnlyDb's only execution is five and a half days back: after the raw
           drop below it survives in the hourly rollup alone, and its server-local last execution is before the window, so only the rollup's
           execution sum keeps it off the idle list. IdleBig has a row that ran nothing, with a server-local last execution before the window. */
        for (var day = 1; day <= 10; day++)
        {
            await FinOpsIdleCoverageSeed.InsertAsync(c, ct, ServerId, ServerName, now.Date.AddDays(-day).AddHours(12), "day" + day);
        }
        await Query(c, ct, now.AddDays(-2), "BusyDb", "0xB0", "SELECT busy", 1_000_000, 5, 100, new DateTime(2026, 10, 1, 9, 0, 0), null);
        await Query(c, ct, now.AddDays(-5).AddHours(-12), "RollupOnlyDb", "0xB2", "SELECT rollup", 500_000, 3, 40, new DateTime(2026, 9, 25, 8, 0, 0), null);
        await Query(c, ct, now.AddDays(-2), "IdleBig", "0xB1", "SELECT idle", 0, 0, 0, new DateTime(2026, 9, 20, 3, 4, 5), null);

        /* Every whole hour of the seeded span materialized in both hourly relations, then the raw rows the 4-day raw retention drops. */
        var refreshEnd = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0);
        foreach (var view in new[] { TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView })
        {
            await RefreshAsync(c, view, now.Date.AddDays(-11), refreshEnd, ct);
        }
        await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, now - TimescaleSupport.RawRetentionSpan);
        await using (var oldest = new NpgsqlCommand("SELECT min(collection_time) FROM query_stats WHERE server_id = $1", c))
        {
            oldest.Parameters.AddWithValue(ServerId);
            var oldestRaw = (DateTime)(await oldest.ExecuteScalarAsync(ct))!;
            Assert.True(oldestRaw > now.AddDays(-DarlingFinOpsOptimizationReader.IdleCoverageDays), $"the raw tier must be shorter than the window: oldest raw sample {oldestRaw:O}");
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        var body = await DarlingMcpFinOpsTools.GetFinOps(ds, "optimization", ServerName, 72, 10, cancellationToken: ct);
        using var doc = JsonDocument.Parse(body);
        Assert.True(doc.RootElement.TryGetProperty("idle_databases", out var idle), body);
        Assert.True(idle.GetProperty("coverage").GetBoolean(), idle.GetRawText());
        Assert.Equal("ok", idle.GetProperty("status").GetString());
        Assert.Equal(JsonValueKind.Null, idle.GetProperty("message").ValueKind);
        var names = idle.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("database_name").GetString()).ToArray();
        /* The database whose only execution the rollup holds is active, not idle: the activity sum read the rollup arm, not raw alone. */
        Assert.DoesNotContain("RollupOnlyDb", names);
        Assert.Equal(["IdleBig"], names);
    }

    private static async Task RefreshAsync(NpgsqlConnection c, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", c);
        refresh.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        refresh.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await refresh.ExecuteNonQueryAsync(ct);
    }
}
