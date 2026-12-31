/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The shape of <c>get_server_trend</c> (#4843): one tool, a closed <c>metric</c> switch, the standard trend
/// parameters, a hand-registered web read, and one shared SQL text for the viewer's chart reads and the tool.
/// </summary>
public sealed class DarlingMcpServerTrendToolsTests
{
    [Fact]
    public void TheTool_IsRegistered_WithTheStandardTrendParameters()
    {
        var method = typeof(DarlingMcpServerTrendTools).GetMethods(BindingFlags.Public | BindingFlags.Static)
            .Single(m => m.GetCustomAttribute<McpServerToolAttribute>()?.Name == "get_server_trend");
        var names = method.GetParameters().Select(p => p.Name).ToArray();

        Assert.Equal(["postgres", "metric", "server_name", "hours_back", "as_of", "bucket_minutes", "clerk_types", "names", "cancellationToken"], names);
        Assert.Contains(typeof(DarlingMcpServerTrendTools), PerformanceMonitor.Darling.Service.Mcp.DarlingMcpToolTypes.All);
    }

    /// <summary>#7586: every figure was rounded to 2 places, so a file moving 0.0042 MB/s read 0.00 and a steady small rate jumped between 0.01 and
    /// 0.02. A rate keeps 4 significant digits (and never fewer than 2 places); a latency or any other figure keeps 2 places.</summary>
    [Theory]
    [InlineData("write_mb_per_sec", 0.00423456, 0.004235)]
    [InlineData("read_mb_per_sec", 0.01234, 0.01234)]
    [InlineData("collisions_per_second", 1234.5678, 1234.57)]
    [InlineData("wait_time_ms_per_second", 12.3456, 12.35)]
    [InlineData("write_mb_per_sec", 0, 0)]
    [InlineData("avg_read_latency_ms", 0.0042345, 0)]
    [InlineData("avg_read_latency_ms", 12.3456, 12.35)]
    [InlineData("size_mb", 0.016, 0.02)]
    public void ARate_Keeps4SignificantDigits_AndEveryOtherFigureKeeps2Places(string key, double value, double expected)
    {
        Assert.Equal(expected, DarlingMcpServerTrendTools.Rounded(value, DarlingMcpServerTrendTools.IsRate(key)));
    }

    [Fact]
    public void TheMetricList_IsTheElevenShipped_AndEveryOneIsNamedInTheDescription()
    {
        Assert.Equal(["total_waits", "cpu_scheduler", "memory_clerks", "plan_cache", "latch", "spinlock", "session_stats", "collector_duration", "tempdb_file_io", "tempdb_size", "file_io_throughput"], DarlingMcpServerTrendTools.Metrics);
        var served = McpToolGuideTests.Served("get_server_trend");
        foreach (var metric in DarlingMcpServerTrendTools.Metrics)
        {
            Assert.Contains(metric, served.Served, StringComparison.Ordinal);
        }

        Assert.Contains(BaselineDiscontinuities.DescriptionSentence, served.Tail! + served.Served, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnUnknownMetric_IsRefused_BeforeAnythingIsRead()
    {
        var answer = await DarlingMcpServerTrendTools.GetServerTrend(null!, "tempdb_nope", null, 24, null, null, null, null, TrendBudget.Mcp(DarlingMcpServerTrendTools.MaxPoints));
        Assert.True(McpHelpers.IsRefusalEnvelope(answer));
        Assert.Contains("total_waits, cpu_scheduler, memory_clerks, plan_cache, latch, spinlock, session_stats, collector_duration, tempdb_file_io, tempdb_size, file_io_throughput", answer, StringComparison.Ordinal);

        var missing = await DarlingMcpServerTrendTools.GetServerTrend(null!, null, null, 24, null, null, null, null, TrendBudget.Mcp(DarlingMcpServerTrendTools.MaxPoints));
        Assert.True(McpHelpers.IsRefusalEnvelope(missing));
    }

    [Fact]
    public async Task ClerkTypes_OnAnotherMetric_OrOverTheCap_AreRefused()
    {
        var wrongMetric = await DarlingMcpServerTrendTools.GetServerTrend(null!, "plan_cache", null, 24, null, null, "MEMORYCLERK_SQLBUFFERPOOL", null, TrendBudget.Mcp(DarlingMcpServerTrendTools.MaxPoints));
        Assert.True(McpHelpers.IsRefusalEnvelope(wrongMetric));

        var tooMany = string.Join(",", Enumerable.Range(0, DarlingMcpServerTrendTools.MaxClerkCount + 1).Select(i => "C" + i));
        var over = await DarlingMcpServerTrendTools.GetServerTrend(null!, "memory_clerks", null, 24, null, null, tooMany, null, TrendBudget.Mcp(DarlingMcpServerTrendTools.MaxPoints));
        Assert.True(McpHelpers.IsRefusalEnvelope(over));
    }

    [Fact]
    public async Task Names_OnAMetricThatTakesNone_OrOverTheCap_AreRefused_AndClerkTypesStayMemoryClerksOnly()
    {
        var budget = TrendBudget.Mcp(DarlingMcpServerTrendTools.MaxPoints);
        foreach (var metric in new[] { "total_waits", "cpu_scheduler", "memory_clerks", "plan_cache", "session_stats", "tempdb_size" })
        {
            var wrong = await DarlingMcpServerTrendTools.GetServerTrend(null!, metric, null, 24, null, null, null, "A", budget);
            Assert.True(McpHelpers.IsRefusalEnvelope(wrong), metric);
        }

        var tooMany = string.Join(",", Enumerable.Range(0, DarlingMcpServerTrendTools.MaxClerkCount + 1).Select(i => "N" + i));
        foreach (var metric in new[] { "latch", "spinlock", "collector_duration", "tempdb_file_io", "file_io_throughput" })
        {
            Assert.True(McpHelpers.IsRefusalEnvelope(await DarlingMcpServerTrendTools.GetServerTrend(null!, metric, null, 24, null, null, null, tooMany, budget)), metric);
            Assert.True(McpHelpers.IsRefusalEnvelope(await DarlingMcpServerTrendTools.GetServerTrend(null!, metric, null, 24, null, null, "CLERK", null, budget)), metric);
        }
    }

    [Fact]
    public void EveryFieldNameANoteMentions_IsAFieldThatMetricEmits()
    {
        var allowedParameters = new[] { "bucket_minutes", "hours_back" };
        foreach (var metric in DarlingMcpServerTrendTools.Metrics)
        {
            var emitted = DarlingMcpServerTrendTools.Fields(metric);
            Assert.NotEmpty(emitted);
            var note = DarlingMcpServerTrendTools.Note(metric, 5, false, 120);
            var words = System.Text.RegularExpressions.Regex.Matches(note, "[a-z]+(?:_[a-z]+)+").Select(m => m.Value).Distinct().ToArray();
            Assert.DoesNotContain(words, w => w.StartsWith("peak_", StringComparison.Ordinal) || w.StartsWith("worst_", StringComparison.Ordinal));
            Assert.All(words, w => Assert.True(emitted.Contains(w) || allowedParameters.Contains(w), $"{metric}: the note names '{w}', which the metric does not emit"));
        }

        Assert.Contains("wait_time_ms_per_second", DarlingMcpServerTrendTools.Note("total_waits", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("averages as 0", DarlingMcpServerTrendTools.Note("cpu_scheduler", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("collisions_per_second", DarlingMcpServerTrendTools.Note("spinlock", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("max_duration_ms", DarlingMcpServerTrendTools.Note("collector_duration", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("top_host_name", DarlingMcpServerTrendTools.Note("session_stats", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("avg_read_latency_ms", DarlingMcpServerTrendTools.Note("tempdb_file_io", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("allocated_mb", DarlingMcpServerTrendTools.Note("tempdb_size", 5, false, 120), StringComparison.Ordinal);
        Assert.Contains("write_mb_per_sec", DarlingMcpServerTrendTools.Note("file_io_throughput", 5, false, 120), StringComparison.Ordinal);
    }

    [Fact]
    public void TheDescription_SaysWhereTheUnmatchedNamesAreReported()
    {
        var method = typeof(DarlingMcpServerTrendTools).GetMethods().First(m => m.Name == "GetServerTrend" && m.IsPublic);
        var text = method.GetCustomAttribute<System.ComponentModel.DescriptionAttribute>()!.Description;
        Assert.Contains("missing_names", text, StringComparison.Ordinal);
        var param = method.GetParameters().First(p => p.Name == "names").GetCustomAttribute<System.ComponentModel.DescriptionAttribute>()!.Description;
        Assert.Contains("exact case", param, StringComparison.Ordinal);
    }

    [Fact]
    public void TheLatchAndSpinlockReads_BindTheNamesThenTheWidth_AndKeepTheViewersRateRule()
    {
        foreach (var sql in new[] { ServerTrendSql.LatchWaits(3), ServerTrendSql.SpinlockCollisions(3), ServerTrendSql.CollectorDurations(3) })
        {
            Assert.Contains("IN ($4, $5, $6)", sql, StringComparison.Ordinal);
            Assert.Contains("CAST($7 AS integer)", sql, StringComparison.Ordinal);
        }

        Assert.Contains("NULLIF(sample_interval_seconds, 0)", ServerTrendSql.LatchWaits(1), StringComparison.Ordinal);
        Assert.Contains("PARTITION BY spinlock_name", ServerTrendSql.SpinlockCollisions(1), StringComparison.Ordinal);
        Assert.Contains("status = 'SUCCESS'", ServerTrendSql.CollectorDurations(1), StringComparison.Ordinal);
    }

    [Fact]
    public void TheTempDbAndFileIoReads_BindTheNamesThenTheWidth_AndKeepTheViewersRules()
    {
        foreach (var sql in new[] { ServerTrendSql.TempDbFileIo(3), ServerTrendSql.FileIoThroughput(3) })
        {
            Assert.Contains("IN ($4, $5, $6)", sql, StringComparison.Ordinal);
            Assert.Contains("CAST($7 AS integer)", sql, StringComparison.Ordinal);
        }

        Assert.Contains("database_name = 'tempdb'", ServerTrendSql.TempDbFileIo(1), StringComparison.Ordinal);
        Assert.Contains("NULLIF(sample_interval_seconds, 0)", ServerTrendSql.FileIoThroughput(1), StringComparison.Ordinal);
        Assert.Contains("PARTITION BY server_id, database_name, file_name", ServerTrendSql.FileIoThroughput(1), StringComparison.Ordinal);
        Assert.Contains("delta_read_bytes IS NOT NULL", ServerTrendSql.FileIoThroughput(1), StringComparison.Ordinal);
        Assert.Contains("total_reserved_mb", ServerTrendSql.TempDbSize, StringComparison.Ordinal);
        Assert.Contains("unallocated_mb", ServerTrendSql.TempDbSize, StringComparison.Ordinal);
    }

    [Fact]
    public void TheDescription_SaysClerkNamesAreExact_AndWhereTheUnmatchedOnesAreReported()
    {
        var method = typeof(DarlingMcpServerTrendTools).GetMethods().First(m => m.Name == "GetServerTrend" && m.IsPublic);
        var text = method.GetCustomAttribute<System.ComponentModel.DescriptionAttribute>()!.Description;
        Assert.Contains("missing_clerk_types", text, StringComparison.Ordinal);
        Assert.Contains("matched exactly", text, StringComparison.Ordinal);
        var param = method.GetParameters().First(p => p.Name == "clerk_types").GetCustomAttribute<System.ComponentModel.DescriptionAttribute>()!.Description;
        Assert.Contains("exact case", param, StringComparison.Ordinal);
    }

    [Fact]
    public void ParseClerks_TrimsAndDeduplicates_InGivenOrder()
    {
        Assert.Equal(["B", "A"], DarlingMcpServerTrendTools.ParseClerks(" B, A ,,B"));
        Assert.Empty(DarlingMcpServerTrendTools.ParseClerks("  "));
    }

    [Fact]
    public void TheViewerCharts_AndTheTool_ShareOneSqlText()
    {
        Assert.Equal(ServerTrendSql.TotalWaits, ViewerDataService_TotalWaitSql());
        Assert.Equal(ServerTrendSql.CpuScheduler, ViewerCpuSql());
        Assert.Equal(ServerTrendSql.PlanCache, ViewerPlanCacheSql());
        Assert.Equal(ServerTrendSql.MemoryClerks(3), ViewerMemoryClerksSql(3));
        Assert.Equal(ServerTrendSql.SessionSummary, PerformanceMonitor.Darling.Viewer.ViewerDataService.SessionStatsSql);
    }

    private static string ViewerDataService_TotalWaitSql() => PerformanceMonitor.Darling.Viewer.ViewerDataService.TotalWaitTrendSql;
    private static string ViewerCpuSql() => PerformanceMonitor.Darling.Viewer.ViewerDataService.CpuSchedulerTrendSql;
    private static string ViewerPlanCacheSql() => PerformanceMonitor.Darling.Viewer.ViewerDataService.PlanCacheTrendSql;
    private static string ViewerMemoryClerksSql(int n) => PerformanceMonitor.Darling.Viewer.ViewerDataService.MemoryClerkTrendsSql(n);

}

/// <summary>
/// One live round-trip per metric against a local TimescaleDB store (set <c>DARLING_TEST_PG</c>): the numbers
/// planted come back, a null column is omitted, an empty window says empty, a server that never collected says
/// unavailable, and the 168-hour answers stay under the 32 KB response target.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpServerTrendToolsLiveTests
{
    private const string ServerName = "server-trend-live";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<JsonElement> WebTrendAsync(NpgsqlDataSource postgres, string window, CancellationToken ct)
    {
        var context = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestAborted = ct };
        context.Request.QueryString = new Microsoft.AspNetCore.Http.QueryString("?server=" + ServerName + "&metric=total_waits" + window);
        var json = await PerformanceMonitor.Darling.Service.DarlingWebEndpoints.BuildReadDispatch()["get_server_trend"](context, postgres, null!);
        return JsonDocument.Parse(json).RootElement;
    }

    private static readonly string[] Tables = ["wait_stats", "cpu_scheduler_stats", "memory_clerks", "plan_cache_stats", "latch_stats", "spinlock_stats", "session_summary_stats", "collection_log", "file_io_stats", "tempdb_stats"];

    [Fact]
    public async Task EveryMetric_ReturnsThePlantedSeries_AndTheEmptyAndUnavailableWordsHold()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server-trend test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* Nothing collected yet: every metric says so outright, not "quiet". */
            foreach (var metric in DarlingMcpServerTrendTools.Metrics.Take(4))
            {
                Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName)));
            }

            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-1);
            var asOf = end.ToString("o", System.Globalization.CultureInfo.InvariantCulture);

            /* Two collections 60 s apart; a 1-hour window sizes to 1-minute buckets, so each is its own point. */
            for (var i = 0; i < 2; i++)
            {
                var t = DarlingMcpTestData.Naive(end.AddMinutes(-2 + i));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "LCK_M_S", 5L, 30000L, 60);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "CXPACKET", 5L, 30000L, 60);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count, total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, total_active_request_count, total_queued_request_count, total_blocked_task_count, total_active_parallel_thread_count, runnable_request_count, total_request_count, runnable_percent, worker_thread_exhaustion_warning, runnable_tasks_warning, blocked_tasks_warning, queued_requests_warning, total_physical_memory_kb, available_physical_memory_kb, physical_memory_pressure_warning, total_node_count, nodes_online_count, offline_cpu_count, offline_cpu_warning)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, 512, 8, 8, 4 + 2 * i, 5L, 100, 7.5m, 40, 3, 6, 2, 20L, 12, 12.5m, false, false, false, false, 65536000L, 32768000L, false, 1, 1, 0, false);
                foreach (var (clerk, mb) in new[] { ("CLERK_BIG", 40000m), ("CLERK_MID", 900m), ("CLERK_SMALL", 5m) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO memory_clerks (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb) VALUES ($1,$2,$3,$4,$5,$6)",
                        CollectionIdGenerator.Next(), t, ServerId, ServerName, clerk, mb + i);
                }

                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO plan_cache_stats (collection_id, collection_time, server_id, server_name, cacheobjtype, objtype, total_plans, total_size_mb, single_use_plans, single_use_size_mb, multi_use_plans, multi_use_size_mb, avg_use_count, avg_size_kb, oldest_plan_create_time)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "Compiled Plan", "Adhoc", 100, 500, 80, 400 + i, 20, 100, 3.5m, 64, t);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO plan_cache_stats (collection_id, collection_time, server_id, server_name, cacheobjtype, objtype, total_plans, total_size_mb, single_use_plans, single_use_size_mb, multi_use_plans, multi_use_size_mb, avg_use_count, avg_size_kb, oldest_plan_create_time)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "Compiled Plan", "Proc", 100, 500, 10, 50, 90, 450, 3.5m, 64, t);
            }

            // total_waits: two wait types x 30000 ms over 60 s = 1000 ms per second.
            var waits = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "total_waits", ServerName, 1, asOf)).RootElement;
            Assert.Equal("total_waits", waits.GetProperty("metric").GetString());
            Assert.Equal("1 minute", waits.GetProperty("bucket").GetString());
            var wps = waits.GetProperty("trend").EnumerateArray().ToArray();
            Assert.Equal(2, wps.Length);
            Assert.All(wps, wp => Assert.Equal(1000.0, wp.GetProperty("wait_time_ms_per_second").GetDouble(), 2));
            Assert.Equal(0, waits.GetProperty("discontinuities").GetArrayLength());
            /* #11922: a point's time is a UTC instant, so it ends in Z like effective_start does. */
            Assert.All(wps, wp => Assert.EndsWith("Z", wp.GetProperty("time").GetString(), StringComparison.Ordinal));

            /* The web read forwards the caller's window: hours=1 buckets by the minute (the 24-hour default would not), and an
               as_of two days back holds no sample (dropped, it would answer with the newest ones). */
            var web = await WebTrendAsync(postgres, "&hours=1&as_of=" + Uri.EscapeDataString(asOf), ct);
            Assert.Equal("1 minute", web.GetProperty("bucket").GetString());
            Assert.Equal(2, web.GetProperty("trend").GetArrayLength());
            var earlier = end.AddDays(-2).ToString("o", System.Globalization.CultureInfo.InvariantCulture);
            var before = await WebTrendAsync(postgres, "&hours=1&as_of=" + Uri.EscapeDataString(earlier), ct);
            /* #12948: no run of the collector is logged for the range, so nothing was watched. */
            Assert.Equal("unavailable", before.GetProperty("status").GetString());

            // cpu_scheduler: runnable 4 then 6, blocked 6, queued 3.
            var cpu = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "cpu_scheduler", ServerName, 1, asOf)).RootElement;
            var cps = cpu.GetProperty("trend").EnumerateArray().ToArray();
            Assert.Equal([4.0, 6.0], cps.Select(p => p.GetProperty("runnable_tasks").GetDouble()).ToArray());
            Assert.All(cps, cp => Assert.Equal(6.0, cp.GetProperty("blocked_tasks").GetDouble(), 2));
            Assert.All(cps, cp => Assert.Equal(3.0, cp.GetProperty("queued_requests").GetDouble(), 2));

            // memory_clerks: the default is the heaviest clerks, biggest first; a named clerk narrows it.
            var clerks = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "memory_clerks", ServerName, 1, asOf)).RootElement;
            Assert.Equal(["CLERK_BIG", "CLERK_MID", "CLERK_SMALL"], clerks.GetProperty("series").EnumerateArray().Select(s => s.GetProperty("clerk_type").GetString()).ToArray());
            Assert.Equal([40000.0, 40001.0], clerks.GetProperty("series")[0].GetProperty("trend").EnumerateArray().Select(p => p.GetProperty("memory_mb").GetDouble()).ToArray());
            var one = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "memory_clerks", ServerName, 1, asOf, clerk_types: "CLERK_MID")).RootElement;
            Assert.Single(one.GetProperty("series").EnumerateArray());
            Assert.False(one.TryGetProperty("missing_clerk_types", out _));

            // A named type the window never recorded is reported, and the types that were found still come back.
            var partial = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "memory_clerks", ServerName, 1, asOf, clerk_types: "CLERK_MID, clerk_mid, CLERK_NOPE")).RootElement;
            Assert.Equal(["CLERK_MID"], partial.GetProperty("series").EnumerateArray().Select(sr => sr.GetProperty("clerk_type").GetString()).ToArray());
            Assert.Equal(["clerk_mid", "CLERK_NOPE"], partial.GetProperty("missing_clerk_types").EnumerateArray().Select(x => x.GetString()).ToArray());

            // None found: not "quiet" - a distinct note, the misses, and the heaviest types the window did record.
            var none = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "memory_clerks", ServerName, 1, asOf, clerk_types: "CLERK_NOPE")).RootElement;
            Assert.Equal("empty", none.GetProperty("status").GetString());
            var noneMessage = none.GetProperty("message").GetString()!;
            Assert.Contains("None of the named clerk types", noneMessage, StringComparison.Ordinal);
            Assert.DoesNotContain("genuinely quiet", noneMessage, StringComparison.Ordinal);
            Assert.Equal(["CLERK_NOPE"], none.GetProperty("hints").GetProperty("missing_clerk_types").EnumerateArray().Select(x => x.GetString()).ToArray());
            Assert.Equal(["CLERK_BIG", "CLERK_MID", "CLERK_SMALL"], none.GetProperty("hints").GetProperty("heaviest_clerk_types").EnumerateArray().Select(x => x.GetString()).ToArray());

            // plan_cache: single-use is 400 + 50 (Adhoc + Proc), +1 on the second collection; multi-use 100 + 450.
            var plan = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "plan_cache", ServerName, 1, asOf)).RootElement;
            var pps = plan.GetProperty("trend").EnumerateArray().ToArray();
            Assert.Equal([450.0, 451.0], pps.Select(p => p.GetProperty("single_use_mb").GetDouble()).ToArray());
            Assert.All(pps, pp => Assert.Equal(550.0, pp.GetProperty("multi_use_mb").GetDouble(), 2));
            Assert.All(pps, pp => Assert.EndsWith("Z", pp.GetProperty("time").GetString(), StringComparison.Ordinal));

            // A window with nothing in it and no logged run says that nobody watched it (#12948).
            var quiet = await DarlingMcpServerTrendTools.GetServerTrend(postgres, "plan_cache", ServerName, 1, end.AddDays(-3).ToString("o", System.Globalization.CultureInfo.InvariantCulture));
            Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(quiet));

            // A null column is omitted, not written as null.
            await DarlingMcpTestData.ExecAsync(connection, ct, $"UPDATE plan_cache_stats SET single_use_size_mb = NULL, multi_use_size_mb = NULL WHERE server_id = {ServerId}");
            var nulls = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "plan_cache", ServerName, 1, asOf)).RootElement;
            Assert.All(nulls.GetProperty("trend").EnumerateArray(), p => Assert.False(p.TryGetProperty("single_use_mb", out _)));

            // A week of one-minute collections: the default answer stays under the 32 KB response target, and the
            // widest explicit answer a caller can ask for is measured (reported, and bounded by the point cap).
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM wait_stats WHERE server_id = {ServerId}; DELETE FROM cpu_scheduler_stats WHERE server_id = {ServerId}; DELETE FROM memory_clerks WHERE server_id = {ServerId}; DELETE FROM plan_cache_stats WHERE server_id = {ServerId};");
            var weekStart = DarlingMcpTestData.Naive(end.AddMinutes(-(7 * 24 * 60 - 5)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT 1000000 + g, $1::timestamp + g * INTERVAL '1 minute', $2, $3, w, 5, 12345.678, 60 FROM generate_series(0, 10070) g, unnest(ARRAY['LCK_M_S','CXPACKET']) w",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count, total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, total_active_request_count, total_queued_request_count, total_blocked_task_count, total_active_parallel_thread_count, runnable_request_count, total_request_count, runnable_percent, worker_thread_exhaustion_warning, runnable_tasks_warning, blocked_tasks_warning, queued_requests_warning, total_physical_memory_kb, available_physical_memory_kb, physical_memory_pressure_warning, total_node_count, nodes_online_count, offline_cpu_count, offline_cpu_warning)
SELECT 2000000 + g, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 512, 8, 8, g % 17, 5, 100, 7.5, 40, g % 5, g % 7, 2, 20, 12, 12.5, false, false, false, false, 65536000, 32768000, false, 1, 1, 0, false FROM generate_series(0, 10070) g",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO memory_clerks (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
SELECT 3000000 + g * 20 + c, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 'MEMORYCLERK_TYPE_' || c, 1000 + g % 977 + c * 31.37 FROM generate_series(0, 10070) g, generate_series(1, 12) c",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO plan_cache_stats (collection_id, collection_time, server_id, server_name, cacheobjtype, objtype, total_plans, total_size_mb, single_use_plans, single_use_size_mb, multi_use_plans, multi_use_size_mb, avg_use_count, avg_size_kb, oldest_plan_create_time)
SELECT 4000000 + g * 2 + o, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 'Compiled Plan', 'T' || o, 100, 500, 80, 400 + g % 313 + 0.37, 20, 100 + g % 91, 3.5, 64, $1::timestamp FROM generate_series(0, 10070) g, generate_series(1, 2) o",
                weekStart, ServerId, ServerName);

            var sizes = new System.Collections.Generic.List<string>();
            foreach (var metric in DarlingMcpServerTrendTools.Metrics.Take(4))
            {
                var week = await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName, 168, asOf);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(week);
                sizes.Add($"{metric} default 168h: {bytes} bytes");
                Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"{metric}: {bytes} bytes over the 32 KB target");

                var series = metric == "memory_clerks" ? DarlingMcpServerTrendTools.DefaultClerkCount : 1;
                var width = TrendBuckets.NarrowestFitting(7 * 24 * 60, series, DarlingMcpServerTrendTools.MaxPoints);
                var widest = await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName, 168, asOf, bucket_minutes: width);
                var widestBytes = System.Text.Encoding.UTF8.GetByteCount(widest);
                sizes.Add($"{metric} widest 168h at {width} min: {widestBytes} bytes");
                Assert.True(widestBytes <= 320 * 1024, $"{metric}: widest {widestBytes} bytes");
            }

            TestContext.Current.TestOutputHelper?.WriteLine(string.Join(Environment.NewLine, sizes));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task LatchSpinlockSessionStatsAndCollectorDuration_ReturnThePlantedSeries()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server-trend test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var later = new[] { "latch", "spinlock", "session_stats", "collector_duration", "tempdb_file_io", "tempdb_size", "file_io_throughput" };
            foreach (var metric in later)
            {
                Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName)));
            }

            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-1);
            var asOf = end.ToString("o", System.Globalization.CultureInfo.InvariantCulture);

            for (var i = 0; i < 2; i++)
            {
                var t = DarlingMcpTestData.Naive(end.AddMinutes(-2 + i));
                foreach (var (latchClass, delta) in new[] { ("LATCH_BIG", 6000L), ("LATCH_MID", 600L), ("LATCH_SMALL", 6L) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::integer)",
                        CollectionIdGenerator.Next(), t, ServerId, ServerName, latchClass, 1000L, 20000L, 50L, 10L, delta, 5L, 60);
                }

                /* A restart sample: the stored interval is the 0 marker, so it is not a point and is not drawn as 0. */
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::integer)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "LATCH_RESTART", 1000L, 20000L, 50L, 0L, 0L, 0L, 0);

                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO spinlock_stats (collection_id, collection_time, server_id, server_name, spinlock_name, collisions, spins, spins_per_collision, sleep_time, backoffs, delta_collisions, delta_spins, delta_sleep_time, delta_backoffs, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::integer)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "LOCK_HASH", 900000L, 5000000L, 5.5d, 100L, 200L, 1200L, 4000L, 3L, 7L, 60);

                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO session_summary_stats (collection_id, collection_time, server_id, server_name, total_sessions, running_sessions, sleeping_sessions, background_sessions, dormant_sessions, idle_sessions_over_30min, sessions_waiting_for_memory, databases_with_connections, top_application_name, top_application_connections, top_host_name, top_host_connections)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, 100 + 20 * i, 5, 90, 3, 2, 1, 0, 4, "app-" + i, 50 + i, "host-" + i, 40 + i);

                foreach (var (collector, ms) in new[] { ("slow_collector", 9000), ("quick_collector", 120) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ($1,$2,$3,$4,$5,$6,'SUCCESS')",
                        CollectionIdGenerator.Next(), ServerId, ServerName, collector, t, ms + 100 * i);
                }

                /* A failed run is not a duration. */
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ($1,$2,$3,$4,$5,$6,'ERROR')",
                    CollectionIdGenerator.Next(), ServerId, ServerName, "failing_collector", t, 77777);
            }

            // latch: the default is the heaviest classes, biggest first; 6000 ms over 60 s = 100 ms/s; the restart row is no point and no series.
            var latch = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "latch", ServerName, 1, asOf, bucket_minutes: 1)).RootElement;
            Assert.Equal(["LATCH_BIG", "LATCH_MID", "LATCH_SMALL"], latch.GetProperty("series").EnumerateArray().Select(s => s.GetProperty("latch_class").GetString()).ToArray());
            var big = latch.GetProperty("series")[0].GetProperty("trend").EnumerateArray().ToArray();
            Assert.Equal(2, big.Length);
            Assert.All(big, p => Assert.Equal(100.0, p.GetProperty("wait_time_ms_per_second").GetDouble(), 2));
            Assert.False(latch.TryGetProperty("missing_names", out _));
            Assert.Equal(0, latch.GetProperty("discontinuities").GetArrayLength());

            var named = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "latch", ServerName, 1, asOf, bucket_minutes: 1, names: "LATCH_MID, latch_mid, LATCH_NOPE")).RootElement;
            Assert.Equal(["LATCH_MID"], named.GetProperty("series").EnumerateArray().Select(s => s.GetProperty("latch_class").GetString()).ToArray());
            Assert.Equal(["latch_mid", "LATCH_NOPE"], named.GetProperty("missing_names").EnumerateArray().Select(x => x.GetString()).ToArray());

            var none = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "latch", ServerName, 1, asOf, names: "LATCH_NOPE")).RootElement;
            Assert.Equal("empty", none.GetProperty("status").GetString());
            Assert.Contains("None of the named latch classes", none.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(["LATCH_NOPE"], none.GetProperty("hints").GetProperty("missing_names").EnumerateArray().Select(x => x.GetString()).ToArray());
            Assert.Equal(["LATCH_BIG", "LATCH_MID", "LATCH_SMALL", "LATCH_RESTART"], none.GetProperty("hints").GetProperty("top_names").EnumerateArray().Select(x => x.GetString()).ToArray());

            // spinlock: 1200 collisions over 60 s = 20 per second.
            var spin = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "spinlock", ServerName, 1, asOf, bucket_minutes: 1)).RootElement;
            Assert.Equal("LOCK_HASH", spin.GetProperty("series")[0].GetProperty("spinlock_name").GetString());
            Assert.All(spin.GetProperty("series")[0].GetProperty("trend").EnumerateArray(), p => Assert.Equal(20.0, p.GetProperty("collisions_per_second").GetDouble(), 2));

            // session_stats: the count is averaged per bucket (100 then 120); the attribution is the bucket's newest collection's own.
            var sessions = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "session_stats", ServerName, 1, asOf, bucket_minutes: 1)).RootElement;
            var sps = sessions.GetProperty("trend").EnumerateArray().ToArray();
            Assert.Equal([100.0, 120.0], sps.Select(p => p.GetProperty("total_sessions").GetDouble()).ToArray());
            Assert.Equal(["app-0", "app-1"], sps.Select(p => p.GetProperty("top_application_name").GetString()).ToArray());
            Assert.Equal([40.0, 41.0], sps.Select(p => p.GetProperty("top_host_connections").GetDouble()).ToArray());
            Assert.All(sps, p => Assert.Equal(4.0, p.GetProperty("databases_with_connections").GetDouble(), 2));

            // collector_duration: the slowest collector first, success runs only, the failed one is never a series.
            var durations = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "collector_duration", ServerName, 1, asOf, bucket_minutes: 1)).RootElement;
            Assert.Equal(["slow_collector", "quick_collector"], durations.GetProperty("series").EnumerateArray().Select(s => s.GetProperty("collector_name").GetString()).ToArray());
            var slow = durations.GetProperty("series")[0].GetProperty("trend").EnumerateArray().ToArray();
            Assert.Equal([9000.0, 9100.0], slow.Select(p => p.GetProperty("max_duration_ms").GetDouble()).ToArray());
            Assert.All(slow, p => Assert.Equal(1.0, p.GetProperty("run_count").GetDouble(), 2));

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds) SELECT $1 + n, $2, $3, $4, d, 'f.mdf', 'ROWS', 'x', 100, 1, 1, 1, 1, 1, 1, 60 FROM unnest(ARRAY['tempdb','userdb']) WITH ORDINALITY AS t(d, n)",
                CollectionIdGenerator.Next() * 10, DarlingMcpTestData.Naive(end.AddDays(-20)), ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb, total_reserved_mb, unallocated_mb) VALUES ($1,$2,$3,$4,1,1,1,10,5)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddDays(-20)), ServerId, ServerName);
            // A quiet window on a server that HAS collected says that nothing was watched there: no run is logged for it (#12948). The read of the log itself says empty.
            var quiet = end.AddDays(-3).ToString("o", System.Globalization.CultureInfo.InvariantCulture);
            foreach (var metric in later)
            {
                Assert.Equal(metric == "collector_duration" ? "empty" : "unavailable", DarlingMcpTestData.StatusOf(await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName, 1, quiet)));
            }

            // A week of one-minute collections: the default answer stays under the 32 KB target; the widest is measured.
            await DarlingMcpTestData.ExecAsync(connection, ct, string.Join(" ", new[] { "latch_stats", "spinlock_stats", "session_summary_stats", "collection_log", "file_io_stats", "tempdb_stats" }.Select(tb => $"DELETE FROM {tb} WHERE server_id = {ServerId};")));
            var weekStart = DarlingMcpTestData.Naive(end.AddMinutes(-(7 * 24 * 60 - 5)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds)
SELECT 5000000 + g * 8 + c, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 'LATCH_' || c, 1000, 20000, 50, 10, 1234 + g % 977 + c * 31, 5, 60 FROM generate_series(0, 10070) g, generate_series(1, 8) c",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO spinlock_stats (collection_id, collection_time, server_id, server_name, spinlock_name, collisions, spins, spins_per_collision, sleep_time, backoffs, delta_collisions, delta_spins, delta_sleep_time, delta_backoffs, sample_interval_seconds)
SELECT 6000000 + g * 8 + c, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 'SPIN_' || c, 900000, 5000000, 5.5, 100, 200, 1200 + g % 311 + c * 17, 4000, 3, 7, 60 FROM generate_series(0, 10070) g, generate_series(1, 8) c",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO session_summary_stats (collection_id, collection_time, server_id, server_name, total_sessions, running_sessions, sleeping_sessions, background_sessions, dormant_sessions, idle_sessions_over_30min, sessions_waiting_for_memory, databases_with_connections, top_application_name, top_application_connections, top_host_name, top_host_connections)
SELECT 7000000 + g, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 100 + g % 53, 5 + g % 7, 90, 3, 2, 1, 0, 4, 'Microsoft SQL Server Management Studio', 50 + g % 9, 'WORKSTATION-' || g % 13, 40 + g % 5 FROM generate_series(0, 10070) g",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
SELECT 8000000 + g * 12 + c, $2, $3, 'collector_' || c, $1::timestamp + g * INTERVAL '1 minute', 100 + g % 997 + c * 13, 'SUCCESS' FROM generate_series(0, 10070) g, generate_series(1, 12) c",
                weekStart, ServerId, ServerName);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 9000000 + g * 8 + c, $1::timestamp + g * INTERVAL '1 minute', $2, $3, CASE WHEN c <= 4 THEN 'tempdb' ELSE 'userdb' END, 'file_' || c, 'ROWS', 'x', 100, 100 + g % 50, 50, 1048576 * (1 + g % 7), 524288, 1000 + g % 97, 500, 60 FROM generate_series(0, 10070) g, generate_series(1, 8) c",
                weekStart, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb, total_reserved_mb, unallocated_mb)
SELECT 9900000 + g, $1::timestamp + g * INTERVAL '1 minute', $2, $3, 1, 1, 1, 100 + g % 211, 20 FROM generate_series(0, 10070) g",
                weekStart, ServerId, ServerName);

            var sizes = new System.Collections.Generic.List<string>();
            foreach (var metric in later)
            {
                var week = await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName, 168, asOf);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(week);
                sizes.Add($"{metric} default 168h: {bytes} bytes");
                Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"{metric}: {bytes} bytes over the 32 KB target");

                var series = DarlingMcpServerTrendTools.SeriesOf(metric) is null ? (metric == "session_stats" ? DarlingMcpServerTrendTools.SessionPointWeight : 1) : DarlingMcpServerTrendTools.DefaultClerkCount;
                var width = TrendBuckets.NarrowestFitting(7 * 24 * 60, series, DarlingMcpServerTrendTools.MaxPoints);
                var widest = await DarlingMcpServerTrendTools.GetServerTrend(postgres, metric, ServerName, 168, asOf, bucket_minutes: width);
                var widestBytes = System.Text.Encoding.UTF8.GetByteCount(widest);
                sizes.Add($"{metric} widest 168h at {width} min: {widestBytes} bytes");
                Assert.True(widestBytes <= 320 * 1024, $"{metric}: widest {widestBytes} bytes");
            }

            TestContext.Current.TestOutputHelper?.WriteLine(string.Join(Environment.NewLine, sizes));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheRateRules_SessionNewestCollection_AndCollectorNames_HoldAgainstTheStore()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server-trend test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* Every row sits inside one hour-aligned hour, so a 60-minute bucket holds all of them. */
            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var hour = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Utc).AddHours(-1);
            var asOf = hour.AddHours(1).ToString("o", System.Globalization.CultureInfo.InvariantCulture);
            const string LatchInsert = "INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)";

            /* A known interval with a NULL delta is not a rated sample: 6000 ms over its own 60 s is 100 ms/s, not 6000 over 120 s. */
            await DarlingMcpTestData.ExecAsync(connection, ct, LatchInsert,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(10)), ServerId, ServerName, "LATCH_NULLDELTA", 1000L, 20000L, 50L, 10L, 6000L, 5L, 60);
            await DarlingMcpTestData.ExecAsync(connection, ct, LatchInsert,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(11)), ServerId, ServerName, "LATCH_NULLDELTA", 1000L, 20000L, 50L, 10L, DBNull.Value, 5L, 60);

            /* No stored interval: the gap to the class's previous collection (30 s) is the interval; the first row has no gap and is dropped. */
            await DarlingMcpTestData.ExecAsync(connection, ct, LatchInsert,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(20)), ServerId, ServerName, "LATCH_LAG", 1000L, 20000L, 50L, 10L, 9999L, 5L, DBNull.Value);
            await DarlingMcpTestData.ExecAsync(connection, ct, LatchInsert,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(20).AddSeconds(30)), ServerId, ServerName, "LATCH_LAG", 1000L, 20000L, 50L, 10L, 3000L, 5L, DBNull.Value);

            /* Two session collections in one bucket: the count averages, the attribution is the newest collection's own. */
            for (var i = 0; i < 2; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO session_summary_stats (collection_id, collection_time, server_id, server_name, total_sessions, running_sessions, sleeping_sessions, background_sessions, dormant_sessions, idle_sessions_over_30min, sessions_waiting_for_memory, databases_with_connections, top_application_name, top_application_connections, top_host_name, top_host_connections)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(30 + i)), ServerId, ServerName, 100 + 100 * i, 5, 90, 3, 2, 1, 0, 4, i == 0 ? "app-old" : "app-new", 50 + i, i == 0 ? "host-old" : "host-new", 40 + i);
            }

            foreach (var (collector, ms) in new[] { ("slow_collector", 9000), ("quick_collector", 120) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ($1,$2,$3,$4,$5,$6,'SUCCESS')",
                    CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(hour.AddMinutes(40)), ms);
            }

            var latch = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "latch", ServerName, 3, asOf, bucket_minutes: 60, names: "LATCH_NULLDELTA, LATCH_LAG")).RootElement;
            foreach (var series in latch.GetProperty("series").EnumerateArray())
            {
                var points = series.GetProperty("trend").EnumerateArray().ToArray();
                Assert.Single(points);
                Assert.Equal(100.0, points[0].GetProperty("wait_time_ms_per_second").GetDouble(), 2);
            }

            Assert.Equal(2, latch.GetProperty("series").GetArrayLength());

            var sessions = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "session_stats", ServerName, 3, asOf, bucket_minutes: 60)).RootElement;
            var point = Assert.Single(sessions.GetProperty("trend").EnumerateArray().ToArray());
            Assert.Equal(150.0, point.GetProperty("total_sessions").GetDouble(), 2);
            Assert.Equal("app-new", point.GetProperty("top_application_name").GetString());
            Assert.Equal("host-new", point.GetProperty("top_host_name").GetString());
            Assert.Equal(51.0, point.GetProperty("top_application_connections").GetDouble(), 2);
            Assert.Equal(41.0, point.GetProperty("top_host_connections").GetDouble(), 2);

            var named = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "collector_duration", ServerName, 3, asOf, bucket_minutes: 60, names: "quick_collector, nope_collector")).RootElement;
            Assert.Equal(["quick_collector"], named.GetProperty("series").EnumerateArray().Select(x => x.GetProperty("collector_name").GetString()).ToArray());
            Assert.Equal(["nope_collector"], named.GetProperty("missing_names").EnumerateArray().Select(x => x.GetString()).ToArray());

            var none = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "collector_duration", ServerName, 3, asOf, names: "nope_collector")).RootElement;
            Assert.Equal("empty", none.GetProperty("status").GetString());
            Assert.Equal(["slow_collector", "quick_collector"], none.GetProperty("hints").GetProperty("top_names").EnumerateArray().Select(x => x.GetString()).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TempDbFileIo_TempDbSize_AndFileIoThroughput_ReturnThePlantedSeries_AndDropANullDeltaRow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server-trend test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var hour = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Utc).AddHours(-1);
            var asOf = hour.AddHours(1).ToString("o", System.Globalization.CultureInfo.InvariantCulture);
            const string IoInsert = "INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,'ROWS','x',100,$7,$8,$9,$10,$11,$12,$13)";

            /* tempdev: two rated rows (10 reads at 50 ms stall, 20 reads at 100 ms: 150/30 = 5 ms) plus a restart row (interval 0) and a NULL-delta row that must add nothing. */
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(10)), ServerId, ServerName, "tempdb", "tempdev", 10L, 4L, 10485760L, 0L, 50L, 8L, 60);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(11)), ServerId, ServerName, "tempdb", "tempdev", 20L, 4L, 10485760L, 0L, 100L, 12L, 60);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(12)), ServerId, ServerName, "tempdb", "tempdev", 900L, 900L, 999999999L, 999999999L, 99999L, 99999L, 0);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(13)), ServerId, ServerName, "tempdb", "tempdev", DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, 60);
            /* Reads set but the read stall NULL: the paired guard must leave the 500 reads out of the average (still 5.0 ms). */
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(14)), ServerId, ServerName, "tempdb", "tempdev", 500L, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, 60);
            /* A user database file with no stored interval: the gap to its previous collection (30 s) is the interval; the first row has no gap and is dropped. 3 MiB read over 30 s = 0.1 MB/s. */
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(20)), ServerId, ServerName, "salesdb", "sales.mdf", 1L, 1L, 99999999L, 99999999L, 1L, 1L, DBNull.Value);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(20).AddSeconds(30)), ServerId, ServerName, "salesdb", "sales.mdf", 1L, 1L, 3145728L, 1048576L, 1L, 1L, DBNull.Value);
            /* A known interval with a NULL write delta adds no seconds to the write rate: 2 MiB over 60 s is 0.03 MB/s, from the one row that has one. */
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(30)), ServerId, ServerName, "salesdb", "log.ldf", 1L, 1L, 0L, 2097152L, 1L, 1L, 60);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(31)), ServerId, ServerName, "salesdb", "log.ldf", 1L, 1L, 0L, DBNull.Value, 1L, 1L, 60);

            /* An old row (no stored interval) whose counter reset gives a negative delta must not drag the bucket down: only the 3 MiB over 30 s row counts, 0.1 MB/s. */
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(40)), ServerId, ServerName, "salesdb", "reset.mdf", 1L, 1L, 99999999L, 0L, 1L, 1L, DBNull.Value);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(40).AddSeconds(30)), ServerId, ServerName, "salesdb", "reset.mdf", 1L, 1L, 3145728L, 0L, 1L, 1L, DBNull.Value);
            await DarlingMcpTestData.ExecAsync(connection, ct, IoInsert, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(41)), ServerId, ServerName, "salesdb", "reset.mdf", 1L, 1L, -52428800L, 0L, 1L, 1L, DBNull.Value);

            foreach (var (minute, reserved, free) in new[] { (10, 100m, 20m), (11, 300m, 40m) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb, total_reserved_mb, unallocated_mb) VALUES ($1,$2,$3,$4,1,1,1,$5,$6)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(hour.AddMinutes(minute)), ServerId, ServerName, reserved, free);
            }

            var fileIo = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "tempdb_file_io", ServerName, 3, asOf, bucket_minutes: 60, names: "tempdev, nope.ndf")).RootElement;
            var ioSeries = Assert.Single(fileIo.GetProperty("series").EnumerateArray().ToArray());
            Assert.Equal("tempdev", ioSeries.GetProperty("file_name").GetString());
            var ioPoint = Assert.Single(ioSeries.GetProperty("trend").EnumerateArray().ToArray());
            Assert.Equal(5.0, ioPoint.GetProperty("avg_read_latency_ms").GetDouble(), 2);
            Assert.Equal(2.5, ioPoint.GetProperty("avg_write_latency_ms").GetDouble(), 2);
            Assert.Equal(["nope.ndf"], fileIo.GetProperty("missing_names").EnumerateArray().Select(x => x.GetString()).ToArray());

            var defaultFileIo = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "tempdb_file_io", ServerName, 3, asOf, bucket_minutes: 60)).RootElement;
            Assert.Equal(["tempdev"], defaultFileIo.GetProperty("series").EnumerateArray().Select(x => x.GetProperty("file_name").GetString()).ToArray());

            var size = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "tempdb_size", ServerName, 3, asOf, bucket_minutes: 60)).RootElement;
            var sizePoint = Assert.Single(size.GetProperty("trend").EnumerateArray().ToArray());
            Assert.Equal(230.0, sizePoint.GetProperty("allocated_mb").GetDouble(), 2);

            var throughput = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "file_io_throughput", ServerName, 3, asOf, bucket_minutes: 60, names: "salesdb.sales.mdf, salesdb.log.ldf, salesdb.reset.mdf, tempdb.tempdev, salesdb.nope")).RootElement;
            var byLabel = throughput.GetProperty("series").EnumerateArray().ToDictionary(x => x.GetProperty("file_label").GetString()!, x => Assert.Single(x.GetProperty("trend").EnumerateArray().ToArray()));
            Assert.Equal(0.1, byLabel["salesdb.sales.mdf"].GetProperty("read_mb_per_sec").GetDouble(), 2);
            Assert.Equal(0.1, byLabel["salesdb.reset.mdf"].GetProperty("read_mb_per_sec").GetDouble(), 2);
            Assert.Equal(0.03, byLabel["salesdb.log.ldf"].GetProperty("write_mb_per_sec").GetDouble(), 2);
            /* tempdev: 20 MiB over 120 s of rated rows (the interval-0 and NULL-delta rows add neither bytes nor seconds). */
            Assert.Equal(0.17, byLabel["tempdb.tempdev"].GetProperty("read_mb_per_sec").GetDouble(), 2);
            Assert.Equal(["salesdb.nope"], throughput.GetProperty("missing_names").EnumerateArray().Select(x => x.GetString()).ToArray());

            var none = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "file_io_throughput", ServerName, 3, asOf, names: "nope")).RootElement;
            Assert.Equal("empty", none.GetProperty("status").GetString());
            Assert.NotEmpty(none.GetProperty("hints").GetProperty("top_names").EnumerateArray());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#13745: a tempdb file with no reads in a bucket gives a null read latency there, and one whose reads took under a millisecond gives 0.</summary>
    [Fact]
    public async Task TempDbFileIo_ABucketWithoutReads_GivesANullReadLatency_AndASubMillisecondOneGivesZero()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server-trend test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            var first = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-40);
            foreach (var (minute, reads, writes, stallRead, stallWrite) in new[] { (0, 10L, 4L, 50L, 8L), (10, 0L, 4L, 0L, 0L), (20, 5L, 0L, 0L, 0L), (30, 10L, 4L, 70L, 8L) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,'tempdb','tempdev','ROWS','x',100,$5,$6,0,0,$7,$8,60)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(first.AddMinutes(minute)), ServerId, ServerName, reads, writes, stallRead, stallWrite);
            }

            var asOf = first.AddMinutes(35).ToString("o", System.Globalization.CultureInfo.InvariantCulture);
            var reply = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "tempdb_file_io", ServerName, 1, asOf, bucket_minutes: 1)).RootElement;

            var points = Assert.Single(reply.GetProperty("series").EnumerateArray().ToArray()).GetProperty("trend").EnumerateArray().ToArray();
            double?[] Values(string field) => points.Select(p => p.GetProperty(field) is { ValueKind: JsonValueKind.Number } v ? v.GetDouble() : (double?)null).ToArray();
            Assert.Equal(new double?[] { 5, null, 0, 7 }, Values("avg_read_latency_ms"));
            Assert.Equal(new double?[] { 2, 0, null, 2 }, Values("avg_write_latency_ms"));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#8078: <c>sample_interval_seconds</c> is a per-row figure. A wait type that returns after missing some passes stores the
    /// seconds since its own previous sighting, several cadences, while its siblings in the same collection store one cadence. The total
    /// credits each collection's whole stored wait over the collection's cadence, so the returning type's longer interval never re-rates
    /// its siblings and none of its wait is lost: the hour's total equals the sum of the three per-type hour rates the per-type read
    /// gives over the same rows (500 + 100 + 2), every one-minute point reads the two steady types' 600 or 610 where the third type's
    /// 600 ms lands, and the total is never below one type's own trend.</summary>
    [Fact]
    public async Task TotalWaits_CreditsEachCollectionsWholeWaitOverItsCadence_SoTheTotalEqualsTheSumOfItsTypes()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server-trend test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* The hour before the top of the current hour: sixty one-minute collections that one 60-minute bucket holds whole. Each is
               half a minute past its minute, so none is stamped on the window's start, which belongs to the window before. */
            var now = DateTime.UtcNow;
            var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc);
            var start = end.AddHours(-1);
            const string Insert = "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)";
            for (var m = 0; m < 60; m++)
            {
                var t = DarlingMcpTestData.Naive(start.AddMinutes(m).AddSeconds(30));
                await DarlingMcpTestData.ExecAsync(connection, ct, Insert, CollectionIdGenerator.Next(), t, ServerId, ServerName, "SOS_SCHEDULER_YIELD", 100L, 30000L, 60);
                await DarlingMcpTestData.ExecAsync(connection, ct, Insert, CollectionIdGenerator.Next(), t, ServerId, ServerName, "PAGEIOLATCH_SH", 50L, 6000L, 60);
                if (m % 5 == 4)
                {
                    /* Seen every fifth pass only: 600 ms over the 300 s since its own previous sighting, 2 ms/s. */
                    await DarlingMcpTestData.ExecAsync(connection, ct, Insert, CollectionIdGenerator.Next(), t, ServerId, ServerName, "CXCONSUMER", 1L, 600L, 300);
                }
            }

            var asOf = end.ToString("o", System.Globalization.CultureInfo.InvariantCulture);
            var hour = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "total_waits", ServerName, 1, asOf, bucket_minutes: 60)).RootElement;
            var hourPoint = Assert.Single(hour.GetProperty("trend").EnumerateArray());
            var hourRate = hourPoint.GetProperty("wait_time_ms_per_second").GetDouble();

            /* Each type alone over the same rows and the same hour, through the per-type read: 500, 100 and 2 ms/s. The total of every
               type is their sum, and cannot read below the busiest of them. */
            async Task<double> PartAsync(string waitType)
            {
                await using var partCommand = postgres.CreateCommand(DarlingDataReader.WaitTrendBucketedSql);
                partCommand.Parameters.Add(new NpgsqlParameter { Value = ServerId });
                partCommand.Parameters.Add(new NpgsqlParameter { Value = waitType });
                partCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DarlingMcpTestData.Naive(start) });
                partCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DarlingMcpTestData.Naive(end) });
                partCommand.Parameters.Add(new NpgsqlParameter { Value = 60 });
                await using var part = await partCommand.ExecuteReaderAsync(ct);
                Assert.True(await part.ReadAsync(ct));
                return part.GetDouble(1);
            }

            var sos = await PartAsync("SOS_SCHEDULER_YIELD");
            var pageio = await PartAsync("PAGEIOLATCH_SH");
            var cx = await PartAsync("CXCONSUMER");
            Assert.Equal(500.0, sos, 2);
            Assert.Equal(100.0, pageio, 2);
            Assert.Equal(2.0, cx, 2);
            Assert.Equal(sos + pageio + cx, hourRate, 2);
            Assert.True(hourRate >= sos, $"the total of every wait type reads {hourRate} ms/s, below SOS_SCHEDULER_YIELD alone at {sos}");

            var minutes = JsonDocument.Parse(await DarlingMcpServerTrendTools.GetServerTrend(postgres, "total_waits", ServerName, 1, asOf)).RootElement;
            var points = minutes.GetProperty("trend").EnumerateArray().Select(p => p.GetProperty("wait_time_ms_per_second").GetDouble()).ToArray();
            Assert.Equal(60, points.Length);
            Assert.All(points, p => Assert.True(Math.Abs(p - 600) < 0.01 || Math.Abs(p - 610) < 0.01, $"a one-minute point reads {p} ms/s"));
            Assert.Equal(sos + pageio + cx, points.Average(), 2);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        var sql = string.Join(" ", Tables.Select(t => $"DELETE FROM {t} WHERE server_id = {ServerId};")) + $" DELETE FROM servers WHERE server_id = {ServerId};";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
