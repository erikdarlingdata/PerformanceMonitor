/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side reads for the plan-cache and CPU-scheduler snapshot MCP tools (<see cref="DarlingMcpPlanCacheSchedulerTools"/>): the
/// same data as the Dashboard's <c>get_plan_cache_bloat</c> / <c>get_cpu_scheduler_pressure</c> and the viewer's
/// <c>ViewerDataService.PlanCache</c> / <c>ViewerDataService.CpuScheduler</c>. Both are point-in-time snapshots, so each read is the
/// LATEST: plan-cache is every (cacheobjtype, objtype) group at the newest collection in the window, cpu-scheduler the single newest
/// row. Stored reads on <c>v_plan_cache_stats</c> / <c>v_cpu_scheduler_stats</c>.
///
/// <para>The Dashboard's <c>bloat_level</c> and <c>pressure_level</c> / <c>recommendation</c> are NOT stored columns: they are CASE
/// derivations in <c>report.plan_cache_bloat</c> / <c>report.cpu_scheduler_pressure</c> (#1410), reproduced here as pure static
/// helpers.</para>
/// </summary>
internal static class DarlingPlanCacheSchedulerReader
{
    /* ─────────────────────────── result rows ─────────────────────────── */

    /// <summary>The latest CPU-scheduler snapshot — the columns get_cpu_scheduler_pressure surfaces plus the
    /// pressure-level classification inputs.</summary>
    public sealed record CpuSchedulerRow(
        DateTime CollectionTime, int SchedulerCount, int TotalRunnableTasksCount, decimal AvgRunnableTasksCount,
        int TotalCurrentWorkersCount, int MaxWorkersCount, decimal? RunnablePercent, int TotalQueuedRequestCount,
        int TotalActiveRequestCount, bool WorkerThreadExhaustionWarning, bool RunnableTasksWarning,
        bool BlockedTasksWarning, bool QueuedRequestsWarning, bool PhysicalMemoryPressureWarning,
        long TotalWorkQueueCount = 0);

    /* ─────────────────────────── plan cache (latest snapshot, all groups) ─────────────────────────── */

    /* ─────────────────────────── plan cache: moved to Storage (#6388) ─────────────────────────── */

    /// <summary>The composition read, now <see cref="DarlingPlanCacheBloatReader.Sql"/> in Storage so the Viewer reads the
    /// same text (#6388).</summary>
    public const string PlanCacheBloatSql = DarlingPlanCacheBloatReader.Sql;

    public static Task<List<PlanCacheGroupRow>> GetPlanCacheBloatAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPlanCacheBloatReader.GetAsync(postgres, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);



    /// <summary>
    /// The plan-cache bloat classification, the one rule in <see cref="PlanCacheBloatRule"/> (#7445) that Lite and the Viewer also
    /// use: a ratio over compiled plans only, no bloat below a 100 MB single-use floor. An empty cache is NORMAL.
    /// </summary>
    public static (string Level, string Recommendation) ClassifyPlanCacheBloat(IReadOnlyCollection<PlanCacheGroupRow> groups) =>
        ClassifyPlanCacheBloat(SumPlanCache(groups));

    /// <summary>Classifies from the summed figures, so a caller that also serves those figures (the tool's reply)
    /// serves the same numbers that decided the level.</summary>
    public static (string Level, string Recommendation) ClassifyPlanCacheBloat(PlanCacheFigures figures) =>
        PlanCacheBloatRule.Classify(
            figures.TotalPlans, figures.TotalSizeMb, figures.CompiledPlans, figures.CompiledSingleUsePlans, figures.CompiledSingleUseSizeMb);

    /// <summary>The whole-cache and compiled-only sums of the latest snapshot's groups: the one place they are
    /// computed (#7445), for both the bloat level and the tool's <c>compiled_*</c> reply fields.</summary>
    public static PlanCacheFigures SumPlanCache(IReadOnlyCollection<PlanCacheGroupRow> groups)
    {
        var compiled = groups.Where(g => PlanCacheBloatRule.IsCompiled(g.CacheObjType)).ToList();
        return new PlanCacheFigures(
            groups.Sum(g => (long)g.TotalPlans), groups.Sum(g => (long)g.TotalSizeMb),
            groups.Sum(g => (long)g.SingleUsePlans), groups.Sum(g => (long)g.SingleUseSizeMb),
            compiled.Sum(g => (long)g.TotalPlans), compiled.Sum(g => (long)g.SingleUsePlans), compiled.Sum(g => (long)g.SingleUseSizeMb));
    }

    /// <summary>Plan-cache sums over every cache type, and over compiled plans only (parse trees and extended
    /// procedures left out).</summary>
    public sealed record PlanCacheFigures(
        long TotalPlans, long TotalSizeMb, long SingleUsePlans, long SingleUseSizeMb,
        long CompiledPlans, long CompiledSingleUsePlans, long CompiledSingleUseSizeMb);

    /* ─────────────────────────── cpu scheduler (latest snapshot) ─────────────────────────── */

    /// <summary>
    /// The single most recent CPU-scheduler snapshot for the server IN THE WINDOW (the Dashboard's <c>get_cpu_scheduler_pressure</c>
    /// TOP 1), bounded as Lite's <c>GetCpuSchedulerSnapshotAsync</c> is (#3541 A10): an unbounded read let a server whose collector
    /// died a week ago answer "NORMAL" from a week-old row. The window is a SEARCH bound for the newest snapshot, not an aggregate,
    /// and the anchor makes "what did the scheduler look like at 03:00 Tuesday" answerable. $1 server_id, $2 window start,
    /// $3 window end (naive UTC).
    ///
    /// <para>#5710: the newest <c>collection_time</c> is found first, then ALL of its rows are combined into one
    /// (<see cref="CpuSchedulerCollectionSql"/>), because a collection can be split across several rows that each cover some
    /// schedulers: the runnable total is their SUM and the per-scheduler average is that total over <c>scheduler_count</c>. With every
    /// same-instant row folded, no physical row order can change the answer.</para>
    /// </summary>
    public static readonly string CpuSchedulerPressureSql = $"""
        WITH newest AS
        (
            {CpuSchedulerCollectionSql.PerCollection("v_cpu_scheduler_stats", "server_id = $1 AND collection_time > $2 AND collection_time <= $3", newestOnly: true)}
        )
        SELECT
            collection_time,
            scheduler_count,
            total_runnable_tasks_count,
            avg_runnable_tasks_count,
            total_current_workers_count,
            max_workers_count,
            runnable_percent,
            total_queued_request_count,
            total_active_request_count,
            worker_thread_exhaustion_warning,
            runnable_tasks_warning,
            blocked_tasks_warning,
            queued_requests_warning,
            physical_memory_pressure_warning,
            total_work_queue_count
        FROM newest
        """;

    public static async Task<CpuSchedulerRow?> GetCpuSchedulerPressureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CpuSchedulerPressureSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new CpuSchedulerRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
            reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
            reader.IsDBNull(3) ? 0m : reader.GetDecimal(3),
            reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
            reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            reader.IsDBNull(6) ? null : reader.GetDecimal(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
            reader.IsDBNull(8) ? 0 : reader.GetInt32(8),
            !reader.IsDBNull(9) && reader.GetBoolean(9),
            !reader.IsDBNull(10) && reader.GetBoolean(10),
            !reader.IsDBNull(11) && reader.GetBoolean(11),
            !reader.IsDBNull(12) && reader.GetBoolean(12),
            !reader.IsDBNull(13) && reader.GetBoolean(13),
            reader.IsDBNull(14) ? 0L : reader.GetInt64(14));
    }

    /// <summary>
    /// The CPU-scheduler pressure classification, <c>report.cpu_scheduler_pressure</c>'s CASE (#1410) reproduced: runnable-task queue
    /// bands first, then the collector's warning flags. The worker-exhaustion flag means a task is waiting for a worker. The proc's
    /// HIGH arm for workers above 90% of max worker threads is omitted (#8778): the pool keeps idle workers after a burst and system
    /// task workers fall outside the max, so an idle server can sit above 100%. Same banding as
    /// <c>CpuSchedulerMetrics.ClassifyCpuPressure</c>, which Lite and the Viewer use.
    /// </summary>
    public static (string Level, string Recommendation) ClassifyCpuSchedulerPressure(
        int totalRunnableTasks, int totalQueuedRequests,
        bool workerThreadExhaustionWarning, bool runnableTasksWarning, bool queuedRequestsWarning)
    {
        var level =
            totalRunnableTasks > 50 ? "CRITICAL - High runnable task queue" :
            totalRunnableTasks > 20 ? "HIGH - Moderate runnable task queue" :
            totalRunnableTasks > 10 ? "MEDIUM - Some runnable tasks queued" :
            workerThreadExhaustionWarning ? "CRITICAL - Worker thread exhaustion warning" :
            runnableTasksWarning ? "HIGH - Runnable tasks warning" :
            queuedRequestsWarning ? "MEDIUM - Queued requests warning" :
            "NORMAL";

        var recommendation =
            totalRunnableTasks > 20 ? "CPU pressure detected - check for CPU-intensive queries, consider adding CPU cores" :
            workerThreadExhaustionWarning ? "Worker thread exhaustion - check max worker threads setting" :
            totalQueuedRequests > 0 ? "Requests queued for execution - CPU or worker thread pressure" :
            "No CPU scheduler pressure detected";

        return (level, recommendation);
    }
}
