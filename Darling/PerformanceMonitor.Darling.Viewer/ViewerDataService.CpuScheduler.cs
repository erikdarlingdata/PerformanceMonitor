/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One point on the CPU-scheduler pressure trend: the runnable / blocked / queued task
/// counts at a collection instant. A point-in-time snapshot collector (one row per collection), so
/// these plot directly with no delta math.</summary>
public sealed record CpuSchedulerTrendPoint(
    DateTime CollectionTime,
    int RunnableTasks,
    int BlockedTasks,
    int QueuedRequests) : ICpuSchedulerTrendPoint;

/// <summary>The most recent cpu_scheduler_stats snapshot in the window, for the CPU Scheduler sub-tab's metric grid and warnings.</summary>
public sealed record CpuSchedulerSnapshot(
    DateTime CollectionTime,
    int MaxWorkersCount,
    int SchedulerCount,
    int CpuCount,
    int TotalRunnableTasksCount,
    long TotalWorkQueueCount,
    int TotalCurrentWorkersCount,
    decimal AvgRunnableTasksCount,
    int TotalActiveRequestCount,
    int TotalQueuedRequestCount,
    int TotalBlockedTaskCount,
    long TotalActiveParallelThreadCount,
    int? RunnableRequestCount,
    int? TotalRequestCount,
    decimal? RunnablePercent,
    bool WorkerThreadExhaustionWarning,
    bool RunnableTasksWarning,
    bool BlockedTasksWarning,
    bool QueuedRequestsWarning,
    long TotalPhysicalMemoryKb,
    long AvailablePhysicalMemoryKb,
    string? SystemMemoryStateDesc,
    bool PhysicalMemoryPressureWarning,
    int TotalNodeCount,
    int NodesOnlineCount,
    int OfflineCpuCount,
    bool OfflineCpuWarning) : ICpuSchedulerSnapshot
{
    /* The two averaged/percentage columns come off Postgres NUMERIC as decimal; the shared
       ICpuSchedulerSnapshot surfaces them as double (Lite's native type). They feed only the metric grid's
       F2 display strings in CpuSchedulerMetrics.BuildMetrics — never the pressure banding — so this widening
       cast is display-only and not observably different for these small values. */
    double ICpuSchedulerSnapshot.AvgRunnableTasksCount => (double)AvgRunnableTasksCount;

    double? ICpuSchedulerSnapshot.RunnablePercent =>
        RunnablePercent.HasValue ? (double)RunnablePercent.Value : (double?)null;
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The CPU Scheduler pressure trend: runnable, blocked and queued task counts per collection, from
    /// <c>v_cpu_scheduler_stats</c>. $1 server_id, $2 window start, $3 window end (naive UTC), $4 bucket width in minutes.
    ///
    /// <para>#5710: the raw CTE is one row per <c>collection_time</c> (see <see cref="CpuSchedulerCollectionSql"/>), so
    /// <c>collection_count</c> counts collections, not stored rows.</para>
    ///
    /// <para>#4234: the counts are gauges, so a bucket is the plain average of its collections.
    /// <c>first_collection_time</c> and <c>collection_count</c> let the reader stamp a one-collection bucket at its raw time,
    /// as <see cref="ViewerDataService.GetCpuUtilizationAsync"/> does.</para>
    /// </summary>
    public static readonly string CpuSchedulerTrendSql = ServerTrendSql.CpuScheduler;

    /// <summary>
    /// The latest cpu_scheduler_stats snapshot in the window, for the metric grid. $1 server_id, $2 start, $3 end (naive UTC).
    ///
    /// <para>#5710: the newest <c>collection_time</c> is found first, then all its rows are folded into one
    /// (<see cref="CpuSchedulerCollectionSql"/>), because a collection written before the collector fix can be split across
    /// rows that each cover some schedulers. Counts are summed, the average is the summed total over <c>scheduler_count</c>,
    /// the request and memory column groups each come from one stored row, and other single-row columns take their MAX.
    /// Folding every same-instant row makes physical row order irrelevant (#3936).</para>
    /// </summary>
    public static readonly string CpuSchedulerSnapshotSql = $"""
        WITH newest AS
        (
            {CpuSchedulerCollectionSql.PerCollection("v_cpu_scheduler_stats", "server_id = $1 AND collection_time > $2 AND collection_time <= $3", newestOnly: true)}
        )
        SELECT
            collection_time,
            max_workers_count,
            scheduler_count,
            cpu_count,
            total_runnable_tasks_count,
            total_work_queue_count,
            total_current_workers_count,
            avg_runnable_tasks_count,
            total_active_request_count,
            total_queued_request_count,
            total_blocked_task_count,
            total_active_parallel_thread_count,
            runnable_request_count,
            total_request_count,
            runnable_percent,
            worker_thread_exhaustion_warning,
            runnable_tasks_warning,
            blocked_tasks_warning,
            queued_requests_warning,
            total_physical_memory_kb,
            available_physical_memory_kb,
            system_memory_state_desc,
            physical_memory_pressure_warning,
            total_node_count,
            nodes_online_count,
            offline_cpu_count,
            offline_cpu_warning
        FROM newest
        """;

    /// <summary>
    /// The scheduler pressure trend over the window, bucketed to <see cref="TrendBudget.Chart"/>'s point budget (#4234). When
    /// every bucket holds one collection, points are stamped at that collection's raw time.
    /// </summary>
    public async Task<List<CpuSchedulerTrendPoint>> GetCpuSchedulerTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(CpuSchedulerTrendSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(DateTime BucketStart, DateTime FirstCollectionTime, int Runnable, int Blocked, int Queued)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(5) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.GetDateTime(4),
                reader.IsDBNull(1) ? 0 : (int)Math.Round(reader.GetDouble(1)),
                reader.IsDBNull(2) ? 0 : (int)Math.Round(reader.GetDouble(2)),
                reader.IsDBNull(3) ? 0 : (int)Math.Round(reader.GetDouble(3))));
        }

        var result = new List<CpuSchedulerTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            result.Add(new CpuSchedulerTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.Runnable,
                row.Blocked,
                row.Queued));
        }

        return result;
    }

    /// <summary>The most recent CPU-scheduler snapshot in the window, or null when none was collected.</summary>
    public async Task<CpuSchedulerSnapshot?> GetCpuSchedulerSnapshotAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CpuSchedulerSnapshotSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddWindowParameters(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new CpuSchedulerSnapshot(
            CollectionTime: reader.GetDateTime(0),
            MaxWorkersCount: reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
            SchedulerCount: reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
            CpuCount: reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
            TotalRunnableTasksCount: reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
            TotalWorkQueueCount: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
            TotalCurrentWorkersCount: reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
            AvgRunnableTasksCount: reader.IsDBNull(7) ? 0m : reader.GetDecimal(7),
            TotalActiveRequestCount: reader.IsDBNull(8) ? 0 : reader.GetInt32(8),
            TotalQueuedRequestCount: reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
            TotalBlockedTaskCount: reader.IsDBNull(10) ? 0 : reader.GetInt32(10),
            TotalActiveParallelThreadCount: reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
            RunnableRequestCount: reader.IsDBNull(12) ? null : reader.GetInt32(12),
            TotalRequestCount: reader.IsDBNull(13) ? null : reader.GetInt32(13),
            RunnablePercent: reader.IsDBNull(14) ? null : reader.GetDecimal(14),
            WorkerThreadExhaustionWarning: !reader.IsDBNull(15) && reader.GetBoolean(15),
            RunnableTasksWarning: !reader.IsDBNull(16) && reader.GetBoolean(16),
            BlockedTasksWarning: !reader.IsDBNull(17) && reader.GetBoolean(17),
            QueuedRequestsWarning: !reader.IsDBNull(18) && reader.GetBoolean(18),
            TotalPhysicalMemoryKb: reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
            AvailablePhysicalMemoryKb: reader.IsDBNull(20) ? 0 : reader.GetInt64(20),
            SystemMemoryStateDesc: reader.IsDBNull(21) ? null : reader.GetString(21),
            PhysicalMemoryPressureWarning: !reader.IsDBNull(22) && reader.GetBoolean(22),
            TotalNodeCount: reader.IsDBNull(23) ? 0 : reader.GetInt32(23),
            NodesOnlineCount: reader.IsDBNull(24) ? 0 : reader.GetInt32(24),
            OfflineCpuCount: reader.IsDBNull(25) ? 0 : reader.GetInt32(25),
            OfflineCpuWarning: !reader.IsDBNull(26) && reader.GetBoolean(26));
    }
}

/// <summary>
/// One row of the CPU Scheduler latest-snapshot grid (#4966): the shared metric row plus the snapshot's naive-UTC
/// <see cref="CollectionTime"/>, worded in the display zone as <see cref="CollectionTimeLocal"/>. The column sorts by
/// <see cref="CollectionTime"/>.
/// </summary>
public sealed class CpuSchedulerGridRow
{
    public string Metric { get; init; } = "";
    public string Value { get; init; } = "";
    public bool IsWarning { get; init; }
    /// <summary>The row's tooltip (#7578), or null for a row that has none.</summary>
    public string? Hint { get; init; }
    public DateTime CollectionTime { get; init; }

    public string CollectionTimeLocal => HistoryTime.CollectionLocal(CollectionTime);

    /// <summary>The grid's rows for the snapshot; no rows (and so no time) for a window that holds no snapshot.</summary>
    public static List<CpuSchedulerGridRow> Build(CpuSchedulerSnapshot? snapshot)
    {
        var rows = new List<CpuSchedulerGridRow>();
        if (snapshot is null)
        {
            return rows;
        }

        foreach (var metric in CpuSchedulerMetrics.BuildMetrics(snapshot))
        {
            rows.Add(new CpuSchedulerGridRow { Metric = metric.Metric, Value = metric.Value, IsWarning = metric.IsWarning, Hint = metric.Hint, CollectionTime = snapshot.CollectionTime });
        }

        return rows;
    }
}
