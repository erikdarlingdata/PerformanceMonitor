/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The read surface of a single <c>cpu_scheduler_stats</c> snapshot that <see cref="CpuSchedulerMetrics.BuildMetrics"/>
/// and <see cref="CpuSchedulerMetrics.ClassifyCpuPressure"/> read off the latest row. Lite's <c>CpuSchedulerSnapshot</c>
/// class and the Darling viewer's positional record both implement it. <c>collection_time</c> is absent because the
/// projection never reads it.
/// The two averaged/percentage columns are <see cref="double"/> here. Lite stores <c>double</c>, and the Darling record
/// stores Postgres <c>NUMERIC</c> <c>decimal</c> and widens through an explicit interface implementation.
/// </summary>
public interface ICpuSchedulerSnapshot
{
    int MaxWorkersCount { get; }
    int SchedulerCount { get; }
    int CpuCount { get; }
    int TotalRunnableTasksCount { get; }
    long TotalWorkQueueCount { get; }
    int TotalCurrentWorkersCount { get; }
    double AvgRunnableTasksCount { get; }
    int TotalActiveRequestCount { get; }
    int TotalQueuedRequestCount { get; }
    int TotalBlockedTaskCount { get; }
    long TotalActiveParallelThreadCount { get; }
    int? RunnableRequestCount { get; }
    int? TotalRequestCount { get; }
    double? RunnablePercent { get; }
    bool WorkerThreadExhaustionWarning { get; }
    bool RunnableTasksWarning { get; }
    bool BlockedTasksWarning { get; }
    bool QueuedRequestsWarning { get; }
    long TotalPhysicalMemoryKb { get; }
    long AvailablePhysicalMemoryKb { get; }
    string? SystemMemoryStateDesc { get; }
    bool PhysicalMemoryPressureWarning { get; }
    int TotalNodeCount { get; }
    int NodesOnlineCount { get; }
    int OfflineCpuCount { get; }
    bool OfflineCpuWarning { get; }
}
