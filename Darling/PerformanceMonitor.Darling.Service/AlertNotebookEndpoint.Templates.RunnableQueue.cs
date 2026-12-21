/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

internal static partial class AlertNotebookEndpoint
{
    /// <summary>Runnable Queue template version (#5641). Bumped only if this template's SHAPE changes.</summary>
    internal const int RunnableQueueTemplateVersion = 1;

    /// <summary>Runnable Queue (#5641): header, status, the runnable-task count from <c>cpu_scheduler_stats</c> over the window with
    /// the scheduler-pressure read beside it, then the CPU context. The lead cell plots <c>total_runnable_tasks_count</c>, summed
    /// across visible online schedulers, while the alert grades tasks per scheduler
    /// (<see cref="PerformanceMonitor.Alerting.RunnableQueueEvaluator"/>). The catalog has no per-scheduler measure, so the cell is
    /// titled "(all schedulers)": divide by the scheduler count to compare with the bars. It is its own template, not a route to
    /// <c>authored/cpu</c>, whose cells are tied to CPU percent (a PostgreSQL timeline this SQL Server-only alert never has, a
    /// per-procedure drill-down, scheduler read last). Runnable tasks are work waiting for CPU and can time clients out before CPU
    /// percent reaches its bar, so scheduler evidence comes first and the CPU timeline and top queries follow as "who is queueing".</summary>
    private static JsonArray BuildRunnableQueueCells(
        string? metric, string? serverName, string? asOf, DateTime windowStart, DateTime windowEnd,
        AlertIncident? incident, DarlingAlertReader.AlertHistoryReadRow? row, string status)
    {
        var cells = new JsonArray
        {
            HeaderCell(metric, serverName, incident, row),
            StatusCell(status),
            CpuGaugeTimelinePanel("Runnable tasks (all schedulers)", "cpu_scheduler_stats", "scheduler_runnable_tasks", windowStart, windowEnd),
            AuthoredReadCell("get_cpu_scheduler_pressure", "Scheduler pressure", serverName, asOf),
            CpuGaugeTimelinePanel("SQL Server CPU", "cpu_utilization_stats", "sqlserver_cpu_utilization", windowStart, windowEnd),
            AuthoredReadCell("get_top_queries_by_cpu", "Top queries by CPU", serverName, asOf,
                ("hours", "24"), ("top", "10")),
        };

        return cells;
    }
}
