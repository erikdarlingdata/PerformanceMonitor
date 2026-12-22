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

    /// <summary>
    /// Runnable Queue (#5641): header, status, the runnable-task count from <c>cpu_scheduler_stats</c> with the scheduler-pressure read,
    /// then CPU context. The lead cell plots <c>total_runnable_tasks_count</c> over all visible online schedulers, while
    /// <see cref="PerformanceMonitor.Alerting.RunnableQueueEvaluator"/> grades per scheduler, so divide by the scheduler count to compare.
    /// It is not a route to <c>authored/cpu</c>, whose cells are tied to CPU percent: runnable tasks can time clients out before CPU
    /// percent reaches its bar, so scheduler evidence comes first.
    /// </summary>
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
