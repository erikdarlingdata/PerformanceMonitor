/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json.Nodes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

internal static partial class AlertNotebookEndpoint
{
    /// <summary>Poison Wait template version (#4223). Bumped only if this template's SHAPE changes.</summary>
    internal const int PoisonWaitTemplateVersion = 4;

    /// <summary>The one wait type this alert fires on, RESOURCE_SEMAPHORE (ordinal, case-insensitive) — the
    /// only type whose remedy is "raise a memory grant/worker ceiling", so its two supporting reads
    /// (<see cref="BuildPoisonWaitCells"/>'s memory-grant cells) are wasted panels on every other poison
    /// type and are gated on this string rather than shown unconditionally.</summary>
    internal const string ResourceSemaphoreWaitType = "RESOURCE_SEMAPHORE";

    /// <summary>#9339: the wait type whose episodes starve the collector's own connection, so its step warns that the snapshot reads are
    /// often empty for the episode.</summary>
    internal const string ThreadPoolWaitType = "THREADPOOL";

    /// <summary>#9339: the THREADPOOL step. Worker threads that are all in use also block the monitor's own connection, so the
    /// snapshot reads above can be empty or thin for the episode, and the empty answer itself says when slots were skipped. The reads
    /// named here are the ones that are still recorded: the wait stats deltas, the scheduler and system health events read afterwards
    /// from the monitored server, and the memory pressure events.</summary>
    internal const string ThreadPoolStepText =
        "THREADPOOL means every worker thread was in use. That also starves the monitor's own connection, so the waiting tasks snapshot above is often "
        + "empty or thin for this episode, and an empty answer does not mean nothing was waiting. When the monitor skipped slots, the answer says how many. "
        + "These are still recorded: the wait stats and the wait trend below (their deltas do not need a connection during the episode), "
        + "get_health_parser_scheduler_issues and get_health_parser_system_health (the monitored server's own events, read after the episode), "
        + "and get_memory_pressure_events.";

    /// <summary>Poison Wait (#4223, both engines): header, status, then the cells of the server's engine, or of both engines when
    /// the engine is unknown. PostgreSQL gets <c>get_pg_wait_stats</c> and <c>get_pg_wait_trend</c>. SQL Server gets
    /// <c>get_wait_stats</c>, <c>get_waiting_tasks</c>, <c>get_resource_semaphore</c> + <c>get_memory_grants</c> only when the firing wait type is
    /// RESOURCE_SEMAPHORE, then <c>get_wait_trend</c> for the wait type the alert names, or a note cell when no incident or row
    /// carries one (the call would 400 on a missing <c>wait_type</c>).
    ///
    /// <para>The wait type rides the alert's context as <see cref="AlertContext.WaitType"/>, set at both fire sites
    /// (<c>AlertEngine.CheckPoisonWaitsAsync</c>, <c>DarlingWorker.EvaluatePgPoisonWaitAsync</c>) and already keyed by
    /// <c>AlertMuteContext.WaitType</c>, so it is reused rather than re-derived from prose.</para>
    /// </summary>
    private static JsonArray BuildPoisonWaitCells(
        string? metric, string? serverName, string? asOf, DateTime windowStart, DateTime windowEnd,
        AlertIncident? incident, DarlingAlertReader.AlertHistoryReadRow? row, string status, AuthoredContext context)
    {
        /* The wait type rides the ROW's persisted context (AlertContext.WaitType), not the incident —
           AlertIncident carries no wait-type member; the two engines' Poison Wait fire sites set the
           context-level field directly (see this method's doc comment). */
        var waitType = row?.ContextJson is string contextJson
            ? AlertContextSerializer.TryReadWaitType(contextJson)
            : null;

        var cells = new JsonArray
        {
            HeaderCell(metric, serverName, incident, row),
            StatusCell(status),
        };

        var engine = MonitoredEngineKind.EngineOf(context.EngineKind);
        if (engine is null or CollectorTargetEngine.SqlServer)
        {
            cells.Add(AuthoredReadCell("get_wait_stats", "Top waits (SQL Server)", serverName, asOf,
                ("hours", "24"), ("limit", "20")));
        }

        if (engine is null or CollectorTargetEngine.PostgreSql)
        {
            cells.Add(AuthoredReadCell("get_pg_wait_stats", "Top waits (PostgreSQL)", serverName, asOf,
                ("hours", "24"), ("limit", "20")));
        }

        if (engine is CollectorTargetEngine.PostgreSql)
        {
            /* The alert's wait type is "type:event"; the trend read takes the event, or follows the dominant one when omitted. */
            var waitEvent = waitType?[(waitType.IndexOf(':', StringComparison.Ordinal) + 1)..];
            cells.Add(string.IsNullOrWhiteSpace(waitEvent)
                ? AuthoredReadCell("get_pg_wait_trend", "Wait trend", serverName, asOf, ("hours", "24"))
                : AuthoredReadCell("get_pg_wait_trend", "Wait trend", serverName, asOf, ("hours", "24"), ("wait_event", waitEvent)));
            return cells;
        }

        cells.Add(AuthoredReadCell("get_waiting_tasks", "Waiting tasks", serverName, asOf,
            ("hours", "1"), ("limit", "30")));

        if (string.Equals(waitType, ThreadPoolWaitType, StringComparison.OrdinalIgnoreCase))
        {
            cells.Add(new JsonObject
            {
                ["type"] = "markdown",
                ["text"] = ThreadPoolStepText,
            });
        }

        if (string.Equals(waitType, ResourceSemaphoreWaitType, StringComparison.OrdinalIgnoreCase))
        {
            cells.Add(AuthoredReadCell("get_resource_semaphore", "Resource semaphore", serverName, asOf,
                ("hours", "24")));
            cells.Add(AuthoredReadCell("get_memory_grants", "Memory grants", serverName, asOf,
                ("hours", "1")));
        }

        /* A timeline on wait_stats/wait_time_ms, filtered to the firing wait type
           when one is known -- built inline (not through TimelinePanel, which only knows a database_name
           filter) rather than widening that shared helper for one family's dimension. */
        var wallPanel = new JsonObject
        {
            ["type"] = "panel",
            ["title"] = "Wait time over time",
            ["source"] = "wait_stats",
            ["measure"] = "wait_time_ms",
            ["aggregate"] = "sum",
            ["viz"] = "line",
            ["timeBucket"] = "hour",
            ["range"] = new JsonObject
            {
                ["windowStart"] = windowStart.ToString("o", System.Globalization.CultureInfo.InvariantCulture),
                ["windowEnd"] = windowEnd.ToString("o", System.Globalization.CultureInfo.InvariantCulture),
            },
        };
        if (!string.IsNullOrWhiteSpace(waitType))
        {
            wallPanel["filters"] = new JsonArray
            {
                new JsonObject
                {
                    ["dimension"] = "wait_type",
                    ["op"] = "eq",
                    ["value"] = waitType,
                },
            };
        }
        cells.Add(wallPanel);

        if (string.IsNullOrWhiteSpace(waitType))
        {
            /* get_wait_trend REQUIRES wait_type (PReqText) — emitting the cell with none would 400. A
               markdown cell is the notebook's own prose slot (ValidateNotebookDefinition's "markdown" arm),
               so the degrade reads as a note rather than a missing panel. */
            cells.Add(new JsonObject
            {
                ["type"] = "markdown",
                ["text"] = "No matched incident carries a wait type, so the wait trend (which requires one) is omitted.",
            });
        }
        else
        {
            cells.Add(AuthoredReadCell("get_wait_trend", "Wait trend", serverName, asOf,
                ("hours", "24"), ("wait_type", waitType)));
        }

        return cells;
    }
}
