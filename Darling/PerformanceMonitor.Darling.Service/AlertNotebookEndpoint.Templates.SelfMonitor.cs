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
    /// <summary>Self-monitor family (Collection Stopped / Capture Down / Collector Cost Regression) template
    /// version (#4223). Bumped only if this template's SHAPE changes.</summary>
    internal const int SelfMonitorTemplateVersion = 1;

    /// <summary>Collection Stopped, Capture Down and Collector Cost Regression: self-monitor alerts about the monitor's own
    /// health (<see cref="DarlingTriageEndpoint.PerServerSelfMonitorMetrics"/>). None of the reads carries a
    /// <see cref="ComposeSpec"/> source, so the cells are reads only, with no timeline panel.
    ///
    /// <para><c>get_collection_log</c> status filter: none for Collection Stopped (recent runs can be ERROR, PERMISSIONS,
    /// EXTENSION_MISSING or empty), <c>SESSION_MISSING</c> for Capture Down (the only status
    /// <see cref="DarlingSelfAlertEvaluator.MissingCaptureSessionsSql"/> returns), and <c>collector_name</c>-scoped with no
    /// status for Cost Regression.</para>
    ///
    /// <para>Cost Regression's collector name comes from <see cref="AlertContext.CollectorName"/> in
    /// <paramref name="row"/>'s <c>ContextJson</c>, never from prose. A row without it gets a note cell instead of the
    /// collector-scoped reads.</para>
    /// </summary>
    private static JsonArray BuildSelfMonitorCells(
        string? metric, string? serverName, string? asOf, DateTime windowStart, DateTime windowEnd,
        AlertIncident? incident, DarlingAlertReader.AlertHistoryReadRow? row, string status)
    {
        var cells = new JsonArray
        {
            HeaderCell(metric, serverName, incident, row),
            StatusCell(status),
            ServerOnlyReadCell("get_collection_health", "Collection health", serverName),
        };

        if (string.Equals(metric, "Collection Stopped", StringComparison.OrdinalIgnoreCase))
        {
            /* No status filter (see doc comment): the recent runs a stopped collection covers can be
               ERROR, PERMISSIONS, EXTENSION_MISSING, or simply absent, and any single value would hide
               the others. */
            cells.Add(AuthoredReadCell("get_collection_log", "Collection log", serverName, asOf,
                ("hours", "2"), ("limit", "50")));
            return cells;
        }

        if (string.Equals(metric, "Capture Down", StringComparison.OrdinalIgnoreCase))
        {
            cells.Add(AuthoredReadCell("get_collection_log", "Collection log", serverName, asOf,
                ("hours", "24"), ("limit", "50"), ("status", "SESSION_MISSING")));
            return cells;
        }

        /* Collector Cost Regression: the collector name rides the row's persisted context, not the
           incident (AlertIncident carries no collector-name member). */
        var collectorName = row?.ContextJson is string contextJson
            ? AlertContextSerializer.TryReadCollectorName(contextJson)
            : null;

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            cells.Add(new JsonObject
            {
                ["type"] = "markdown",
                ["text"] = "This alert predates the collector name being recorded; the collection log below "
                    + "is for every collector.",
            });
            cells.Add(AuthoredReadCell("get_collection_log", "Collection log", serverName, asOf,
                ("hours", "24"), ("limit", "50")));
            return cells;
        }

        cells.Add(AuthoredReadCell("get_collection_log", "Collection log", serverName, asOf,
            ("hours", "24"), ("limit", "50"), ("collector_name", collectorName)));
        cells.Add(CollectorCostReadCell(collectorName));
        cells.Add(CollectorStallProbesReadCell(serverName));

        return cells;
    }

    /// <summary>A <c>get_collector_cost</c> read cell scoped to one collector (14-day trend). The read declares only
    /// <c>days_back</c> and <c>collector_name</c>, so <see cref="AuthoredReadCell"/> and <see cref="ServerOnlyReadCell"/>
    /// would trip <c>ValidateReadPanelSpec</c>'s unknown-parameter check. It has no <c>limit</c>, hence its entry in
    /// <see cref="s_authoredLimitlessTrendReads"/>.</summary>
    private static JsonObject CollectorCostReadCell(string collectorName) => new()
    {
        ["type"] = "read",
        ["read"] = "get_collector_cost",
        ["params"] = new JsonObject
        {
            ["collector_name"] = collectorName,
            ["days_back"] = "14",
        },
        ["viz"] = "table",
        ["title"] = "Collector cost trend",
    };

    /// <summary>A <c>get_collector_stall_probes</c> read cell. The read declares <c>server</c>, <c>days_back</c> and
    /// <c>limit</c> but no <c>hours</c> or <c>as_of</c>, so <see cref="AuthoredReadCell"/> cannot build it. The limit is
    /// carried at <see cref="DarlingMcpStallProbeTools.DefaultLimit"/> to satisfy the every-read-cell-has-a-limit rule.</summary>
    private static JsonObject CollectorStallProbesReadCell(string? serverName)
    {
        var parameters = new JsonObject
        {
            ["days_back"] = "7",
            ["limit"] = DarlingMcpStallProbeTools.DefaultLimit.ToString(System.Globalization.CultureInfo.InvariantCulture),
        };
        if (!string.IsNullOrWhiteSpace(serverName))
        {
            parameters["server"] = serverName;
        }

        return new JsonObject
        {
            ["type"] = "read",
            ["read"] = "get_collector_stall_probes",
            ["params"] = parameters,
            ["viz"] = "table",
            ["title"] = "Collector stall probes",
        };
    }
}
