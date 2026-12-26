/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which recommended MCP tools can have data on an engine edition (#13347). Both products' <c>next_tools</c> tables ask it.
/// </summary>
public static class ToolEngineCapability
{
    /* Only a tool whose every row comes from the named collector. A tool that is not here is never left out. */
    private static readonly Dictionary<string, string> CollectorByTool = new(StringComparer.Ordinal)
    {
        ["audit_config"] = "server_config",
        ["get_server_config"] = "server_config",
        ["get_server_config_changes"] = "server_config",
        ["get_running_jobs"] = "running_jobs",
        ["get_memory_pressure_events"] = "memory_pressure_events",
        ["get_trace_flag_changes"] = "trace_flags",
        ["get_cpu_scheduler_pressure"] = "cpu_scheduler_stats",
        ["get_health_parser_severe_errors"] = "system_health_events",
        ["get_default_trace_events"] = "default_trace_events",
        ["get_ag_health"] = "ag_replica_states",
    };

    /// <summary>False only when the collector behind <paramref name="tool"/> never runs on this edition.</summary>
    public static bool CanHaveData(string tool, int engineEdition) =>
        !CollectorByTool.TryGetValue(tool, out var collector)
        || CollectorEngineCapability.IsCollectedOnEngineEdition(collector, engineEdition);
}
