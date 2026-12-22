/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// Supplies the UTC offset to MCP reads that touch a column holding the server's local wall clock.
///
/// <para>Windowed in the server's frame: <c>get_cpu_utilization</c> (<c>sample_time</c>) and
/// <c>get_default_trace_events</c> (<c>event_time</c>). Other reads window on <c>collection_time</c> (naive UTC).</para>
///
/// <para>Returned values to de-skew: <c>get_default_trace_events</c>, <c>get_running_jobs</c> (msdb Agent clock),
/// <c>get_blocked_process_reports</c>, <c>get_index_usage</c> and <c>get_pvs_stats</c>.</para>
///
/// <para>Not <c>get_plan_corrections</c>: its DMV times are stored already UTC, so an offset would push them into the
/// future (see <c>DarlingPlanCorrectionReader</c>).</para>
///
/// <para>An MCP tool cannot use <c>ServerTimeHelper.UtcOffsetMinutes</c>: it is process-wide state from the last selected
/// tab, possibly another server, and the wrong clock reads as "no data".</para>
/// </summary>
internal static class McpServerLocalWindow
{
    /// <summary>
    /// This server's collected clock (#4766): its time zone, else its fixed offset, else UTC. For a read that can cross a
    /// daylight-saving change.
    ///
    /// <para>UTC, not the desktop static, so identical MCP calls get the same window.</para>
    ///
    /// <para>A fallback, not a refusal: <c>server_properties</c> is on-load, and refusing would pre-empt <c>not_collected</c>
    /// (#2511) and <c>empty</c> (<c>EngineCapabilityMissTests</c>).</para>
    ///
    /// <para>Rows with no stored offset (schema v41 or older) get a UTC window over a local column until the next on-load
    /// collection.</para>
    /// </summary>
    public static async Task<ServerClock> ClockForAsync(LocalDataService dataService, int serverId)
        => await dataService.GetServerClockAsync(serverId) ?? ServerClock.Utc;
}
