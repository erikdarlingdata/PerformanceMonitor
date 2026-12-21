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
/// Supplies the UTC offset to the MCP reads that touch a column holding the monitored server's local wall clock.
///
/// <para>A window in the server's frame: <c>get_cpu_utilization</c> (<c>cpu_utilization_stats.sample_time</c>) and
/// <c>get_default_trace_events</c> (<c>default_trace_events.event_time</c>). Every other read windows on <c>collection_time</c>
/// (naive UTC).</para>
///
/// <para>A returned value to de-skew: <c>get_default_trace_events</c>, <c>get_running_jobs</c> (<c>running_jobs.start_time</c>, the msdb
/// Agent clock), <c>get_blocked_process_reports</c> (six transaction and batch stamps), <c>get_index_usage</c>
/// (<c>last_user_access</c>) and <c>get_pvs_stats</c> (the four ADR cleaner times). The last four need the offset only for the value,
/// so the de-skew changes no row selection.</para>
///
/// <para>Not here: <c>get_plan_corrections</c>' four <c>sys.dm_db_tuning_recommendations</c> times are already UTC in the store.
/// An offset applied to them lands hours in the future, even though the collector ships the DMV verbatim.
/// <c>DarlingPlanCorrectionReader</c>'s remarks carry the measurement.</para>
///
/// <para>An MCP tool cannot use the desktop's offset. <c>ServerTimeHelper.UtcOffsetMinutes</c> is process-wide state written by the
/// WPF tab paths, so it holds the last selected server or the Lite host's own offset. The tool picks its <c>server_id</c> independently,
/// so the window and the server_id could name two different servers, and <c>sample_time</c> against the wrong clock matches nothing
/// and reads as "no data".</para>
/// </summary>
internal static class McpServerLocalWindow
{
    /// <summary>
    /// This server's collected clock (#4766): its time zone where collected, else its fixed offset, else UTC when the store holds
    /// neither. For a read whose window or rows can cross a daylight-saving change.
    ///
    /// <para>UTC is the fallback, not the desktop static: UTC is fixed, so two identical MCP calls get the same window, and the static
    /// would reinstate the coupling this seam removes.</para>
    ///
    /// <para>A fallback and not a refusal: <c>server_properties</c> is an on-load collector, so a server has no stored offset until its
    /// first cycle completes. A refusal would fire before the read and pre-empt <c>not_collected</c> (#2511) and the read's own
    /// <c>empty</c>. <c>EngineCapabilityMissTests</c> pins both.</para>
    ///
    /// <para>Residual: a server with server-local rows but no stored offset (data collected under schema v41 or older, no <c>server_properties</c>
    /// collection since) gets a UTC window over a server-local column and is skewed by its true offset until the next on-load collection.</para>
    /// </summary>
    public static async Task<ServerClock> ClockForAsync(LocalDataService dataService, int serverId)
        => await dataService.GetServerClockAsync(serverId) ?? ServerClock.Utc;
}
