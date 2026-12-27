/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #4966: the "Showing since" notice for Plan Corrections, the Query Heatmap and Memory Pressure Events. Each hands the
/// shared step (<c>RefreshWindowTruncatedBannerAsync</c>) the SAME UTC window its own read takes.
/// A short window skips the probe.
/// </summary>
public partial class ServerTab
{
    /// <summary>
    /// #4966: the time a Blocked Process Reports row is shown, ordered and capped on: the report's event time (the XE
    /// <c>@timestamp</c>, or the DMV snapshot's collection time), else the time a run stored it. The cap-aware notice names the
    /// oldest row by this time.
    /// </summary>
    internal static DateTime BlockedProcessRowTimeUtc(BlockedProcessReportRow row) => row.EventTime ?? row.CollectionTime;

    /// <summary>#4966: the time a Deadlocks row is shown, ordered and capped on: the deadlock's own time, or the time a run stored it where a row carries none.</summary>
    internal static DateTime DeadlockRowTimeUtc(DeadlockRow row) => row.DeadlockTime ?? row.CollectionTime;

    /// <summary>
    /// #4966: the earliest time the Query Heatmap shows, the start of the first column it drew (<see cref="HeatmapResult.TimeBuckets"/>),
    /// or null when it drew none. It goes to the shared banner step as the earliest time shown (<see cref="EarlierOfFloorAndRowShown"/>),
    /// as the Darling viewer's heatmap does with its bins' start times.
    /// </summary>
    internal static DateTime? FirstColumnDrawn(HeatmapResult drawn) =>
        drawn.TimeBuckets.Length == 0 ? null : drawn.TimeBuckets[0];

    /// <summary>
    /// Plan Corrections (<c>v_plan_correction</c>). Coverage comes from the collector's runs, because the table holds a row only
    /// while the engine has a recommendation. The window is <see cref="LocalDataService.GetQueriesTabWindowUtc"/>, as
    /// <see cref="LocalDataService.GetPlanCorrectionsAsync"/> reads. The grid is capped at
    /// <see cref="LocalDataService.PlanCorrectionGridCap"/> recommendations. A full grid left out recommendations and not hours, so
    /// it names that limit beside the start of the data (#13802).
    /// </summary>
    private async System.Threading.Tasks.Task<PerformanceMonitor.Common.WatchVerdict?> RefreshPlanCorrectionsBannerAsync(List<PlanCorrectionRow> planCorrections, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var watched = await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.PlanCorrection, PlanCorrectionsWindowTruncatedBanner, windowStart, windowEnd,
            EarliestRowShown(planCorrections, row => row.CollectionTime), overRows: planCorrections.Count > 0);
        PerformanceMonitor.Ui.PlanCorrectionGridLimit.Show(PlanCorrectionsWindowTruncatedBanner, planCorrections.Count, LocalDataService.PlanCorrectionGridCap);
        return watched;
    }

    /// <summary>
    /// The Query Heatmap: a data gap is empty columns, and when this notice shows the columns start at the data start (#4991).
    /// The notice stays because an empty column cannot tell a server that did not exist from one that ran nothing.
    /// It probes <see cref="QueryWindowRelation.QueryStats"/> like the Top Queries grid.
    ///
    /// <para>#4966: it names the START of the first column drawn (<see cref="FirstColumnDrawn"/>) or the coverage start,
    /// whichever is earlier (<see cref="EarlierOfFloorAndRowShown"/>), as the viewer's heatmap does.</para>
    /// </summary>
    private System.Threading.Tasks.Task<PerformanceMonitor.Common.WatchVerdict?> RefreshQueryHeatmapBannerAsync(HeatmapResult drawn, int hoursBack, DateTime? fromDate, DateTime? toDate, PerformanceMonitor.Ui.StripGridReads.Ticket mine)
    {
        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStats, QueryHeatmapWindowTruncatedBanner, windowStart, windowEnd, FirstColumnDrawn(drawn), mine: mine);
    }

    /// <summary>
    /// Memory Pressure Events (<c>v_memory_pressure_events</c>, windowed on <c>sample_time</c> like the chart, coverage from the
    /// <c>memory_pressure_events</c> collector's runs). The chart draws bars only where pressure was recorded, so a span with no data
    /// looks like a span with no pressure. The banner takes the same pair as the Queries grids, since
    /// <see cref="LocalDataService.GetMemoryPressureEventsAsync"/> uses the same <c>GetTimeRange</c> call.
    /// </summary>
    private System.Threading.Tasks.Task<PerformanceMonitor.Common.WatchVerdict?> RefreshMemoryPressureEventsBannerAsync(int rows, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshWindowTruncatedBannerAsync(QueryWindowRelation.MemoryPressureEvents, MemoryPressureEventsWindowTruncatedBanner, windowStart, windowEnd, overRows: rows > 0);
    }
}
