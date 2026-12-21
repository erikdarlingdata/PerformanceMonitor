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
/// #4966: the "Showing since" notice on the surfaces that hide where their data starts: Plan Corrections and the Query Heatmap
/// on the Queries tab, and Memory Pressure Events on the Memory tab. Each call hands the shared step
/// (<c>RefreshWindowTruncatedBannerAsync</c> in ServerTab.Refresh.cs, which probes <see cref="LocalDataService.GetQueryWindowFloorAsync"/>
/// and words the banner through <see cref="ApplyWindowFloorToBanner"/>) the SAME UTC window the surface's own read takes.
/// A window of 90 minutes or less skips the probe.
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
    /// Plan Corrections (<c>v_plan_correction</c>, coverage from the <c>plan_correction</c> collector's runs: the table holds a row
    /// only while the engine has a recommendation, so a quiet first stretch is not a gap in what was collected). Called after the
    /// grid is bound, at the sub-tab switch and at the full refresh. The banner takes the pair
    /// <see cref="LocalDataService.GetQueriesTabWindowUtc"/> hands the Queries grids, since
    /// <see cref="LocalDataService.GetPlanCorrectionsAsync"/> goes through <c>GetTimeRange</c> like them. The grid reads only the newest
    /// <see cref="LocalDataService.PlanCorrectionGridCap"/> rows, so the banner uses the cap-aware step: a read that hit the cap is
    /// worded from its oldest row, with no slack.
    /// </summary>
    private System.Threading.Tasks.Task RefreshPlanCorrectionsBannerAsync(IReadOnlyCollection<PlanCorrectionRow> planCorrections, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshCappedGridBannerAsync(QueryWindowRelation.PlanCorrection, PlanCorrectionsWindowTruncatedBanner, windowStart, windowEnd, planCorrections, LocalDataService.PlanCorrectionGridCap, row => row.CollectionTime);
    }

    /// <summary>
    /// The Query Heatmap draws one column per 5-minute bucket (<see cref="LocalDataService.HeatmapColumns"/>), so a data gap is empty
    /// columns. When this notice shows, the columns start at the bucket holding the data start (#4991), decided by the same probe,
    /// verdict and window as this step. The notice stays because an empty column cannot tell a server that did not exist yet from one
    /// that ran nothing. It asks the same <see cref="QueryWindowRelation.QueryStats"/> question as the Top Queries grid. Called after
    /// the chart is drawn, at the sub-tab switch, at the full refresh and when the metric changes.
    ///
    /// <para>#4966: the notice names the START of the first column drawn (<paramref name="drawn"/>, via <see cref="FirstColumnDrawn"/>),
    /// the earlier of it and the coverage start (<see cref="EarlierOfFloorAndRowShown"/>), as the viewer's heatmap does. A coverage
    /// start of 10:07 inside the 10:05 column names 10:05, the column on screen.</para>
    /// </summary>
    private System.Threading.Tasks.Task RefreshQueryHeatmapBannerAsync(HeatmapResult drawn, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStats, QueryHeatmapWindowTruncatedBanner, windowStart, windowEnd, FirstColumnDrawn(drawn));
    }

    /// <summary>
    /// Memory Pressure Events (<c>v_memory_pressure_events</c>, windowed on <c>sample_time</c> like the chart, coverage from the
    /// <c>memory_pressure_events</c> collector's runs). The chart draws bars only where pressure was recorded, so a span with no data
    /// looks like a span with no pressure. The banner takes the same pair as the Queries grids, since
    /// <see cref="LocalDataService.GetMemoryPressureEventsAsync"/> uses the same <c>GetTimeRange</c> call.
    /// </summary>
    private System.Threading.Tasks.Task RefreshMemoryPressureEventsBannerAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshWindowTruncatedBannerAsync(QueryWindowRelation.MemoryPressureEvents, MemoryPressureEventsWindowTruncatedBanner, windowStart, windowEnd);
    }
}
