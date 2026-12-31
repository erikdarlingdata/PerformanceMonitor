/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Plan Cache sub-tab (under Memory, matching the Dashboard's Memory &gt; Plan Cache): single-use vs multi-use plan-cache
/// size (MB) over the window (the single-use bloat signal), and a summary strip of total plans and oldest-plan age.
/// Loaded from <c>LoadMemoryAsync</c> alongside the other Memory sub-tabs. The two series use the Dashboard's palette keys
/// for cross-app color identity.
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _planCacheHover;

    /// <summary>Applies the shared chrome + hover to the plan-cache chart up front (constructor).</summary>
    private void InitializePlanCacheChart()
    {
        ApplyTheme(PlanCacheChart);
        PlanCacheChart.Refresh();
        _planCacheHover = new ChartHoverHelper(PlanCacheChart, "MB", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Loads the Plan Cache sub-tab over the toolbar's window: the size trend and summary totals read concurrently, then the
    /// chart and summary strip render. Called from <see cref="LoadMemoryAsync"/>.
    /// </summary>
    private async Task LoadPlanCacheAsync(ViewerLoadTimer? timer = null, int readsBeside = 0)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var reads = MemoryReads;

        /* #11847: readsBeside counts the reads another sub-tab's loader has in flight with these (the Memory tab starts them together). */
        using var readFanOut = ViewerReadFanOut.Of(3 + readsBeside);

        /* #9112: each read is named on the load's clock (Memory's, which calls this), the draws are named client steps. */
        var trendTask = Timed(timer, "Plan Cache trend read", reads.PlanCacheTrend(startUtc, endUtc));
        /* #6388: Plan Cache by Type, the same read get_plan_cache_bloat serves as cache_types. */
        var byTypeTask = Timed(timer, "Plan Cache by type read", reads.PlanCacheByType(startUtc, endUtc));
        /* The summary strip's totals come from a dedicated uncapped aggregate (not a capped grid),
           so "Total Plans" is exact (Dashboard parity). */
        var summaryTask = Timed(timer, "Plan Cache summary read", reads.PlanCacheSummary(startUtc, endUtc));
        await LoadParts.SettleAsync(Task.WhenAll(trendTask, summaryTask, byTypeTask));

        /* The three reads are done; the by-type engine-gap probe below is a store read, so release or it is priced at this width. */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Plan Cache");
        if (parts.Answered(trendTask, "Plan Cache trend read", PlanCacheChart))
        {
            ClientStep(timer, "Plan Cache chart draw", () => RenderPlanCacheChart(trendTask.Result));
        }

        var summary = parts.Answered(summaryTask, "Plan Cache summary read") ? summaryTask.Result : null;
        ClientStep(timer, "Plan Cache summary build", () => RenderPlanCacheSummary(summary));
        var byType = parts.Answered(byTypeTask, "Plan Cache by type read", PlanCacheByTypeGrid) ? byTypeTask.Result : null;
        parts.Finish();
        if (byType is not null)
        {
            await RenderPlanCacheByTypeAsync(byType, startUtc, endUtc, timer);
        }
    }

    private void RenderPlanCacheChart(List<PlanCacheTrendPoint> data)
    {
        ClearChart(PlanCacheChart);
        _planCacheHover?.Clear();
        ApplyTheme(PlanCacheChart);

        var (startUtc, endUtc) = GetWindowUtc();
        PlanCacheChart.Plot.YLabel("MB");

        if (data.Count == 0)
        {
            RefreshEmptyChart(PlanCacheChart, "Plan Cache", "");
            return;
        }

        double globalMax = 0;
        {
            var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();

            var singleUse = data.Select(d => d.SingleUseSizeMb).ToArray();
            var singlePlot = PlanCacheChart.Plot.Add.TimeSeries(times, singleUse);
            singlePlot.LegendText = "Single-Use";
            singlePlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("SinglePagePlans"));
            ChartStyle.StyleScatter(singlePlot);
            _planCacheHover?.Add(singlePlot, "Single-Use");

            var multiUse = data.Select(d => d.MultiUseSizeMb).ToArray();
            var multiPlot = PlanCacheChart.Plot.Add.TimeSeries(times, multiUse);
            multiPlot.LegendText = "Multi-Use";
            multiPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("MultiPagePlans"));
            ChartStyle.StyleScatter(multiPlot);
            _planCacheHover?.Add(multiPlot, "Multi-Use");

            globalMax = Math.Max(singleUse.DefaultIfEmpty(0).Max(), multiUse.DefaultIfEmpty(0).Max());
        }

        PlanCacheChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        var rangeStart = startUtc;
        var rangeEnd = endUtc;
        PlanCacheChart.Plot.Axes.SetLimitsX(ChartXStart(PlanCacheChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(PlanCacheChart);
        SetChartYLimitsWithLegendPadding(PlanCacheChart, 0, globalMax > 0 ? globalMax : 10);
        ShowChartLegend(PlanCacheChart);
        PlanCacheChart.Refresh();
    }

    /// <summary>The summary strip: TRUE total plans at the latest snapshot (uncapped, from the dedicated
    /// aggregate) + the oldest cached plan's age (a plan-cache-stability signal — older = more stable),
    /// mirroring the Dashboard's Plan Cache summary.</summary>
    private void RenderPlanCacheSummary(PlanCacheSummary? summary)
    {
        if (summary is null || (summary.TotalPlans <= 0 && summary.OldestPlanCreateTime is null))
        {
            PlanCacheTotalPlansText.Text = "--";
            PlanCacheOldestPlanText.Text = "--";
            PlanCacheCompiledSingleUseText.Text = "--";
            PlanCacheBloatLevelText.Text = "--";
            PlanCacheBloatLevelText.Foreground = System.Windows.Media.Brushes.Gray;
            PlanCacheRecommendationText.Text = "";
            PlanCacheCollectedText.Text = HistoryTime.SnapshotCollected(null, "--");
            return;
        }

        /* Derived single-use bloat badge and its recommendation (#7445): the shared PlanCacheBloatRule over
           compiled plans, with a 100 MB single-use floor, from figures Darling already reads. */
        var bloat = ViewerDataService.ClassifyPlanCacheBloat(summary);
        PlanCacheBloatLevelText.Text = bloat.Level;
        PlanCacheBloatLevelText.Foreground = BloatLevelBrush(bloat.Level);
        PlanCacheRecommendationText.Text = bloat.Recommendation;
        /* The figure the badge is judged on, so a Normal badge beside a busy cache is explained: single-use
           COMPILED plans as a share of compiled plans, and the MB they take (the badge's floor is on that). */
        PlanCacheCompiledSingleUseText.Text = summary.CompiledPlans > 0
            ? string.Format(CultureInfo.CurrentCulture, "{0:0.0}% ({1:N0} MB)",
                summary.CompiledSingleUsePlans * 100.0 / summary.CompiledPlans, summary.CompiledSingleUseSizeMb)
            : "--";

        PlanCacheTotalPlansText.Text = summary.TotalPlans.ToString("N0", CultureInfo.CurrentCulture);
        /* #4966: the totals are one snapshot (the newest in the window); say when it was collected. */
        PlanCacheCollectedText.Text = HistoryTime.SnapshotCollected(summary.CollectionTime, "--");

        /* oldest_plan_create_time comes from a DMV (sys.dm_exec_query_stats.creation_time) in the monitored
           server's local clock, which the viewer — having no per-server offset — measures against UtcNow:
           exact for a UTC server, off by the server's offset otherwise (the same approximation the viewer
           already accepts for server-local sample_time; a reliable de-skew is deferred). Age is a coarse
           d/h/m stability bucket, so a few hours' offset rarely changes the qualitative read. */
        if (summary.OldestPlanCreateTime is not { } oldest)
        {
            PlanCacheOldestPlanText.Text = "--";
            return;
        }

        var age = DateTime.UtcNow - DateTime.SpecifyKind(oldest, DateTimeKind.Utc);
        if (age < TimeSpan.Zero) age = TimeSpan.Zero;
        PlanCacheOldestPlanText.Text = age.TotalDays >= 1
            ? $"{(int)age.TotalDays}d {age.Hours}h"
            : age.TotalHours >= 1
                ? $"{age.Hours}h {age.Minutes}m"
                : $"{age.Minutes}m";
    }

    /// <summary>Maps a plan-cache bloat level to its badge colour (CRITICAL red → HIGH orange → MEDIUM
    /// goldenrod → NORMAL green), mirroring the severity palette the warning highlights use elsewhere.</summary>
    private static System.Windows.Media.SolidColorBrush BloatLevelBrush(string level)
    {
        var hex = level switch
        {
            "CRITICAL" => "#FF6B6B",
            "HIGH" => "#FFA94D",
            "MEDIUM" => "#E0C341",
            _ => "#4CAF50",
        };
        var brush = new System.Windows.Media.SolidColorBrush(
            (System.Windows.Media.Color)System.Windows.Media.ColorConverter.ConvertFromString(hex));
        brush.Freeze();
        return brush;
    }

    /// <summary>Tears down the plan-cache hover helper (mirrors the other tabs' dispose).</summary>
    public void DisposePlanCacheHelpers()
    {
        _planCacheHover?.Dispose();
    }
}
