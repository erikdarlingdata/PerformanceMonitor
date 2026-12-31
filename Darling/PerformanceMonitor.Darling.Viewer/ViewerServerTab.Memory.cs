/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Memory inner tab, mirroring Lite, reading through <see cref="ViewerDataService"/>. Points sit at naive-UTC instants and labels use
/// <see cref="ViewerTimeHelper.CurrentDisplayZone"/> (Lite shifts by <c>UtcOffsetMinutes</c>). All sub-tabs reload on Memory-tab
/// activation, so there is no SelectionChanged handler.
/// <para><b>Pressure-event time:</b> <c>sample_time</c> is naive UTC (<c>SYSUTCDATETIME()</c>, pinned by
/// <c>CollectorTimestampFrameTests</c>),
/// so it plots raw. CPU's is server local time and needs the #1262 de-skew, which assumes the newest sample is about a minute old: wrong
/// for the sparse resource-monitor ring buffer.</para>
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _memoryHover;
    private ChartHoverHelper? _memoryClerksHover;
    private ChartHoverHelper? _memoryGrantSizingHover;
    private ChartHoverHelper? _memoryGrantActivityHover;
    private ChartHoverHelper? _memoryPressureEventsHover;

    /* Clerk picker state (mirrors the perfmon picker in ViewerServerTab.Perfmon.cs): the checkbox-list
       items, the reentrancy guard on programmatic checkbox writes, and the generation guard the batched
       chart update bumps on entry to discard a stale in-flight run. */
    private List<SelectableItem> _memoryClerkItems = new();
    private List<string> _memoryClerksBySize = new();
    private bool _isUpdatingMemoryClerkSelection;
    private int _memoryClerksPickerGen;

    /// <summary>
    /// Applies the shared chrome to the five Memory charts and wires their hover tooltips. Called from the constructor after
    /// <c>InitializeComponent</c> so the charts don't flash white before the first load.
    /// </summary>
    private void InitializeMemoryCharts()
    {
        ApplyTheme(MemoryChart);
        MemoryChart.Refresh();
        ApplyTheme(MemoryClerksChart);
        MemoryClerksChart.Refresh();
        ApplyTheme(MemoryGrantSizingChart);
        MemoryGrantSizingChart.Refresh();
        ApplyTheme(MemoryGrantActivityChart);
        MemoryGrantActivityChart.Refresh();
        ApplyTheme(MemoryPressureEventsChart);
        MemoryPressureEventsChart.Refresh();

        _memoryHover = new ChartHoverHelper(MemoryChart, "GB", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _memoryClerksHover = new ChartHoverHelper(MemoryClerksChart, "MB", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _memoryGrantSizingHover = new ChartHoverHelper(MemoryGrantSizingChart, "MB", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _memoryGrantActivityHover = new ChartHoverHelper(MemoryGrantActivityChart, "", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _memoryPressureEventsHover = new ChartHoverHelper(MemoryPressureEventsChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Loads the Memory tab: the six feeds read concurrently over the toolbar's window, then the summary and four charts
    /// render and the clerk picker is populated and drawn.
    /// </summary>
    private async Task LoadMemoryAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var reads = MemoryReads;

        /* Seven reads in flight: the six feeds below and the pressure chart's data-start probe (#4966). */
        using var readFanOut = ViewerReadFanOut.Of(7);

        /* #9112: each read is named on the load's clock, the nested Plan Cache and Resource Semaphore loads too, and the draws are named client steps. */
        var latestTask = Timed(timer, "Memory summary read", reads.Latest());
        var trendTask = Timed(timer, "Memory trend read", reads.Trend(startUtc, endUtc));
        var grantTrendTask = Timed(timer, "Memory grant trend read", reads.GrantTrend(startUtc, endUtc));
        var clerkTypesTask = Timed(timer, "Memory clerk list read", reads.ClerkTypes(startUtc, endUtc));
        var grantChartTask = Timed(timer, "Memory grant chart read", reads.GrantChart(startUtc, endUtc));
        /* #4966: the chart's data-start probe starts beside its read and takes the same window, worked out once above. It stays OUT of
           the join below, so a probe that throws costs the chart's note (DataStartAnswerAsync catches it at the banner step) and not
           the chart's rows. */
        var pressureDataStartTask = Timed(timer, "Memory pressure data start read", reads.PressureDataStart(startUtc, endUtc));
        var pressureTask = Timed(timer, "Memory pressure events read", reads.Pressure(startUtc, endUtc));

        /* #5022: a join that throws skips the banner step below, so the probe would go unawaited. The helper watches it then, and a probe
           that fails later is a warning and not an unobserved-exception Error. */
        await LoadParts.SettleAsync(AwaitReadWatchingProbeAsync(
            Task.WhenAll(latestTask, trendTask, grantTrendTask, clerkTypesTask, grantChartTask, pressureTask), pressureDataStartTask, "Memory Pressure Events"));

        /* The six are done, and this method reads the store twice more below — the clerk chart and the
           whole Plan Cache sub-tab, which declares its own fan-out. Release here or those inherit this
           width and the nested one multiplies against a contention count that no longer exists. */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Memory");
        var latest = parts.Answered(latestTask, "Memory summary read") ? latestTask.Result : null;
        ClientStep(timer, "Memory summary build", () => RenderMemorySummary(latest));
        /* One chart draws both trends: the one that answered is drawn and the card names the other. A failed memory trend without grants leaves nothing to draw. */
        var grants = parts.Answered(grantTrendTask, "Memory grant trend read") ? grantTrendTask.Result : null;
        var grantsAlone = !trendTask.IsCompletedSuccessfully && grants is { Count: > 0 };
        var trend = parts.Answered(trendTask, "Memory trend read", grantsAlone ? [] : [MemoryChart]) ? trendTask.Result : null;
        if (trend is not null || grantsAlone)
        {
            ClientStep(timer, "Memory chart draw", () => RenderMemoryChart(trend, grants, startUtc, endUtc));
        }

        NoteFailedTrend();

        if (parts.Answered(grantChartTask, "Memory grant chart read", MemoryGrantSizingChart, MemoryGrantActivityChart))
        {
            ClientStep(timer, "Memory grant charts draw", () => RenderMemoryGrantCharts(grantChartTask.Result, startUtc, endUtc));
        }

        var pressure = parts.Answered(pressureTask, "Memory pressure events read", MemoryPressureEventsChart, MemoryPressureEventsTruncationBanner)
            ? pressureTask.Result : null;
        if (pressure is not null)
        {
            ClientStep(timer, "Memory pressure events chart draw", () => RenderMemoryPressureEventsChart(pressure, startUtc, endUtc));
            await ShowMemoryPressureEventsDataStartAsync(MemoryPressureEventsTruncationBanner, pressureDataStartTask, startUtc, pressure);
            var notesTask = ShowPressureNotesAsync(pressure, startUtc, endUtc, timer);
            await LoadParts.SettleAsync(notesTask);
            parts.Answered(notesTask, "Memory pressure events note read");
        }

        var clerksListed = parts.Answered(clerkTypesTask, "Memory clerk list read", MemoryClerksChart);
        if (clerksListed)
        {
            ClientStep(timer, "Memory clerk picker build", () => PopulateMemoryClerkPicker(clerkTypesTask.Result));
        }
        else
        {
            _memoryClerksPickerGen++; // a picker redraw still under way does not draw over the mark
            ShowNoMemoryClerkTotals();
        }

        /* #11847: the clerk chart (one read, from the picker just built), the Plan Cache sub-tab (under Memory, matching the Dashboard's
           Memory > Plan Cache) and the Resource Semaphore sub-tab (#6388) take nothing from each other, so their six reads start together
           and the tail costs its slowest read, not their sum. The clerk chart's read is created inside a scope of its own that names
           all six; the two sub-tabs name them as their own width plus the reads beside them. WhenAll awaits all three, so a failed one
           leaves no other unobserved. */
        var clerksChartTask = Task.CompletedTask;
        if (clerksListed)
        {
            using (ViewerReadFanOut.Of(6))
            {
                clerksChartTask = UpdateMemoryClerksChartFromPickerAsync(timer);
            }
        }

        /* Each of the three marks what its own failed reads feed. */
        var planCacheTask = LoadPlanCacheAsync(timer, readsBeside: 3);
        var semaphoreTask = LoadResourceSemaphoreAsync(timer, readsBeside: 4);
        await LoadParts.SettleAsync(Task.WhenAll(clerksChartTask, planCacheTask, semaphoreTask));
        parts.Answered(planCacheTask, "Plan Cache read");
        parts.Answered(semaphoreTask, "Resource Semaphore read");
        parts.Finish();

        void NoteFailedTrend()
        {
            var (failed, read) = grantsAlone ? ((Task)trendTask, "Memory trend read") : (grantTrendTask, "Memory grant trend read");
            var noted = !failed.IsCompletedSuccessfully && (trend is not null || grantsAlone);
            ViewerChartCards.SetSubtitle(MemoryChart,
                noted ? ViewerRefreshFailure.PlainText("Memory", read) : null,
                noted ? ViewerRefreshFailure.PlainText("Memory", read, failure: failed.Exception?.InnerException, hasRange: true) : null);
        }
    }

    private void ShowNoMemoryClerkTotals()
    {
        MemoryClerksTotalText.Text = "--";
        MemoryClerksTopText.Text = "--";
    }

    /// <summary>#9112: the Memory tab's store reads, its nested Plan Cache and Resource Semaphore sub-tabs' included, so a test can hand the tab
    /// reads that take a known time. The product uses the data service's.</summary>
    internal sealed record MemoryTabReads(
        Func<Task<MemoryStatsRow?>> Latest,
        Func<DateTime, DateTime, Task<List<MemoryTrendPoint>>> Trend,
        Func<DateTime, DateTime, Task<List<MemoryGrantTrendPoint>>> GrantTrend,
        Func<DateTime, DateTime, Task<List<string>>> ClerkTypes,
        Func<DateTime, DateTime, Task<List<MemoryGrantChartPoint>>> GrantChart,
        Func<DateTime, DateTime, Task<DateTime?>> PressureDataStart,
        Func<DateTime, DateTime, Task<List<MemoryPressureEventRow>>> Pressure,
        Func<List<string>, DateTime, DateTime, Task<Dictionary<string, List<MemoryClerkTrendPoint>>>> ClerkTrends,
        Func<DateTime, DateTime, Task<List<PlanCacheTrendPoint>>> PlanCacheTrend,
        Func<DateTime, DateTime, Task<List<PlanCacheGroupRow>>> PlanCacheByType,
        Func<DateTime, DateTime, Task<PlanCacheSummary>> PlanCacheSummary,
        Func<DateTime, DateTime, Task<List<MemoryGrantWindowRow>>> SemaphoreWindow,
        Func<DateTime, DateTime, Task<List<ResourceSemaphoreRow>>> SemaphoreLatest,
        Func<DateTime, DateTime, Task<(string Text, Visibility Visibility)>>? PressureGap = null,
        Func<DateTime, DateTime, Task<string?>>? PressureWatched = null);

    /// <summary>A test's stand-in for the Memory tab's reads; null in the product.</summary>
    internal MemoryTabReads? MemoryReadsOverride { get; set; }

    private MemoryTabReads MemoryReads => MemoryReadsOverride ?? new MemoryTabReads(
        () => _dataService.GetLatestMemoryStatsAsync(_server.ServerId),
        (startUtc, endUtc) => _dataService.GetMemoryTrendAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetMemoryGrantTrendAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetDistinctMemoryClerkTypesAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetMemoryGrantChartDataAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetMemoryPressureEventsDataStartAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetMemoryPressureEventsAsync(_server.ServerId, startUtc, endUtc),
        (types, startUtc, endUtc) => _dataService.GetMemoryClerkTrendsByTypesAsync(_server.ServerId, types, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetPlanCacheTrendAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetPlanCacheByTypeAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetPlanCacheSummaryAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetResourceSemaphoreWindowAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetResourceSemaphoreLatestAsync(_server.ServerId, startUtc, endUtc));

    /// <summary>The Overview summary strip — Lite's <c>UpdateMemorySummary</c> verbatim.</summary>
    private void RenderMemorySummary(MemoryStatsRow? stats)
    {
        /* On an Azure SQL Database the first two figures are the database's memory limit and the room left under it, not the
           host's RAM, so they are named that way (the same words the FinOps utilization card uses). The names follow the
           registry's edition (_server.EngineEdition), the value the page-file and memory-state lines below read, so one panel
           never names a figure one way and shows its neighbor the other. */
        PhysicalMemoryLabel.Text = ServerHardwareScope.MemoryTabTotalLabel(_server.EngineEdition);
        AvailablePhysicalMemoryLabel.Text = ServerHardwareScope.MemoryTabAvailableLabel(_server.EngineEdition);

        if (stats == null)
        {
            PhysicalMemoryText.Text = "--";
            AvailablePhysicalMemoryText.Text = "--";
            TotalServerMemoryText.Text = "--";
            TargetServerMemoryText.Text = "--";
            BufferPoolText.Text = "--";
            PlanCacheText.Text = "--";
            TotalPageFileText.Text = "--";
            AvailablePageFileText.Text = "--";
            MemoryStateText.Text = "--";
            SqlMemoryModelText.Text = "--";
            MemoryCollectedText.Text = HistoryTime.SnapshotCollected(null, "--");
            return;
        }

        PhysicalMemoryText.Text = FormatMb(stats.TotalPhysicalMemoryMb);
        AvailablePhysicalMemoryText.Text = FormatMb(stats.AvailablePhysicalMemoryMb);
        TotalServerMemoryText.Text = FormatMb(stats.TotalServerMemoryMb);
        TargetServerMemoryText.Text = FormatMb(stats.TargetServerMemoryMb);
        BufferPoolText.Text = FormatMb(stats.BufferPoolMb);
        PlanCacheText.Text = FormatMb(stats.PlanCacheMb);
        TotalPageFileText.Text = PageFileText(stats.TotalPageFileMb, _server.EngineEdition);
        AvailablePageFileText.Text = PageFileText(stats.AvailablePageFileMb, _server.EngineEdition);
        MemoryStateText.Text = SystemMemoryStateText(stats.SystemMemoryState, _server.EngineEdition);
        SqlMemoryModelText.Text = MemoryModelText(stats.SqlMemoryModel);
        /* #4966: the strip draws the newest snapshot of the whole store, not the chart window below it, so it says when that
           snapshot was collected. */
        MemoryCollectedText.Text = HistoryTime.SnapshotCollected(stats.CollectionTime, "--");
    }

    private static string FormatMb(double mb)
    {
        return mb >= 1024 ? $"{mb / 1024:F1} GB" : $"{mb:F0} MB";
    }

    /// <summary>
    /// A Memory Overview page-file figure. On an Azure SQL Database the collector has no page-file source and stores 0 in
    /// both columns, which is an unknown and not a size, so the figure reads n/a there.
    /// </summary>
    internal static string PageFileText(double pageFileMb, int engineEdition) =>
        engineEdition == ServerHardwareScope.AzureSqlDatabaseEngineEdition ? ServerHardwareScope.NotApplicable : FormatMb(pageFileMb);

    /// <summary>
    /// The Memory Overview's memory state. On an Azure SQL Database the collector stores the constant "Available", which is
    /// not a reading, so the state reads n/a there.
    /// </summary>
    internal static string SystemMemoryStateText(string storedState, int engineEdition) =>
        engineEdition == ServerHardwareScope.AzureSqlDatabaseEngineEdition ? ServerHardwareScope.NotApplicable
            : string.IsNullOrWhiteSpace(storedState) ? "--" : storedState;

    /// <summary>
    /// The Memory Overview's memory model. On an Azure SQL Database the collector stores "N/A", which shows as n/a.
    /// </summary>
    internal static string? MemoryModelText(string? model) =>
        string.IsNullOrWhiteSpace(model) ? "--"
            : string.Equals(model, "N/A", StringComparison.OrdinalIgnoreCase) ? ServerHardwareScope.NotApplicable : model;

    /// <summary>
    /// The Overview memory trend (Lite's <c>UpdateMemoryChart</c>): Total Server Memory, Target Memory (dashed), Buffer Pool
    /// and the Memory Grants overlay, in GB. The grant overlay draws a flat zero line when no grant data exists.
    /// </summary>
    private void RenderMemoryChart(List<MemoryTrendPoint>? data, List<MemoryGrantTrendPoint>? grantData, DateTime startUtc, DateTime endUtc)
    {
        ClearChart(MemoryChart);
        _memoryHover?.Clear();
        ApplyTheme(MemoryChart);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data is { Count: 0 })
        {
            MemoryChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            MemoryChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(MemoryChart);
            MemoryChart.Refresh();
            return;
        }

        double[] times = [], totalMem = [], targetMem = [], bufferPool = [], planCache = [], grantMb = [];
        if (data is not null)
        {
            times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
            totalMem = data.Select(d => d.TotalServerMemoryMb / 1024.0).ToArray();
            targetMem = data.Select(d => d.TargetServerMemoryMb / 1024.0).ToArray();
            bufferPool = data.Select(d => d.BufferPoolMb / 1024.0).ToArray();
            planCache = data.Select(d => d.PlanCacheMb / 1024.0).ToArray();

            var totalPlot = MemoryChart.Plot.Add.TimeSeries(times, totalMem);
            totalPlot.LegendText = "Total Server Memory";
            totalPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TotalServerMemory"));
            ChartStyle.StyleScatter(totalPlot);
            _memoryHover?.Add(totalPlot, "Total Server Memory");

            var targetPlot = MemoryChart.Plot.Add.TimeSeries(times, targetMem);
            targetPlot.LegendText = "Target Memory";
            targetPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TargetMemory"));
            ChartStyle.StyleScatter(targetPlot);
            targetPlot.LineStyle.Pattern = ScottPlot.LinePattern.Dashed;
            _memoryHover?.Add(targetPlot, "Target Memory");

            var bpPlot = MemoryChart.Plot.Add.TimeSeries(times, bufferPool);
            bpPlot.LegendText = "Buffer Pool";
            bpPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("BufferPool"));
            ChartStyle.StyleScatter(bpPlot);
            _memoryHover?.Add(bpPlot, "Buffer Pool");

            var planCachePlot = MemoryChart.Plot.Add.TimeSeries(times, planCache);
            planCachePlot.LegendText = "Plan Cache";
            planCachePlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("PlanCache"));
            ChartStyle.StyleScatter(planCachePlot);
            _memoryHover?.Add(planCachePlot, "Plan Cache");
        }

        /* Memory grants trend line: a zero line when the read found no grants, no line when it failed. */
        if (grantData is not null)
        {
            var noGrants = grantData.Count == 0;
            var grantTimes = noGrants ? [times.First(), times.Last()] : grantData.Select(d => d.CollectionTime.ToOADate()).ToArray();
            grantMb = noGrants ? [0.0, 0.0] : grantData.Select(d => d.TotalGrantedMb / 1024.0).ToArray();

            var grantPlot = MemoryChart.Plot.Add.TimeSeries(grantTimes, grantMb);
            grantPlot.LegendText = "Memory Grants";
            grantPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("MemoryGrants"));
            ChartStyle.StyleScatter(grantPlot);
            if (noGrants) PerformanceMonitor.Ui.ChartAxisStart.Baseline(grantPlot);
            _memoryHover?.Add(grantPlot, "Memory Grants");
        }

        MemoryChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        MemoryChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(MemoryChart);
        MemoryChart.Plot.YLabel("GB");

        var maxVal = MemoryOverviewYMax(totalMem, targetMem, bufferPool, planCache, grantMb);
        SetChartYLimitsWithLegendPadding(MemoryChart, 0, maxVal);

        ShowChartLegend(MemoryChart);
        MemoryChart.Refresh();
    }

    /// <summary>
    /// The top of the Memory Overview's data range (Lite's <c>MemoryOverviewYMax</c>): the largest sample across every series
    /// the chart draws. Target Memory is the engine's ceiling and moves with the host's free memory when no max server memory
    /// cap is set, so it can sit well above Total, and a grant spike can do the same. With nothing plotted the top is 0,
    /// which the shared helper widens to a visible band.
    /// </summary>
    internal static double MemoryOverviewYMax(params double[][] series)
    {
        double max = 0;
        foreach (var values in series)
        {
            if (values.Length == 0) continue;
            var seriesMax = values.Max();
            if (seriesMax > max) max = seriesMax;
        }
        return max;
    }

    /// <summary>
    /// The Memory Grants sub-tab's sizing and activity charts (Lite's <c>UpdateMemoryGrantCharts</c>), per resource pool,
    /// each pool and metric on a cycling <c>SeriesColors</c> color.
    /// </summary>
    private void RenderMemoryGrantCharts(List<MemoryGrantChartPoint> data, DateTime startUtc, DateTime endUtc)
    {
        ClearChart(MemoryGrantSizingChart);
        ClearChart(MemoryGrantActivityChart);
        _memoryGrantSizingHover?.Clear();
        _memoryGrantActivityHover?.Clear();
        ApplyTheme(MemoryGrantSizingChart);
        ApplyTheme(MemoryGrantActivityChart);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data.Count == 0)
        {
            RefreshEmptyChart(MemoryGrantSizingChart, "Memory Grant Sizing", "");
            RefreshEmptyChart(MemoryGrantActivityChart, "Memory Grant Activity", "");
            return;
        }

        var poolIds = data.Select(d => d.PoolId).Distinct().OrderBy(p => p).ToList();
        int colorIndex = 0;

        /* Chart 1: Memory Grant Sizing — Available, Granted, Used MB per pool, plus the workspace-memory
           ceiling (Target / Max Target MB) as dashed lines so the granted-vs-ceiling headroom is visible
           (the resource-semaphore signal the Dashboard's get_resource_semaphore exposes). IsCeiling marks
           the two dashed ceiling series. */
        double sizingMax = 0;
        var sizingMetrics = new (string Name, Func<MemoryGrantChartPoint, double> Selector, bool IsCeiling)[]
        {
            ("Available MB", d => d.AvailableMemoryMb, false),
            ("Granted MB", d => d.GrantedMemoryMb, false),
            ("Used MB", d => d.UsedMemoryMb, false),
            ("Target MB", d => d.TargetMemoryMb, true),
            ("Max Target MB", d => d.MaxTargetMemoryMb, true)
        };

        foreach (var poolId in poolIds)
        {
            var poolData = data.Where(d => d.PoolId == poolId).OrderBy(d => d.CollectionTime).ToList();
            var times = poolData.Select(d => d.CollectionTime.ToOADate()).ToArray();

            foreach (var metric in sizingMetrics)
            {
                var values = poolData.Select(d => metric.Selector(d)).ToArray();
                var plot = MemoryGrantSizingChart.Plot.Add.TimeSeries(times, values);
                var label = $"{ResourceGovernorPools.Name(poolId)}: {metric.Name}";
                plot.LegendText = label;
                plot.Color = ScottPlot.Color.FromHex(SeriesColors[colorIndex % SeriesColors.Length]);
                ChartStyle.StyleScatter(plot);
                /* Ceiling lines dashed so they read as a limit, not another measured series (mirrors the
                   Memory Overview chart's dashed Target Memory line). */
                if (metric.IsCeiling) plot.LineStyle.Pattern = ScottPlot.LinePattern.Dashed;
                _memoryGrantSizingHover?.Add(plot, label);
                if (values.Length > 0) sizingMax = Math.Max(sizingMax, values.Max());
                colorIndex++;
            }
        }

        MemoryGrantSizingChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        MemoryGrantSizingChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryGrantSizingChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(MemoryGrantSizingChart);
        MemoryGrantSizingChart.Plot.YLabel("MB");
        SetChartYLimitsWithLegendPadding(MemoryGrantSizingChart, 0, sizingMax > 0 ? sizingMax : 100);
        ShowChartLegend(MemoryGrantSizingChart);
        MemoryGrantSizingChart.Refresh();

        /* Chart 2: Memory Grant Activity — Grantees, Waiters, Timeouts, Forced per pool */
        double activityMax = 0;
        colorIndex = 0;
        var activityMetrics = new (string Name, Func<MemoryGrantChartPoint, double> Selector)[]
        {
            ("Grantees", d => d.GranteeCount),
            ("Waiters", d => d.WaiterCount),
            ("Timeouts", d => d.TimeoutErrorCountDelta),
            ("Forced Grants", d => d.ForcedGrantCountDelta)
        };

        foreach (var poolId in poolIds)
        {
            var poolData = data.Where(d => d.PoolId == poolId).OrderBy(d => d.CollectionTime).ToList();
            var times = poolData.Select(d => d.CollectionTime.ToOADate()).ToArray();

            foreach (var metric in activityMetrics)
            {
                var values = poolData.Select(d => metric.Selector(d)).ToArray();
                var plot = MemoryGrantActivityChart.Plot.Add.TimeSeries(times, values);
                var label = $"{ResourceGovernorPools.Name(poolId)}: {metric.Name}";
                plot.LegendText = label;
                plot.Color = ScottPlot.Color.FromHex(SeriesColors[colorIndex % SeriesColors.Length]);
                ChartStyle.StyleScatter(plot);
                _memoryGrantActivityHover?.Add(plot, label);
                if (values.Length > 0) activityMax = Math.Max(activityMax, values.Max());
                colorIndex++;
            }
        }

        MemoryGrantActivityChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        MemoryGrantActivityChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryGrantActivityChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(MemoryGrantActivityChart);
        MemoryGrantActivityChart.Plot.YLabel("count");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(MemoryGrantActivityChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(MemoryGrantActivityChart, 0, activityMax > 0 ? activityMax : 10);
        ShowChartLegend(MemoryGrantActivityChart);
        MemoryGrantActivityChart.Refresh();
    }

    /// <summary>
    /// The Memory Pressure Events chart (Lite's <c>UpdateMemoryPressureEventsChart</c>): hour-bucketed stacked bars of SQL Server
    /// (process) vs OS (system) events, stacked by severity (medium = indicator 2, severe = indicator ≥ 3). The bins and bar
    /// geometry are <see cref="MemoryPressureBars"/>, shared with Lite. Bars and bounds are the UTC instant (see the class
    /// remarks on pressure sample_time).
    /// </summary>
    private void RenderMemoryPressureEventsChart(List<MemoryPressureEventRow> data, DateTime startUtc, DateTime endUtc)
    {
        _pressureRowsShown = data;
        ClearChart(MemoryPressureEventsChart);
        _memoryPressureEventsHover?.Clear();
        ApplyTheme(MemoryPressureEventsChart);

        /* #4966: the window is the load's, worked out once for the read, the probe, this axis and the banner. */
        double xMin = startUtc.ToOADate();
        double xMax = endUtc.ToOADate();

        var pressureRows = PressureRowsDrawn(data);

        /* Settled before the bars are placed, because an hour's slot is its part of the axis (#13512). */
        var axisStart = ChartAxisStart.XStartWith(xMin, xMax, ServerDataStartUtc, pressureRows.Count > 0 ? pressureRows[0].SampleTime : null);

        bool hasData = false;
        int maxBarCount = 0;

        if (pressureRows.Count > 0)
        {
            /* #8109: binned on the display zone's hour, where the ticks are; each hour's two stacks sit inside the part of that hour the axis shows (#13512). */
            var hours = MemoryPressureBars.Place(
                pressureRows.Select(d => (d.SampleTime, d.MemoryIndicatorsProcess, d.MemoryIndicatorsSystem)),
                ViewerTimeHelper.CurrentDisplayZone(),
                DateTime.FromOADate(axisStart),
                endUtc);
            var hoverTimes = MemoryPressureBars.HourByPosition(hours);

            var sqlMediumColor = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("SqlPressureMedium"));
            var sqlSevereColor = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("SqlPressureSevere"));
            var osMediumColor = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("OsPressureMedium"));
            var osSevereColor = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("OsPressureSevere"));

            var sqlMediumBars = new List<ScottPlot.Bar>();
            var sqlSevereBars = new List<ScottPlot.Bar>();
            var osMediumBars = new List<ScottPlot.Bar>();
            var osSevereBars = new List<ScottPlot.Bar>();

            foreach (var h in hours)
            {
                int sqlMedium = h.SqlMedium;
                int sqlSevere = h.SqlSevere;
                int osMedium = h.OsMedium;
                int osSevere = h.OsSevere;
                double sqlX = h.SqlStackPosition;
                double osX = h.OsStackPosition;
                double barSize = h.BarSize;

                if (sqlMedium > 0)
                    sqlMediumBars.Add(new ScottPlot.Bar { Position = sqlX, ValueBase = 0, Value = sqlMedium, Size = barSize, FillColor = sqlMediumColor, LineWidth = 0 });
                if (sqlSevere > 0)
                    sqlSevereBars.Add(new ScottPlot.Bar { Position = sqlX, ValueBase = sqlMedium, Value = sqlMedium + sqlSevere, Size = barSize, FillColor = sqlSevereColor, LineWidth = 0 });
                if (osMedium > 0)
                    osMediumBars.Add(new ScottPlot.Bar { Position = osX, ValueBase = 0, Value = osMedium, Size = barSize, FillColor = osMediumColor, LineWidth = 0 });
                if (osSevere > 0)
                    osSevereBars.Add(new ScottPlot.Bar { Position = osX, ValueBase = osMedium, Value = osMedium + osSevere, Size = barSize, FillColor = osSevereColor, LineWidth = 0 });

                int sqlTotal = sqlMedium + sqlSevere;
                int osTotal = osMedium + osSevere;
                if (sqlTotal > maxBarCount) maxBarCount = sqlTotal;
                if (osTotal > maxBarCount) maxBarCount = osTotal;
            }

            if (sqlMediumBars.Count > 0 || sqlSevereBars.Count > 0 || osMediumBars.Count > 0 || osSevereBars.Count > 0)
            {
                hasData = true;

                if (sqlMediumBars.Count > 0)
                {
                    var bp = MemoryPressureEventsChart.Plot.Add.Bars(sqlMediumBars);
                    bp.LegendText = "SQL Server (medium)";
                    _memoryPressureEventsHover?.Add(bp, "SQL Server (medium)", hoverTimes);
                }
                if (sqlSevereBars.Count > 0)
                {
                    var bp = MemoryPressureEventsChart.Plot.Add.Bars(sqlSevereBars);
                    bp.LegendText = "SQL Server (severe)";
                    _memoryPressureEventsHover?.Add(bp, "SQL Server (severe)", hoverTimes);
                }
                if (osMediumBars.Count > 0)
                {
                    var bp = MemoryPressureEventsChart.Plot.Add.Bars(osMediumBars);
                    bp.LegendText = "Operating System (medium)";
                    _memoryPressureEventsHover?.Add(bp, "Operating System (medium)", hoverTimes);
                }
                if (osSevereBars.Count > 0)
                {
                    var bp = MemoryPressureEventsChart.Plot.Add.Bars(osSevereBars);
                    bp.LegendText = "Operating System (severe)";
                    _memoryPressureEventsHover?.Add(bp, "Operating System (severe)", hoverTimes);
                }
            }
        }

        MemoryPressureEventsChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        MemoryPressureEventsChart.Plot.Axes.SetLimitsX(axisStart, xMax);
        ReapplyAxisColors(MemoryPressureEventsChart);
        MemoryPressureEventsChart.Plot.YLabel("events/hour");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(MemoryPressureEventsChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(MemoryPressureEventsChart, 0, Math.Max(maxBarCount, 5));

        if (hasData)
        {
            ShowChartLegend(MemoryPressureEventsChart);
        }

        /* #14216: ShowPressureNotesAsync words an empty chart once it knows whether the range was watched. An empty chart keeps its words until then. */
        var keepsWords = pressureRows.Count == 0
            && (MemoryPressureEventsNoDataMessage.Visibility == Visibility.Visible
                || MemoryPressureEventsChart.Parent is ChartPanel { IsEmpty: true }
                || EmptyState.IsShown(MemoryPressureEventsChart));
        if (!keepsWords)
        {
            ChartPanel.ShowUnwatched(MemoryPressureEventsChart, null);
            EmptyState.Show(MemoryPressureEventsChart, false);
            EmptyState.ShowLoading(MemoryPressureEventsChart, pressureRows.Count == 0);
        }

        MemoryPressureEventsChart.Refresh();
    }

    /// <summary>
    /// The samples the pressure chart draws, oldest first: only those where SQL Server reported actual pressure (an indicator of
    /// 2 or more, matching sp_pressuredetector). The "Showing since" note takes its events from here, so it never names a
    /// sample the chart leaves out.
    /// </summary>
    internal static List<MemoryPressureEventRow> PressureRowsDrawn(IEnumerable<MemoryPressureEventRow> data) =>
        data
            .Where(d => d.MemoryIndicatorsProcess >= 2 || d.MemoryIndicatorsSystem >= 2)
            .OrderBy(d => d.SampleTime)
            /* #7691: a server with several memory nodes stores one record per node for the same event, so an event is one
               (second, notification) whatever the node count; the grid still lists every row. */
            .GroupBy(d => (d.SampleTime.Ticks / TimeSpan.TicksPerSecond, d.MemoryNotification))
            .Select(g => g.First())
            .ToList();

    /// <summary>
    /// Raises or hides the "Showing since" banner of the Memory Pressure Events chart (#4966): bars appear only where pressure was
    /// recorded, so missing data reads as no pressure. It names the earlier of the probe's coverage start and the
    /// earliest event drawn (<see cref="PressureRowsDrawn"/>), because a first collection stores the ring buffer's
    /// history.
    /// </summary>
    /// <param name="banner">The chart's banner.</param>
    /// <param name="probe">The chart's data-start probe, started beside its read.</param>
    /// <param name="startUtc">The start of the window the chart drew, the one its read and probe took.</param>
    /// <param name="rows">The rows the read returned.</param>
    internal static Task ShowMemoryPressureEventsDataStartAsync(TextBlock banner, Task<DateTime?> probe, DateTime startUtc, IEnumerable<MemoryPressureEventRow> rows) =>
        ShowEventDataStartAsync(banner, probe, "Memory Pressure Events", startUtc, PressureRowsDrawn(rows).Select(r => (DateTime?)r.SampleTime));

    /// <summary>The rows of the newest pressure chart draw, so a verdict that lands late never words a newer load's chart.</summary>
    private List<MemoryPressureEventRow>? _pressureRowsShown;

    /// <summary>
    /// Words a pressure chart with no bar: the engine gap first, then how much of the range was watched (#13021), else the plain
    /// sentence, also when a note read fails (#14216). A load that a newer one replaced writes nothing.
    /// </summary>
    private async Task ShowPressureNotesAsync(List<MemoryPressureEventRow> rows, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var scope = ViewerReadScope.Current;
        bool IsNewest() => !scope.IsCancellationRequested && ReferenceEquals(rows, _pressureRowsShown);
        var isEmpty = PressureRowsDrawn(rows).Count == 0;
        string? unwatched = null;
        try
        {
            var (gap, gapVisibility) = await Timed(timer, "Memory pressure events engine gap read",
                MemoryReadsOverride?.PressureGap?.Invoke(startUtc, endUtc) ?? EngineGapStateAsync("memory_pressure_events", rows.Count, (startUtc, endUtc)));
            if (!IsNewest())
            {
                return;
            }

            EmptyState.SetMessage(MemoryPressureEventsNoDataMessage, gap);
            MemoryPressureEventsNoDataMessage.Visibility = gapVisibility;
            if (isEmpty && gapVisibility != Visibility.Visible)
            {
                unwatched = await Timed(timer, "Memory pressure watched range read",
                    MemoryReadsOverride?.PressureWatched?.Invoke(startUtc, endUtc) ?? UnwatchedSentenceAsync("memory_pressure_events", startUtc, endUtc));
            }
        }
        finally
        {
            if (isEmpty && IsNewest())
            {
                if (unwatched is null)
                {
                    ChartPanel.ShowUnwatched(MemoryPressureEventsChart, null);
                    /* The sentence gives way to a visible engine gap message in the same cell. */
                    EmptyState.Show(MemoryPressureEventsChart, true, MemoryPressureBars.EmptyText(rows.Count), clearOfBaseline: true);
                }
                else
                {
                    ChartPanel.ShowUnwatched(MemoryPressureEventsChart, unwatched);
                    MemoryPressureEventsTruncationBanner.Visibility = Visibility.Collapsed;
                }
            }
        }
    }

    /* ========== Memory Clerks Picker (mirrors ViewerServerTab.Perfmon.cs) ========== */

    private void PopulateMemoryClerkPicker(List<string> clerkTypes)
    {
        var previouslySelected = new HashSet<string>(_memoryClerkItems.Where(i => i.IsSelected).Select(i => i.DisplayName));
        var topClerks = previouslySelected.Count == 0 ? new HashSet<string>(clerkTypes.Take(5)) : null;
        _memoryClerksBySize = clerkTypes;
        _memoryClerkItems = clerkTypes.Select(c => new SelectableItem
        {
            DisplayName = c,
            IsSelected = previouslySelected.Contains(c) || (topClerks != null && topClerks.Contains(c))
        }).ToList();
        _memoryClerkRefresh?.Invalidate();
        RefreshMemoryClerkListOrder();
    }

    private void RefreshMemoryClerkListOrder()
    {
        if (_memoryClerkItems == null) return;
        _memoryClerkItems = _memoryClerkItems
            .OrderByDescending(x => x.IsSelected)
            .ThenBy(x => x.DisplayName)
            .ToList();
        ApplyMemoryClerkFilter();
        UpdateMemoryClerkCount();
    }

    private void UpdateMemoryClerkCount()
    {
        if (_memoryClerkItems == null || MemoryClerkCountText == null) return;
        int count = _memoryClerkItems.Count(x => x.IsSelected);
        MemoryClerkCountText.Text = PickerLimits.CountText(count, PickerLimits.MemoryClerks);
    }

    private void ApplyMemoryClerkFilter()
    {
        var search = MemoryClerkSearchBox?.Text?.Trim() ?? "";
        MemoryClerksList.ItemsSource = null;
        if (string.IsNullOrEmpty(search))
            MemoryClerksList.ItemsSource = _memoryClerkItems;
        else
            MemoryClerksList.ItemsSource = _memoryClerkItems.Where(i => i.DisplayName.Contains(search, StringComparison.OrdinalIgnoreCase)).ToList();
    }

    private void MemoryClerkSearch_TextChanged(object sender, TextChangedEventArgs e) => ApplyMemoryClerkFilter();

    private void MemoryClerkSelectTop_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingMemoryClerkSelection = true;
        var topClerks = new HashSet<string>(_memoryClerksBySize.Take(5));
        foreach (var item in _memoryClerkItems)
        {
            item.IsSelected = topClerks.Contains(item.DisplayName);
        }
        _isUpdatingMemoryClerkSelection = false;
        _memoryClerkRefresh?.Invalidate();
        RefreshMemoryClerkListOrder();
        _ = UpdateMemoryClerksChartFromPickerAsync();
    }

    private void MemoryClerkClearAll_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingMemoryClerkSelection = true;
        var visible = (MemoryClerksList.ItemsSource as IEnumerable<SelectableItem>)?.ToList() ?? _memoryClerkItems;
        foreach (var item in visible) item.IsSelected = false;
        _isUpdatingMemoryClerkSelection = false;
        _memoryClerkRefresh?.Invalidate();
        RefreshMemoryClerkListOrder();
        _ = UpdateMemoryClerksChartFromPickerAsync();
    }

    private PickerRefreshCoalescer? _memoryClerkRefresh;

    /* The checkbox is INSIDE this list, so the re-order cannot run in its toggle event (WPF: "Cannot modify
       the Visual children ... a tree walk is in progress"); one deferred refresh covers a burst of toggles. */
    private void MemoryClerk_CheckChanged(object sender, RoutedEventArgs e)
    {
        if (_isUpdatingMemoryClerkSelection) return;
        if (sender is CheckBox { IsChecked: true, DataContext: SelectableItem ticked } box
            && PickerLimits.Refuses(_memoryClerkItems.Count(i => i.IsSelected && i != ticked), PickerLimits.MemoryClerks))
        {
            box.IsChecked = false;
            return;
        }
        (_memoryClerkRefresh ??= new PickerRefreshCoalescer(
            a => Dispatcher.BeginInvoke(a, System.Windows.Threading.DispatcherPriority.Background),
            () =>
            {
                RefreshMemoryClerkListOrder();
                _ = UpdateMemoryClerksChartFromPickerAsync();
            },
            // A regenerated container's first Checked must not start another refresh: skip when the
            // selection is what the last pass applied.
            () => PickerRefreshCoalescer.SignatureOf(_memoryClerkItems.Where(i => i.IsSelected).Select(i => i.DisplayName)))).Request();
    }

    /// <summary>
    /// Redraws the Memory Clerks chart from the picker selection (Lite's <c>UpdateMemoryClerksChartFromPickerAsync</c>): the
    /// batched trend for the selected clerks, plus the non-buffer-pool total and top-clerk summary. The generation guard
    /// discards a stale run when the selection changes mid-query.
    /// </summary>
    private async Task UpdateMemoryClerksChartFromPickerAsync(ViewerLoadTimer? timer = null)
    {
        var gen = ++_memoryClerksPickerGen;
        try
        {
            var selected = PickerLimits.Drawn(_memoryClerkItems.Where(i => i.IsSelected), i => i.DisplayName, _memoryClerksBySize, PickerLimits.MemoryClerks);

            ClearChart(MemoryClerksChart);
            ApplyTheme(MemoryClerksChart);
            _memoryClerksHover?.Clear();

            var (startUtc, endUtc) = GetWindowUtc();
            double xMin = startUtc.ToOADate();
            double xMax = endUtc.ToOADate();

            if (selected.Count == 0)
            {
                MemoryClerksTotalText.Text = "--";
                MemoryClerksTopText.Text = "--";
                RefreshEmptyChart(MemoryClerksChart, "Memory Clerks", "MB");
                return;
            }

            double globalMax = 0;
            double nonBpTotal = 0;
            string topNonBpClerk = "";
            double topNonBpMb = 0;

            // Batched fetch: one query for all selected clerk types (was an N+1 query-per-clerk loop).
            var trendsByType = await Timed(timer, "Memory clerk trend read",
                MemoryReads.ClerkTrends(selected.Select(s => s.DisplayName).ToList(), startUtc, endUtc));
            if (gen != _memoryClerksPickerGen) return;

            if (!selected.Any(s => trendsByType.TryGetValue(s.DisplayName, out var points) && points.Count > 0))
            {
                MemoryClerksTotalText.Text = "--";
                MemoryClerksTopText.Text = "--";
                RefreshEmptyChart(MemoryClerksChart, "Memory Clerks", "MB");
                return;
            }

            ClientStep(timer, "Memory clerks chart draw", () =>
            {
                for (int i = 0; i < selected.Count; i++)
                {
                    if (!trendsByType.TryGetValue(selected[i].DisplayName, out var trend) || trend.Count == 0) continue;

                    var times = trend.Select(t => t.CollectionTime.ToOADate()).ToArray();
                    var values = trend.Select(t => t.MemoryMb).ToArray();

                    var plot = MemoryClerksChart.Plot.Add.TimeSeries(times, values);
                    plot.LegendText = selected[i].DisplayName;
                    plot.Color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
                    ChartStyle.StyleScatter(plot);
                    _memoryClerksHover?.Add(plot, selected[i].DisplayName);

                    if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());

                    /* Summary: use latest value, exclude buffer pool */
                    var latestMb = values.Last();
                    if (!selected[i].DisplayName.Contains("BUFFERPOOL", StringComparison.OrdinalIgnoreCase))
                    {
                        nonBpTotal += latestMb;
                        if (latestMb > topNonBpMb)
                        {
                            topNonBpMb = latestMb;
                            topNonBpClerk = selected[i].DisplayName;
                        }
                    }
                }

                MemoryClerksChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
                MemoryClerksChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryClerksChart.Plot, xMin, xMax), xMax);
                ReapplyAxisColors(MemoryClerksChart);
                MemoryClerksChart.Plot.YLabel("MB");
                SetChartYLimitsWithLegendPadding(MemoryClerksChart, 0, globalMax > 0 ? globalMax : 100);
                ShowChartLegend(MemoryClerksChart);
                MemoryClerksChart.Refresh();

                /* Update summary panel */
                MemoryClerksTotalText.Text = nonBpTotal >= 1024 ? $"{nonBpTotal / 1024:F1} GB" : $"{nonBpTotal:N0} MB";
                if (!string.IsNullOrEmpty(topNonBpClerk))
                {
                    var name = topNonBpClerk;
                    if (name.StartsWith("MEMORYCLERK_", StringComparison.OrdinalIgnoreCase))
                        name = name.Substring(12);
                    MemoryClerksTopText.Text = topNonBpMb >= 1024 ? $"{name} ({topNonBpMb / 1024:F1} GB)" : $"{name} ({topNonBpMb:N0} MB)";
                }
                else
                {
                    MemoryClerksTopText.Text = "--";
                }
            });
        }
        catch (Exception ex)
        {
            /* The chart was cleared above, so a failed read reaches the status line, as a slicer's does; a superseded run says nothing. */
            var status = PickerChartReadFailure.StatusText("memory-clerks", ex, gen, _memoryClerksPickerGen);
            if (status is not null && !ViewerReadScope.Current.IsCancellationRequested)
            {
                ShowNoMemoryClerkTotals();
                MarkNotLoaded(MemoryClerksChart, NotLoadedText("Memory Clerks", "Memory clerk trend read", ex));
                if (timer is not null)
                {
                    _partialFailureText ??= ViewerRefreshFailure.Report(
                        $"{_server.DisplayName}: Memory Clerks", "Memory clerk trend read", timer.FailedRead(ex)?.Ms ?? 0, ex, hasRange: true);
                }

                StatusChanged?.Invoke(status);
            }
        }
    }

    /// <summary>
    /// Tears down the five Memory hover helpers so the tooltip popups and chart handlers don't outlive a closed server tab.
    /// Called from the tab's single Dispose path in ViewerServerTab.Charts.cs.
    /// </summary>
    public void DisposeMemoryHelpers()
    {
        _memoryHover?.Dispose();
        _memoryClerksHover?.Dispose();
        _memoryGrantSizingHover?.Dispose();
        _memoryGrantActivityHover?.Dispose();
        _memoryPressureEventsHover?.Dispose();
    }
}
