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
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The CPU and tempdb inner-tab charts, copied from Lite's <c>ServerTab.Charts.cs</c>
/// (<c>UpdateCpuChart</c> and the three <c>UpdateTempDb*Chart</c> bodies) with the data layer rewired
/// to <see cref="ViewerDataService"/> Postgres reads. The only render-body change is the time axis:
/// where Lite shifts by its per-server <c>UtcOffsetMinutes</c> (CPU plots the raw server-local
/// sample_time directly), the viewer plots each naive-UTC instant itself as X (#4766) and draws the tick,
/// hover and crosshair labels in <see cref="ViewerTimeHelper.CurrentDisplayZone"/>, the frame the shell's
/// Overview charts use too; <see cref="ViewerTimeHelper.ForDisplay"/> is for text (grids, captions,
/// tooltips), never for a chart's X. The hover tooltips are kept, and Lite's per-chart "Show Active Queries at
/// This Time" drill-down IS now ported (the right-click menu is wired in <c>ViewerServerTab.DrillDown.cs</c>;
/// Lite's ContextMenuHelper save/export chrome remains Lite-only). Chart chrome/legend/line polish flow
/// through the shared <see cref="ChartStyle"/>
/// / <see cref="ChartPalette"/> and the <c>ViewerServerTab.ChartHelpers.cs</c> bridge, exactly as in
/// Lite.
/// </summary>
public partial class ViewerServerTab : IDisposable
{
    private ChartHoverHelper? _cpuHover;
    private ChartHoverHelper? _tempDbHover;
    private ChartHoverHelper? _tempDbSizeHover;
    private ChartHoverHelper? _tempDbFileIoHover;

    /* Cycling palette sourced from the shared ChartPalette so the per-file tempdb I/O series cycle the
       SAME colors in the same order as Lite and Dashboard (mirrors Lite's ServerTab.SeriesColors). */
    private static readonly string[] SeriesColors = ChartPalette.CyclingPalette.ToArray();

    /// <summary>
    /// Applies the shared chrome to the CPU/tempdb charts and wires their hover tooltips. Called from
    /// the constructor after <c>InitializeComponent</c>; the theme is applied up front so the charts
    /// don't flash white before their tab's first load, matching Lite's ServerTab.
    /// </summary>
    private void InitializeCpuTempDbCharts()
    {
        ApplyTheme(CpuChart);
        CpuChart.Refresh();
        ApplyTheme(TempDbChart);
        TempDbChart.Refresh();
        ApplyTheme(TempDbSizeChart);
        TempDbSizeChart.Refresh();
        ApplyTheme(TempDbFileIoChart);
        TempDbFileIoChart.Refresh();

        /* Hover tooltips with Lite's per-chart units ("%", "MB", "MB", "ms"). */
        _cpuHover = new ChartHoverHelper(CpuChart, "%", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _tempDbHover = new ChartHoverHelper(TempDbChart, "MB", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _tempDbSizeHover = new ChartHoverHelper(TempDbSizeChart, "MB", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _tempDbFileIoHover = new ChartHoverHelper(TempDbFileIoChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>Tears down the hover helpers (unhooks their chart event handlers). Called from
    /// MainWindow when the server tab closes.</summary>
    public void Dispose()
    {
        /* #8367: let go of the window too, or a tab closed on its own stays reachable from the window's Closed list, and with it
           every chart and grid it holds, until the window closes. Unhooking inside HostWindow_Closed is safe: the invocation
           list is a snapshot. */
        if (_hostWindow is not null)
        {
            _hostWindow.Closed -= HostWindow_Closed;
            _hostWindow = null;
        }

        /* Stop the toolbar's auto-refresh timer so a closed tab's timer can't fire against a torn-down UI. */
        if (_autoRefreshTimer != null)
        {
            _autoRefreshTimer.Stop();
            _autoRefreshTimer.Tick -= OnAutoRefreshTick;
        }

        _cpuHover?.Dispose();
        _tempDbHover?.Dispose();
        _tempDbSizeHover?.Dispose();
        _tempDbFileIoHover?.Dispose();
        /* Each partial owns its own hover fields; the single Dispose() forwards to their teardowns
           so the whole tab tears down through one path. */
        /* #8898: the static theme event holds this tab until it lets go. */
        ThemeManager.ThemeChanged -= OnThemeChanged;
        DisposeChartHelpers();
        DisposeMemoryHelpers();
        DisposePlanCacheHelpers();
        DisposeCpuSchedulerHelpers();
        DisposeLatchSpinlockHelpers();
        DisposeSessionStatsHelpers();
        DisposeFileIoHelpers();
        DisposeBlockingHelpers();
        DisposePerfmonHelpers();
        DisposeCollectionHealthHelpers();
        DisposeQueriesTabHelpers();
        DisposePlanHelpers();
        DisposeSystemHealthChartHelpers();
    }

    /// <summary>
    /// #8898: a chart takes the theme in its own draw method, so a theme change (a Settings pick, its live preview, or the revert on
    /// Close) left every chart on an open tab in the old theme until its next load. Mirrors Lite's <c>ServerTab.OnThemeChanged</c>: applies
    /// the theme to every chart the tab owns, refreshes it, and reapplies the Overview lanes' theme. The charts are the tab's
    /// <c>WpfPlot</c> fields (one per chart in the XAML) and the PostgreSQL trend charts, which are built in code and held in a dictionary.
    /// Subscribed in the constructor and released in <see cref="Dispose"/>, not on Unloaded: a tab control unloads a tab it switches away
    /// from, and a handler dropped there would stop following the theme after the first switch.
    /// </summary>
    private void OnThemeChanged(string _)
    {
        foreach (var field in GetType().GetFields(System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance))
        {
            if (field.GetValue(this) is ScottPlot.WPF.WpfPlot chart)
            {
                ChartStyle.Restyle(chart); // #9109: colours only, the load's axis limits and ticks stay
                chart.Refresh();
            }
        }

        foreach (var (chart, _) in _pgTrendCharts.Values)
        {
            ChartStyle.Restyle(chart);
            chart.Refresh();
        }

        OverviewLanes.ReapplyTheme();
    }

    /// <summary>#9112: the CPU tab's three store reads, so a test can hand the tab reads that take a known time. The product uses the data service's.</summary>
    internal sealed record CpuTabReads(
        Func<DateTime, DateTime, Task<List<CpuUtilizationSample>>> Utilization,
        Func<DateTime, DateTime, Task<List<CpuSchedulerTrendPoint>>> SchedulerTrend,
        Func<DateTime, DateTime, Task<CpuSchedulerSnapshot?>> SchedulerSnapshot);

    /// <summary>A test's stand-in for the CPU tab's reads; null in the product.</summary>
    internal CpuTabReads? CpuReadsOverride { get; set; }

    private CpuTabReads CpuReads => CpuReadsOverride ?? new CpuTabReads(
        (startUtc, endUtc) => _dataService.GetCpuUtilizationAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetCpuSchedulerTrendAsync(_server.ServerId, startUtc, endUtc),
        (startUtc, endUtc) => _dataService.GetCpuSchedulerSnapshotAsync(_server.ServerId, startUtc, endUtc));

    /// <summary>Loads the CPU tab: raw per-sample CPU utilization over the window. #9112: each read is named on the load's clock and the
    /// draw is a named client step, so a slow CPU refresh says which one it was instead of logging the reads as client work.</summary>
    private async Task LoadCpuAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        /* #11847: the utilization read and the CPU Scheduler sub-tab's two reads take nothing from each other, so all three start
           together and the tab costs its slowest read, not their sum. Three reads are in flight: the scope names that for this
           read's deadline and is released before the scheduler declares its own width (which counts the utilization read too). */
        Task<List<CpuUtilizationSample>> samplesTask;
        using (ViewerReadFanOut.Of(3))
        {
            samplesTask = Timed(timer, "CPU read", CpuReads.Utilization(startUtc, endUtc));
        }

        /* The CPU tab is a sub-TabControl (CPU Utilization + CPU Scheduler); load the scheduler sub-tab in
           the same pass — the CPU tab's full-refresh branch, mirroring the Memory tab's all-sub-tabs load. */
        var schedulerTask = LoadCpuSchedulerAsync(timer);

        /* The chart draws when its own read returns and the scheduler draws in its own loader. WhenAll awaits both, so a failed read
           does not leave the other task unobserved (with the store down both fail, and an unobserved one logs as an Error, #5022). */
        await Task.WhenAll(DrawCpuChartAsync(), schedulerTask);

        async Task DrawCpuChartAsync()
        {
            var samples = await samplesTask;
            /* The read is start-only server-side; bound the end for a custom range so a window that ends in
               the past doesn't trail to the newest sample. sample_time is de-skewed to naive UTC (matching endUtc). */
            if (IsCustomRange)
            {
                samples = samples.Where(s => s.SampleTime <= endUtc).ToList();
            }
            ClientStep(timer, "CPU chart draw", () => RenderCpuChart(samples, startUtc, endUtc));
        }
    }

    /// <summary>Loads the tempdb tab: usage/size trend and per-file I/O latency, read concurrently.</summary>
    private async Task LoadTempDbAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        /* Both reads run concurrently — NpgsqlDataSource pools a connection for each. */
        using var readFanOut = ViewerReadFanOut.Of(3);
        /* #9112: every read is named on the load's clock, and the draws are named client steps. */
        var trendTask = Timed(timer, "TempDB trend read", _dataService.GetTempDbTrendAsync(_server.ServerId, startUtc, endUtc));
        var fileIoTask = Timed(timer, "TempDB file I/O read", _dataService.GetTempDbFileIoTrendAsync(_server.ServerId, startUtc, endUtc));
        /* #8881: who holds the oldest open tempdb log transaction as of the chart's newest collection. */
        var holderTask = Timed(timer, "TempDB log holder read", _dataService.GetNewestTempDbLogHolderAsync(_server.ServerId, startUtc, endUtc));
        var trend = await trendTask;
        var fileIo = await fileIoTask;
        var holder = await holderTask;

        /* Both reads are bucketed (#4234/#4349) and already windowed server-side on endUtc; no client-side
           post-filter is needed for a custom range. */
        ClientStep(timer, "TempDB usage chart draw", () =>
        {
            RenderTempDbUsageChart(trend, startUtc, endUtc);
            ViewerChartCards.SetSubtitle(TempDbChart, TempDbLogHolderLine.Build(holder, includeLogin: true));
        });
        ClientStep(timer, "TempDB size chart draw", () => RenderTempDbSizeChart(trend, startUtc, endUtc));
        ClientStep(timer, "TempDB file I/O chart draw", () => RenderTempDbFileIoChart(fileIo, startUtc, endUtc));

        /* #6861: a refused tempdb_stats leaves the trend empty, and the note says why in the MCP's words, without its closing paragraph for an MCP client. The file I/O chart
           reads file_io_stats, so it neither feeds nor clears the note. */
        await Timed(timer, "TempDB engine gap read", ShowEngineGapAsync(TempDbNoDataMessage, "tempdb_stats", trend.Count));

        (TempDbFileIoNoDataMessage.Text, TempDbFileIoNoDataMessage.Visibility) =
            TempDbFileIoGapState(_server.DisplayName, _server.EngineEdition, fileIo.Count);
    }

    /// <summary>The line under the CPU chart when no sample carries other-process CPU (#7682).</summary>
    internal const string CpuHostUnknownNote = "This server cannot report host CPU (SQL Server on Linux before 2025 CU1), so only SQL Server CPU is drawn.";

    internal void RenderCpuChart(List<CpuUtilizationSample> data, DateTime startUtc, DateTime endUtc)
    {
        ClearChart(CpuChart);
        _cpuHover?.Clear();
        ApplyTheme(CpuChart);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data.Count == 0)
        {
            CpuChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            CpuChart.Plot.Axes.SetLimitsX(ChartXStart(CpuChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(CpuChart);
            CpuChart.Refresh();
            return;
        }

        /* sample_time is the monitored server's LOCAL wall clock in the store, so GetCpuUtilizationAsync
           de-skews it to naive UTC in SQL (#1262); the chart then plots that instant as X, like every other
           Darling chart, and draws it in ViewerTimeHelper.CurrentDisplayZone. (The SQL de-skew — recovering
           the offset from the collection batch — is a data correction independent of the Server/Local/UTC
           display mode, which only decides how the instant is labelled; Lite instead shifts the raw
           server-local sample_time by its per-server ServerTimeHelper offset.) */
        var times = data.Select(d => d.SampleTime.ToOADate()).ToArray();
        var sqlCpu = data.Select(d => (double)d.SqlServerCpu).ToArray();
        var otherCpu = data.Select(d => d.OtherProcessCpu ?? double.NaN).ToArray();
        /* #7682: SQL Server on Linux before 2025 CU1 cannot report host CPU, so the store holds NULL for other-process
           CPU. A flat line at 0 would claim the host is idle; draw the SQL line alone and say why under the chart. */
        var hostCpuKnown = data.Any(d => d.OtherProcessCpu.HasValue);

        var sqlPlot = CpuChart.Plot.Add.TimeSeries(times, sqlCpu);
        sqlPlot.LegendText = "SQL Server";
        sqlPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("SqlCpu"));
        ChartStyle.StyleScatter(sqlPlot);
        _cpuHover?.Add(sqlPlot, "SQL Server");

        if (hostCpuKnown)
        {
            var otherPlot = CpuChart.Plot.Add.TimeSeries(times, otherCpu);
            otherPlot.LegendText = "Other";
            otherPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("OtherCpu"));
            ChartStyle.StyleScatter(otherPlot);
            _cpuHover?.Add(otherPlot, "Other");
        }

        CpuChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        CpuChart.Plot.Axes.SetLimitsX(ChartXStart(CpuChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(CpuChart);
        CpuChart.Plot.YLabel("%");
        if (!hostCpuKnown)
        {
            CpuChart.Plot.XLabel(CpuHostUnknownNote);
        }
        CpuChart.Plot.Axes.SetLimitsY(0, 105);

        ShowChartLegend(CpuChart);
        CpuChart.Refresh();
    }

    private void RenderTempDbUsageChart(List<TempDbSample> data, DateTime startUtc, DateTime endUtc)
    {
        ClearChart(TempDbChart);
        _tempDbHover?.Clear();
        ApplyTheme(TempDbChart);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data.Count == 0)
        {
            TempDbChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            TempDbChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(TempDbChart);
            TempDbChart.Refresh();
            return;
        }

        var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var userObj = data.Select(d => d.UserObjectReservedMb).ToArray();
        var internalObj = data.Select(d => d.InternalObjectReservedMb).ToArray();
        var versionStore = data.Select(d => d.VersionStoreReservedMb).ToArray();

        var userPlot = TempDbChart.Plot.Add.TimeSeries(times, userObj);
        userPlot.LegendText = "User Objects";
        userPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("UserObjects"));
        ChartStyle.StyleScatter(userPlot);
        _tempDbHover?.Add(userPlot, "User Objects");

        var internalPlot = TempDbChart.Plot.Add.TimeSeries(times, internalObj);
        internalPlot.LegendText = "Internal Objects";
        internalPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("InternalObjects"));
        ChartStyle.StyleScatter(internalPlot);
        _tempDbHover?.Add(internalPlot, "Internal Objects");

        var vsPlot = TempDbChart.Plot.Add.TimeSeries(times, versionStore);
        vsPlot.LegendText = "Version Store";
        vsPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("VersionStore"));
        ChartStyle.StyleScatter(vsPlot);
        _tempDbHover?.Add(vsPlot, "Version Store");

        /* #8881: the tempdb log's used space, drawn only where the store has a reading. A bucket with none is NaN, which the plot leaves as a gap:
           never a zero, which would read as an empty log. */
        var logUsed = TempDbLogSeries.Values(data.Select(d => d.LogUsedMb).ToList());
        if (logUsed is not null)
        {
            var logPlot = TempDbChart.Plot.Add.TimeSeries(times, logUsed);
            logPlot.LegendText = "Log Used";
            logPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TempDbLog"));
            ChartStyle.StyleScatter(logPlot);
            _tempDbHover?.Add(logPlot, "Log Used");
        }

        TempDbChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        TempDbChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(TempDbChart);
        TempDbChart.Plot.YLabel("MB");

        var maxVal = new[] { userObj.Max(), internalObj.Max(), versionStore.Max(), logUsed is null ? 0 : TempDbLogSeries.Max(logUsed) }.Max();
        SetChartYLimitsWithLegendPadding(TempDbChart, 0, maxVal);

        ShowChartLegend(TempDbChart);
        TempDbChart.Refresh();
    }

    // Dedicated chart for tempdb TOTAL allocated size (used + unallocated free space) over time — the
    // growth trend, on its own scale (AutoScaleY) so it doesn't flatten the usage series above. Mirror
    // of Lite's UpdateTempDbSizeChart (single series).
    private void RenderTempDbSizeChart(List<TempDbSample> data, DateTime startUtc, DateTime endUtc)
    {
        ClearChart(TempDbSizeChart);
        ApplyTheme(TempDbSizeChart);
        _tempDbSizeHover?.Clear();

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data.Count == 0)
        {
            TempDbSizeChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            TempDbSizeChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbSizeChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(TempDbSizeChart);
            TempDbSizeChart.Refresh();
            return;
        }

        var sorted = data.OrderBy(d => d.CollectionTime).ToList();
        var times = sorted.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var totals = sorted.Select(d => d.TotalReservedMb + d.UnallocatedMb).ToArray();

        var sizePlot = TempDbSizeChart.Plot.Add.TimeSeries(times, totals);
        sizePlot.LegendText = "Allocated MB";
        sizePlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("UnallocatedTempdb"));
        ChartStyle.StyleScatter(sizePlot);
        _tempDbSizeHover?.Add(sizePlot, "Allocated MB");

        TempDbSizeChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ReapplyAxisColors(TempDbSizeChart);
        TempDbSizeChart.Plot.YLabel("MB");
        TempDbSizeChart.Plot.Axes.AutoScaleY();
        /* A near-flat allocation (the file sizes rarely move) would otherwise fit an axis a hundredth of a megabyte tall. */
        ChartYSpan.ApplyMinimum(TempDbSizeChart.Plot, totals);
        TempDbSizeChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbSizeChart.Plot, rangeStart, rangeEnd), rangeEnd);
        /* #8307: the chart group gives every plot the same bottom, so without a legend of its own this chart kept an empty band
           under its time axis the height of its siblings' legends. */
        ShowChartLegend(TempDbSizeChart);
        TempDbSizeChart.Refresh();
    }

    private void RenderTempDbFileIoChart(List<TempDbFileIoSample> data, DateTime startUtc, DateTime endUtc)
    {
        ClearChart(TempDbFileIoChart);
        _tempDbFileIoHover?.Clear();
        ApplyTheme(TempDbFileIoChart);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data.Count == 0)
        {
            TempDbFileIoChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            TempDbFileIoChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbFileIoChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(TempDbFileIoChart);
            TempDbFileIoChart.Refresh();
            return;
        }

        /* One series per tempdb data file (Lite groups on the file-name column). */
        var files = data
            .GroupBy(d => d.FileName)
            .OrderByDescending(g => g.Sum(d => d.AvgReadLatencyMs + d.AvgWriteLatencyMs))
            .Take(12)
            .ToList();

        double maxLatency = 0;
        int colorIdx = 0;

        foreach (var fileGroup in files)
        {
            var points = fileGroup.OrderBy(d => d.CollectionTime).ToList();
            var times = points.Select(d => d.CollectionTime.ToOADate()).ToArray();
            var latency = points.Select(d => d.AvgReadLatencyMs + d.AvgWriteLatencyMs).ToArray();
            var color = ScottPlot.Color.FromHex(SeriesColors[colorIdx % SeriesColors.Length]);
            colorIdx++;

            if (latency.Length > 0)
            {
                var plot = TempDbFileIoChart.Plot.Add.TimeSeries(times, latency);
                plot.LegendText = fileGroup.Key;
                plot.Color = color;
                ChartStyle.StyleScatter(plot);
                _tempDbFileIoHover?.Add(plot, fileGroup.Key);
                maxLatency = Math.Max(maxLatency, latency.Max());
            }
        }

        TempDbFileIoChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        TempDbFileIoChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbFileIoChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(TempDbFileIoChart);
        TempDbFileIoChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(TempDbFileIoChart, 0, maxLatency > 0 ? maxLatency : 10);
        ShowChartLegend(TempDbFileIoChart);
        TempDbFileIoChart.Refresh();
    }
}
