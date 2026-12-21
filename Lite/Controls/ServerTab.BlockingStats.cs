/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows.Controls;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The Blocking Stats sub-tab: the blocking and deadlock SEVERITY companion to the count-only Trends sub-tab. A 2x2 chart grid
/// and a window summary strip, computed on the fly from rows Lite already keeps. Blocking severity uses the same
/// <c>blocked_process_reports</c> rows as the count trend, with the identical <c>v_dmv_blocking_snapshots</c> fallback so the
/// two reconcile. Deadlock severity is parsed from <c>deadlock_graph_xml</c> over the same window as the deadlock count.
/// Total is split from per-incident Max/Avg so the aggregate does not swamp the per-incident axis. Uses the shared chart idiom
/// (<see cref="ChartStyle"/>, <see cref="ChartHoverHelper"/>, <see cref="ChartPalette"/>, UTC X with display-zone ticks).
/// </summary>
public partial class ServerTab : UserControl
{
    private ChartHoverHelper? _blockingDurationHover;
    private ChartHoverHelper? _blockingTotalDurationHover;
    private ChartHoverHelper? _deadlockWaitHover;
    private ChartHoverHelper? _deadlockTotalWaitHover;

    /// <summary>Applies the shared chrome + hover to the four Blocking Stats charts up front (constructor),
    /// so they don't flash white before the sub-tab's first load — matching the Blocking trend charts.</summary>
    private void InitializeBlockingStatsCharts()
    {
        ApplyTheme(BlockingDurationChart);
        BlockingDurationChart.Refresh();
        ApplyTheme(BlockingTotalDurationChart);
        BlockingTotalDurationChart.Refresh();
        ApplyTheme(DeadlockWaitChart);
        DeadlockWaitChart.Refresh();
        ApplyTheme(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Refresh();

        _blockingDurationHover = new ChartHoverHelper(BlockingDurationChart, "ms", displayZone: GetPickerZone);
        _blockingTotalDurationHover = new ChartHoverHelper(BlockingTotalDurationChart, "ms", displayZone: GetPickerZone);
        _deadlockWaitHover = new ChartHoverHelper(DeadlockWaitChart, "ms", displayZone: GetPickerZone);
        _deadlockTotalWaitHover = new ChartHoverHelper(DeadlockTotalWaitChart, "ms", displayZone: GetPickerZone);
    }

    /// <summary>
    /// Max and Avg block duration (ms) per minute, the per-incident severity signal. Total duration is on its own chart
    /// (<see cref="UpdateBlockingTotalDurationChart"/>) because its magnitude dwarfs these.
    /// </summary>
    internal void UpdateBlockingDurationChart(List<BlockingDurationStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(BlockingDurationChart);
        ApplyTheme(BlockingDurationChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _blockingDurationHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(BlockingDurationChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Max Block Duration";
            zeroLine.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
            zeroLine.MarkerSize = 0;
            BlockingDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            BlockingDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(BlockingDurationChart);
            BlockingDurationChart.Plot.YLabel("ms");
            SetCardSourceNote(BlockingDurationChart, null);
            SetChartYLimitsWithLegendPadding(BlockingDurationChart, 0, 1);
            ShowChartLegend(BlockingDurationChart);
            BlockingDurationChart.Refresh();
            return;
        }

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var maxValues = PadEnds(ordered.Select(d => (double)d.MaxDurationMs).ToArray(), 0, 0);
        var avgValues = PadEnds(ordered.Select(d => d.AvgDurationMs).ToArray(), 0, 0);

        var maxPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingDurationChart.Plot.Add.TimeSeries(times, maxValues), times[1]);
        maxPlot.LegendText = "Max Block Duration";
        maxPlot.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
        ChartStyle.StyleScatter(maxPlot);
        _blockingDurationHover?.Add(maxPlot, "Max Block Duration");

        var avgPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingDurationChart.Plot.Add.TimeSeries(times, avgValues), times[1]);
        avgPlot.LegendText = "Avg Block Duration";
        avgPlot.Color = ScottPlot.Color.FromHex(SeriesColors[1]);
        ChartStyle.StyleScatter(avgPlot);
        _blockingDurationHover?.Add(avgPlot, "Avg Block Duration");

        double globalMax = maxValues.Length > 0 ? maxValues.Max() : 0;

        BlockingDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        BlockingDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingDurationChart);
        BlockingDurationChart.Plot.YLabel("ms");
        SetCardSourceNote(BlockingDurationChart, data.Select(d => d.Source));
        SetChartYLimitsWithLegendPadding(BlockingDurationChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(BlockingDurationChart);
        BlockingDurationChart.Refresh();
    }

    /// <summary>
    /// Total block duration (ms) per minute, the sum of every block's wait time in the bucket. Its own chart and axis so its
    /// magnitude does not swamp the per-incident Max/Avg chart.
    /// </summary>
    internal void UpdateBlockingTotalDurationChart(List<BlockingDurationStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(BlockingTotalDurationChart);
        ApplyTheme(BlockingTotalDurationChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _blockingTotalDurationHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(BlockingTotalDurationChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Total Block Duration";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
            zeroLine.MarkerSize = 0;
            BlockingTotalDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            BlockingTotalDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTotalDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(BlockingTotalDurationChart);
            BlockingTotalDurationChart.Plot.YLabel("ms");
            SetCardSourceNote(BlockingTotalDurationChart, null);
            SetChartYLimitsWithLegendPadding(BlockingTotalDurationChart, 0, 1);
            ShowChartLegend(BlockingTotalDurationChart);
            BlockingTotalDurationChart.Refresh();
            return;
        }

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var totals = PadEnds(ordered.Select(d => (double)d.TotalDurationMs).ToArray(), 0, 0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingTotalDurationChart.Plot.Add.TimeSeries(times, totals), times[1]);
        plot.LegendText = "Total Block Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
        ChartStyle.StyleScatter(plot);
        _blockingTotalDurationHover?.Add(plot, "Total Block Duration");

        double globalMax = totals.Length > 0 ? totals.Max() : 0;

        BlockingTotalDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        BlockingTotalDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTotalDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingTotalDurationChart);
        BlockingTotalDurationChart.Plot.YLabel("ms");
        SetCardSourceNote(BlockingTotalDurationChart, data.Select(d => d.Source));
        SetChartYLimitsWithLegendPadding(BlockingTotalDurationChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(BlockingTotalDurationChart);
        BlockingTotalDurationChart.Refresh();
    }

    /// <summary>
    /// Max and Avg deadlock wait (ms) per minute, how long the deadlocked processes waited before the monitor broke the cycle.
    /// The deadlock analog of <see cref="UpdateBlockingDurationChart"/>. Total is on <see cref="UpdateDeadlockTotalWaitChart"/>.
    /// </summary>
    private void UpdateDeadlockWaitChart(List<DeadlockSeverityStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(DeadlockWaitChart);
        ApplyTheme(DeadlockWaitChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _deadlockWaitHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(DeadlockWaitChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Max Deadlock Wait";
            zeroLine.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
            zeroLine.MarkerSize = 0;
            DeadlockWaitChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            DeadlockWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(DeadlockWaitChart);
            DeadlockWaitChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(DeadlockWaitChart, 0, 1);
            ShowChartLegend(DeadlockWaitChart);
            DeadlockWaitChart.Refresh();
            return;
        }

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var maxValues = PadEnds(ordered.Select(d => (double)d.MaxWaitMs).ToArray(), 0, 0);
        var avgValues = PadEnds(ordered.Select(d => d.AvgWaitMs).ToArray(), 0, 0);

        var maxPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockWaitChart.Plot.Add.TimeSeries(times, maxValues), times[1]);
        maxPlot.LegendText = "Max Deadlock Wait";
        maxPlot.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
        ChartStyle.StyleScatter(maxPlot);
        _deadlockWaitHover?.Add(maxPlot, "Max Deadlock Wait");

        var avgPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockWaitChart.Plot.Add.TimeSeries(times, avgValues), times[1]);
        avgPlot.LegendText = "Avg Deadlock Wait";
        avgPlot.Color = ScottPlot.Color.FromHex(SeriesColors[1]);
        ChartStyle.StyleScatter(avgPlot);
        _deadlockWaitHover?.Add(avgPlot, "Avg Deadlock Wait");

        double globalMax = maxValues.Length > 0 ? maxValues.Max() : 0;

        DeadlockWaitChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        DeadlockWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockWaitChart);
        DeadlockWaitChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(DeadlockWaitChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(DeadlockWaitChart);
        DeadlockWaitChart.Refresh();
    }

    /// <summary>
    /// Total deadlock wait (ms) per minute, the sum of every deadlocked process's wait in the bucket. Its own chart so its
    /// magnitude does not swamp the Max/Avg chart. Analog of <see cref="UpdateBlockingTotalDurationChart"/>.
    /// </summary>
    private void UpdateDeadlockTotalWaitChart(List<DeadlockSeverityStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(DeadlockTotalWaitChart);
        ApplyTheme(DeadlockTotalWaitChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _deadlockTotalWaitHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(DeadlockTotalWaitChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Total Deadlock Wait";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
            zeroLine.MarkerSize = 0;
            DeadlockTotalWaitChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            DeadlockTotalWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTotalWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(DeadlockTotalWaitChart);
            DeadlockTotalWaitChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(DeadlockTotalWaitChart, 0, 1);
            ShowChartLegend(DeadlockTotalWaitChart);
            DeadlockTotalWaitChart.Refresh();
            return;
        }

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var totals = PadEnds(ordered.Select(d => (double)d.TotalWaitMs).ToArray(), 0, 0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockTotalWaitChart.Plot.Add.TimeSeries(times, totals), times[1]);
        plot.LegendText = "Total Deadlock Wait";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
        ChartStyle.StyleScatter(plot);
        _deadlockTotalWaitHover?.Add(plot, "Total Deadlock Wait");

        double globalMax = totals.Length > 0 ? totals.Max() : 0;

        DeadlockTotalWaitChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        DeadlockTotalWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTotalWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(DeadlockTotalWaitChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Refresh();
    }

    /// <summary>
    /// Window-rollup summary strip for the Blocking Stats sub-tab. The average block duration is EVENT-weighted (total / events),
    /// not a mean of the per-minute averages. Victim count and total deadlock wait are parsed from <c>deadlock_graph_xml</c>
    /// over the same deadlock window as the count, so they reconcile.
    /// </summary>
    private void UpdateBlockingStatsSummary(
        List<BlockingDurationStatsPoint> stats,
        List<TrendPoint> deadlocks,
        List<DeadlockSeverityStatsPoint> deadlockSeverity)
    {
        long totalEvents = stats.Sum(s => (long)s.EventCount);
        long totalDuration = stats.Sum(s => s.TotalDurationMs);
        long maxDuration = stats.Count > 0 ? stats.Max(s => s.MaxDurationMs) : 0;
        long totalDeadlocks = deadlocks.Sum(d => (long)d.Count);
        long avgDuration = totalEvents > 0 ? (long)Math.Round((double)totalDuration / totalEvents) : 0;
        long totalVictims = deadlockSeverity.Sum(d => (long)d.VictimCount);
        long totalDeadlockWait = deadlockSeverity.Sum(d => d.TotalWaitMs);

        BlockingStatsEventCountText.Text = totalEvents.ToString("N0");
        BlockingStatsTotalDurationText.Text = totalEvents > 0 ? FormatWaitTime(totalDuration) : "--";
        BlockingStatsMaxDurationText.Text = totalEvents > 0 ? FormatWaitTime(maxDuration) : "--";
        BlockingStatsAvgDurationText.Text = totalEvents > 0 ? FormatWaitTime(avgDuration) : "--";
        BlockingStatsDeadlockCountText.Text = totalDeadlocks.ToString("N0");
        BlockingStatsDeadlockVictimsText.Text = totalVictims.ToString("N0");
        BlockingStatsDeadlockWaitText.Text = totalDeadlocks > 0 ? FormatWaitTime(totalDeadlockWait) : "--";
    }

    /// <summary>The Blocking Stats charts' X-axis window as UTC instants (#4766): the custom from/to range
    /// when set, else the last <paramref name="hoursBack"/> real hours ending now,
    /// matching the Blocking trend charts.</summary>
    private (DateTime rangeStart, DateTime rangeEnd) StatsChartRange(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        if (fromDate.HasValue && toDate.HasValue)
            return (fromDate.Value, toDate.Value);

        return GetChartWindow(hoursBack, null, null);
    }

    /// <summary>
    /// Prepends <paramref name="lead"/> and appends <paramref name="trail"/> so a sparse connected-scatter series spans the whole
    /// window and all four Blocking Stats charts align. Pass rangeStart/rangeEnd for times and 0/0 for values.
    /// </summary>
    private static double[] PadEnds(double[] values, double lead, double trail)
    {
        var result = new double[values.Length + 2];
        result[0] = lead;
        Array.Copy(values, 0, result, 1, values.Length);
        result[^1] = trail;
        return result;
    }

    /// <summary>Lite's blocking wait-time rendering: &lt; 1000 ms as "N ms", else "N.N sec" (mirrors
    /// <see cref="BlockedProcessReportRow.WaitTimeFormatted"/> so the strip matches the grid).</summary>
    private static string FormatWaitTime(long waitTimeMs)
        => waitTimeMs < 1000 ? $"{waitTimeMs} ms" : $"{waitTimeMs / 1000.0:F1} sec";

    /// <summary>Tears down the Blocking Stats chart hover helpers; called from the single DisposeChartHelpers().</summary>
    public void DisposeBlockingStatsHelpers()
    {
        _blockingDurationHover?.Dispose();
        _blockingTotalDurationHover?.Dispose();
        _deadlockWaitHover?.Dispose();
        _deadlockTotalWaitHover?.Dispose();
    }
}
