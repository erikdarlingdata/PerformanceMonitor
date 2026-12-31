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
/// The Blocking Stats sub-tab: the blocking and deadlock SEVERITY companion to the count-only Trends sub-tab. Blocking severity uses
/// the same <c>blocked_process_reports</c> rows as the count trend with the same <c>v_dmv_blocking_snapshots</c> fallback, so the two
/// reconcile. Deadlock severity is parsed from <c>deadlock_graph_xml</c> over the deadlock count's window.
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
    internal void UpdateBlockingDurationChart(List<BlockingDurationStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(BlockingDurationChart);
        GivePlotBack(BlockingDurationChart, data.Count > 0);
        ApplyTheme(BlockingDurationChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _blockingDurationHover?.Clear();
        EmptyState.Show(BlockingDurationChart, data.Count == 0, "No blocking durations in this window.", clearOfBaseline: true);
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

        var maxPlot = PerformanceMonitor.Ui.EventSeries.Add(BlockingDurationChart.Plot, data.Select(d => (d.Time, (double)d.MaxDurationMs)), rangeStart, rangeEnd, unwatched, SeriesColors[0], dots: true);
        maxPlot.LegendText = "Max Block Duration";
        _blockingDurationHover?.Add(maxPlot, "Max Block Duration");

        var avgPlot = PerformanceMonitor.Ui.EventSeries.Add(BlockingDurationChart.Plot, data.Select(d => (d.Time, d.AvgDurationMs)), rangeStart, rangeEnd, unwatched, SeriesColors[1], dots: true);
        avgPlot.LegendText = "Avg Block Duration";
        _blockingDurationHover?.Add(avgPlot, "Avg Block Duration");

        double globalMax = data.Max(d => d.MaxDurationMs);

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
    internal void UpdateBlockingTotalDurationChart(List<BlockingDurationStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(BlockingTotalDurationChart);
        GivePlotBack(BlockingTotalDurationChart, data.Count > 0);
        ApplyTheme(BlockingTotalDurationChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _blockingTotalDurationHover?.Clear();
        EmptyState.Show(BlockingTotalDurationChart, data.Count == 0, "No blocking durations in this window.", clearOfBaseline: true);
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

        var plot = PerformanceMonitor.Ui.EventSeries.Add(BlockingTotalDurationChart.Plot, data.Select(d => (d.Time, (double)d.TotalDurationMs)), rangeStart, rangeEnd, unwatched, ChartPalette.SeriesColor("Blocking"), dots: true);
        plot.LegendText = "Total Block Duration";
        _blockingTotalDurationHover?.Add(plot, "Total Block Duration");

        double globalMax = data.Max(d => d.TotalDurationMs);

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
    private void UpdateDeadlockWaitChart(List<DeadlockSeverityStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(DeadlockWaitChart);
        GivePlotBack(DeadlockWaitChart, data.Count > 0);
        ApplyTheme(DeadlockWaitChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _deadlockWaitHover?.Clear();
        EmptyState.Show(DeadlockWaitChart, data.Count == 0, "No deadlock wait times in this window.", clearOfBaseline: true);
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

        var maxPlot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockWaitChart.Plot, data.Select(d => (d.Time, (double)d.MaxWaitMs)), rangeStart, rangeEnd, unwatched, SeriesColors[0], dots: true);
        maxPlot.LegendText = "Max Deadlock Wait";
        _deadlockWaitHover?.Add(maxPlot, "Max Deadlock Wait");

        var avgPlot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockWaitChart.Plot, data.Select(d => (d.Time, d.AvgWaitMs)), rangeStart, rangeEnd, unwatched, SeriesColors[1], dots: true);
        avgPlot.LegendText = "Avg Deadlock Wait";
        _deadlockWaitHover?.Add(avgPlot, "Avg Deadlock Wait");

        double globalMax = data.Max(d => d.MaxWaitMs);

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
    private void UpdateDeadlockTotalWaitChart(List<DeadlockSeverityStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(DeadlockTotalWaitChart);
        GivePlotBack(DeadlockTotalWaitChart, data.Count > 0);
        ApplyTheme(DeadlockTotalWaitChart);

        var (rangeStart, rangeEnd) = StatsChartRange(hoursBack, fromDate, toDate);

        _deadlockTotalWaitHover?.Clear();
        EmptyState.Show(DeadlockTotalWaitChart, data.Count == 0, "No deadlock wait times in this window.", clearOfBaseline: true);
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

        var plot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockTotalWaitChart.Plot, data.Select(d => (d.Time, (double)d.TotalWaitMs)), rangeStart, rangeEnd, unwatched, ChartPalette.SeriesColor("Deadlocks"), dots: true);
        plot.LegendText = "Total Deadlock Wait";
        _deadlockTotalWaitHover?.Add(plot, "Total Deadlock Wait");

        double globalMax = data.Max(d => d.TotalWaitMs);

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
