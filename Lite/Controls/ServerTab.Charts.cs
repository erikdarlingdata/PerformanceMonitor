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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    // Cycling palette sourced from the shared ChartPalette so Lite and Dashboard cycle through the
    // SAME colors in the same order (Lite's old array was reordered, breaking cross-app parity).
    private static readonly string[] SeriesColors = ChartPalette.CyclingPalette.ToArray();

    private void UpdateMemorySummary(MemoryStatsRow? stats)
    {
        /* On an Azure SQL Database the first two figures are the database's memory limit and the room left under it, not the
           host's RAM, so they are named that way (the same words the FinOps utilization card uses). The names follow the tab's
           own edition, the value the page-file and memory-state lines below read (_isAzureSqlDatabase is derived from it), so
           one panel never names a figure one way and shows its neighbor the other. */
        PhysicalMemoryLabel.Text = ServerHardwareScope.MemoryTabTotalLabel(_engineEdition);
        AvailablePhysicalMemoryLabel.Text = ServerHardwareScope.MemoryTabAvailableLabel(_engineEdition);

        /* #4966: the strip draws the newest snapshot of the whole store, so it says when that snapshot was collected. */
        MemoryCollectedText.Text = SnapshotCollectedText(stats?.CollectionTime, GetPickerZone(), "--");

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
            return;
        }

        PhysicalMemoryText.Text = FormatMb(stats.TotalPhysicalMemoryMb);
        AvailablePhysicalMemoryText.Text = FormatMb(stats.AvailablePhysicalMemoryMb);
        TotalServerMemoryText.Text = FormatMb(stats.TotalServerMemoryMb);
        TargetServerMemoryText.Text = FormatMb(stats.TargetServerMemoryMb);
        BufferPoolText.Text = FormatMb(stats.BufferPoolMb);
        PlanCacheText.Text = FormatMb(stats.PlanCacheMb);
        TotalPageFileText.Text = PageFileText(stats.TotalPageFileMb, _isAzureSqlDatabase);
        AvailablePageFileText.Text = PageFileText(stats.AvailablePageFileMb, _isAzureSqlDatabase);
        MemoryStateText.Text = SystemMemoryStateText(stats.SystemMemoryState, _isAzureSqlDatabase);
        SqlMemoryModelText.Text = MemoryModelText(stats.SqlMemoryModel);
    }

    private static string FormatMb(double mb)
    {
        return mb >= 1024 ? $"{mb / 1024:F1} GB" : $"{mb:F0} MB";
    }

    /// <summary>
    /// #4966: the figure at the end of a summary strip that draws the newest snapshot: its collection time in
    /// <paramref name="zone"/>, to the second, or <paramref name="emptyText"/> when there is no snapshot.
    /// </summary>
    internal static string SnapshotCollectedText(DateTime? collectionTimeUtc, TimeZoneInfo zone, string emptyText) =>
        collectionTimeUtc.HasValue ? DisplayZone.Format(collectionTimeUtc.Value, zone, "yyyy-MM-dd HH:mm:ss") : emptyText;

    /// <summary>
    /// A Memory Overview page-file figure. An Azure SQL Database has no page-file source and the collector stores 0, an
    /// unknown and not a size, so it reads n/a there.
    /// </summary>
    internal static string PageFileText(double pageFileMb, bool isAzureSqlDatabase) =>
        isAzureSqlDatabase ? ServerHardwareScope.NotApplicable : FormatMb(pageFileMb);

    /// <summary>
    /// The Memory Overview's memory state. An Azure SQL Database has no memory-state source and the collector stores the
    /// constant "Available", not a reading, so it reads n/a there.
    /// </summary>
    internal static string SystemMemoryStateText(string storedState, bool isAzureSqlDatabase) =>
        isAzureSqlDatabase ? ServerHardwareScope.NotApplicable
            : string.IsNullOrWhiteSpace(storedState) ? "--" : storedState;

    /// <summary>
    /// The Memory Overview's SQL memory model. An Azure SQL Database stores "N/A", shown as n/a like the other figures it cannot read.
    /// </summary>
    internal static string? MemoryModelText(string? model) =>
        string.IsNullOrWhiteSpace(model) ? "--"
            : string.Equals(model, "N/A", StringComparison.OrdinalIgnoreCase) ? ServerHardwareScope.NotApplicable : model;


    /// <summary>
    /// The hover's answer to "does this plotted X have a stored wall time that names two instants?" (#4766), or <c>null</c> when
    /// no row does. It holds each flagged row's X as the hover reads it back (<c>SampleTimeUtc</c> through <c>ToOADate</c> and
    /// <c>FromOADate</c>), so the match is exact.
    /// </summary>
    internal static Func<DateTime, bool>? CpuHoverPlainTimes(IEnumerable<CpuUtilizationRow> rows)
    {
        HashSet<DateTime>? plain = null;
        foreach (var row in rows)
        {
            if (row.SampleTimeNamesTwoInstants)
            {
                plain ??= new HashSet<DateTime>();
                plain.Add(DateTime.FromOADate(row.SampleTimeUtc.ToOADate()));
            }
        }

        return plain == null ? null : plain.Contains;
    }

    /// <summary>The line under the CPU chart when no sample carries other-process CPU (#7682).</summary>
    internal const string CpuHostUnknownNote = "This server cannot report host CPU (SQL Server on Linux before 2025 CU1), so only SQL Server CPU is drawn.";

    private void UpdateCpuChart(List<CpuUtilizationRow> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(CpuChart);
        _cpuHover?.Clear();
        ApplyTheme(CpuChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not an empty plot on the default -10 to 10 axes. */
        if (data.Count == 0) { RefreshEmptyChart(CpuChart, "CPU", ""); return; }

        /* #4766: the CPU read asks for the UTC frame (RefreshCpuAsync), so each point is plotted at its own instant:
           the two readings of a repeated hour are two points, and the ticks and the hover word the instant in the
           display zone. SampleTime is the server's wall clock and is not what a chart plots. */
        var times = data.Select(d => d.SampleTimeUtc.ToOADate()).ToArray();
        var sqlCpu = data.Select(d => (double)d.SqlServerCpu).ToArray();
        var otherCpu = data.Select(d => d.OtherProcessCpu.HasValue ? (double)d.OtherProcessCpu.Value : double.NaN).ToArray();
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

            var totalCpu = data.Select(d => d.TotalCpu.HasValue ? (double)d.TotalCpu.Value : double.NaN).ToArray();
            var totalPlot = CpuChart.Plot.Add.TimeSeries(times, totalCpu);
            totalPlot.LegendText = "Total";
            totalPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TotalCpu"));
            ChartStyle.StyleScatter(totalPlot);
            _cpuHover?.Add(totalPlot, "Total");
        }

        /* A point whose stored wall time names two instants sits at the first of them, so the hover words it
           without the repeated-hour offset (#4766). Set after Clear() emptied it above. */
        if (_cpuHover != null)
        {
            _cpuHover.PlainTimeAt = CpuHoverPlainTimes(data);
        }

        CpuChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        CpuChart.Plot.Axes.SetLimitsX(ChartXStart(CpuChart.Plot, xMin, xMax), xMax);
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

    private void UpdateMemoryChart(List<MemoryTrendPoint> data, List<MemoryTrendPoint>? grantData, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(MemoryChart);
        _memoryHover?.Clear();
        ApplyTheme(MemoryChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not an empty plot on the default -10 to 10 axes. */
        if (data.Count == 0) { RefreshEmptyChart(MemoryChart, "Memory", ""); return; }

        var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var totalMem = data.Select(d => d.TotalServerMemoryMb / 1024.0).ToArray();
        var targetMem = data.Select(d => d.TargetServerMemoryMb / 1024.0).ToArray();
        var bufferPool = data.Select(d => d.BufferPoolMb / 1024.0).ToArray();

        var totalPlot = MemoryChart.Plot.Add.TimeSeries(times, totalMem);
        totalPlot.LegendText = "Total Server Memory";
        totalPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TotalServerMemory"));
        ChartStyle.StyleScatter(totalPlot);
        _memoryHover?.Add(totalPlot, "Total Server Memory");

        var targetPlot = MemoryChart.Plot.Add.TimeSeries(times, targetMem);
        targetPlot.LegendText = "Target Memory";
        targetPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TargetMemory"));
        ChartStyle.StyleScatter(targetPlot);
        targetPlot.LineStyle.Pattern = LinePattern.Dashed;
        _memoryHover?.Add(targetPlot, "Target Memory");

        var bpPlot = MemoryChart.Plot.Add.TimeSeries(times, bufferPool);
        bpPlot.LegendText = "Buffer Pool";
        bpPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("BufferPool"));
        ChartStyle.StyleScatter(bpPlot);
        _memoryHover?.Add(bpPlot, "Buffer Pool");

        var planCache = data.Select(d => d.PlanCacheMb / 1024.0).ToArray();
        var planCachePlot = MemoryChart.Plot.Add.TimeSeries(times, planCache);
        planCachePlot.LegendText = "Plan Cache";
        planCachePlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("PlanCache"));
        ChartStyle.StyleScatter(planCachePlot);
        _memoryHover?.Add(planCachePlot, "Plan Cache");

        /* Memory grants trend line — show zero line when no grant data, and no line when its read failed (null) */
        double[] grantTimes, grantMb;
        if (grantData is null)
        {
            grantTimes = grantMb = [];
        }
        else if (grantData.Count > 0)
        {
            grantTimes = grantData.Select(d => d.CollectionTime.ToOADate()).ToArray();
            grantMb = grantData.Select(d => d.TotalGrantedMb / 1024.0).ToArray();
        }
        else
        {
            grantTimes = new[] { times.First(), times.Last() };
            grantMb = new[] { 0.0, 0.0 };
        }

        if (grantData is not null)
        {
            var grantPlot = MemoryChart.Plot.Add.TimeSeries(grantTimes, grantMb);
            grantPlot.LegendText = "Memory Grants";
            grantPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("MemoryGrants"));
            ChartStyle.StyleScatter(grantPlot);
            _memoryHover?.Add(grantPlot, "Memory Grants");
        }

        MemoryChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        MemoryChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(MemoryChart);
        MemoryChart.Plot.YLabel("GB");

        var maxVal = MemoryOverviewYMax(totalMem, targetMem, bufferPool, planCache, grantMb);
        SetChartYLimitsWithLegendPadding(MemoryChart, 0, maxVal);

        ShowChartLegend(MemoryChart);
        MemoryChart.Refresh();
    }

    /// <summary>
    /// The top of the Memory Overview's data range: the largest sample across Total Server Memory, Target Memory, Buffer Pool
    /// and Memory Grants. Target Memory can sit well above Total (it moves with the host's free memory when no max server memory
    /// is set), and so can a grant spike. Empty series are skipped, and with nothing plotted the top is 0, which the shared
    /// helper widens to a visible band.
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

    private void UpdateMemoryGrantCharts(List<MemoryGrantChartPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(MemoryGrantSizingChart);
        ClearChart(MemoryGrantActivityChart);
        _memoryGrantSizingHover?.Clear();
        _memoryGrantActivityHover?.Clear();
        ApplyTheme(MemoryGrantSizingChart);
        ApplyTheme(MemoryGrantActivityChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not two empty plots on the default -10 to 10 axes. */
        if (data.Count == 0)
        {
            RefreshEmptyChart(MemoryGrantSizingChart, "Memory Grant Sizing", "");
            RefreshEmptyChart(MemoryGrantActivityChart, "Memory Grant Activity", "");
            return;
        }

        var poolIds = data.Select(d => d.PoolId).Distinct().OrderBy(p => p).ToList();
        int colorIndex = 0;

        /* Chart 1: Memory Grant Sizing — Available, Granted, Used MB per pool */
        double sizingMax = 0;
        var sizingMetrics = new (string Name, Func<MemoryGrantChartPoint, double> Selector)[]
        {
            ("Available MB", d => d.AvailableMemoryMb),
            ("Granted MB", d => d.GrantedMemoryMb),
            ("Used MB", d => d.UsedMemoryMb)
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
                _memoryGrantSizingHover?.Add(plot, label);
                if (values.Length > 0) sizingMax = Math.Max(sizingMax, values.Max());
                colorIndex++;
            }
        }

        MemoryGrantSizingChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        MemoryGrantSizingChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryGrantSizingChart.Plot, xMin, xMax), xMax);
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

        MemoryGrantActivityChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        MemoryGrantActivityChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryGrantActivityChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(MemoryGrantActivityChart);
        MemoryGrantActivityChart.Plot.YLabel("count");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(MemoryGrantActivityChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(MemoryGrantActivityChart, 0, activityMax > 0 ? activityMax : 10);
        ShowChartLegend(MemoryGrantActivityChart);
        MemoryGrantActivityChart.Refresh();
    }

    /// <summary>
    /// Stacked bar chart of memory pressure events per hour, split by SQL Server (process) vs
    /// Operating System (system) and stacked by severity (medium=indicator 2, severe=indicator >= 3).
    /// </summary>
    private void UpdateMemoryPressureEventsChart(List<MemoryPressureEventRow> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(MemoryPressureEventsChart);
        _memoryPressureEventsHover?.Clear();
        ApplyTheme(MemoryPressureEventsChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* Only count rows where SQL Server reported actual pressure (indicator >= 2 matches sp_pressuredetector). */
        var pressureRows = MemoryPressureEventCount.OnePerEvent(data
            .Where(d => d.MemoryIndicatorsProcess >= 2 || d.MemoryIndicatorsSystem >= 2)
            .OrderBy(d => d.SampleTime));

        /* Settled before the bars are placed, because an hour's slot is its part of the axis (#13512). */
        var axisStart = ChartAxisStart.XStartWith(xMin, xMax, ServerDataStartUtc, pressureRows.Count > 0 ? pressureRows[0].SampleTime : null);
        var hoverTimes = new Dictionary<double, double>();

        bool hasData = false;
        int maxBarCount = 0;

        if (pressureRows.Count > 0)
        {
            /* #8109: binned on the display zone's hour, where the ticks are; each hour's two stacks sit inside the part of that hour the axis shows (#13512). */
            var hours = MemoryPressureBars.Place(
                pressureRows.Select(d => (d.SampleTime, d.MemoryIndicatorsProcess, d.MemoryIndicatorsSystem)),
                GetPickerZone(),
                DateTime.FromOADate(axisStart),
                rangeEnd);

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
                hoverTimes[sqlX] = h.HoverTime(sqlX);
                hoverTimes[osX] = h.HoverTime(osX);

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

        MemoryPressureEventsChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        MemoryPressureEventsChart.Plot.Axes.SetLimitsX(axisStart, xMax);
        ReapplyAxisColors(MemoryPressureEventsChart);
        MemoryPressureEventsChart.Plot.YLabel("events/hour");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(MemoryPressureEventsChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(MemoryPressureEventsChart, 0, Math.Max(maxBarCount, 5));

        if (hasData)
        {
            ShowChartLegend(MemoryPressureEventsChart);
        }

        MemoryPressureEventsChart.Refresh();
        ShowEngineGap(MemoryPressureEventsNoDataMessage, "memory_pressure_events", pressureRows.Count, keepsOwnEmptyText: true);
        /* #12805: the text stands in the plot's place, as on every other empty card, not over its gridlines. */
        MemoryPressureEventsChart.Visibility = MemoryPressureEventsNoDataMessage.Visibility == System.Windows.Visibility.Visible
            ? System.Windows.Visibility.Hidden
            : System.Windows.Visibility.Visible;
    }

    private void UpdateTempDbChart(List<TempDbRow> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(TempDbChart);
        _tempDbHover?.Clear();
        ApplyTheme(TempDbChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not an empty plot on the default -10 to 10 axes. */
        if (data.Count == 0) { RefreshEmptyChart(TempDbChart, "tempdb", ""); return; }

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

        /* #8881: the tempdb log's used space, drawn only where the store has a reading. A row stored before the log columns, or on an engine
           without the function, is NaN, which ScottPlot leaves as a gap: never a zero, which would read as an empty log. */
        var logUsed = TempDbLogSeries.Values(data.Select(d => d.LogUsedMb).ToList());
        if (logUsed is not null)
        {
            var logPlot = TempDbChart.Plot.Add.TimeSeries(times, logUsed);
            logPlot.LegendText = "Log Used";
            logPlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TempDbLog"));
            ChartStyle.StyleScatter(logPlot);
            _tempDbHover?.Add(logPlot, "Log Used");
        }

        TempDbChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        TempDbChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(TempDbChart);
        TempDbChart.Plot.YLabel("MB");

        var maxVal = new[] { userObj.Max(), internalObj.Max(), versionStore.Max(), logUsed is null ? 0 : TempDbLogSeries.Max(logUsed) }.Max();
        SetChartYLimitsWithLegendPadding(TempDbChart, 0, maxVal);

        ShowChartLegend(TempDbChart);
        TempDbChart.Refresh();
    }

    // Dedicated chart for tempdb TOTAL allocated size (used + unallocated free space) over time — the
    // growth trend, on its own scale so it doesn't flatten the usage series above. Mirror of Dashboard.
    private void UpdateTempDbSizeChart(List<TempDbRow> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(TempDbSizeChart);
        ApplyTheme(TempDbSizeChart);
        _tempDbSizeHover?.Clear();

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not an empty plot on the default -10 to 10 axes. */
        if (data.Count == 0) { RefreshEmptyChart(TempDbSizeChart, "tempdb Size", ""); return; }

        var sorted = data.OrderBy(d => d.CollectionTime).ToList();
        var times = sorted.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var totals = sorted.Select(d => d.TotalReservedMb + d.UnallocatedMb).ToArray();

        var sizePlot = TempDbSizeChart.Plot.Add.TimeSeries(times, totals);
        sizePlot.LegendText = "Allocated MB";
        sizePlot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("UnallocatedTempdb"));
        ChartStyle.StyleScatter(sizePlot);
        _tempDbSizeHover?.Add(sizePlot, "Allocated MB");

        TempDbSizeChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        ReapplyAxisColors(TempDbSizeChart);
        TempDbSizeChart.Plot.YLabel("MB");
        TempDbSizeChart.Plot.Axes.AutoScaleY();
        /* A near-flat allocation (the file sizes rarely move) would otherwise fit an axis a hundredth of a megabyte tall. */
        ChartYSpan.ApplyMinimum(TempDbSizeChart.Plot, totals);
        TempDbSizeChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbSizeChart.Plot, xMin, xMax), xMax);
        /* #8307: the chart group gives every plot the same bottom, so without a legend of its own this chart kept an empty band
           under its time axis the height of its siblings' legends. */
        ShowChartLegend(TempDbSizeChart);
        TempDbSizeChart.Refresh();
    }

    private void UpdateTempDbFileIoChart(List<FileIoTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(TempDbFileIoChart);
        _tempDbFileIoHover?.Clear();
        ApplyTheme(TempDbFileIoChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with nothing to draw (no rows, or no reads and writes) is the one empty look, not an empty plot on the default -10 to 10 axes. */
        if (data.All(d => d.AvgReadLatencyMs is null && d.AvgWriteLatencyMs is null)) { RefreshEmptyChart(TempDbFileIoChart, "tempdb File I/O Latency", ""); return; }

        var files = data
            .GroupBy(d => d.DatabaseName)
            .OrderByDescending(g => g.Sum(d => FileIoChartFiles.ReadPlusWrite(d.AvgReadLatencyMs, d.AvgWriteLatencyMs) ?? 0))
            .Take(12)
            .ToList();

        double maxLatency = 0;
        int colorIdx = 0;

        foreach (var fileGroup in files)
        {
            var (times, latency) = FileIoChartFiles.LatencyLine(fileGroup, d => d.CollectionTime, d => FileIoChartFiles.ReadPlusWrite(d.AvgReadLatencyMs, d.AvgWriteLatencyMs));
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

        TempDbFileIoChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        TempDbFileIoChart.Plot.Axes.SetLimitsX(ChartXStart(TempDbFileIoChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(TempDbFileIoChart);
        TempDbFileIoChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(TempDbFileIoChart, 0, maxLatency > 0 ? maxLatency : 10);
        ShowChartLegend(TempDbFileIoChart);
        TempDbFileIoChart.Refresh();
    }

    private void UpdateFileIoCharts(List<FileIoTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(FileIoReadChart);
        ClearChart(FileIoWriteChart);
        _fileIoReadHover?.Clear();
        _fileIoWriteHover?.Clear();
        ApplyTheme(FileIoReadChart);
        ApplyTheme(FileIoWriteChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not two empty plots on the default -10 to 10 axes. */
        if (data.Count == 0)
        {
            RefreshEmptyChart(FileIoReadChart, "Read Latency", "");
            RefreshEmptyChart(FileIoWriteChart, "Write Latency", "");
            return;
        }

        /* Release walk V9 (chart side): the read gives up to twenty files, the ten busiest by reads and the
           ten busiest by writes, and each chart takes its own ten as the read ranked them (FileIoChartFiles). Ranking
           the combined list by summed latency kept ten log files and no data file on the read chart. A file drawn on
           both charts keeps one color. */
        var readFiles = FileIoChartFiles.ReadChartFiles(data, d => $"{d.DatabaseName}.{d.FileName}", d => d.InReadTen);
        var writeFiles = FileIoChartFiles.WriteChartFiles(data, d => $"{d.DatabaseName}.{d.FileName}", d => d.InWriteTen);

        double readMax = 0, writeMax = 0;
        var fileColors = new Dictionary<string, ScottPlot.Color>();
        ScottPlot.Color ColorOf(string key)
        {
            if (!fileColors.TryGetValue(key, out var c))
            {
                c = ScottPlot.Color.FromHex(SeriesColors[fileColors.Count % SeriesColors.Length]);
                fileColors[key] = c;
            }

            return c;
        }

        bool hasQueuedData = data.Any(d => d.AvgQueuedReadLatencyMs > 0 || d.AvgQueuedWriteLatencyMs > 0);

        foreach (var dbGroup in readFiles)
        {
            var (times, readLatency) = FileIoChartFiles.LatencyLine(dbGroup, d => d.CollectionTime, d => d.AvgReadLatencyMs);
            if (times.Length == 0)
            {
                continue;
            }

            var color = ColorOf(dbGroup.Key);

            var readPlot = FileIoReadChart.Plot.Add.TimeSeries(times, readLatency);
            readPlot.LegendText = dbGroup.Key;
            readPlot.Color = color;
            ChartStyle.StyleScatter(readPlot);
            _fileIoReadHover?.Add(readPlot, dbGroup.Key);
            readMax = Math.Max(readMax, readLatency.Max());

            /* Queued I/O overlay: dashed lines showing the queue wait portion of latency */
            if (hasQueuedData)
            {
                var (queuedTimes, queuedReadLatency) = FileIoChartFiles.LatencyLine(dbGroup, d => d.CollectionTime, d => d.AvgQueuedReadLatencyMs);
                if (queuedReadLatency.Any(v => v > 0))
                {
                    var qReadPlot = FileIoReadChart.Plot.Add.TimeSeries(queuedTimes, queuedReadLatency);
                    qReadPlot.LegendText = $"{dbGroup.Key} (queued)";
                    qReadPlot.Color = color;
                    ChartStyle.StyleScatter(qReadPlot);
                    qReadPlot.LinePattern = ScottPlot.LinePattern.Dashed;
                    _fileIoReadHover?.Add(qReadPlot, $"{dbGroup.Key} (queued)");
                }
            }
        }

        foreach (var dbGroup in writeFiles)
        {
            var (times, writeLatency) = FileIoChartFiles.LatencyLine(dbGroup, d => d.CollectionTime, d => d.AvgWriteLatencyMs);
            if (times.Length == 0)
            {
                continue;
            }

            var color = ColorOf(dbGroup.Key);

            var writePlot = FileIoWriteChart.Plot.Add.TimeSeries(times, writeLatency);
            writePlot.LegendText = dbGroup.Key;
            writePlot.Color = color;
            ChartStyle.StyleScatter(writePlot);
            _fileIoWriteHover?.Add(writePlot, dbGroup.Key);
            writeMax = Math.Max(writeMax, writeLatency.Max());

            if (hasQueuedData)
            {
                var (queuedTimes, queuedWriteLatency) = FileIoChartFiles.LatencyLine(dbGroup, d => d.CollectionTime, d => d.AvgQueuedWriteLatencyMs);
                if (queuedWriteLatency.Any(v => v > 0))
                {
                    var qWritePlot = FileIoWriteChart.Plot.Add.TimeSeries(queuedTimes, queuedWriteLatency);
                    qWritePlot.LegendText = $"{dbGroup.Key} (queued)";
                    qWritePlot.Color = color;
                    ChartStyle.StyleScatter(qWritePlot);
                    qWritePlot.LinePattern = ScottPlot.LinePattern.Dashed;
                    _fileIoWriteHover?.Add(qWritePlot, $"{dbGroup.Key} (queued)");
                }
            }
        }

        if (FileIoReadChart.Plot.PlottableList.Count == 0)
        {
            RefreshEmptyChart(FileIoReadChart, "Read Latency", "");
        }
        else
        {
            FileIoReadChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            FileIoReadChart.Plot.Axes.SetLimitsX(ChartXStart(FileIoReadChart.Plot, xMin, xMax), xMax);
            ReapplyAxisColors(FileIoReadChart);
            FileIoReadChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(FileIoReadChart, 0, readMax > 0 ? readMax : 10);
            ShowChartLegend(FileIoReadChart, oneRow: true);
            FileIoReadChart.Refresh();
        }

        if (FileIoWriteChart.Plot.PlottableList.Count == 0)
        {
            RefreshEmptyChart(FileIoWriteChart, "Write Latency", "");
        }
        else
        {
            FileIoWriteChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            FileIoWriteChart.Plot.Axes.SetLimitsX(ChartXStart(FileIoWriteChart.Plot, xMin, xMax), xMax);
            ReapplyAxisColors(FileIoWriteChart);
            FileIoWriteChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(FileIoWriteChart, 0, writeMax > 0 ? writeMax : 10);
            ShowChartLegend(FileIoWriteChart, oneRow: true);
            FileIoWriteChart.Refresh();
        }
    }

    private void UpdateFileIoThroughputCharts(List<FileIoThroughputPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(FileIoReadThroughputChart);
        ClearChart(FileIoWriteThroughputChart);
        _fileIoReadThroughputHover?.Clear();
        _fileIoWriteThroughputHover?.Clear();
        ApplyTheme(FileIoReadThroughputChart);
        ApplyTheme(FileIoWriteThroughputChart);

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not two empty plots on the default -10 to 10 axes. */
        if (data.Count == 0)
        {
            RefreshEmptyChart(FileIoReadThroughputChart, "Read Throughput", "");
            RefreshEmptyChart(FileIoWriteThroughputChart, "Write Throughput", "");
            return;
        }

        /* Group by file label, limit to top 10 by total throughput */
        var files = data
            .GroupBy(d => d.FileLabel)
            .OrderByDescending(g => g.Sum(d => d.ReadMbPerSec + d.WriteMbPerSec))
            .Take(10)
            .ToList();

        double readMax = 0, writeMax = 0;
        int colorIdx = 0;

        foreach (var fileGroup in files)
        {
            var points = fileGroup.OrderBy(d => d.CollectionTime).ToList();
            var times = points.Select(d => d.CollectionTime.ToOADate()).ToArray();
            var readThroughput = points.Select(d => d.ReadMbPerSec).ToArray();
            var writeThroughput = points.Select(d => d.WriteMbPerSec).ToArray();
            var color = ScottPlot.Color.FromHex(SeriesColors[colorIdx % SeriesColors.Length]);
            colorIdx++;

            if (readThroughput.Length > 0)
            {
                var readPlot = FileIoReadThroughputChart.Plot.Add.TimeSeries(times, readThroughput);
                readPlot.LegendText = fileGroup.Key;
                readPlot.Color = color;
                ChartStyle.StyleScatter(readPlot);
                _fileIoReadThroughputHover?.Add(readPlot, fileGroup.Key);
                readMax = Math.Max(readMax, readThroughput.Max());
            }

            if (writeThroughput.Length > 0)
            {
                var writePlot = FileIoWriteThroughputChart.Plot.Add.TimeSeries(times, writeThroughput);
                writePlot.LegendText = fileGroup.Key;
                writePlot.Color = color;
                ChartStyle.StyleScatter(writePlot);
                _fileIoWriteThroughputHover?.Add(writePlot, fileGroup.Key);
                writeMax = Math.Max(writeMax, writeThroughput.Max());
            }
        }

        FileIoReadThroughputChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        FileIoReadThroughputChart.Plot.Axes.SetLimitsX(ChartXStart(FileIoReadThroughputChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(FileIoReadThroughputChart);
        FileIoReadThroughputChart.Plot.YLabel("MB/s");
        SetChartYLimitsWithLegendPadding(FileIoReadThroughputChart, 0, readMax > 0 ? readMax : 1);
        ShowChartLegend(FileIoReadThroughputChart, oneRow: true);
        FileIoReadThroughputChart.Refresh();

        FileIoWriteThroughputChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        FileIoWriteThroughputChart.Plot.Axes.SetLimitsX(ChartXStart(FileIoWriteThroughputChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(FileIoWriteThroughputChart);
        FileIoWriteThroughputChart.Plot.YLabel("MB/s");
        SetChartYLimitsWithLegendPadding(FileIoWriteThroughputChart, 0, writeMax > 0 ? writeMax : 1);
        ShowChartLegend(FileIoWriteThroughputChart, oneRow: true);
        FileIoWriteThroughputChart.Refresh();
    }

    /* ========== Blocking/Deadlock Trend Charts ========== */

    internal void UpdateLockWaitTrendChart(List<LockWaitTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(LockWaitTrendChart);
        ApplyTheme(LockWaitTrendChart);
        GivePlotBack(LockWaitTrendChart, data.Count > 0);

        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        _lockWaitTrendHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(LockWaitTrendChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Lock Waits";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("LockWaits"));
            zeroLine.MarkerSize = 0;
            LockWaitTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            LockWaitTrendChart.Plot.Axes.SetLimitsX(ChartXStart(LockWaitTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(LockWaitTrendChart);
            LockWaitTrendChart.Plot.YLabel("ms/sec");
            SetChartYLimitsWithLegendPadding(LockWaitTrendChart, 0, 1);
            ShowChartLegend(LockWaitTrendChart);
            LockWaitTrendChart.Refresh();
            return;
        }

        var grouped = data.GroupBy(d => d.WaitType).ToList();
        double globalMax = 0;

        for (int i = 0; i < grouped.Count; i++)
        {
            var group = grouped[i];
            var times = group.Select(t => t.CollectionTime.ToOADate()).ToArray();
            var values = group.Select(t => t.WaitTimeMsPerSecond).ToArray();

            var plot = LockWaitTrendChart.Plot.Add.TimeSeries(times, values);
            plot.LegendText = group.Key;
            plot.Color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
            ChartStyle.StyleScatter(plot);
            _lockWaitTrendHover?.Add(plot, group.Key);

            if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());
        }

        LockWaitTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        LockWaitTrendChart.Plot.Axes.SetLimitsX(ChartXStart(LockWaitTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(LockWaitTrendChart);
        LockWaitTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(LockWaitTrendChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(LockWaitTrendChart);
        LockWaitTrendChart.Refresh();
    }

    internal void UpdateBlockingTrendChart(List<TrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(BlockingTrendChart);
        ApplyTheme(BlockingTrendChart);
        GivePlotBack(BlockingTrendChart, data.Count > 0);

        /* Calculate X-axis range based on selected time window */
        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        _blockingTrendHover?.Clear();
        EmptyState.Show(BlockingTrendChart, data.Count == 0, "No lock wait lasted long enough to count as an incident. Shorter lock waits show only in the lock wait chart above.", clearOfBaseline: true);
        if (data.Count == 0)
        {
            /* No blocking events — show a flat line at zero so the chart looks active */
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(BlockingTrendChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = PerformanceMonitor.Ui.BlockingTrendLabels.PerMinute;
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
            zeroLine.MarkerSize = 0;
            BlockingTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            BlockingTrendChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(BlockingTrendChart);
            BlockingTrendChart.Plot.YLabel("reports/min");
            PerformanceMonitor.Ui.ChartStyle.UseCountAxis(BlockingTrendChart); // #7606: a count, whole-number ticks
            SetChartYLimitsWithLegendPadding(BlockingTrendChart, 0, 1);
            ShowChartLegend(BlockingTrendChart);
            BlockingTrendChart.Refresh();
            return;
        }

        /* Build arrays with zero baseline between data points for spike effect */
        var expandedTimes = new List<double>();
        var expandedCounts = new List<double>();

        /* Add zero at start */
        expandedTimes.Add(rangeStart.ToOADate());
        expandedCounts.Add(0);

        foreach (var point in data.OrderBy(d => d.Time))
        {
            var time = point.Time.ToOADate();
            /* Go to zero just before the spike */
            expandedTimes.Add(time - 0.0001);
            expandedCounts.Add(0);
            /* Spike up */
            expandedTimes.Add(time);
            expandedCounts.Add(point.Count);
            /* Back to zero just after */
            expandedTimes.Add(time + 0.0001);
            expandedCounts.Add(0);
        }

        /* Add zero at end */
        expandedTimes.Add(rangeEnd.ToOADate());
        expandedCounts.Add(0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingTrendChart.Plot.Add.Scatter(expandedTimes.ToArray(), expandedCounts.ToArray()), expandedTimes[2]); /* synthetic spike baseline (±0.0001d offsets), NOT a cadence series - gap-breaking would lock onto the artificial deltas (#1944 review) */
        /* #7219: the read counts blocked-process reports, or DMV snapshot rows when the window holds no reports, so the legend, hover
           and axis name the arm that answered. The axis title stays short (the legend has the width): three star-height charts stack here. */
        var sources = data.Select(d => d.Source).ToList();
        plot.LegendText = PerformanceMonitor.Ui.BlockingTrendLabels.LegendFor(sources);
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
        plot.MarkerSize = 0; /* No markers, just lines */
        if (_blockingTrendHover != null) _blockingTrendHover.Unit = PerformanceMonitor.Ui.BlockingTrendLabels.UnitFor(sources);
        _blockingTrendHover?.Add(plot, PerformanceMonitor.Ui.BlockingTrendLabels.HoverNameFor(sources));

        BlockingTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        BlockingTrendChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingTrendChart);
        BlockingTrendChart.Plot.YLabel(PerformanceMonitor.Ui.BlockingTrendLabels.AnsweredBySnapshot(sources) ? "snapshots/min" : "reports/min");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(BlockingTrendChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(BlockingTrendChart, 0, data.Max(d => d.Count));
        ShowChartLegend(BlockingTrendChart);
        BlockingTrendChart.Refresh();
    }

    internal void UpdateDeadlockTrendChart(List<TrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(DeadlockTrendChart);
        ApplyTheme(DeadlockTrendChart);
        GivePlotBack(DeadlockTrendChart, data.Count > 0);

        /* Calculate X-axis range based on selected time window */
        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        _deadlockTrendHover?.Clear();
        EmptyState.Show(DeadlockTrendChart, data.Count == 0, NoDeadlocksText, clearOfBaseline: true);
        if (data.Count == 0)
        {
            /* No deadlocks — show a flat line at zero so the chart looks active */
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(DeadlockTrendChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Deadlocks";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
            zeroLine.MarkerSize = 0;
            DeadlockTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            DeadlockTrendChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(DeadlockTrendChart);
            DeadlockTrendChart.Plot.YLabel("count");
            PerformanceMonitor.Ui.ChartStyle.UseCountAxis(DeadlockTrendChart); // #7606: a count, whole-number ticks
            SetChartYLimitsWithLegendPadding(DeadlockTrendChart, 0, 1);
            ShowChartLegend(DeadlockTrendChart);
            DeadlockTrendChart.Refresh();
            return;
        }

        /* Build arrays with zero baseline between data points for spike effect */
        var expandedTimes = new List<double>();
        var expandedCounts = new List<double>();

        /* Add zero at start */
        expandedTimes.Add(rangeStart.ToOADate());
        expandedCounts.Add(0);

        foreach (var point in data.OrderBy(d => d.Time))
        {
            var time = point.Time.ToOADate();
            /* Go to zero just before the spike */
            expandedTimes.Add(time - 0.0001);
            expandedCounts.Add(0);
            /* Spike up */
            expandedTimes.Add(time);
            expandedCounts.Add(point.Count);
            /* Back to zero just after */
            expandedTimes.Add(time + 0.0001);
            expandedCounts.Add(0);
        }

        /* Add zero at end */
        expandedTimes.Add(rangeEnd.ToOADate());
        expandedCounts.Add(0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockTrendChart.Plot.Add.Scatter(expandedTimes.ToArray(), expandedCounts.ToArray()), expandedTimes[2]); /* synthetic spike baseline (±0.0001d offsets), NOT a cadence series - gap-breaking would lock onto the artificial deltas (#1944 review) */
        plot.LegendText = "Deadlocks";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
        plot.MarkerSize = 0; /* No markers, just lines */
        _deadlockTrendHover?.Add(plot, "Deadlocks");

        DeadlockTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        DeadlockTrendChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockTrendChart);
        DeadlockTrendChart.Plot.YLabel("count");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(DeadlockTrendChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(DeadlockTrendChart, 0, data.Max(d => d.Count));
        ShowChartLegend(DeadlockTrendChart);
        DeadlockTrendChart.Refresh();
    }

    /* ========== Current Waits Charts ========== */

    /// <summary>
    /// #7571: the Waiting Tasks chart's bars. The read returns one row per collection time and wait type, so each time gets one
    /// stacked bar position, since a line per wait type joined moments hours apart into a ramp. Returns the tallest stack.
    /// Static so a test can draw it without the control.
    /// </summary>
    internal static double AddWaitingTaskBars(ScottPlot.Plot plot, ChartHoverHelper? hover, List<WaitingTaskTrendPoint> data, double windowStartOa, double windowEndOa)
        => StackedBarTrend.Add(plot, hover, data, d => d.CollectionTime, d => d.WaitType, d => d.TotalWaitMs, windowStartOa, windowEndOa);

    /// <summary>#7571: the Blocked Sessions chart's bars, one stack per collection time with the databases stacked on it (see <see cref="AddWaitingTaskBars"/>).</summary>
    internal static double AddBlockedSessionBars(ScottPlot.Plot plot, ChartHoverHelper? hover, List<BlockedSessionTrendPoint> data, double windowStartOa, double windowEndOa)
        => StackedBarTrend.Add(plot, hover, data, d => d.CollectionTime, d => d.DatabaseName, d => d.BlockedCount, windowStartOa, windowEndOa);

    private void UpdateCurrentWaitsDurationChart(List<WaitingTaskTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(CurrentWaitsDurationChart);
        ApplyTheme(CurrentWaitsDurationChart);
        GivePlotBack(CurrentWaitsDurationChart, data.Count > 0);

        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        _currentWaitsDurationHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(CurrentWaitsDurationChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Current Waits";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("CurrentWaits"));
            zeroLine.MarkerSize = 0;
            CurrentWaitsDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            CurrentWaitsDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(CurrentWaitsDurationChart);
            CurrentWaitsDurationChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(CurrentWaitsDurationChart, 0, 1);
            ShowChartLegend(CurrentWaitsDurationChart);
            CurrentWaitsDurationChart.Refresh();
            return;
        }

        /* #7571: a bar at each collection time, stacked by wait type. A line per key joined moments hours apart into a ramp. */
        double globalMax = AddWaitingTaskBars(CurrentWaitsDurationChart.Plot, _currentWaitsDurationHover, data, rangeStart.ToOADate(), rangeEnd.ToOADate());

        CurrentWaitsDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        CurrentWaitsDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(CurrentWaitsDurationChart);
        CurrentWaitsDurationChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(CurrentWaitsDurationChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(CurrentWaitsDurationChart);
        CurrentWaitsDurationChart.Refresh();
    }

    private void UpdateCurrentWaitsBlockedChart(List<BlockedSessionTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(CurrentWaitsBlockedChart);
        ApplyTheme(CurrentWaitsBlockedChart);
        GivePlotBack(CurrentWaitsBlockedChart, data.Count > 0);

        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        _currentWaitsBlockedHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(CurrentWaitsBlockedChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Blocked Sessions";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("BlockedSessions"));
            zeroLine.MarkerSize = 0;
            CurrentWaitsBlockedChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            CurrentWaitsBlockedChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsBlockedChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(CurrentWaitsBlockedChart);
            CurrentWaitsBlockedChart.Plot.YLabel("count");
            PerformanceMonitor.Ui.ChartStyle.UseCountAxis(CurrentWaitsBlockedChart); // #7606: a count, whole-number ticks
            SetChartYLimitsWithLegendPadding(CurrentWaitsBlockedChart, 0, 1);
            ShowChartLegend(CurrentWaitsBlockedChart);
            CurrentWaitsBlockedChart.Refresh();
            return;
        }

        /* #7571: a bar at each collection time, stacked by database. A line per key joined moments hours apart into a ramp. */
        double globalMax = AddBlockedSessionBars(CurrentWaitsBlockedChart.Plot, _currentWaitsBlockedHover, data, rangeStart.ToOADate(), rangeEnd.ToOADate());

        CurrentWaitsBlockedChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        CurrentWaitsBlockedChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsBlockedChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(CurrentWaitsBlockedChart);
        CurrentWaitsBlockedChart.Plot.YLabel("count");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(CurrentWaitsBlockedChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(CurrentWaitsBlockedChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(CurrentWaitsBlockedChart);
        CurrentWaitsBlockedChart.Refresh();
    }

    /* ========== Performance Trend Charts ========== */

    /// <summary>
    /// Draws the window's baseline discontinuities as dashed lines at their UTC instants (#3653, #4766), named by
    /// <see cref="BaselineDiscontinuities.Sentence"/> in the axis zone (with offset in the repeated autumn hour). Identity-epoch
    /// changes (#3694, #3705) reset delta baselines, so those series step there. Call after adding the series and before axis limits
    /// and legend (<see cref="ChartStyle.AddDiscontinuityMarker"/>). The viewer's <c>ViewerServerTab.QueryTrends</c> shares it.
    /// </summary>
    private void MarkDiscontinuities(ScottPlot.WPF.WpfPlot chart, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        var zone = GetPickerZone();
        foreach (var discontinuity in discontinuities)
        {
            var shown = DisplayZone.ToDisplay(discontinuity.At, zone);
            ChartStyle.AddDiscontinuityMarker(chart, discontinuity.At.ToOADate(),
                BaselineDiscontinuities.Sentence(shown, discontinuity.Reason, DisplayZone.AmbiguousOffsetSuffix(discontinuity.At, zone)));
        }
    }

    private void UpdateQueryDurationTrendChart(List<QueryTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        ClearChart(QueryDurationTrendChart);
        ApplyTheme(QueryDurationTrendChart);

        /* #3541 A12: the window's first collection carries a null rate (nothing to difference against) and
           a chart has nowhere to draw "unknown" — it is skipped, not plotted as the 0 it used to be. */
        var rated = data.Where(d => d.HasRate).ToList();
        if (rated.Count == 0) { RefreshEmptyChart(QueryDurationTrendChart, "Query Duration", "ms/sec"); return; }

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        var times = rated.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = rated.Select(d => d.Value!.Value).ToArray();

        _queryDurationTrendHover?.Clear();
        var plot = QueryDurationTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Query Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("QueryDuration"));
        ChartStyle.StyleScatter(plot);
        _queryDurationTrendHover?.Add(plot, "Query Duration");
        MarkDiscontinuities(QueryDurationTrendChart, discontinuities);

        QueryDurationTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        QueryDurationTrendChart.Plot.Axes.SetLimitsX(ChartXStart(QueryDurationTrendChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(QueryDurationTrendChart);
        QueryDurationTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(QueryDurationTrendChart, 0, values.Max());
        ShowChartLegend(QueryDurationTrendChart);
        QueryDurationTrendChart.Refresh();
    }

    private void UpdateProcDurationTrendChart(List<QueryTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        ClearChart(ProcDurationTrendChart);
        ApplyTheme(ProcDurationTrendChart);

        /* #3541 A12: the window's first collection carries a null rate (nothing to difference against) and
           a chart has nowhere to draw "unknown" — it is skipped, not plotted as the 0 it used to be. */
        var rated = data.Where(d => d.HasRate).ToList();
        if (rated.Count == 0) { RefreshEmptyChart(ProcDurationTrendChart, "Procedure Duration", "ms/sec"); return; }

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        var times = rated.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = rated.Select(d => d.Value!.Value).ToArray();

        _procDurationTrendHover?.Clear();
        var plot = ProcDurationTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Procedure Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("ProcedureDuration"));
        ChartStyle.StyleScatter(plot);
        _procDurationTrendHover?.Add(plot, "Procedure Duration");
        MarkDiscontinuities(ProcDurationTrendChart, discontinuities);

        ProcDurationTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        ProcDurationTrendChart.Plot.Axes.SetLimitsX(ChartXStart(ProcDurationTrendChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(ProcDurationTrendChart);
        ProcDurationTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(ProcDurationTrendChart, 0, values.Max());
        ShowChartLegend(ProcDurationTrendChart);
        ProcDurationTrendChart.Refresh();
    }

    private void UpdateQueryStoreDurationTrendChart(List<QueryTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        ClearChart(QueryStoreDurationTrendChart);
        ApplyTheme(QueryStoreDurationTrendChart);

        /* #3541 A12: a point with no rate is skipped, not plotted as the 0 it used to be — a chart has nowhere to
           draw "unknown". A Query Store point that stored its end is rated over its own length (#4765), so
           the point left unrated is the window's first one when it stored no end (nothing to difference
           against). */
        var rated = data.Where(d => d.HasRate).ToList();
        if (rated.Count == 0) { RefreshEmptyChart(QueryStoreDurationTrendChart, "Query Store Duration", "ms/sec"); return; }

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        var times = rated.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = rated.Select(d => d.Value!.Value).ToArray();

        _queryStoreDurationTrendHover?.Clear();
        var plot = QueryStoreDurationTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Query Store Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("QueryStoreDuration"));
        ChartStyle.StyleScatter(plot);
        _queryStoreDurationTrendHover?.Add(plot, "Query Store Duration");
        MarkDiscontinuities(QueryStoreDurationTrendChart, discontinuities);

        QueryStoreDurationTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        QueryStoreDurationTrendChart.Plot.Axes.SetLimitsX(PerformanceMonitor.Ui.ChartAxisStart.CoverFirstInterval(QueryStoreDurationTrendChart.Plot, ChartXStart(QueryStoreDurationTrendChart.Plot, xMin, xMax), xMin, xMax), xMax);
        ReapplyAxisColors(QueryStoreDurationTrendChart);
        QueryStoreDurationTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(QueryStoreDurationTrendChart, 0, values.Max());
        ShowChartLegend(QueryStoreDurationTrendChart);
        QueryStoreDurationTrendChart.Refresh();
    }

    private void UpdateExecutionCountTrendChart(List<QueryTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        ClearChart(ExecutionCountTrendChart);
        ApplyTheme(ExecutionCountTrendChart);

        /* #3541 A12: the window's first collection carries a null rate (nothing to difference against) and
           a chart has nowhere to draw "unknown" — it is skipped, not plotted as the 0 it used to be. */
        var rated = data.Where(d => d.HasRate).ToList();
        if (rated.Count == 0) { RefreshEmptyChart(ExecutionCountTrendChart, "Executions", "exec/sec"); return; }

        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        var times = rated.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = rated.Select(d => d.Value!.Value).ToArray();

        _executionCountTrendHover?.Clear();
        var plot = ExecutionCountTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Executions";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Executions"));
        ChartStyle.StyleScatter(plot);
        _executionCountTrendHover?.Add(plot, "Executions");
        MarkDiscontinuities(ExecutionCountTrendChart, discontinuities);

        ExecutionCountTrendChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        ExecutionCountTrendChart.Plot.Axes.SetLimitsX(ChartXStart(ExecutionCountTrendChart.Plot, xMin, xMax), xMax);
        ReapplyAxisColors(ExecutionCountTrendChart);
        ExecutionCountTrendChart.Plot.YLabel("exec/sec");
        SetChartYLimitsWithLegendPadding(ExecutionCountTrendChart, 0, values.Max());
        ShowChartLegend(ExecutionCountTrendChart);
        ExecutionCountTrendChart.Refresh();
    }

    /* ========== Query Heatmap ========== */

    /// <summary>#8224: how far below the data the heatmap's colour range starts, as a share of the data's span, so the smallest count is not drawn at the colormap's dark end.</summary>
    private const double HeatmapLowCountLift = 0.5;

    private void UpdateQueryHeatmapChart(HeatmapResult result)
    {
        AppLogger.Info("ServerTab", $"[{_server.DisplayName}] UpdateQueryHeatmapChart called: TimeBuckets={result.TimeBuckets.Length}, Grid={result.Intensities.GetLength(0)}x{result.Intensities.GetLength(1)}, BucketLabels={result.BucketLabels.Length}");
        ClearChart(QueryHeatmapChart);
        ApplyTheme(QueryHeatmapChart);

        _lastHeatmapResult = result;

        if (result.TimeBuckets.Length == 0 || result.BucketLabels.Length == 0)
        {
            RefreshEmptyChart(QueryHeatmapChart, "Query Heatmap", "");
            return;
        }

        int numRows = result.Intensities.GetLength(0);
        int numCols = result.Intensities.GetLength(1);

        // Log1p scaling; NaN for empty cells so they render as background.
        var scaled = new double[numRows, numCols];
        for (int r = 0; r < numRows; r++)
        {
            for (int c = 0; c < numCols; c++)
            {
                scaled[r, c] = result.Intensities[r, c] > 0
                    ? Math.Log(1 + result.Intensities[r, c])
                    : double.NaN;
            }
        }

        var heatmap = QueryHeatmapChart.Plot.Add.Heatmap(scaled);
        _heatmapPlottable = heatmap;
        heatmap.FlipVertically = true; // row 0 ("0-1ms") at bottom, row 6 (">100s") at top
        heatmap.Colormap = new ScottPlot.Colormaps.Viridis();
        heatmap.NaNCellColor = QueryHeatmapChart.Plot.DataBackground.Color;
        /* #8224: an empty cell is the background, so no cell is at 0, and a count of one at the colormap's dark end was all but
           invisible on the Dark data background. The colour range starts below the data by a third of its span, so the smallest
           count is drawn a third of the way up the ramp (a visible blue in every theme) and the largest keeps the top. */
        double maxScaled = 0;
        for (int r = 0; r < numRows; r++)
            for (int c = 0; c < numCols; c++)
                if (!double.IsNaN(scaled[r, c]) && scaled[r, c] > maxScaled) maxScaled = scaled[r, c];
        heatmap.ManualRange = new ScottPlot.Range(-maxScaled * HeatmapLowCountLift, maxScaled > 0 ? maxScaled : 1);

        // Let ScottPlot use default extent (0..numCols, 0..numRows).
        // No custom Position — avoids cell-centering offset issues.
        // Use manual tick labels for both axes instead.
        ReapplyAxisColors(QueryHeatmapChart);

        // X-axis: time labels at column positions. #1831: NumericManual labels bypass the shared
        // DateTime formatter, so this axis words each bucket's UTC instant in the display zone itself
        // (#4766) — the same zone this same chart's tooltip uses.
        // #8220: one line per label, and as many labels as the axis has room for at the moment of each render (a fixed ~12 touched at 900x600).
        var xTicks = new PerformanceMonitor.Ui.HeatmapLabelTicks(numCols, i =>
        {
            var t = DisplayZone.ToDisplay(result.TimeBuckets[i], GetPickerZone());
            return t.ToString("M/d HH:mm");
        }, horizontal: true);
        QueryHeatmapChart.Plot.Axes.Bottom.TickGenerator = xTicks;
        QueryHeatmapChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = QueryHeatmapChart.Plot.Axes.Left.TickLabelStyle.ForeColor;

        // Y-axis: bucket labels
        var yTicks = new PerformanceMonitor.Ui.HeatmapLabelTicks(result.BucketLabels.Length, i => result.BucketLabels[i], horizontal: false);
        QueryHeatmapChart.Plot.Axes.Left.TickGenerator = yTicks;

        // Axis limits match default heatmap extent
        QueryHeatmapChart.Plot.Axes.SetLimitsX(-0.5, numCols - 0.5);
        QueryHeatmapChart.Plot.Axes.SetLimitsY(-0.5, numRows - 0.5);

        // Colorbar with real query counts (undo log1p for tick labels)
        var colorBar = new ScottPlot.Panels.ColorBar(heatmap, ScottPlot.Edge.Right);
        colorBar.Label = "Query Count";
        colorBar.LabelStyle.ForeColor = QueryHeatmapChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
        colorBar.LabelStyle.Bold = false; // #8224: the same style as every axis unit (ChartStyle.ApplyAxisTitleStyle)
        colorBar.LabelStyle.FontSize = (float)PerformanceMonitor.Ui.ChartAxisTitle.BaseFontSize;
        colorBar.Axis.TickLabelStyle.ForeColor = QueryHeatmapChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
        colorBar.Axis.TickLabelStyle.FontSize = 13;
        double maxRaw = 0;
        for (int r = 0; r < numRows; r++)
            for (int c = 0; c < numCols; c++)
                if (result.Intensities[r, c] > maxRaw) maxRaw = result.Intensities[r, c];
        /* No "0": an empty cell is the background, not the ramp's floor. #8224: the round values present and the maximum, with a round
           value left out when its label would touch the maximum's or its neighbour's at the bar's length at each render. */
        int[] niceValues = { 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000 };
        var roundTicks = niceValues.Where(n => n <= maxRaw).Select(n => (Math.Log(1 + n), n.ToString("N0"))).ToList();
        colorBar.Axis.TickGenerator = new PerformanceMonitor.Ui.ColorBarCountTicks(roundTicks, (Math.Log(1 + maxRaw), ((int)maxRaw).ToString("N0")));
        QueryHeatmapChart.Plot.Axes.AddPanel(colorBar);
        _chartHelper.SetLegendPanel(QueryHeatmapChart, colorBar);

        /* #8224: the card names the chart and the metric picker names the metric, so the plot draws no title of its own. */
        QueryHeatmapChart.Refresh();
    }

    private DateTime _lastHeatmapHoverUpdate;

    private void HeatmapChart_MouseLeave(object sender, System.Windows.Input.MouseEventArgs e)
    {
        if (_heatmapPopup != null) _heatmapPopup.IsOpen = false;
    }

    private void HeatmapChart_MouseMove(object sender, System.Windows.Input.MouseEventArgs e)
    {
        if (_heatmapPopup == null || _heatmapPopupText == null || _heatmapPlottable == null) return;
        if (_lastHeatmapResult == null || _lastHeatmapResult.TimeBuckets.Length == 0) return;

        var now = DateTime.UtcNow;
        if ((now - _lastHeatmapHoverUpdate).TotalMilliseconds < 50) return;
        _lastHeatmapHoverUpdate = now;

        var pos = e.GetPosition(QueryHeatmapChart);
        var dpi = VisualTreeHelper.GetDpi(QueryHeatmapChart);
        var pixel = new ScottPlot.Pixel(
            (float)(pos.X * dpi.DpiScaleX),
            (float)(pos.Y * dpi.DpiScaleY));
        var coords = QueryHeatmapChart.Plot.GetCoordinates(pixel);

        int numRows = _lastHeatmapResult.Intensities.GetLength(0);
        int numCols = _lastHeatmapResult.Intensities.GetLength(1);

        // Default heatmap extent (no custom Position): cols = 0..numCols, rows = 0..numRows.
        // GetIndexes returns bitmap indices. With FlipVertically=true, flip row for data index.
        var (col, rowIdx) = _heatmapPlottable.GetIndexes(coords);
        int row = (numRows - 1) - rowIdx;

        if (row < 0 || row >= numRows || col < 0 || col >= numCols)
        {
            _heatmapPopup.IsOpen = false;
            return;
        }

        long count = (long)_lastHeatmapResult.Intensities[row, col];
        if (count == 0)
        {
            _heatmapPopup.IsOpen = false;
            return;
        }

        var cell = _lastHeatmapResult.CellDetails[row, col];
        var time = DisplayZone.Format(_lastHeatmapResult.TimeBuckets[col], GetPickerZone(), "HH:mm:ss");
        var bucketLabel = row < _lastHeatmapResult.BucketLabels.Length
            ? _lastHeatmapResult.BucketLabels[row]
            : "?";

        var tipText = $"{time}  |  {bucketLabel}  |  {QueryHeatmapCellText.CountText(count)}";
        if (cell != null && !string.IsNullOrEmpty(cell.TopQueryText))
        {
            // Single line, collapse whitespace, truncate
            var flat = System.Text.RegularExpressions.Regex.Replace(cell.TopQueryText, @"\s+", " ").Trim();
            if (flat.Length > 60) flat = flat[..60] + "...";
            tipText += $"\n{flat}";
        }
        _heatmapPopupText.Text = tipText;

        _heatmapPopup.HorizontalOffset = pos.X + 15;
        _heatmapPopup.VerticalOffset = pos.Y + 15;
        _heatmapPopup.IsOpen = true;
    }

    private async void HeatmapMetric_SelectionChanged(object sender, System.Windows.Controls.SelectionChangedEventArgs e)
    {
        if (!IsLoaded) return;
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
            if (await LoadQueryHeatmapAsync(hoursBack, fromDate, toDate) is { } failure) ShowReadError(failure);
            else ClearReadError();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] HeatmapMetric_SelectionChanged failed: {ex.Message}");
        }
    }

    /// <summary>Reads and draws the heatmap of the picked metric. Only the newest load draws (#13502). Returns the failure of its read, else null.</summary>
    private async System.Threading.Tasks.Task<string?> LoadQueryHeatmapAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var mine = BeginLoad(_heatmapReads, hoursBack, fromDate, toDate);
        var metric = (HeatmapMetric)HeatmapMetricCombo.SelectedIndex;
        HeatmapResult result;
        try
        {
            result = await StripReadAsync("QueryHeatmap", fromDate, () => System.Threading.Tasks.Task.Run(() => _dataService.GetQueryHeatmapAsync(_serverId, metric, hoursBack, fromDate, toDate, SelectedDatabaseFilter)));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] The read of the query heatmap failed: {ex.Message}");
            if (!mine.IsNewest) return null;
            var failure = ReadFailedText("the query heatmap", ex);
            (_lastHeatmapResult, _heatmapPlottable) = (null, null); // the hover and the drill read these
            QueryHeatmapWindowTruncatedBanner.Visibility = Visibility.Collapsed;
            ClearChart(QueryHeatmapChart);
            ApplyTheme(QueryHeatmapChart);
            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(QueryHeatmapChart, failure);
            return failure;
        }

        AppLogger.Info("ServerTab", $"[{_server.DisplayName}] Heatmap: {result.TimeBuckets.Length} time buckets, {result.Intensities.GetLength(0)}x{result.Intensities.GetLength(1)} grid");
        /* #11264: the read ends here, so the "First load of ..." line does not count the chart build or the banner probe as read time. */
        TabFirstLoad.RowsHanded();
        if (!mine.IsNewest) return null;
        PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(QueryHeatmapChart, null);
        UpdateQueryHeatmapChart(result);
        /* #4966: where the stored query_stats rows start, over the SAME UTC window the heatmap read, worded from the
           first column of the chart just drawn. */
        await RefreshQueryHeatmapBannerAsync(result, hoursBack, fromDate, toDate, mine);
        return null;
    }

    /// <summary>
    /// Clears a chart and removes any existing legend panel to prevent duplication.
    /// </summary>
    private void ClearChart(ScottPlot.WPF.WpfPlot chart)
    {
        _chartHelper.ClearChart(chart);
        MarkAllZero(chart); // #8144: a cleared chart has drawn nothing, so the card stops saying "0 throughout"
    }

    /* While the note's box is over the charts, they say nothing of their own. The note shows only with no rows. */
    private void SilenceChartsUnder(System.Windows.Controls.TextBlock note, params ScottPlot.WPF.WpfPlot[] charts)
    {
        if (note.Visibility != Visibility.Visible)
            return;

        foreach (var chart in charts)
        {
            ClearChart(chart);
            ApplyTheme(chart);
            chart.Refresh();
        }
    }

    /// <summary>
    /// Sets up an empty chart with dark theme, Y-axis label, legend, and "No Data" annotation.
    /// Matches Full Dashboard behavior for consistent UX.
    /// </summary>
    private void RefreshEmptyChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel)
    {
        _chartHelper.RefreshEmptyChart(chart, legendText, yAxisLabel);
        MarkAllZero(chart); // #8144: a window with no rows is not a window of zeros
    }

    /// <summary>
    /// Shows legend on chart and tracks it for proper cleanup on next refresh.
    /// </summary>
    private void ShowChartLegend(ScottPlot.WPF.WpfPlot chart, bool oneRow = false)
    {
        _chartHelper.ShowChartLegend(chart, oneRow);
        MarkAllZero(chart);
    }

    /// <summary>The ChartPanel card a chart sits in, or null for a chart that is not in one.</summary>
    internal static ChartPanel? CardOf(ScottPlot.WPF.WpfPlot chart)
    {
        for (var up = LogicalTreeHelper.GetParent(chart); up is not null; up = LogicalTreeHelper.GetParent(up))
        {
            if (up is ChartPanel card) return card;
        }

        return null;
    }

    /// <summary>
    /// #8144: a chart whose plotted values are all zero says so in its card's header ("0 throughout"), the same rule that gives it a
    /// Y axis from 0 (<see cref="ChartStyle.FloorAllZeroYAxis"/>): every drawn series has a zero minimum and a zero maximum.
    /// </summary>
    internal static void MarkAllZero(ScottPlot.WPF.WpfPlot chart)
    {
        var card = CardOf(chart);
        if (card is null) return;
        var seen = false;
        var allZero = true;
        foreach (var plottable in chart.Plot.PlottableList)
        {
            if (!plottable.LegendItems.Any() || PerformanceMonitor.Ui.ChartAxisStart.IsBaseline(plottable)) continue;
            var limits = plottable.GetAxisLimits();
            if (!double.IsFinite(limits.Bottom) || !double.IsFinite(limits.Top)) continue;
            seen = true;
            if (limits.Bottom != 0 || limits.Top != 0) { allZero = false; break; }
        }

        var show = seen && allZero;
        if (show == card.HeaderContent is TextBlock) return;
        if (!show) { card.HeaderContent = null; return; }
        var note = new TextBlock { Text = "0 throughout" };
        note.SetResourceReference(FrameworkElement.StyleProperty, "PanelSubtitleText");
        card.HeaderContent = note;
    }

    /// <summary>The unit a chart drawn by a shared renderer carries on its Y axis (the renderer's own title names the chart, and the card does that now).</summary>
    private static void SetYUnit(ScottPlot.WPF.WpfPlot chart, string unit)
    {
        chart.Plot.YLabel(unit);
        chart.Refresh();
    }

    /// <summary>One plain line in the chart card's subtitle, as the tempdb chart's log holder line (#8881); null or empty clears it and the card takes no room for it.</summary>
    private static void SetCardNote(ScottPlot.WPF.WpfPlot chart, string? text, string? detail = null)
    {
        if (CardOf(chart) is not { } card) return;
        card.Subtitle = text ?? string.Empty;
        card.SubtitleDetail = detail;
    }

    /// <summary>The blocking charts name the collector that answered ("blocked-process-report" or "DMV snapshot") in their card's subtitle; null or no recognised source clears it.</summary>
    private static void SetCardSourceNote(ScottPlot.WPF.WpfPlot chart, IEnumerable<string?>? sources)
    {
        var card = CardOf(chart);
        if (card is null) return;
        var tag = sources is null ? string.Empty : BlockingSourceLabel.For(string.Empty, sources).Trim(' ', '(', ')');
        card.Subtitle = tag.Length == 0 ? string.Empty : "Source: " + tag;
    }

    /// <summary>
    /// Applies the chrome theme to a ScottPlot chart.
    /// Delegates to the shared <see cref="ChartStyle"/> — single source of truth across apps.
    /// </summary>
    private static void ApplyTheme(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ApplyThemeToChart(chart);

    private void OnThemeChanged(string _)
    {
        foreach (var field in GetType().GetFields(
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance))
        {
            if (field.GetValue(this) is ScottPlot.WPF.WpfPlot chart)
            {
                ChartStyle.Restyle(chart); // #9109: colours only, the load's axis limits and ticks stay
                chart.Refresh();
            }
        }

        CorrelatedLanes.ReapplyTheme();
    }

    /// <summary>
    /// Reapplies theme-appropriate axis text colors/sizes after DateTimeTicksBottom() resets them.
    /// Delegates to the shared <see cref="ChartStyle"/>.
    /// </summary>
    private static void ReapplyAxisColors(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ReapplyAxisColors(chart);

    /// <summary>
    /// Sets Y-axis limits with padding for bottom legend and top breathing room.
    /// Delegates to the shared <see cref="ChartStyle"/>.
    /// </summary>
    private static void SetChartYLimitsWithLegendPadding(ScottPlot.WPF.WpfPlot chart, double dataYMin = 0, double dataYMax = 0)
        => ChartStyle.SetChartYLimitsWithLegendPadding(chart, dataYMin, dataYMax);

    /// <summary>
    /// Per-chart Revert and double-click axis reset (the revertAction of <see cref="ContextMenuHelper.SetupChartContextMenu"/>).
    /// It re-pins X to the current window and auto-fits Y, since AutoScale() would bring back ScottPlot's side dead-space.
    /// It clears an active click-isolate first. The Query Heatmap keeps AutoScale because its X axis is categorical.
    /// </summary>
    private void RevertChartAxes(ScottPlot.WPF.WpfPlot chart)
    {
        if (ChartHoverHelper.TryGetForChart(chart, out var h)) h.Restore();

        if (ReferenceEquals(chart, QueryHeatmapChart))
        {
            chart.Plot.Axes.AutoScale();
            chart.Refresh();
            _chartHelper.ResetUserView(chart); // #10090: the reset view is the one a refresh keeps
            return;
        }

        /* Re-pins the axes onto the window the plotted data was read over, so it takes the same clock
           those reads take — the selected tab's. This runs from a chart on the visible tab, where that
           is this tab. */
        var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        var axisStart = ChartXStart(chart.Plot, rangeStart, rangeEnd);
        /* #13035: the Query Store trend's first interval can begin before the range, and a reset keeps it in view. */
        if (ReferenceEquals(chart, QueryStoreDurationTrendChart))
        {
            axisStart = PerformanceMonitor.Ui.ChartAxisStart.CoverFirstInterval(chart.Plot, axisStart, rangeStart.ToOADate(), rangeEnd.ToOADate());
        }

        chart.Plot.Axes.SetLimitsX(axisStart, rangeEnd.ToOADate());
        chart.Plot.Axes.AutoScaleY();
        chart.Refresh();
        _chartHelper.ResetUserView(chart); // #10090: the reset view is the one a refresh keeps
    }

    /* ========== Collection Health ========== */

    /// <summary>
    /// One collector's line on the Duration Trends chart (#4989): each point's X (a UTC instant as an OADate, the bucket's start),
    /// Y (the bucket's slowest run, in ms) and hover line (<see cref="CollectorDurationDetail"/>), in the same order.
    /// </summary>
    internal sealed record CollectorDurationSeries(string Collector, double[] Xs, double[] MaxMs, string[] Details)
    {
        /// <summary>
        /// The hover lines keyed by the X each point is drawn at, so the hover's lookup by nearest X is exact. Not keyed by position:
        /// the line breaks at every collection gap with a point of its own, which shifts later positions. That point has no line.
        /// </summary>
        internal IReadOnlyDictionary<double, string> DetailsByX()
        {
            var byX = new Dictionary<double, string>(Xs.Length);
            for (var i = 0; i < Xs.Length && i < Details.Length; i++)
            {
                byX[Xs[i]] = Details[i];
            }

            return byX;
        }
    }

    /// <summary>
    /// The hover line of one Duration Trends point (#4989): how many runs the point is the slowest of and the average run time,
    /// worded by the shared <see cref="CollectorDurationHoverText"/>, which the Darling viewer's chart uses too.
    /// </summary>
    internal static string CollectorDurationDetail(CollectorDurationBucket bucket) =>
        CollectorDurationHoverText.Detail(bucket.RunCount, bucket.AverageDurationMs);

    /// <summary>
    /// What the Duration Trends chart draws from its own read (<see cref="LocalDataService.GetCollectorDurationTrendAsync"/>,
    /// #4989): one series per collector, in collector order, each point a bucket's slowest run. A collector with fewer than two
    /// buckets draws no line. <c>internal static</c> so tests see what is drawn without building the UserControl.
    /// </summary>
    internal static List<CollectorDurationSeries> BuildCollectorDurationSeries(IEnumerable<CollectorDurationBucket> buckets) =>
        buckets
            .GroupBy(b => b.CollectorName)
            .OrderBy(g => g.Key)
            .Select(g => g.OrderBy(b => b.BucketStart).ToList())
            .Where(points => points.Count >= 2)
            .Select(points => new CollectorDurationSeries(
                points[0].CollectorName,
                points.Select(b => b.BucketStart.ToOADate()).ToArray(),
                points.Select(b => b.MaxDurationMs).ToArray(),
                points.Select(CollectorDurationDetail).ToArray()))
            .ToList();

    /// <summary>
    /// Draws the lines on <paramref name="chart"/> (axes, legend and refresh stay with the caller) and registers each with
    /// <paramref name="hover"/> when there is one. <c>internal static</c> so tests drive it on a real chart.
    /// </summary>
    internal static void PlotCollectorDurationSeries(ScottPlot.WPF.WpfPlot chart, ChartHoverHelper? hover, IReadOnlyList<CollectorDurationSeries> series)
    {
        int colorIdx = 0;
        /* #8644: a collector with two or three buckets has no cadence of its own to judge a gap by, so it drew a straight line across
           hours in which nothing was collected. The spans where no collector drew a bucket break every line, as the others do. */
        var outages = TimeSeriesGaps.OutagesAcross(series.Select(s => s.Xs));
        foreach (var line in series)
        {
            var scatter = chart.Plot.Add.TimeSeries(line.Xs, line.MaxMs, outages);
            scatter.LegendText = line.Collector;
            scatter.Color = ScottPlot.Color.FromHex(SeriesColors[colorIdx % SeriesColors.Length]);
            scatter.LineWidth = 2;
            scatter.MarkerSize = 0;
            hover?.Add(scatter, line.Collector, line.DetailsByX());
            colorIdx++;
        }
    }

    /// <summary>
    /// The Duration Trends chart (#4989): each collector's slowest run per bucket over the WHOLE asked range, read beside the
    /// Collection Log grid (<see cref="LocalDataService.GetCollectorDurationTrendAsync"/>), not the grid's page of the newest
    /// <see cref="LocalDataService.CollectionLogGridCap"/> runs. X is pinned to the asked range, so uncovered spans draw empty.
    /// </summary>
    private void UpdateCollectorDurationChart(List<CollectorDurationBucket> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        ClearChart(CollectorDurationChart);
        /* Every render starts the hover empty, the empty range's early return below included: it holds the last render's
           series, and a tooltip over a chart with nothing on it would still name them. */
        _collectorDurationHover?.Clear();
        ApplyTheme(CollectorDurationChart);

        /* Pin the X axis to the settable window (the same idiom as the CPU / tempdb-size charts) rather than
           AutoScale()'ing to the data — a bare AutoScale fits X to the data plus ScottPlot's ~10% side margins,
           which reads as symmetric dead space. This is the one chart the window-pin campaign missed. */
        var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
        double xMin = rangeStart.ToOADate();
        double xMax = rangeEnd.ToOADate();

        /* #8644: a window with no rows is the one empty look, not an empty plot on the default -10 to 10 axes. */
        /* #12805: the chart keeps only successful runs, so the Collection Log beside it can list runs while this is empty. */
        if (data.Count == 0)
        {
            _chartHelper.RefreshSentenceChart(CollectorDurationChart, "No successful run in this window.", "");
            MarkAllZero(CollectorDurationChart);
            return;
        }

        /* One series per collector, each point a bucket's slowest successful run (the read keeps only the runs the chart
           has always drawn: SUCCESS with a duration). */
        PlotCollectorDurationSeries(CollectorDurationChart, _collectorDurationHover, BuildCollectorDurationSeries(data));

        CollectorDurationChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
        ReapplyAxisColors(CollectorDurationChart);
        /* Each point is a bucket's slowest run, and the label says so (the Darling viewer's chart uses the same words). */
        CollectorDurationChart.Plot.YLabel("ms");
        CollectorDurationChart.Plot.Axes.AutoScaleY();
        CollectorDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CollectorDurationChart.Plot, xMin, xMax), xMax);
        ShowChartLegend(CollectorDurationChart);
        CollectorDurationChart.Refresh();
    }
}
