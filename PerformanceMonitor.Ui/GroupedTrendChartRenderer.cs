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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Shared renderer for a "top-N grouped per-second trend" chart, behind the Latches &amp; Spinlocks tab's two charts.
/// The chart control, group-key and value accessors, empty-state legend text, Y-axis label and display-time projection
/// vary per app. INTERNAL because it takes the internal <see cref="ChartHoverHelper"/> (apps reach it via InternalsVisibleTo).
/// </summary>
internal sealed class GroupedTrendChartRenderer
{
    private static readonly string[] SeriesColors = ChartPalette.CyclingPalette.ToArray();

    private readonly ChartRenderHelper _chartHelper;
    private readonly Func<DateTime, DateTime> _project;
    private readonly Func<TimeZoneInfo>? _displayZone;

    /// <param name="chartHelper">The app's chart clear/legend helper.</param>
    /// <param name="project">Turns a stored UTC sample time into the app's plotted X.</param>
    /// <param name="displayZone">
    /// Set by an app whose chart X is the UTC instant (#4766): samples are plotted at their own UTC time
    /// (<paramref name="project"/> is not applied) and the bottom axis prints wall-clock times of the zone
    /// (<see cref="AxesExtensions.DateTimeTicksBottomUtc"/>).
    /// </param>
    internal GroupedTrendChartRenderer(ChartRenderHelper chartHelper, Func<DateTime, DateTime> project, Func<TimeZoneInfo>? displayZone = null)
    {
        _chartHelper = chartHelper;
        _project = project;
        _displayZone = displayZone;
    }

    /// <summary>The X a sample at <paramref name="sampleUtc"/> plots at: its UTC time when a display zone was passed, else the app's projection of it.</summary>
    private double PlotX(DateTime sampleUtc) => _displayZone is null ? _project(sampleUtc).ToOADate() : sampleUtc.ToOADate();

    /// <summary>
    /// Renders one grouped per-second trend: a labelled zero-line across [xMin,xMax] when the window has no data, else one
    /// scatter series per group (heaviest total first, so it takes the first palette color). <paramref name="xMin"/> and
    /// <paramref name="xMax"/> are display-space OADate bounds the caller already projected. Only per-point times are re-projected here.
    /// </summary>
    internal void Render<T>(
        ScottPlot.WPF.WpfPlot chart,
        ChartHoverHelper? hover,
        IReadOnlyList<T> data,
        Func<T, DateTime> time,
        Func<T, string> groupKey,
        Func<T, double> value,
        string emptyLegend,
        string yLabel,
        double xMin,
        double xMax)
    {
        _chartHelper.ClearChart(chart);
        hover?.Clear();
        ChartStyle.ApplyThemeToChart(chart);

        if (data.Count == 0)
        {
            var zeroLine = chart.Plot.Add.Scatter(new[] { xMin, xMax }, new[] { 0.0, 0.0 });
            zeroLine.LegendText = emptyLegend;
            zeroLine.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
            zeroLine.MarkerSize = 0;
            chart.Plot.Axes.DateTimeTicksBottomFor(_displayZone);
            chart.Plot.Axes.SetLimitsX(xMin, xMax);
            ChartStyle.ReapplyAxisColors(chart);
            chart.Plot.YLabel(yLabel);
            ChartStyle.SetChartYLimitsWithLegendPadding(chart, 0, 1);
            _chartHelper.ShowChartLegend(chart);
            chart.Refresh();
            return;
        }

        /* Order the series by total value desc so the heaviest contender gets the first palette color
           (deterministic, mirrors the Dashboard's re-group-by-total). */
        var byGroup = data
            .GroupBy(groupKey)
            .OrderByDescending(g => g.Sum(value))
            .ToList();

        var legendNames = LegendNames(byGroup.Select(g => g.Key));

        double globalMax = 0;
        int colorIdx = 0;
        foreach (var group in byGroup)
        {
            var points = group.OrderBy(time).ToList();
            var times = points.Select(d => PlotX(time(d))).ToArray();
            var values = points.Select(value).ToArray();

            var plot = chart.Plot.Add.TimeSeries(times, values);
            plot.LegendText = legendNames[group.Key];
            plot.Color = ScottPlot.Color.FromHex(SeriesColors[colorIdx % SeriesColors.Length]);
            ChartStyle.StyleScatter(plot);
            hover?.Add(plot, group.Key);
            colorIdx++;

            if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());
        }

        chart.Plot.Axes.DateTimeTicksBottomFor(_displayZone);
        chart.Plot.Axes.SetLimitsX(xMin, xMax);
        ChartStyle.ReapplyAxisColors(chart);
        chart.Plot.YLabel(yLabel);
        ChartStyle.SetChartYLimitsWithLegendPadding(chart, 0, globalMax > 0 ? globalMax : 1);
        _chartHelper.ShowChartLegend(chart);
        chart.Refresh();
    }

    /// <summary>A legend name up to this long is kept whole; a longer one is clipped in the middle (#8186).</summary>
    internal const int LegendNameLength = 32;

    /// <summary>How much of a clipped name's tail is kept: latch class and spinlock names end in the part that tells them apart.</summary>
    private const int LegendTailLength = 16;

    /// <summary>
    /// #8186: the legend text for each series name. Names share long prefixes (ACCESS_METHODS_HOBT_COUNT,
    /// ACCESS_METHODS_HOBT_VIRTUAL_ROOT), so a name over <see cref="LegendNameLength"/> is cut in the middle, and names that
    /// still clip to the same text are kept whole. The hover shows the full name.
    /// </summary>
    internal static IReadOnlyDictionary<string, string> LegendNames(IEnumerable<string> names)
    {
        var labels = names.Distinct(StringComparer.Ordinal).ToDictionary(name => name, ClipName, StringComparer.Ordinal);
        var clashing = labels.GroupBy(pair => pair.Value, StringComparer.Ordinal)
            .Where(group => group.Count() > 1)
            .SelectMany(group => group.Select(pair => pair.Key))
            .ToList();
        foreach (var name in clashing)
        {
            labels[name] = name;
        }

        return labels;
    }

    private static string ClipName(string name)
        => name.Length <= LegendNameLength
            ? name
            : string.Concat(name.AsSpan(0, LegendNameLength - LegendTailLength - 3), "...", name.AsSpan(name.Length - LegendTailLength));
}
