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

/// <summary>One exported value: the series the legend names, the UTC instant it stands for (an OADate) and the value.</summary>
public readonly record struct ChartRow(string Series, double X, double Value);

/// <summary>#13821: the rows of a chart's CSV, for both apps' "Export data to CSV". Only collected values are rows.</summary>
internal static class ChartExportRows
{
    /// <summary>The rows of the chart's lines, then of its bars.</summary>
    /// <param name="timesOf">By a bar's position, the instant of a bar drawn beside its own time (#13512).</param>
    internal static IReadOnlyList<ChartRow> Of(
        ScottPlot.Plot plot, Func<ScottPlot.Plottables.BarPlot, IReadOnlyDictionary<double, double>?>? timesOf = null)
    {
        var rows = new List<ChartRow>();
        var lines = 1;
        foreach (var scatter in plot.GetPlottables().OfType<ScottPlot.Plottables.Scatter>())
        {
            /* The flat line of an empty chart holds no collected point. */
            if (ChartAxisStart.IsBaseline(scatter)) continue;
            var name = scatter.LegendText ?? $"Series{lines}";
            lines++;

            /* NaN is a gap marker (#1944) or a collection whose value is unknown (#3653), never a 0. */
            rows.AddRange(EventSeries.DataPoints(scatter).Where(p => !double.IsNaN(p.Y)).Select(p => new ChartRow(name, p.X, p.Y)));
        }

        var bars = 1;
        foreach (var barPlot in plot.GetPlottables().OfType<ScottPlot.Plottables.BarPlot>())
        {
            var name = string.IsNullOrEmpty(barPlot.LegendText) ? $"Bars{bars}" : barPlot.LegendText;
            bars++;
            var times = timesOf?.Invoke(barPlot);
            foreach (var bar in barPlot.Bars)
            {
                /* A stacked bar's value is its part, and a bar of no height is not a row. */
                var height = StackedBarTrend.PartOf(bar);
                if (!double.IsFinite(height) || height == 0) continue;
                rows.Add(new ChartRow(name, times is not null && times.TryGetValue(bar.Position, out var named) ? named : bar.Position, height));
            }
        }

        return rows;
    }

    /// <summary>One row for each drawn cell of a heatmap, oldest first: its time bucket, its bucket label and its count.
    /// The plot holds only scaled counts by column, so the rows come from the result it was drawn from.</summary>
    internal static IReadOnlyList<ChartRow> OfHeatmap(IReadOnlyList<DateTime> timeBuckets, IReadOnlyList<string> bucketLabels, double[,] counts)
    {
        var rows = new List<ChartRow>();
        for (var column = 0; column < timeBuckets.Count; column++)
        {
            for (var row = 0; row < bucketLabels.Count; row++)
            {
                if (counts[row, column] > 0) rows.Add(new ChartRow(bucketLabels[row], timeBuckets[column].ToOADate(), counts[row, column]));
            }
        }

        return rows;
    }
}

/// <summary>
/// #7571: the Current Waits tab's Waiting Tasks and Blocked Sessions charts read one row per collection time and key.
/// A line per key joins moments hours apart into a ramp that never happened, so a bar at each collection time is drawn
/// and the keys at one moment stack.
/// </summary>
internal static class StackedBarTrend
{
    private static readonly string[] SeriesColors = ChartPalette.CyclingPalette.ToArray();

    /// <summary>The widest a bar gets, as a share of the plotted window: wide enough to see when a window holds only a few collection times.</summary>
    private const double MaxBarShareOfWindow = 1.0 / 120;

    /// <summary>The narrowest a bar gets, as a share of the plotted window: about a pixel on a full-size chart, so a dense window still draws.</summary>
    private const double MinBarShareOfWindow = 1.0 / 1000;

    /// <summary>Share of the usual gap between collection times that a bar fills, so neighbours do not touch.</summary>
    private const double GapFill = 0.8;

    /// <summary>
    /// Adds one <see cref="ScottPlot.Plottables.BarPlot"/> per key, ordered by key and coloured in that order, stacked at
    /// each collection time. Zero and negative values draw nothing. Returns the tallest stack, for the Y limit.
    /// </summary>
    /// <param name="time">The plotted X of a row: the UTC instant, as the bottom axis prints it in the display zone.</param>
    /// <param name="windowStartOa">The plotted window's left edge, as an OADate. With <paramref name="windowEndOa"/> it sets the bar width.</param>
    internal static double Add<T>(
        ScottPlot.Plot plot,
        ChartHoverHelper? hover,
        IReadOnlyList<T> data,
        Func<T, DateTime> time,
        Func<T, string> key,
        Func<T, double> value,
        double windowStartOa,
        double windowEndOa)
    {
        var keys = data.Select(key).Distinct().OrderBy(k => k, StringComparer.Ordinal).ToList();

        /* One total per (time, key): two rows for the same moment and key add up rather than overdraw each other. */
        var totals = data
            .GroupBy(d => (Time: time(d).ToOADate(), Key: key(d)))
            .ToDictionary(g => g.Key, g => g.Sum(value));
        var times = totals.Keys.Select(k => k.Time).Distinct().OrderBy(t => t).ToList();

        var size = BarSize(times, windowEndOa - windowStartOa);
        var running = new Dictionary<double, double>();
        double tallest = 0;

        for (int i = 0; i < keys.Count; i++)
        {
            var color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
            var bars = new List<ScottPlot.Bar>();
            foreach (var t in times)
            {
                if (!totals.TryGetValue((t, keys[i]), out var v) || v <= 0) continue;
                running.TryGetValue(t, out var below);
                var top = below + v;
                running[t] = top;
                tallest = Math.Max(tallest, top);
                bars.Add(new ScottPlot.Bar { Position = t, ValueBase = below, Value = top, Size = size, FillColor = color, LineWidth = 0 });
            }

            if (bars.Count == 0) continue;
            var barPlot = plot.Add.Bars(bars);
            barPlot.LegendText = keys[i];
            hover?.Add(barPlot, keys[i]);
        }

        return tallest;
    }

    /// <summary>A bar's own value, without the parts below it. Rounded in a stack, where 2.2 - 2 is 0.2000000000000002 (#13858).</summary>
    internal static double PartOf(ScottPlot.Bar bar) =>
        bar.ValueBase == 0 ? bar.Value : Math.Round(bar.Value - bar.ValueBase, 9);

    /// <summary>
    /// A bar's width in days: 80 percent of the usual gap between collection times, clamped to 1/120th and 1/1000th of the window.
    /// </summary>
    internal static double BarSize(IReadOnlyList<double> sortedTimes, double windowSpanDays)
    {
        var span = windowSpanDays > 0 ? windowSpanDays : 1.0;
        var widest = span * MaxBarShareOfWindow;
        var narrowest = span * MinBarShareOfWindow;
        if (sortedTimes.Count < 2) return widest;

        var gaps = new List<double>(sortedTimes.Count - 1);
        for (int i = 1; i < sortedTimes.Count; i++) gaps.Add(sortedTimes[i] - sortedTimes[i - 1]);
        gaps.Sort();
        var median = gaps[gaps.Count / 2];
        return Math.Min(Math.Max(median * GapFill, narrowest), widest);
    }
}
