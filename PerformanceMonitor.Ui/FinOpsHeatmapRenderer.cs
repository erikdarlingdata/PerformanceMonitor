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
using System.Runtime.CompilerServices;
using PerformanceMonitor.Common;
using ScottPlot.WPF;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// What a <see cref="FinOpsHeatmapRenderer.Render"/> call leaves on the chart: the heatmap plottable (for hover),
    /// the matrix it drew and the colorbar panel (so the next render can remove it).
    /// </summary>
    public sealed class FinOpsHeatmapHandle
    {
        public ScottPlot.Plottables.Heatmap? Plottable { get; init; }
        public FinOpsHeatmapMatrix? Matrix { get; init; }
        public ScottPlot.Panels.ColorBar? ColorBar { get; init; }
    }

    /// <summary>
    /// The ScottPlot heatmap renderer for the FinOps object-growth heatmap (#1138), shared by both apps. It is the
    /// query-heatmap renderer with a continuous-metric colorbar, an "M/d" daily X axis and a caller-supplied colorbar label.
    /// A 0 value becomes NaN, so a blank cell means the object was absent or empty that day.
    /// </summary>
    public static class FinOpsHeatmapRenderer
    {
        /// <summary>The height one heatmap row takes: an object's label and the room between it and its neighbours.</summary>
        public const double RowPitch = 22;

        /// <summary>The height the chart's title, its day labels and its padding take around the plot.</summary>
        public const double ChromeHeight = 80;

        /// <summary>
        /// The least height for <paramref name="rows"/> heatmap rows: <see cref="RowPitch"/> per object plus the chrome,
        /// never under <see cref="ChartLayout.MinPlotHeight"/>. <see cref="Render"/> sets it as the chart's MinHeight.
        /// </summary>
        public static double MinimumChartHeight(int rows) =>
            Math.Max(ChartLayout.MinPlotHeight, (Math.Max(rows, 0) * RowPitch) + ChromeHeight);

        /// <summary>
        /// Renders <paramref name="matrix"/> into <paramref name="chart"/>. Pass the previous handle so its colorbar panel
        /// is removed first (panels survive <c>Plot.Clear()</c>). Row 0 renders at the BOTTOM, matching the query heatmap.
        /// </summary>
        public static FinOpsHeatmapHandle Render(
            WpfPlot chart,
            FinOpsHeatmapMatrix matrix,
            string colorBarLabel,
            string title,
            FinOpsHeatmapHandle? previous,
            Func<double, string>? colorBarTickFormat = null)
        {
            if (previous?.ColorBar != null)
                chart.Plot.Axes.Remove(previous.ColorBar);
            chart.Plot.Clear();
            ChartStyle.ApplyThemeToChart(chart);
            chart.MinHeight = MinimumChartHeight(matrix.IsEmpty ? 0 : matrix.Intensities.GetLength(0));
            s_followers.GetValue(chart, c => new ThemeFollower(c));

            if (matrix.IsEmpty)
            {
                /* Plot.Clear() keeps the tick generators, and theirs name the days and tables of the matrix drawn before (#13830). */
                chart.Plot.Axes.Bottom.TickGenerator = new ScottPlot.TickGenerators.EmptyTickGenerator();
                chart.Plot.Axes.Left.TickGenerator = new ScottPlot.TickGenerators.EmptyTickGenerator();
                chart.Plot.Title($"{title}: No Data");
                chart.Refresh();
                return new FinOpsHeatmapHandle { Matrix = matrix };
            }

            /* The day axis is a calendar: a day with no sample for any object keeps a blank column, so a collection gap shows. */
            matrix = FinOpsHeatmapBuilder.WithEveryCalendarDay(matrix);

            int numRows = matrix.Intensities.GetLength(0);
            int numCols = matrix.Intensities.GetLength(1);

            // Log1p scaling; NaN for empty/zero cells so they render as background (the renderer's existing,
            // unchanged 0→NaN behaviour — see class summary).
            var scaled = new double[numRows, numCols];
            for (int r = 0; r < numRows; r++)
                for (int c = 0; c < numCols; c++)
                    scaled[r, c] = matrix.Intensities[r, c] > 0
                        ? Math.Log(1 + matrix.Intensities[r, c])
                        : double.NaN;

            var heatmap = chart.Plot.Add.Heatmap(scaled);
            heatmap.FlipVertically = true; // row 0 at the bottom
            heatmap.Colormap = new ScottPlot.Colormaps.Viridis();

            // X-axis: daily date labels at column positions ("M/d"), as many as the axis has room for at each render.
            chart.Plot.Axes.Bottom.TickGenerator = new HeatmapLabelTicks(
                numCols, i => matrix.Days[i].ToString("M/d", CultureInfo.InvariantCulture), horizontal: true);

            // Y-axis: object identity labels, one per row at the height MinimumChartHeight keeps, thinned rather than
            // overlapped by a host that gives the chart less.
            chart.Plot.Axes.Left.TickGenerator = new HeatmapLabelTicks(
                matrix.RowLabels.Length, i => matrix.RowLabels[i], horizontal: false);

            chart.Plot.Axes.SetLimitsX(-0.5, numCols - 0.5);
            chart.Plot.Axes.SetLimitsY(-0.5, numRows - 0.5);

            ChartStyle.ReapplyAxisColors(chart);

            // Log-positioned colorbar spanning the smallest to the largest cell with a value. The log scale crowds round
            // values toward the top, so ColorBarCountTicks drops labels that would touch at the bar's length.
            double maxRaw = 0;
            double minRaw = double.MaxValue;
            for (int r = 0; r < numRows; r++)
            {
                for (int c = 0; c < numCols; c++)
                {
                    double cell = matrix.Intensities[r, c];
                    if (cell > maxRaw) maxRaw = cell;
                    if (cell > 0 && cell < minRaw) minRaw = cell;
                }
            }

            /* Cells of one size span no range, and a bar without a length draws no tick: it gets a length around the value (#13834). */
            var (low, high) = (Math.Log(1 + minRaw), Math.Log(1 + maxRaw));
            if (maxRaw > 0 && high - low < 0.01)
                heatmap.ManualRange = new ScottPlot.Range(low - 0.5, high + 0.5);

            var colorBar = new ScottPlot.Panels.ColorBar(heatmap, ScottPlot.Edge.Right) { Label = colorBarLabel };
            colorBar.LabelStyle.Bold = false;
            colorBar.LabelStyle.FontSize = (float)ChartAxisTitle.BaseFontSize;
            colorBar.Axis.TickLabelStyle.FontSize = 13;
            var format = colorBarTickFormat ?? DefaultMetricTickFormat;
            var roundValues = new List<(double Position, string Label)>();
            if (minRaw < maxRaw)
                roundValues.Add((Math.Log(1 + minRaw), format(minRaw)));
            roundValues.AddRange(NiceTicksUpTo(maxRaw).Where(n => n > minRaw).Select(n => (Math.Log(1 + n), format(n))));
            colorBar.Axis.TickGenerator = new ColorBarCountTicks(roundValues, (Math.Log(1 + maxRaw), format(maxRaw)));
            chart.Plot.Axes.AddPanel(colorBar);

            chart.Plot.Title(title);

            ChartStyle.ApplyHeatmapColors(chart);
            chart.Refresh();
            return new FinOpsHeatmapHandle { Plottable = heatmap, Matrix = matrix, ColorBar = colorBar };
        }

        private static readonly ConditionalWeakTable<WpfPlot, ThemeFollower> s_followers = new();

        /// <summary>
        /// #13804: keeps a drawn heatmap in the colours of the theme in force. It listens while its chart is loaded only, so the
        /// static event holds no closed tab, and a chart that comes back takes the theme set in between.
        /// </summary>
        private sealed class ThemeFollower
        {
            private readonly WpfPlot _chart;

            public ThemeFollower(WpfPlot chart)
            {
                _chart = chart;
                chart.Loaded += (_, _) =>
                {
                    ThemeManager.ThemeChanged -= OnThemeChanged;
                    ThemeManager.ThemeChanged += OnThemeChanged;
                    OnThemeChanged(ThemeManager.CurrentTheme);
                };
                chart.Unloaded += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
                if (chart.IsLoaded) ThemeManager.ThemeChanged += OnThemeChanged;
            }

            private void OnThemeChanged(string _)
            {
                ChartStyle.Restyle(_chart);
                _chart.Refresh();
            }
        }

        private static string DefaultMetricTickFormat(double v)
            => v >= 100
                ? v.ToString("N0", CultureInfo.InvariantCulture)
                : v.ToString("N1", CultureInfo.InvariantCulture);

        /// <summary>"Nice" 1/2/5 x 10^k tick values strictly below <paramref name="max"/>, ascending, for any range.</summary>
        private static IEnumerable<double> NiceTicksUpTo(double max)
        {
            if (max <= 0) yield break;
            double magnitude = 1;
            // Start a few orders below the max so small-range heatmaps still get interior ticks.
            while (magnitude * 10 <= max) magnitude *= 10;
            while (magnitude >= 1 && magnitude > max / 1000.0) magnitude /= 10;
            if (magnitude < 1) magnitude = 1;

            for (double scale = magnitude; scale <= max; scale *= 10)
            {
                foreach (var mult in new[] { 1.0, 2.0, 5.0 })
                {
                    double val = mult * scale;
                    if (val < max) yield return val;
                }
            }
        }
    }
}
