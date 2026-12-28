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
using System.Windows;
using System.Windows.Media;
using ScottPlot.WPF;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// The per-theme chart CHROME colors (Dark / Light / CoolBreeze), the single source of truth for both apps through
    /// <see cref="ChartStyle.GetThemeColors"/>.
    /// </summary>
    public readonly record struct ChartThemeColors(
        ScottPlot.Color FigureBackground,
        ScottPlot.Color DataBackground,
        ScottPlot.Color Text,
        ScottPlot.Color Grid,
        ScottPlot.Color LegendBackground,
        ScottPlot.Color LegendForeground,
        ScottPlot.Color LegendOutline);

    /// <summary>
    /// Shared CHROME styling for ScottPlot charts across Dashboard and Lite: backgrounds, axis, grid and legend colors, tick
    /// label sizes and axis helpers. It does NOT own series color identity. Theme colors read <see cref="ThemeManager.CurrentTheme"/>.
    /// </summary>
    public static class ChartStyle
    {
        /// <summary>
        /// Resolves the chrome colors for the active theme from the application's theme dictionary (#3577: a per-user override
        /// regenerates it), falling back to the theme's stock hex when the app has none (tests, a headless host).
        /// #8266: the grid is the theme's ink at a low alpha in every theme, so a 1 px gridline reads the same against each plot
        /// background and stays quieter than the axis.
        /// </summary>
        public static ChartThemeColors GetThemeColors()
        {
            if (ThemeManager.CurrentTheme == "CoolBreeze")
            {
                var figure = ThemeColor("BackgroundLightColor", "#EEF4FA");
                var text = ThemeColor("ForegroundColor", "#1A2A3A");
                var border = ThemeColor("BorderColor", "#A8BDD0");
                return new ChartThemeColors(
                    figure,
                    ThemeColor("BackgroundColor", "#DAE6F0"),
                    text,
                    text.WithAlpha(60),
                    figure,
                    text,
                    border);
            }

            if (ThemeManager.HasLightBackground)
            {
                var figure = ThemeColor("BackgroundLightColor", "#FFFFFF");
                var text = ThemeColor("ForegroundColor", "#1A1D23");
                return new ChartThemeColors(
                    figure,
                    ThemeColor("BackgroundColor", "#F5F7FA"),
                    text,
                    ScottPlot.Colors.Black.WithAlpha(50),
                    figure,
                    text,
                    ThemeColor("BorderColor", "#DEE2E6"));
            }

            var darkFigure = ThemeColor("BackgroundLightColor", "#22252b");
            var darkText = ThemeColor("ForegroundColor", "#E4E6EB");
            return new ChartThemeColors(
                darkFigure,
                ThemeColor("BackgroundDarkColor", "#111217"),
                darkText,
                ScottPlot.Colors.White.WithAlpha(40),
                darkFigure,
                darkText,
                ThemeColor("BorderColor", "#2a2d35"));
        }

        /// <summary>The theme dictionary's <see cref="Color"/> under <paramref name="key"/>, or <paramref name="fallbackHex"/> when the app has none.</summary>
        private static ScottPlot.Color ThemeColor(string key, string fallbackHex) =>
            Application.Current?.TryFindResource(key) is Color c
                ? new ScottPlot.Color(c.R, c.G, c.B, c.A)
                : ScottPlot.Color.FromHex(fallbackHex);

        /// <summary>
        /// Applies the full chrome theme to a ScottPlot chart: backgrounds, axis, grid and legend colors, bottom-horizontal
        /// legend, tick label colors and 13px font, and a first-render hook against a white flash.
        /// </summary>
        public static void ApplyThemeToChart(WpfPlot chart)
        {
            var c = GetThemeColors();

            chart.Plot.FigureBackground.Color = c.FigureBackground;
            chart.Plot.DataBackground.Color = c.DataBackground;
            chart.Plot.Axes.Color(c.Text);
            chart.Plot.Grid.MajorLineColor = c.Grid;
            chart.Plot.Legend.BackgroundColor = c.LegendBackground;
            chart.Plot.Legend.FontColor = c.LegendForeground;
            chart.Plot.Legend.OutlineColor = c.LegendOutline;
            chart.Plot.Legend.Alignment = ScottPlot.Alignment.LowerCenter;
            chart.Plot.Legend.Orientation = ScottPlot.Orientation.Horizontal;
            chart.Plot.Axes.Margins(bottom: 0); // No bottom margin - SetChartYLimitsWithLegendPadding handles Y-axis

            // Explicitly set axis tick label colors (needed after DateTimeTicksBottom() is called)
            chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = c.Text;
            chart.Plot.Axes.Left.TickLabelStyle.ForeColor = c.Text;
            chart.Plot.Axes.Bottom.Label.ForeColor = c.Text;
            chart.Plot.Axes.Left.Label.ForeColor = c.Text;
            chart.Plot.Axes.Bottom.TickLabelStyle.FontSize = 13;
            chart.Plot.Axes.Left.TickLabelStyle.FontSize = 13;
            ApplyAxisTitleStyle(chart);

            ApplyShortPlotFixes(chart);

            // Set the WPF control Background to match so no white flash appears before ScottPlot's render loop fires
            chart.Background = new SolidColorBrush(Color.FromRgb(c.FigureBackground.R, c.FigureBackground.G, c.FigureBackground.B));

            // Ensure ScottPlot renders with the correct colors the very first time it gets pixel dimensions.
            // Without this, ScottPlot's first auto-render (triggered by SizeChanged) would show a white canvas
            // before our FigureBackground color takes visual effect.
            chart.Loaded -= HandleChartFirstLoaded;
            if (!chart.IsLoaded)
                chart.Loaded += HandleChartFirstLoaded;
        }

        /// <summary>
        /// #9109: restyles a chart that is already drawn after a theme change, colours only. The full theme sets the axis margins,
        /// and ScottPlot refits every axis when a margin is set, which would drop the limits the load set (a y axis fixed at 0 to
        /// 105, a time axis over the selected range). This snapshots every axis' limits and tick generator, runs
        /// <paramref name="applyTheme"/>, and puts them back.
        /// </summary>
        public static void Restyle(WpfPlot chart, Action<WpfPlot> applyTheme)
        {
            var axes = chart.Plot.Axes.GetAxes().ToArray();
            var saved = axes.Select(a => (Axis: a, a.Min, a.Max, a.TickGenerator)).ToArray();

            applyTheme(chart);
            ApplyHeatmapColors(chart);

            foreach (var (axis, min, max, ticks) in saved)
            {
                axis.Min = min;
                axis.Max = max;
                axis.TickGenerator = ticks;
            }
        }

        /// <inheritdoc cref="Restyle(WpfPlot, Action{WpfPlot})"/>
        public static void Restyle(WpfPlot chart) => Restyle(chart, ApplyThemeToChart);

        /// <summary>
        /// #13804: the theme colours <see cref="ApplyThemeToChart"/> does not reach: the text of a colour bar, and a heatmap's blank
        /// cells, which are the plot's background.
        /// </summary>
        public static void ApplyHeatmapColors(WpfPlot chart)
        {
            var text = chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
            foreach (var colorBar in chart.Plot.Axes.GetPanels().OfType<ScottPlot.Panels.ColorBar>())
            {
                colorBar.LabelStyle.ForeColor = text;
                colorBar.Axis.TickLabelStyle.ForeColor = text;
            }

            foreach (var heatmap in chart.Plot.GetPlottables<ScottPlot.Plottables.Heatmap>())
            {
                heatmap.NaNCellColor = chart.Plot.DataBackground.Color;
                heatmap.Update(); // the blank cells are pixels of the heatmap's bitmap
            }
        }

        /// <summary>
        /// Minimal chrome for simple single-series charts (the history dialogs): backgrounds, axis, grid, tick label and legend
        /// colors only. The legend takes the theme's colors because ScottPlot draws one inside the plot for any named series,
        /// and its stock white box and black text do not belong on a dark plot (#8540).
        /// </summary>
        public static void ApplyMinimalChartTheme(WpfPlot chart)
        {
            var c = GetThemeColors();
            chart.Plot.FigureBackground.Color = c.FigureBackground;
            chart.Plot.DataBackground.Color = c.DataBackground;
            chart.Plot.Axes.Color(c.Text);
            chart.Plot.Grid.MajorLineColor = c.Grid;
            chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = c.Text;
            chart.Plot.Axes.Left.TickLabelStyle.ForeColor = c.Text;
            chart.Plot.Legend.BackgroundColor = c.LegendBackground;
            chart.Plot.Legend.FontColor = c.LegendForeground;
            chart.Plot.Legend.OutlineColor = c.LegendOutline;
            ApplyShortPlotFixes(chart);
        }

        /// <summary>#6652: on a short plot keep at least two y ticks and fit the left-axis title to the plot height. A custom y tick generator a caller already set is left alone.</summary>
        private static void ApplyShortPlotFixes(WpfPlot chart)
        {
            if (chart.Plot.Axes.Left.TickGenerator is ScottPlot.TickGenerators.NumericAutomatic)
                chart.Plot.Axes.Left.TickGenerator = new MinimumTickGenerator();
            ChartLayout.Attach(chart); // #6832: before the title, whose refit reads what this measured
            ChartAxisTitle.Attach(chart);
            ChartGroupAligner.Attach(chart); // #7385: charts shown together share one plot rectangle
            // #6832: the panel is sized from the tick labels of one pass and drawn with those of the next, and on a short plot the
            // second pass adds the axis' top tick ("398.17") that the first never measured, so that label ran into the title.
            chart.Plot.Axes.Left.MinimumSize = (float)ChartAxisTitle.LeftPanelMinWidth;
        }

        /// <summary>
        /// #7606: marks the chart's Y axis as a count (sessions, deadlocks, tasks, events): whole-number ticks only
        /// (<see cref="CountTickGenerator"/>). Call it after <see cref="ApplyThemeToChart"/> or
        /// <see cref="ApplyMinimalChartTheme"/>, which install the stock ticks, and after <c>ClearChart</c>, whose reset drops it.
        /// </summary>
        public static void UseCountAxis(WpfPlot chart) => UseCountAxis(chart.Plot);

        /// <inheritdoc cref="UseCountAxis(WpfPlot)"/>
        public static void UseCountAxis(ScottPlot.Plot plot) => plot.Axes.Left.TickGenerator = new CountTickGenerator();

        /// <summary>
        /// The left axis of a chart of average counts (#13858): whole numbers while every value is whole, and decimals as soon as one is
        /// a fraction, so a bar of 0.2 has a labelled tick near it.
        /// </summary>
        public static void UseAverageCountAxis(ScottPlot.Plot plot, IEnumerable<double> values) =>
            plot.Axes.Left.TickGenerator = values.All(v => v == Math.Floor(v)) ? new CountTickGenerator() : new MinimumTickGenerator();

        private static void HandleChartFirstLoaded(object sender, RoutedEventArgs e)
        {
            var chart = (WpfPlot)sender;
            chart.Loaded -= HandleChartFirstLoaded;
            chart.Refresh();
        }

        /// <summary>
        /// Reapplies theme-appropriate text colors (and 13px font) to chart axes.
        /// Call this AFTER DateTimeTicksBottom() or other axis modifications that reset them.
        /// </summary>
        public static void ReapplyAxisColors(WpfPlot chart)
        {
            var text = GetThemeColors().Text;
            chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = text;
            chart.Plot.Axes.Left.TickLabelStyle.ForeColor = text;
            chart.Plot.Axes.Bottom.Label.ForeColor = text;
            chart.Plot.Axes.Left.Label.ForeColor = text;
            chart.Plot.Axes.Bottom.TickLabelStyle.FontSize = 13;
            chart.Plot.Axes.Left.TickLabelStyle.FontSize = 13;
            ApplyAxisTitleStyle(chart);
        }

        /// <summary>
        /// #8224: an axis title (the Y unit) is regular weight at <see cref="ChartAxisTitle.BaseFontSize"/> on every chart.
        /// ScottPlot's stock axis title is bold at 16 points. <see cref="ChartAxisTitle"/> shrinks the size on a plot too short for it.
        /// </summary>
        public static void ApplyAxisTitleStyle(WpfPlot chart)
        {
            foreach (var axis in new ScottPlot.IAxis[] { chart.Plot.Axes.Left, chart.Plot.Axes.Bottom })
            {
                axis.Label.Bold = false;
                axis.Label.FontSize = (float)ChartAxisTitle.BaseFontSize;
            }
        }

        /// <summary>
        /// Locks the vertical axis so mouse-wheel zoom only affects the time (X) axis.
        /// Also reapplies axis colors (DateTimeTicksBottom() may have reset them).
        /// </summary>
        public static void LockChartVerticalAxis(WpfPlot chart)
        {
            var limits = chart.Plot.Axes.GetLimits();
            var rule = new ScottPlot.AxisRules.LockedVertical(
                chart.Plot.Axes.Left,
                limits.Bottom,
                limits.Top);
            chart.Plot.Axes.Rules.Clear();
            chart.Plot.Axes.Rules.Add(rule);

            ReapplyAxisColors(chart);
        }

        /// <summary>
        /// Sets Y-axis limits with padding for a bottom legend and top room. Non-negative data is floored at zero so there is no
        /// dead band below the lines. Call this BEFORE LockChartVerticalAxis.
        /// </summary>
        public static void SetChartYLimitsWithLegendPadding(WpfPlot chart, double dataYMin = 0, double dataYMax = 0)
        {
            if (dataYMin == 0 && dataYMax == 0)
            {
                var limits = chart.Plot.Axes.GetLimits();
                dataYMin = limits.Bottom;
                dataYMax = limits.Top;
            }

            var (yMin, yMax) = ComputeYLimitsWithLegendPadding(dataYMin, dataYMax);
            chart.Plot.Axes.SetLimitsY(yMin, yMax);
        }

        /// <summary>
        /// #8086: a chart whose every drawn value is zero would autoscale to a symmetric range (-1 to 1) and draw the line in the
        /// middle of nothing. Only a chart whose Y axis goes below zero while all its data is zero is changed, so limits a caller
        /// set (0 to 105 for CPU) stay.
        /// </summary>
        public static void FloorAllZeroYAxis(ScottPlot.Plot plot)
        {
            var seen = false;
            foreach (var plottable in plot.PlottableList)
            {
                if (!plottable.LegendItems.Any()) continue;
                var limits = plottable.GetAxisLimits();
                if (!double.IsFinite(limits.Bottom) || !double.IsFinite(limits.Top)) continue;
                if (limits.Bottom != 0 || limits.Top != 0) return;
                seen = true;
            }

            if (!seen || plot.Axes.GetLimits().Bottom >= 0) return;
            var (yMin, yMax) = ComputeYLimitsWithLegendPadding(0, 0);
            plot.Axes.SetLimitsY(yMin, yMax);
        }

        /// <summary>
        /// Pure Y-limit math behind <see cref="SetChartYLimitsWithLegendPadding"/>, testable without a WPF control. Non-negative
        /// data floors at zero, negative data gets a 10%-of-range margin below. The 15%-of-range top room keeps a series that
        /// plateaus at a hard ceiling (scheduler task counts) from reading as clipped.
        /// </summary>
        public static (double YMin, double YMax) ComputeYLimitsWithLegendPadding(double dataYMin, double dataYMax)
        {
            if (dataYMax <= dataYMin) dataYMax = dataYMin + 1;

            double range = dataYMax - dataYMin;
            double topPadding = range * 0.15;

            double yMin = dataYMin >= 0 ? 0 : dataYMin - (range * 0.10);
            double yMax = dataYMax + topPadding;

            return (yMin, yMax);
        }

        /// <summary>
        /// Shared line-series polish for a <see cref="ScottPlot.Plottables.Scatter"/>: a line width, a slight line transparency
        /// (markers stay opaque), and a marker size scaled to point density. Call it AFTER setting the scatter's <c>Color</c>.
        /// Sites that use MarkerSize 0 (line-only reference lines) or a fixed anomaly marker (6) must NOT call it, because the
        /// density rule would override them.
        /// </summary>
        public static void StyleScatter(ScottPlot.Plottables.Scatter scatter)
        {
            var pts = scatter.Data.GetScatterPoints();
            int pointCount = pts.Count;
            var seriesColor = scatter.LineColor;
            scatter.LineWidth = 2;
            scatter.MarkerSize = MarkerSizeForDensity(pointCount);
            // Soften the connecting line; markers stay fully opaque so peaks read clearly.
            scatter.LineColor = seriesColor.WithAlpha(215);
            // Gradient fill anchored to THIS series' own [min, max] and filled to min, not zero, so it hugs the line and
            // overlapping multi-series fills do not pile into grey near the floor.
            // A gradient needs a real vertical span: a flat or empty series gives a zero-height fill rect, which collapses the
            // gradient stops onto one pixel and makes ScottPlot throw "number of colors must match the number of color
            // positions" on every render frame. So fill only when the data varies.
            /* NaN Ys are #1944's injected gap markers, and Enumerable.Min/Max PROPAGATE NaN - one gap
               would read as minY=maxY=NaN and silently kill the gradient fill for the entire series.
               Only real values rank. */
            var realYs = pts.Where(p => !double.IsNaN(p.Y)).Select(p => p.Y).ToList();
            double minY = realYs.Count > 0 ? realYs.Min() : 0.0;
            double maxY = realYs.Count > 0 ? realYs.Max() : 0.0;
            /* #2324: a series carrying gap markers gets NO fill at all — line-only. The earlier reading
               here ("the fill must survive a gap; ScottPlot splits it at the break") is true of the LINE
               and false of the FILL: reproduced headlessly against ScottPlot 5.1.59, one NaN in a
               FillY + ColorPositions series renders the ribbon as OPAQUE BLACK polygons with straight
               chord edges crossing the gap — Scatter.Render's fill path closes its SKPath contours
               through the break, and its fill paint under ColorPositions is hardcoded `Colors.Black`
               with the gradient shader expected to paint over it, which a NaN-bearing series defeats.
               That black buried every other series on 3.4.0's gapped charts (the field report's one
               healthy tab was the one whose data happened to have no gaps; 3.3.0 predates gap markers).
               Lines and markers handle NaN contours correctly, so line-only is the honest degradation:
               a chart showing an outage keeps its break, and continuous data keeps the full ribbon. */
            bool hasGapMarkers = realYs.Count != pointCount;
            bool canFill = pointCount >= 2
                && maxY > minY
                && !hasGapMarkers
                && !double.IsNaN(minY) && !double.IsNaN(maxY)
                && !double.IsInfinity(minY) && !double.IsInfinity(maxY);
            scatter.ColorPositions.Clear();
            if (canFill)
            {
                scatter.FillY = true;
                scatter.FillYValue = minY;
                scatter.AxisGradientDirection = ScottPlot.AxisGradientDirection.Vertical;
                scatter.ColorPositions.Add(new(seriesColor.WithAlpha(0), minY));
                scatter.ColorPositions.Add(new(seriesColor.WithAlpha(135), maxY));
            }
            else
            {
                scatter.FillY = false;
            }
        }

        /// <summary>
        /// The baseline-discontinuity marker (#3653 A5): a thin dashed vertical line at <paramref name="x"/> (an OADate on the
        /// chart's display clock) carrying <paramref name="legendText"/>, so the legend names the instant a series was re-baselined.
        /// Shared by Lite's <c>ServerTab.Charts</c> and the Darling viewer's <c>ViewerServerTab.QueryTrends</c>. The accent color
        /// (<c>ChartPalette.AccentColor("Discontinuity")</c>) is chart chrome, never a series color. Add it AFTER the series and
        /// BEFORE explicit axis limits, so the line neither autoscales the plot nor widens the legend padding rule.
        /// </summary>
        public static ScottPlot.Plottables.VerticalLine AddDiscontinuityMarker(WpfPlot chart, double x, string legendText)
        {
            var line = chart.Plot.Add.VerticalLine(x);
            line.Color = ScottPlot.Color.FromHex(PerformanceMonitor.Common.ChartPalette.AccentColor("Discontinuity"));
            line.LineWidth = 1;
            line.LinePattern = ScottPlot.LinePattern.Dashed;
            line.LegendText = legendText;
            line.LabelText = string.Empty;
            return line;
        }

        /// <summary>
        /// Marker size chosen by point density (see <see cref="StyleScatter"/>). Public so callers
        /// that build scatters in a non-standard way can reuse the same density curve.
        /// </summary>
        public static float MarkerSizeForDensity(int pointCount) => pointCount switch
        {
            <= 1   => 7f,   // a lone sample has no line to anchor it — needs a visible dot
            <= 50  => 5f,   // sparse: full markers
            <= 120 => 3f,   // medium: small markers
            _      => 0f,   // dense: line only — markers would be a wall of dots
        };
    }
}
