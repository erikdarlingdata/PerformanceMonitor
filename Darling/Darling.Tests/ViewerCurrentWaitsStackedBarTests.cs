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
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.Plottables;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7571: the Current Waits tab's Waiting Tasks and Blocked Sessions charts read one row per collection time and key. A
/// line per key joined moments hours apart into a ramp, and fell straight down where two keys shared a moment. Each chart
/// now draws a bar at each collection time with the keys stacked on it, so the tests draw the chart's own bars and read
/// back what is on the plot.
/// </summary>
public sealed class ViewerCurrentWaitsStackedBarTests
{
    private static readonly DateTime T0 = new(2026, 11, 1, 3, 0, 0, DateTimeKind.Utc);

    private static double Oa(DateTime t) => t.ToOADate();

    private static List<WaitingTaskTrendPoint> Waits(params (DateTime Time, string Type, long Ms)[] rows)
        => rows.Select(r => new WaitingTaskTrendPoint(r.Time, r.Type, r.Ms)).ToList();

    [Fact]
    public void TwoWaitTypesAtOneTime_AreOneBarPositionWithTwoStackedSegments_NotALine()
    {
        var plot = StaTestThread.Run(() =>
        {
            var p = new ScottPlot.Plot();
            var data = Waits((T0, "LATCH_EX", 4), (T0, "CXCONSUMER", 164));
            var tallest = ViewerServerTab.AddWaitingTaskBars(p, null, data, Oa(T0.AddDays(-1)), Oa(T0));
            Assert.Equal(168, tallest);
            return p;
        });

        Assert.Empty(plot.GetPlottables<Scatter>());
        var bars = plot.GetPlottables<BarPlot>().ToList();
        Assert.Equal(2, bars.Count);

        /* Wait types in name order: CXCONSUMER on the bottom, LATCH_EX stacked on it, both at the one position. */
        Assert.Equal(new[] { "CXCONSUMER", "LATCH_EX" }, bars.Select(b => b.LegendText).ToArray());
        var bottom = Assert.Single(bars[0].Bars);
        var top = Assert.Single(bars[1].Bars);
        Assert.Equal(Oa(T0), bottom.Position, 6);
        Assert.Equal(bottom.Position, top.Position);
        Assert.Equal((0d, 164d), (bottom.ValueBase, bottom.Value));
        Assert.Equal((164d, 168d), (top.ValueBase, top.Value));
    }

    [Fact]
    public void AFewCollectionTimesHoursApart_StayWideEnoughToSee()
    {
        var window = (Start: T0.AddHours(-24), End: T0);
        var plot = StaTestThread.Run(() =>
        {
            var p = new ScottPlot.Plot();
            var data = Waits((T0.AddHours(-20), "CXCONSUMER", 40), (T0.AddHours(-9), "CXCONSUMER", 130), (T0.AddHours(-1), "LATCH_EX", 4));
            ViewerServerTab.AddWaitingTaskBars(p, null, data, Oa(window.Start), Oa(window.End));
            return p;
        });

        var all = plot.GetPlottables<BarPlot>().SelectMany(b => b.Bars).ToList();
        Assert.Equal(3, all.Count);
        Assert.All(all, b => Assert.Equal(1.0 / 120, b.Size, 6)); /* a 24 hour window: 12 minutes a bar, not the 2 minutes of the closest collections */
    }

    [Fact]
    public void ManyCollectionTimes_GetBarsNarrowerThanTheirSpacing()
    {
        var plot = StaTestThread.Run(() =>
        {
            var p = new ScottPlot.Plot();
            var data = Waits(Enumerable.Range(0, 60).Select(i => (T0.AddMinutes(i), "CXCONSUMER", 10L + i)).ToArray());
            ViewerServerTab.AddWaitingTaskBars(p, null, data, Oa(T0.AddMinutes(-5)), Oa(T0.AddHours(1)));
            return p;
        });

        var bars = Assert.Single(plot.GetPlottables<BarPlot>()).Bars;
        Assert.Equal(60, bars.Count());
        Assert.All(bars, b => Assert.True(b.Size < 1.0 / 1440, "bars at one-minute spacing must not touch their neighbours"));
    }

    [Fact]
    public void BlockedSessions_StackByDatabase_AtEachCollectionTime()
    {
        var plot = StaTestThread.Run(() =>
        {
            var p = new ScottPlot.Plot();
            var data = new List<BlockedSessionTrendPoint>
            {
                new(T0, "Sales", 3),
                new(T0, "Orders", 2),
                new(T0.AddHours(2), "Sales", 1),
            };
            Assert.Equal(5, ViewerServerTab.AddBlockedSessionBars(p, null, data, Oa(T0.AddHours(-1)), Oa(T0.AddHours(3))));
            return p;
        });

        Assert.Empty(plot.GetPlottables<Scatter>());
        var bars = plot.GetPlottables<BarPlot>().ToList();
        Assert.Equal(new[] { "Orders", "Sales" }, bars.Select(b => b.LegendText).ToArray());
        Assert.Equal((0d, 2d), (bars[0].Bars.Single().ValueBase, bars[0].Bars.Single().Value));
        Assert.Equal(new[] { (2d, 5d), (0d, 1d) }, bars[1].Bars.Select(b => (b.ValueBase, b.Value)).ToArray());
    }

    /// <summary>#13858: an average below one is a bar with its own height, on an axis with decimals, and its hover and CSV row say 0.2.</summary>
    [Fact]
    public void BlockedSessions_AFraction_IsDrawnHoveredAndExportedAsItIs()
    {
        var (text, rows, ticks) = StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var hover = new ChartHoverHelper(chart, "sessions", displayZone: () => TimeZoneInfo.Utc);
            ChartStyle.UseCountAxis(chart);
            var data = new List<BlockedSessionTrendPoint>
            {
                new(T0, "Orders", 2),
                new(T0, "Sales", 0.2),
                new(T0.AddHours(3), "Sales", 0.2),
            };
            var tallest = ViewerServerTab.AddBlockedSessionBars(chart.Plot, hover, data, Oa(T0.AddHours(-1)), Oa(T0.AddHours(4)));
            chart.Plot.Axes.SetLimits(Oa(T0.AddHours(-1)), Oa(T0.AddHours(4)), 0, tallest);
            using var render = chart.Plot.GetImage(1000, 400);
            return (hover.HoverTextAt(chart.Plot.GetPixel(new ScottPlot.Coordinates(Oa(T0), 2.1))),
                ChartExportRows.Of(chart.Plot), chart.Plot.Axes.Left.TickGenerator.Ticks);
        });

        Assert.StartsWith("Sales\n" + 0.2.ToString(System.Globalization.CultureInfo.CurrentCulture) + " sessions\n", text, StringComparison.Ordinal);
        Assert.Equal(new[] { ("Orders", 2.0), ("Sales", 0.2), ("Sales", 0.2) }, rows.Select(r => (r.Series, r.Value)).ToArray());
        Assert.Contains(ticks, t => t.IsMajor && t.Position > 0 && t.Position < 1);
    }

    [Fact]
    public void HoverOverAStackedSegment_NamesItsWaitTypeItsOwnValueAndTheTime()
    {
        var text = StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var hover = new ChartHoverHelper(chart, "ms", displayZone: () => TimeZoneInfo.Utc);
            var data = Waits((T0, "LATCH_EX", 4), (T0, "CXCONSUMER", 164), (T0.AddHours(3), "CXCONSUMER", 40));
            ViewerServerTab.AddWaitingTaskBars(chart.Plot, hover, data, Oa(T0.AddHours(-1)), Oa(T0.AddHours(4)));
            chart.Plot.Axes.AutoScale();
            using var render = chart.Plot.GetImage(1000, 400);

            return hover.HoverTextAt(chart.Plot.GetPixel(new ScottPlot.Coordinates(Oa(T0), 168)));
        });

        Assert.NotNull(text);
        var lines = text!.Split('\n');
        Assert.Equal("LATCH_EX", lines[0]);
        Assert.Equal("4 ms", lines[1]);
        Assert.Equal("03:00:00", lines[2]);
    }

    [Fact]
    public void HoverInTheLowerPartOfAnUpperSegment_NamesThatSegment_NotTheOneBelow()
    {
        var text = StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var hover = new ChartHoverHelper(chart, "ms", displayZone: () => TimeZoneInfo.Utc);
            var data = Waits((T0, "LATCH_EX", 100), (T0, "CXCONSUMER", 164), (T0.AddHours(3), "CXCONSUMER", 40));
            ViewerServerTab.AddWaitingTaskBars(chart.Plot, hover, data, Oa(T0.AddHours(-1)), Oa(T0.AddHours(4)));
            chart.Plot.Axes.AutoScale();
            using var render = chart.Plot.GetImage(1000, 400);

            /* 25 ms into LATCH_EX's 164 to 264 segment: nearer the top of CXCONSUMER (164) than its own top (264). */
            return hover.HoverTextAt(chart.Plot.GetPixel(new ScottPlot.Coordinates(Oa(T0), 189)));
        });

        Assert.NotNull(text);
        var lines = text!.Split('\n');
        Assert.Equal("LATCH_EX", lines[0]);
        Assert.Equal("100 ms", lines[1]);
    }

    /// <summary>#13512: bars of one plot can differ in width. Each is found over its own width, and a bar drawn beside its hour names the time it was given.</summary>
    [Fact]
    public void HoverOverBarsOfTwoWidths_FindsEachOverItsOwnWidth()
    {
        var (narrow, wide) = (Oa(T0), Oa(T0.AddHours(2)));
        var (besideNarrow, inWide, onNarrow) = StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var hover = new ChartHoverHelper(chart, "events", displayZone: () => TimeZoneInfo.Utc);
            hover.Add(chart.Plot.Add.Bars(new[]
            {
                new ScottPlot.Bar { Position = narrow, Value = 5, Size = 8 / 1440.0 },
                new ScottPlot.Bar { Position = wide, Value = 5, Size = 60 / 1440.0 },
            }), "Pressure", new Dictionary<double, double> { [narrow] = Oa(T0.AddMinutes(9)) });
            chart.Plot.Axes.SetLimits(Oa(T0.AddHours(-1)), Oa(T0.AddHours(3)), 0, 10);
            using var render = chart.Plot.GetImage(1000, 400);
            string? At(DateTime x) => hover.HoverTextAt(chart.Plot.GetPixel(new ScottPlot.Coordinates(Oa(x), 3)));
            return (At(T0.AddMinutes(25)), At(T0.AddMinutes(120 + 25)), At(T0));
        });

        Assert.Null(besideNarrow);
        Assert.Contains("05:00:00", inWide, StringComparison.Ordinal);
        Assert.Contains("03:09:00", onNarrow, StringComparison.Ordinal);
    }

    /// <summary>#13821: the CSV rows of a chart with a line, bars and the flat line of an empty chart.</summary>
    [Fact]
    public void ExportRows_AreTheLinesPoints_AndEachBarsOwnHeight_WithoutTheFlatLineOfAnEmptyChart()
    {
        var plot = new ScottPlot.Plot();
        var lower = plot.Add.Bars(new[]
        {
            new ScottPlot.Bar { Position = 10, ValueBase = 0, Value = 3 },
            new ScottPlot.Bar { Position = 11, ValueBase = 0, Value = 0 },
        });
        lower.LegendText = "A";
        var upper = plot.Add.Bars(new[] { new ScottPlot.Bar { Position = 10.2, ValueBase = 3, Value = 8 } });
        upper.LegendText = "B";

        var line = plot.Add.Scatter(new[] { 10.0, 10.5, 11.0 }, new[] { 7.0, double.NaN, 0.0 });
        line.LegendText = "L";
        ChartAxisStart.Baseline(plot.Add.Scatter(new[] { 9.0, 12.0 }, new[] { 0.0, 0.0 })).LegendText = "Blocking";

        var rows = ChartExportRows.Of(plot, bars => ReferenceEquals(bars, upper) ? new Dictionary<double, double> { [10.2] = 10 } : null);

        Assert.Equal(new[] { ("L", 10.0, 7.0), ("L", 11.0, 0.0), ("A", 10.0, 3.0), ("B", 10.0, 5.0) }, rows.Select(r => (r.Series, r.X, r.Value)).ToArray());
    }

    /// <summary>#13821: a heatmap's rows are its drawn cells, with the count and not the scaled colour value.</summary>
    [Fact]
    public void HeatmapExportRows_AreTheCellsWithACount()
    {
        var counts = new double[,] { { 4, 0 }, { 0, 1 }, { 2, 0 } };

        var rows = ChartExportRows.OfHeatmap(new[] { T0, T0.AddMinutes(5) }, new[] { "0-1ms", "1-10ms", ">10ms" }, counts);

        Assert.Equal(new[] { ("0-1ms", Oa(T0), 4.0), (">10ms", Oa(T0), 2.0), ("1-10ms", Oa(T0.AddMinutes(5)), 1.0) }, rows.Select(r => (r.Series, r.X, r.Value)).ToArray());
    }
}
