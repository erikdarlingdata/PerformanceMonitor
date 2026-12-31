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
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8109: the Memory Pressure Events chart (Lite's Memory tab and the Viewer's twin) bins pressure samples by hour and draws two
/// stacks per hour, SQL Server and Operating System, each stacked medium under severe. A bar's position is its centre, so an hour's
/// stacks have to be placed off the hour's midpoint, not off its starting tick: then every stack lies inside its own hour, the
/// first hour is not cut by the axis start, and the newest, partial hour is drawn between its tick and now. An hour that an end of
/// the axis cuts has its stacks in the part that shows (#13512).
/// </summary>
public sealed class MemoryPressureBarsTests
{
    private static readonly DateTime Hour14 = new(2026, 11, 3, 14, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Hour16 = Hour14.AddHours(2);

    [Fact]
    public void AnHoursStacks_LieInsideTheHour_SqlServerLeftOfTheMidpoint_OperatingSystemRight()
    {
        var hours = Place(TimeZoneInfo.Utc,
            (Hour14.AddMinutes(5), 2, 0),
            (Hour14.AddMinutes(20), 2, 2),
            (Hour14.AddMinutes(40), 3, 3));

        var hour = Assert.Single(hours);
        Assert.Equal(Hour14, (DateTime)hour.HourStartUtc);
        Assert.Equal(2, (int)hour.SqlMedium);
        Assert.Equal(1, (int)hour.SqlSevere);
        Assert.Equal(1, (int)hour.OsMedium);
        Assert.Equal(1, (int)hour.OsSevere);

        double half = hour.BarSize / 2;
        double start = Hour14.ToOADate();
        double end = Hour14.AddHours(1).ToOADate();
        double midpoint = start + (end - start) / 2;
        double sql = (double)hour.SqlStackPosition;
        double os = (double)hour.OsStackPosition;

        Assert.True(sql - half >= start, $"the SQL Server stack starts at {At(sql - half)}, before the hour's 14:00 tick");
        Assert.True(sql + half <= midpoint, $"the SQL Server stack ends at {At(sql + half)}, past the hour's midpoint");
        Assert.True(os - half >= midpoint, $"the Operating System stack starts at {At(os - half)}, before the hour's midpoint");
        Assert.True(os + half <= end, $"the Operating System stack ends at {At(os + half)}, past the next hour's tick");
    }

    [Fact]
    public void TheFirstHour_IsNotClippedByTheAxisStart()
    {
        /* The window starts at 14:00, the hour the first samples fall in. */
        double xMin = Hour14.ToOADate();
        var hour = Assert.Single(Place(TimeZoneInfo.Utc, (Hour14.AddMinutes(5), 2, 0), (Hour14.AddMinutes(20), 2, 0)));

        double half = hour.BarSize / 2;
        double leftEdge = (double)hour.SqlStackPosition - half;
        Assert.True(leftEdge >= xMin, $"the first hour's SQL Server stack starts at {At(leftEdge)}, before the window's 14:00 start, so the axis cuts it");
    }

    [Fact]
    public void TheNewestPartialHour_IsDrawnAfterItsOwnTick_BeforeNow()
    {
        var now = Hour16.AddMinutes(42);
        var hour = Assert.Single(Place(TimeZoneInfo.Utc, (Hour16.AddMinutes(10), 2, 0), (Hour16.AddMinutes(30), 3, 0)));

        Assert.Equal(Hour16, (DateTime)hour.HourStartUtc);
        double half = hour.BarSize / 2;
        double sql = (double)hour.SqlStackPosition;
        Assert.True(sql - half >= Hour16.ToOADate(), $"the newest hour's SQL Server stack starts at {At(sql - half)}, left of its 16:00 tick, so the stretch from the tick to now reads as empty");
        Assert.True(sql + half <= now.ToOADate(), $"the newest hour's SQL Server stack ends at {At(sql + half)}, past now ({At(now.ToOADate())})");
    }

    [Fact]
    public void Samples_AreBinnedByHour_OldestFirst_OnlyHoursWithPressure()
    {
        var hours = Place(TimeZoneInfo.Utc,
            (Hour16.AddMinutes(1), 0, 2),
            (Hour14.AddMinutes(59), 2, 0),
            (Hour16.AddMinutes(59), 0, 3),
            (Hour14.AddMinutes(0), 3, 0));

        Assert.Equal(2, hours.Count);
        Assert.Equal(Hour14, (DateTime)hours[0].HourStartUtc);
        Assert.Equal((1, 1, 0, 0), ((int)hours[0].SqlMedium, (int)hours[0].SqlSevere, (int)hours[0].OsMedium, (int)hours[0].OsSevere));
        Assert.Equal(Hour16, (DateTime)hours[1].HourStartUtc);
        Assert.Equal((0, 0, 1, 1), ((int)hours[1].SqlMedium, (int)hours[1].SqlSevere, (int)hours[1].OsMedium, (int)hours[1].OsSevere));
    }

    [Fact]
    public void AHalfHourDisplayZone_BinsOnItsOwnHourEdges_WhereTheTicksAre()
    {
        /* +05:30: 14:05 UTC is 19:35 there, in the hour that began at 19:00, which is 13:30 UTC; 14:40 UTC is 20:10, the hour from 14:30 UTC. */
        var halfHour = TimeZoneInfo.CreateCustomTimeZone("half-hour-zone", TimeSpan.FromMinutes(330), "half-hour-zone", "half-hour-zone");
        var hours = Place(halfHour, (Hour14.AddMinutes(5), 2, 0), (Hour14.AddMinutes(40), 2, 0));

        Assert.Equal(2, hours.Count);
        Assert.Equal(Hour14.AddMinutes(-30), (DateTime)hours[0].HourStartUtc);
        Assert.Equal(Hour14.AddMinutes(30), (DateTime)hours[1].HourStartUtc);

        double half = hours[0].BarSize / 2;
        double tick = Hour14.AddMinutes(-30).ToOADate();
        double nextTick = Hour14.AddMinutes(30).ToOADate();
        double sql = (double)hours[0].SqlStackPosition;
        double os = (double)hours[0].OsStackPosition;
        Assert.True(sql - half >= tick && os + half <= nextTick, $"the 13:30 hour's stacks span {At(sql - half)} to {At(os + half)}, outside the zone's hour");
    }

    /// <summary>
    /// Every hour with an event has both stacks inside the axis, wide enough to see, and no stack covers another: a range of minutes, a range
    /// that ends or starts just inside an hour, a short one across two or three hours, and an event exactly on the end of the range.
    /// </summary>
    [Theory]
    [InlineData(0, 15, new[] { 5 })]
    [InlineData(-300, 2, new[] { -30, 1 })]
    [InlineData(-300, 0, new[] { -30, 0 })]
    [InlineData(-1, 300, new[] { -1, 30 })]
    [InlineData(-10, 5, new[] { -5, 1 })]
    [InlineData(-2, 61, new[] { -1, 30, 61 })]
    public void AnHourTheAxisCuts_HasBothStacksInView_AndCoversNoNeighbour(int startMinute, int endMinute, int[] eventMinutes)
    {
        var (start, end) = (Hour14.AddMinutes(startMinute), Hour14.AddMinutes(endMinute));
        var hours = MemoryPressureBars.Place(eventMinutes.Select(m => (Hour14.AddMinutes(m), 2, 2)), TimeZoneInfo.Utc, start, end);

        Assert.Equal(eventMinutes.Select(m => Math.Floor(m / 60.0)).Distinct().Count(), hours.Count);
        var least = Math.Min(60, endMinute - startMinute) / 3.0 * 0.39 / 1440;
        var right = start.ToOADate();
        var named = MemoryPressureBars.HourByPosition(hours);
        foreach (var hour in hours)
        {
            Assert.True(hour.BarSize >= least, $"a stack of {hour.HourStartUtc:HH:mm} is {hour.BarSize * 1440:F1} minutes wide");
            foreach (var centre in new[] { hour.SqlStackPosition, hour.OsStackPosition })
            {
                Assert.True(centre - hour.BarSize / 2 >= right - 1e-7, $"a stack of {hour.HourStartUtc:HH:mm} starts at {At(centre - hour.BarSize / 2)}, before {At(right)}");
                right = centre + hour.BarSize / 2;
                Assert.Equal(hour.HourStartUtc, DateTime.FromOADate(named[centre]));
            }
        }

        Assert.True(right <= end.ToOADate() + 1e-7, $"the last stack ends at {At(right)}, past the end of the axis");
    }

    /// <summary>#13821: the two stacks of an hour stand beside each other, and the CSV gives both the hour they count.</summary>
    [Fact]
    public void BothStacksOfAnHour_AreExportedAtTheStartOfTheHour()
    {
        var hours = Place(TimeZoneInfo.Utc, (Hour14.AddMinutes(20), 2, 2));
        var plot = new ScottPlot.Plot();
        AddStacks(plot, Assert.Single(hours));

        var rows = ChartExportRows.Of(plot, _ => MemoryPressureBars.HourByPosition(hours));

        Assert.Equal(new[] { ("SQL Server", Hour14, 1.0), ("Operating System", Hour14, 1.0) }, rows.Select(r => (r.Series, DateTime.FromOADate(r.X), r.Value)).ToArray());
    }

    /// <summary>#13821: the hover over either stack names the same hour as the CSV.</summary>
    [Fact]
    public void HoverOverEitherStack_NamesTheStartOfTheHour()
    {
        var texts = StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var hover = new ChartHoverHelper(chart, "events", displayZone: () => TimeZoneInfo.Utc);
            var hours = Place(TimeZoneInfo.Utc, (Hour14.AddMinutes(20), 2, 2));
            var hour = Assert.Single(hours);
            foreach (var bars in AddStacks(chart.Plot, hour))
            {
                hover.Add(bars, bars.LegendText, MemoryPressureBars.HourByPosition(hours));
            }

            chart.Plot.Axes.SetLimits(Hour14.AddHours(-1).ToOADate(), Hour14.AddHours(2).ToOADate(), 0, 2);
            using var render = chart.Plot.GetImage(1000, 400);
            return new[] { hour.SqlStackPosition, hour.OsStackPosition }.Select(x => hover.HoverTextAt(chart.Plot.GetPixel(new ScottPlot.Coordinates(x, 0.5)))).ToList();
        });

        Assert.All(texts, text => Assert.Contains("14:00:00", text, StringComparison.Ordinal));
    }

    /// <summary>The two stacks of <paramref name="hour"/>, one event high, where the chart draws them.</summary>
    private static List<ScottPlot.Plottables.BarPlot> AddStacks(ScottPlot.Plot plot, MemoryPressureHour hour) =>
        new[] { ("SQL Server", hour.SqlStackPosition), ("Operating System", hour.OsStackPosition) }.Select(stack =>
        {
            var bars = plot.Add.Bars(new[] { new ScottPlot.Bar { Position = stack.Item2, Value = 1, Size = hour.BarSize } });
            bars.LegendText = stack.Item1;
            return bars;
        }).ToList();

    /// <summary>
    /// The first collection stores events from before it. The range starts at 10:50, collection began at 13:00 and the event was at 10:55: the
    /// axis reaches back to the event, and its bar is in view. With no such event the axis still starts at the first collection.
    /// </summary>
    [Fact]
    public void AnEventOlderThanTheFirstCollection_HasItsBarInView()
    {
        var (picked, end) = (Hour14.AddHours(-4).AddMinutes(50), Hour14.AddHours(1));
        var (first, collection) = (Hour14.AddHours(-4).AddMinutes(55), Hour14.AddHours(-1));
        var axis = ChartAxisStart.XStartWith(picked.ToOADate(), end.ToOADate(), collection, first);
        var hour = Assert.Single(MemoryPressureBars.Place(new[] { (first, 2, 0) }, TimeZoneInfo.Utc, DateTime.FromOADate(axis), end));

        Assert.InRange(axis, picked.ToOADate(), first.ToOADate());
        Assert.True(hour.SqlStackPosition - hour.BarSize / 2 >= axis - 1e-7, $"the bar starts at {At(hour.SqlStackPosition - hour.BarSize / 2)}, before the axis at {At(axis)}");
        Assert.Equal(ChartAxisStart.XStart(picked.ToOADate(), end.ToOADate(), collection), ChartAxisStart.XStartWith(picked.ToOADate(), end.ToOADate(), collection, Hour14));
    }

    /// <summary>The hours the chart draws for these samples on an axis that shows each of them whole.</summary>
    private static List<MemoryPressureHour> Place(TimeZoneInfo zone, params (DateTime SampleTimeUtc, int ProcessIndicator, int SystemIndicator)[] samples) =>
        MemoryPressureBars.Place(samples, zone, Hour14.AddHours(-12), Hour14.AddHours(12));

    private static string At(double oaDate) => DateTime.FromOADate(oaDate).ToString("HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);
}
