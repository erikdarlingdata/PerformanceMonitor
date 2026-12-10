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
using PerformanceMonitor.Ui;
using ScottPlot;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10497: an Overview timeline lane with no fixed limits padded a flat series' range to two units, so ScottPlot put a tick every half
/// unit and the whole-number labels read 18,001, 18,000, 18,000, 18,000, 17,999. These tests build a lane the way the Overview does
/// (<see cref="TimelineLaneYRange"/> for the range, <see cref="LaneTopTickHeadroom"/> for the top tick), render it headlessly, and read
/// the labels ScottPlot drew. Same cases as Darling.Tests' twin.
/// </summary>
public sealed class TimelineLaneYRangeTests
{
    private static List<string> LabelsOf(double minVal, double maxVal, float height)
    {
        var plot = new Plot();
        plot.Axes.Top.IsVisible = false;
        plot.Axes.Bottom.MaximumSize = 6;
        plot.Axes.SetLimitsX(0, 1);
        plot.Axes.Left.TickGenerator = new MinimumTickGenerator(); // what the chart theme installs

        TimelineLaneYRange.Apply(plot, minVal, maxVal);
        LaneTopTickHeadroom.Apply(plot, height);
        plot.RenderInMemory(LaneAxisAligner.MeasureWidth, (int)height);

        var limits = plot.Axes.GetLimits();
        return plot.Axes.Left.TickGenerator.Ticks
            .Where(t => t.IsMajor && !string.IsNullOrEmpty(t.Label) && t.Position >= limits.Bottom && t.Position <= limits.Top)
            .OrderBy(t => t.Position)
            .Select(t => t.Label)
            .ToList();
    }

    [Theory]
    [InlineData(18000, 18000, 60)] // the seeded Buffer Pool MB lane: flat at a large value
    [InlineData(18000, 18000, 130)]
    [InlineData(18000, 18000, 300)]
    [InlineData(18000.0, 18000.4, 130)] // nearly flat
    [InlineData(17990, 18010, 130)] // nearly flat, a little wider than the padding floor
    [InlineData(1000000, 1000000, 130)] // flat at a larger value
    [InlineData(5, 5, 130)] // flat at a small value
    [InlineData(0.3, 0.3, 130)] // flat below one
    [InlineData(0, 0, 130)] // flat at zero
    [InlineData(0.001, 0.002, 130)] // nearly flat, tiny
    [InlineData(0, 5000, 130)] // an ordinary spread
    [InlineData(120, 340, 130)] // an ordinary spread that does not start at zero
    public void NoTwoTickLabelsOnALaneReadTheSame(double minVal, double maxVal, float height)
    {
        var labels = LabelsOf(minVal, maxVal, height);

        Assert.True(labels.Count >= 2, $"the lane has {labels.Count} labelled ticks: {string.Join(" | ", labels)}");
        Assert.True(labels.Distinct().Count() == labels.Count, $"two labels read the same: {string.Join(" | ", labels)}");
    }

    [Theory]
    [InlineData(0, 5000)]
    [InlineData(120, 340)]
    [InlineData(0, 40)]
    public void ARangeWiderThanTheFloorKeepsThePaddingItAlwaysGot(double minVal, double maxVal)
    {
        var padding = Math.Max((maxVal - minVal) * 0.1, 1);

        var (min, max) = TimelineLaneYRange.Compute(minVal, maxVal);

        Assert.Equal(Math.Max(0, minVal - padding), min, 9);
        Assert.Equal(maxVal + padding, max, 9);
    }

    [Fact]
    public void AFlatSeriesAtALargeValueIsCentredOnItsValue()
    {
        var (min, max) = TimelineLaneYRange.Compute(18000, 18000);

        Assert.True(min < 18000 && max > 18000, $"{min} to {max} does not hold the series");
        Assert.True(max - min >= 18000 * ChartYSpan.MinimumRelativeSpan, $"{min} to {max} is narrower than the floor");
    }
}
