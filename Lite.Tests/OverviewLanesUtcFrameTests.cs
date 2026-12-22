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
using Darling.Tests;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4766: the Overview lanes and the server tab's CPU chart plot the naive-UTC instant of each sample as their X
/// value. The display mode (UTC, this machine's zone, or the server's own clock) is applied only to TEXT: the tick
/// labels, with the ticks themselves at whole wall-clock times of the display zone, and the crosshair time. Switching
/// the mode therefore relabels the lanes and moves no point, a sample from before a clock change sits where it
/// happened, and the two readings of the repeated autumn hour are two points.
///
/// <para>The tab's own loads are run over seeded rows in <c>ChartUtcFrameBehaviourTests</c>. The window arithmetic is
/// tested on its own in <c>OverviewComparisonWindowOffsetTests</c> and <c>TimeWindowsTests</c>.</para>
/// </summary>
public sealed class OverviewLanesUtcFrameTests
{
    private static DateTime Utc(int y, int mo, int d, int h, int mi) => new(y, mo, d, h, mi, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// Every lane that has rows draws its ticks in the zone the tab hands <c>Initialize</c>: in a zone half an hour off UTC the
    /// whole-hour ticks of the wall clock sit at :30 past the UTC hour. A lane with no rows is the empty look (#8644): the one muted
    /// sentence, no axes and no ticks, so it has no zone to draw in; it gets its UTC axis back the moment rows arrive.
    /// </summary>
    [Fact]
    public void EveryLaneWithRows_DrawsItsTicksInTheDisplayZone_AndAnEmptyLaneDrawsNone() =>
        StaTestThread.Run(() =>
        {
            var zone = TimeZoneInfo.CreateCustomTimeZone("test+5:30", TimeSpan.FromMinutes(330), "test+5:30", "test+5:30");
            var lanes = new CorrelatedTimelineLanesControl();
            lanes.Initialize(null!, 1, () => zone);

            var to = DateTime.UtcNow;
            var from = to.AddHours(-6);
            List<(double Time, double Value)> Rows(double low, double high) =>
                Enumerable.Range(0, 24).Select(i => (from.ToOADate() + (to - from).TotalDays * i / 23.0, low + (high - low) * i / 23.0)).ToList();
            lanes.UpdateCpuLane(Rows(5, 90), Rows(8, 95));
            lanes.UpdateLane(lanes.WaitStatsChart, "Wait", Rows(150, 900), "#FFB74D");
            lanes.UpdateBlockingLane(Rows(1, 6), Rows(0, 2));
            lanes.UpdateLane(lanes.MemoryChart, "Buffer Pool", Rows(2000, 9000), "#4FC3F7");
            lanes.UpdateLane(lanes.FileIoChart, "I/O", [], "#81C784");
            lanes.SyncXAxes(6, null, null);

            foreach (var chart in new[] { lanes.CpuChart, lanes.WaitStatsChart, lanes.BlockingChart, lanes.MemoryChart })
            {
                chart.Plot.RenderInMemory(600, 200);
                var generator = Assert.IsType<DisplayZoneTickGenerator>(chart.Plot.Axes.Bottom.TickGenerator);
                var majors = generator.Ticks.Where(t => t.IsMajor).Select(t => DateTime.FromOADate(t.Position)).ToList();
                Assert.NotEmpty(majors);
                Assert.True(majors.All(t => (t.Minute % 30) == 0), "the ticks are at whole half hours of the zone");
                Assert.True(majors.Any(t => t.Minute == 30), "the ticks are at whole wall-clock times of the zone, not of UTC");
            }

            var empty = lanes.FileIoChart;
            Assert.False(empty.Plot.Axes.Bottom.IsVisible);
            Assert.False(empty.Plot.Axes.Left.IsVisible);
            Assert.False(empty.Plot.Grid.IsVisible);
            Assert.Contains(empty.Plot.GetPlottables<ScottPlot.Plottables.Annotation>(), a => a.LabelText.Replace("\n", " ") == "No I/O Latency data in this window");
        });

    /// <summary>
    /// The drill from a lane: the clicked X is the instant, with no conversion, and it reaches the host as it is.
    /// The two readings of the repeated autumn hour (05:30 and 06:30 UTC on 1 November 2026 both read 01:30 on a US
    /// Eastern clock) stay two instants an hour apart, so a drill on each opens its own window.
    /// </summary>
    [Fact]
    public void TheDrill_IsTheClickedInstant_AndTheRepeatedHourKeepsItsTwoOccurrences()
    {
        var first = Utc(2026, 11, 1, 5, 30);
        var second = Utc(2026, 11, 1, 6, 30);

        Assert.Equal(first, CorrelatedTimelineLanesControl.DrillInstant(first.ToOADate()));
        Assert.Equal(second, CorrelatedTimelineLanesControl.DrillInstant(second.ToOADate()));
        Assert.NotEqual(
            TimeWindows.Drill(CorrelatedTimelineLanesControl.DrillInstant(first.ToOADate()), 30, 30),
            TimeWindows.Drill(CorrelatedTimelineLanesControl.DrillInstant(second.ToOADate()), 30, 30));
    }

    /* The text of the method that starts at the signature, up to its closing brace: these files indent members by four
       spaces, so the first "\n    }\n" after the signature is the end of that member. */
}
