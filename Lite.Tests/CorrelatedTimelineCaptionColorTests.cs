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
using System.Windows.Documents;
using System.Windows.Media;
using PerformanceMonitorLite.Controls;
using ScottPlot.Plottables;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: the CPU and Blocking lanes draw two series and no legend, so each name in the caption takes its series' color.</summary>
[Collection("application-theme")]
public sealed class CorrelatedTimelineCaptionColorTests
{
    private static List<(double Time, double Value)> Points(double value) =>
        [(DateTime.UtcNow.AddMinutes(-20).ToOADate(), value), (DateTime.UtcNow.AddMinutes(-10).ToOADate(), value)];

    private static Color Ink(Run run) => ((SolidColorBrush)run.Foreground).Color;

    private static Color Of(ScottPlot.Color color) => Color.FromRgb(color.R, color.G, color.B);

    [Fact]
    public void EachNameInALaneCaption_IsDrawnInItsSeriesColor()
    {
        StaTestThread.Run(() =>
        {
            var control = new CorrelatedTimelineLanesControl();
            control.UpdateCpuLane(Points(20), Points(40));
            control.UpdateBlockingLane(Points(3), Points(1));

            var lines = control.CpuChart.Plot.GetPlottables<Scatter>().ToDictionary(s => s.LegendText, s => Of(s.Color));
            Assert.Equal(lines["SQL"], Ink(control.CpuCaptionSql));
            Assert.Equal(lines["Total"], Ink(control.CpuCaptionTotal));

            var bars = control.BlockingChart.Plot.GetPlottables<BarPlot>().Select(b => Of(b.Bars.First().FillColor)).ToList();
            Assert.Equal(bars[0], Ink(control.BlockingCaptionBlocking));
            Assert.Equal(bars[1], Ink(control.BlockingCaptionDeadlocks));
        });
    }
}
