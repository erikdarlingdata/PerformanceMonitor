/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: a chart read with no points says so.</summary>
public sealed class ViewerBlankChartTests
{
    [Fact]
    public void A_session_chart_with_no_points_says_so()
        => StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var from = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).ToOADate();

            new SessionStatsChartRenderer(new ChartRenderHelper(), t => t, null)
                .Render(chart, null, Array.Empty<PerformanceMonitor.Common.ISessionStatsPoint>(), from, from + 1);

            var said = chart.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => t.LabelText)
                .Concat(chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>().Select(a => a.LabelText));
            Assert.Contains("Session Stats", string.Join(" ", said).Replace('\n', ' '), StringComparison.Ordinal);
            return true;
        });
}
