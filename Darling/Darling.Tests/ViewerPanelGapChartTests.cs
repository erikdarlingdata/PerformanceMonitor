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
using System.Reflection;
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using ScottPlot.Plottables;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/// <summary>The Viewer's CPU Total line and Plan Cache line (#12805). Lite's twin is PanelGapChartTests.</summary>
[Collection("application-theme")]
public sealed class ViewerPanelGapChartTests
{
    private const BindingFlags Instance = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public void TheCharts_DrawTotalCpuAndPlanCache()
    {
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }
            try
            {
                var tab = new ViewerServerTab(
                    new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
                    new DarlingServer(1, "panel-gaps", "panel-gaps", true, null));
                var start = new DateTime(2026, 1, 1, 12, 0, 0);
                tab.RenderCpuChart(
                    new List<CpuUtilizationSample> { new(start, 30, 10, 40), new(start.AddMinutes(1), 20, null, null) },
                    start, start.AddHours(1));
                var total = Line(tab, "CpuChart", "Total");
                Assert.Equal(40, total[0]);
                Assert.True(double.IsNaN(total[1]));

                typeof(ViewerServerTab).GetMethod("RenderMemoryChart", Instance)!.Invoke(tab, new object[]
                {
                    new List<MemoryTrendPoint> { new(start, 0, 0, 0, 2048) }, new List<MemoryGrantTrendPoint>(), start, start.AddHours(1),
                });
                Assert.Equal(2, Line(tab, "MemoryChart", "Plan Cache")[0]);
            }
            finally
            {
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
            return true;
        });
    }

    private static double[] Line(ViewerServerTab tab, string chart, string legend) =>
        ((WpfPlot)tab.FindName(chart)).Plot.GetPlottables<Scatter>()
            .Single(l => l.LegendText == legend).Data.GetScatterPoints().Select(p => p.Y).ToArray();
}
