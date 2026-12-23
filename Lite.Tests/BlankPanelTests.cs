/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: no grid and no chart is left blank.</summary>
public sealed class BlankPanelTests
{
    [Fact]
    public void An_empty_grid_yields_to_its_cells_message_only_while_that_message_speaks()
        => StaTestThread.Run(() =>
        {
            var cell = new Grid();
            var grid = new DataGrid { Name = "DeadlockGrid" };
            var message = new TextBlock { Name = "DeadlockEmptyMessage", Visibility = Visibility.Collapsed };
            cell.Children.Add(grid);
            cell.Children.Add(message);
            EmptyState.SetText(grid, "No rows in the selected time range.");

            EmptyState.Show(grid, true);
            var own = cell.Children.OfType<TextBlock>().Single(t => t.Name == EmptyState.ElementName + "_DeadlockGrid");
            Assert.Equal("No rows in the selected time range.", own.Text);
            Assert.Equal(Visibility.Visible, own.Visibility);

            message.Text = "No deadlocks.";
            message.Visibility = Visibility.Visible;
            Assert.Equal(Visibility.Collapsed, own.Visibility);

            message.Text = "";
            Assert.Equal(Visibility.Visible, own.Visibility);

            EmptyState.Show(grid, false);
            Assert.Equal(Visibility.Collapsed, own.Visibility);
            return true;
        });

    [Fact]
    public void A_chart_read_with_no_points_says_so()
        => StaTestThread.Run(() =>
        {
            var from = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).ToOADate();
            var helper = new ChartRenderHelper();

            var scheduler = new ScottPlot.WPF.WpfPlot();
            new CpuSchedulerChartRenderer(helper, t => t, null)
                .Render(scheduler, null, Array.Empty<PerformanceMonitor.Common.ICpuSchedulerTrendPoint>(), from, from + 1);
            Assert.Contains("CPU scheduler", Said(scheduler), StringComparison.Ordinal);

            var sessions = new ScottPlot.WPF.WpfPlot();
            new SessionStatsChartRenderer(helper, t => t, null)
                .Render(sessions, null, Array.Empty<PerformanceMonitor.Common.ISessionStatsPoint>(), from, from + 1);
            Assert.Contains("Session Stats", Said(sessions), StringComparison.Ordinal);

            var latches = new ScottPlot.WPF.WpfPlot();
            new GroupedTrendChartRenderer(helper, t => t, null)
                .Render(latches, null, Array.Empty<DateTime>(), t => t, _ => "", _ => 0.0, "Latch Waits", "ms/sec", from, from + 1);
            Assert.Contains("Latch Waits", Said(latches), StringComparison.Ordinal);
            return true;
        });

    private static string Said(ScottPlot.WPF.WpfPlot chart)
    {
        Assert.Empty(chart.Plot.GetPlottables<ScottPlot.Plottables.Scatter>());
        return string.Join(" ", chart.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => t.LabelText)
                .Concat(chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>().Select(a => a.LabelText)))
            .Replace('\n', ' ');
    }
}
