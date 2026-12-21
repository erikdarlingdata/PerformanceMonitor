/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #8647: what a sub-tab shows between being picked and its first read returning. A surface that has not been read must
/// not look like one that was read and found nothing.
///
/// <para><see cref="Show"/> walks the logical tree under a tab's content and gives each chart
/// (<see cref="ChartRenderHelper.RefreshLoadingChart"/>), grid (<see cref="EmptyState.ShowLoadingUntilRead"/>) and
/// <see cref="PerformanceCalendar"/> the loading look. The read that follows replaces it with rows or the empty-state sentence.</para>
///
/// <para><see cref="Resolve"/> runs when the pass that read the tab ends. An on-screen surface still loading was never
/// drawn on, so it becomes the empty look or loses the text. An off-screen one is left for the pass that reads it.</para>
///
/// <para>A surface is given the look once. Composite controls with a first-paint look of their own (the Overview lanes,
/// the time-range slicers) are not entered.</para>
/// </summary>
public sealed class FirstPaintLoading
{
    private readonly ChartRenderHelper _charts;
    private readonly Action<ScottPlot.WPF.WpfPlot> _prepare;
    private readonly HashSet<ScottPlot.WPF.WpfPlot> _primedCharts = new();

    /// <param name="charts">The helper that draws the chart looks, the host's own, so its loading marks and its empty looks agree.</param>
    /// <param name="prepare">Styles a chart for the host's theme before the look is drawn on it.</param>
    public FirstPaintLoading(ChartRenderHelper charts, Action<ScottPlot.WPF.WpfPlot> prepare)
    {
        ArgumentNullException.ThrowIfNull(charts);
        ArgumentNullException.ThrowIfNull(prepare);
        _charts = charts;
        _prepare = prepare;
    }

    /// <summary>Gives every chart, grid and calendar under <paramref name="root"/> that has not had it the loading look.</summary>
    public void Show(DependencyObject? root) => Walk(root, show: true);

    /// <summary>Ends the loading look on every surface under <paramref name="root"/> that is on screen and no read drew on.</summary>
    public void Resolve(DependencyObject? root) => Walk(root, show: false);

    private void Walk(DependencyObject? node, bool show)
    {
        if (node is null)
        {
            return;
        }

        switch (node)
        {
            case ScottPlot.WPF.WpfPlot chart:
                if (show)
                {
                    ShowChart(chart);
                }
                else if (chart.IsVisible)
                {
                    _charts.ResolveLoadingChart(chart);
                }

                return;

            case DataGrid grid:
                /* #8728: a grid its own Visibility hides (the Queries sub-tabs' comparison grids sit in the same cell as the main grid and
                   are collapsed until a comparison is on) gets no "Loading..." and has any it carries ended. It has no rows to wait for and
                   it is never on screen, so the resolve pass below skipped it and its text stayed up over the main grid's rows. This tests
                   the grid's own Visibility, not IsVisible: a grid in a sub-tab not yet picked is not IsVisible but still gets its text. */
                if (show)
                {
                    if (grid.Visibility == Visibility.Visible)
                    {
                        EmptyState.ShowLoadingUntilRead(grid);
                    }
                }
                else if ((grid.IsVisible || grid.Visibility != Visibility.Visible) && EmptyState.IsShowingLoading(grid))
                {
                    EmptyState.ShowLoading(grid, false);
                }

                return;

            case PerformanceCalendar calendar:
                if (show)
                {
                    if (_primedCalendars.Add(calendar))
                    {
                        calendar.IsLoading = true;
                    }
                }
                else if (calendar.IsVisible)
                {
                    calendar.IsLoading = false;
                }

                return;

            case UserControl:
                /* A composite control draws its own first paint. */
                return;
        }

        foreach (var child in LogicalTreeHelper.GetChildren(node))
        {
            if (child is DependencyObject next)
            {
                Walk(next, show);
            }
        }
    }

    private readonly HashSet<PerformanceCalendar> _primedCalendars = new();

    private void ShowChart(ScottPlot.WPF.WpfPlot chart)
    {
        /* A chart a read already drew on keeps its data. */
        if (!_primedCharts.Add(chart) || (chart.Plot.PlottableList.Count > 0 && !_charts.IsShowingLoading(chart)))
        {
            return;
        }

        _prepare(chart);
        _charts.RefreshLoadingChart(chart, TitleOf(chart), "");
    }

    /// <summary>The title of the card a chart sits in, the name its empty look will use; empty when it sits in none.</summary>
    private static string TitleOf(DependencyObject chart)
    {
        for (var parent = LogicalTreeHelper.GetParent(chart); parent is not null; parent = LogicalTreeHelper.GetParent(parent))
        {
            if (parent is ChartPanel panel)
            {
                return panel.Title;
            }
        }

        return string.Empty;
    }
}
