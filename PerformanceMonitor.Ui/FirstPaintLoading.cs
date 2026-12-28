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
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #8647, #13885: what a sub-tab shows while it has no answer for the picked choice, so unread does not look like read.
/// <para><see cref="Show"/> gives each chart and <see cref="PerformanceCalendar"/> under a tab the loading look once, and each grid and
/// time strip once per choice (<see cref="ChoiceOf"/>). A chart names its dates on its axis, so it keeps its lines until the read draws.
/// Composite controls with their own first-paint look (Overview lanes) are not entered.</para>
/// <para><see cref="Resolve"/> runs when the pass that read the tab ends: an on-screen surface still loading becomes empty or
/// loses the text. An off-screen one is left for the pass that reads it, unless it is on a sub-tab whose strip is read whole.</para>
/// </summary>
public sealed class FirstPaintLoading
{
    private readonly ChartRenderHelper _charts;
    private readonly Action<ScottPlot.WPF.WpfPlot> _prepare;
    private readonly HashSet<TabControl> _readPerPick;
    private readonly HashSet<ScottPlot.WPF.WpfPlot> _primedCharts = new();

    /// <param name="charts">The helper that draws the chart looks, the host's own, so its loading marks and its empty looks agree.</param>
    /// <param name="prepare">Styles a chart for the host's theme before the look is drawn on it.</param>
    /// <param name="readPerPick">The sub-tab strips whose pass reads only the picked page. The pass of any other strip reads every page.</param>
    public FirstPaintLoading(ChartRenderHelper charts, Action<ScottPlot.WPF.WpfPlot> prepare, params TabControl[] readPerPick)
    {
        ArgumentNullException.ThrowIfNull(charts);
        ArgumentNullException.ThrowIfNull(prepare);
        ArgumentNullException.ThrowIfNull(readPerPick);
        _charts = charts;
        _prepare = prepare;
        _readPerPick = new HashSet<TabControl>(readPerPick);
    }

    /// <summary>
    /// #13885: what a person has picked now that decides the answer of a grid or a time strip. One value for ever for a surface no pick
    /// changes, which then keeps its rows. Null: only the first paint counts.
    /// </summary>
    public Func<FrameworkElement, object?>? ChoiceOf { get; init; }

    /// <summary>Gives every chart, grid and calendar under <paramref name="root"/> that has not had it the loading look.</summary>
    public void Show(DependencyObject? root) => Walk(root, show: true, read: false, failed: false);

    /// <summary>Ends the loading look on every surface under <paramref name="root"/> that the pass read and drew nothing on: those on
    /// screen, and those on the unpicked pages of a strip that is read whole. A time strip has its own read, which can end later, so it is
    /// ended only when the pass <paramref name="failed"/>. A pass whose choice another pick replaced ends nothing (#13885).</summary>
    public void Resolve(DependencyObject? root, bool failed = false)
    {
        if (!ReadChoice.IsOutdated)
        {
            Walk(root, show: false, read: false, failed);
        }
    }

    /// <summary>Whether the pass read <paramref name="child"/> although it is off screen.</summary>
    private bool PageIsRead(DependencyObject node, DependencyObject child, bool read)
    {
        if (node is not TabControl strip || child is not TabItem { IsSelected: false })
        {
            return read;
        }

        return !_readPerPick.Contains(strip) && (read || strip.IsVisible);
    }

    /// <param name="read">The pass read this node's page although it is off screen.</param>
    private void Walk(DependencyObject? node, bool show, bool read, bool failed)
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
                else if (read || chart.IsVisible)
                {
                    _charts.ResolveLoadingChart(chart);
                }

                return;

            case DataGrid grid:
                /* #8728: a grid its own Visibility hides (the Queries sub-tabs' comparison grids sit in the same cell as the main grid and
                   are collapsed until a comparison is on) gets no "Loading..." without rows and has any it carries ended. It has no rows to wait for and
                   it is never on screen, so the resolve pass below skipped it and its text stayed up over the main grid's rows. This tests
                   the grid's own Visibility, not IsVisible: a grid in a sub-tab not yet picked is not IsVisible but still gets its text. */
                if (show)
                {
                    if (grid.Visibility == Visibility.Visible || grid.ItemsSource is not null)
                    {
                        EmptyState.ShowLoadingUntilRead(grid, ChoiceOf?.Invoke(grid));
                    }
                }
                else if ((read || grid.IsVisible || grid.Visibility != Visibility.Visible) && EmptyState.IsShowingLoading(grid))
                {
                    if (failed) EmptyState.EndUnread(grid);
                    else EmptyState.ShowLoading(grid, false);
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
                else if (read || calendar.IsVisible)
                {
                    calendar.IsLoading = false;
                }

                return;

            case ITimeStrip strip:
                if (show)
                {
                    strip.ShowLoadingUntilRead(ChoiceOf?.Invoke((FrameworkElement)strip));
                }
                else if (failed && (read || ((FrameworkElement)strip).IsVisible))
                {
                    strip.EndUnread();
                }

                return;

            case UserControl:
                /* A composite control draws its own first paint. */
                return;
        }

        /* A list, because a grid under this node can get a cell of its own on the way. */
        foreach (var child in LogicalTreeHelper.GetChildren(node).Cast<object>().ToList())
        {
            if (child is DependencyObject next)
            {
                Walk(next, show, PageIsRead(node, next, read), failed);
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
