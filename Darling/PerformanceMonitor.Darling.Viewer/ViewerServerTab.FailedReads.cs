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
using System.Runtime.ExceptionServices;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #13846: a failed read empties the charts and grids it feeds and says so on them, so an earlier range's figures never
/// stand under the new range. <see cref="LoadParts"/> marks per read, <see cref="MarkPageNotLoaded"/> marks what a failed load left.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>What a marked surface says, the load that marked it, and the grid's own empty text to give back.</summary>
    private sealed record NotLoadedMark(int Load, string Text, string? OwnText);

    private readonly Dictionary<FrameworkElement, NotLoadedMark> _notLoadedMarks = new();
    private readonly Dictionary<ScottPlot.WPF.WpfPlot, int> _drawnInLoad = new();
    private readonly Dictionary<FrameworkElement, object?> _contentAtLoadStart = new();
    private int _loadNumber;

    /// <summary>What a surface says after a failed read. The first sentence is on screen, the reason is its tooltip.</summary>
    private static string NotLoadedText(string surface, string? read, Exception failure, bool hasRange = true) =>
        (hasRange ? "This range did not load. " : "This did not load. ") + ViewerRefreshFailure.PlainText(surface, read, failure: failure, hasRange: hasRange);

    /// <summary>Empties a chart or grid and shows <paramref name="text"/> in it until its next good read. A truncation banner is collapsed, a count goes blank.</summary>
    private void MarkNotLoaded(FrameworkElement surface, string text)
    {
        string? ownText = null;
        switch (surface)
        {
            case ScottPlot.WPF.WpfPlot chart:
                _chartHelper.ClearChart(chart);
                ViewerChartCards.AttachChart(chart);
                ApplyTheme(chart);
                ChartHoverHelper.ClearFor(chart);
                ChartPanel.ShowUnwatched(chart, text);
                break;

            case DataGrid grid:
                ownText = EmptyState.GetText(grid);
                if (_notLoadedMarks.TryGetValue(grid, out var earlier) && ownText == earlier.Text)
                {
                    ownText = earlier.OwnText;
                }

                EmptyState.SetText(grid, text);
                if (_filterManagers.TryGetValue(grid, out var manager))
                {
                    manager.EmptyRows();
                }
                else
                {
                    grid.ItemsSource = null;
                }

                EmptyState.Show(grid, true);
                break;

            case TextBlock count when IsCount(count):
                count.Text = "";
                return;

            default:
                surface.Visibility = Visibility.Collapsed;
                return;
        }

        HideNoDataMessage(surface);
        _notLoadedMarks[surface] = new NotLoadedMark(_loadNumber, text, ownText);
    }

    /// <summary>A "no data" message in the surface's cell is about the earlier range, and it would hide the surface's own text.</summary>
    private static void HideNoDataMessage(FrameworkElement surface)
    {
        var anchor = surface.Parent is ChartPanel card ? card : surface;
        if (anchor.Parent is not Grid cell)
        {
            return;
        }

        foreach (var message in cell.Children.OfType<TextBlock>().Where(t => t.Name.EndsWith("NoDataMessage", StringComparison.Ordinal)
            && Grid.GetRow(t) == Grid.GetRow(anchor) && Grid.GetColumn(t) == Grid.GetColumn(anchor)))
        {
            message.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>Takes a surface's mark back. A text its loader wrote in the meantime stays.
    /// <paramref name="beforeFill"/>: the loader fills the grid next, so a grid without a filter manager hides its text now.</summary>
    private void ReleaseMark(FrameworkElement surface, bool beforeFill = false)
    {
        if (!_notLoadedMarks.Remove(surface, out var mark))
        {
            return;
        }

        switch (surface)
        {
            case ScottPlot.WPF.WpfPlot { Parent: ChartPanel { IsEmpty: true } card } chart when card.EmptyText == EmptyState.ShownText(mark.Text):
                ChartPanel.ShowUnwatched(chart, null);
                break;

            case DataGrid grid when EmptyState.GetText(grid) == mark.Text:
                EmptyState.SetText(grid, mark.OwnText);
                if (EmptyState.HoldsText(grid, mark.Text))
                {
                    EmptyState.Show(grid, _filterManagers.TryGetValue(grid, out var manager)
                        ? manager.AllRows is null or { Count: 0 }
                        : !beforeFill && grid.Items.Count == 0);
                }

                break;
        }
    }

    /// <summary>A draw replaces what the chart held: its mark goes, and the load that runs now does not empty it.</summary>
    private void NoteDrawn(ScottPlot.WPF.WpfPlot chart)
    {
        _drawnInLoad[chart] = _loadNumber;
        ReleaseMark(chart);
    }

    /// <summary>Counts the load and keeps what each grid of its page holds, to tell the ones it fills.</summary>
    private void BeginLoadMarks(int tabIndex)
    {
        _loadNumber++;
        _contentAtLoadStart.Clear();
        foreach (var surface in LoadedSurfaces(tabIndex))
        {
            if (surface is DataGrid grid)
            {
                _contentAtLoadStart[surface] = ContentOf(grid);
            }
        }
    }

    private object? ContentOf(DataGrid grid) => _filterManagers.TryGetValue(grid, out var manager) ? manager.AllRows : grid.ItemsSource;

    /// <summary>Whether the load that runs now drew, filled or marked the surface.</summary>
    private bool TouchedInThisLoad(FrameworkElement surface) =>
        (_notLoadedMarks.TryGetValue(surface, out var mark) && mark.Load == _loadNumber)
        || (surface is ScottPlot.WPF.WpfPlot chart
            ? _drawnInLoad.TryGetValue(chart, out var load) && load == _loadNumber
            : surface is DataGrid grid && _contentAtLoadStart.TryGetValue(grid, out var before) && !ReferenceEquals(before, ContentOf(grid)));

    /// <summary>After a load that read its page: the marks of earlier loads on that page go.</summary>
    private void ReleaseEarlierMarks(int tabIndex)
    {
        if (_notLoadedMarks.Count == 0)
        {
            return;
        }

        foreach (var surface in LoadedSurfaces(tabIndex))
        {
            if (_notLoadedMarks.TryGetValue(surface, out var mark) && mark.Load < _loadNumber)
            {
                ReleaseMark(surface);
            }
        }
    }

    /// <summary>After a failed load: marks every surface of its page that the load did not draw, fill or mark itself.</summary>
    private void MarkPageNotLoaded(int tabIndex, string surfaceName, string? read, Exception failure)
    {
        if (!MarksWholePage(tabIndex))
        {
            return;
        }

        if (tabIndex == BlockingInnerTabIndex && BlockingSubTabs.SelectedIndex == BlockingStatsSubTabIndex && !TouchedInThisLoad(BlockingDurationChart))
        {
            UpdateBlockingStatsSummary(null, null, null, default);
        }

        if (tabIndex == SystemEventsInnerTabIndex && !TouchedInThisLoad(BadPagesChart)
            && SystemEventsSubTabControl.SelectedIndex is (SystemEventsCorruptionSubTabIndex or SystemEventsContentionSubTabIndex))
        {
            ShowSystemHealthChartsNote(null); // a note about the earlier range hides the charts
        }

        var text = NotLoadedText(surfaceName, read, failure, hasRange: tabIndex != ConfigurationInnerTabIndex);
        foreach (var surface in LoadedSurfaces(tabIndex))
        {
            /* A comparison grid that is off shares its cell with the main grid, so it gets no text (#8728). */
            if (!TouchedInThisLoad(surface) && surface is not DataGrid { Visibility: not Visibility.Visible })
            {
                MarkNotLoaded(surface, text);
            }
        }
    }

    /// <summary>The pages a failed load marks whole. The others show a failed read themselves.</summary>
    private bool MarksWholePage(int tabIndex) => !_server.IsPostgres && tabIndex switch
    {
        OverviewInnerTabIndex => false,
        DailySummaryInnerTabIndex => false, // its loader empties the calendar (#13806)
        LongQueriesInnerTabIndex => false, // keeps the earlier rows under a line that names them (#13606)
        QueriesInnerTabIndex => QueriesSubTabControl.SelectedIndex
            is PerformanceTrendsSubTabIndex or QueryHeatmapSubTabIndex or QueryStoreClutterSubTabIndex or PlanCorrectionsSubTabIndex,
        BlockingInnerTabIndex => BlockingSubTabs.SelectedIndex
            is BlockingTrendsSubTabIndex or BlockingStatsSubTabIndex or BlockingCurrentWaitsSubTabIndex,
        _ => true,
    };

    /// <summary>The charts, grids, truncation banners and row counts a load of the tab reads: of a strip read per pick, only the picked page.</summary>
    private List<FrameworkElement> LoadedSurfaces(int tabIndex)
    {
        var found = new List<FrameworkElement>();
        if (tabIndex >= 0 && tabIndex < InnerTabs.Items.Count)
        {
            CollectSurfaces((InnerTabs.Items[tabIndex] as TabItem)?.Content as DependencyObject, found);
        }

        return found;
    }

    private static bool IsCount(TextBlock text) => text.Name.EndsWith("CountIndicator", StringComparison.Ordinal);

    private void CollectSurfaces(DependencyObject? node, List<FrameworkElement> found)
    {
        switch (node)
        {
            case null:
                return;

            case ScottPlot.WPF.WpfPlot or DataGrid:
                found.Add((FrameworkElement)node);
                return;

            case TextBlock text:
                if (text.Name.EndsWith("TruncationBanner", StringComparison.Ordinal) || IsCount(text))
                {
                    found.Add(text);
                }

                return;

            case UserControl:
                return;

            case TabControl strip when strip == QueriesSubTabControl || strip == FileIoSubTabs || strip == BlockingSubTabs || strip == SystemEventsSubTabControl:
                CollectSurfaces((strip.SelectedItem as TabItem)?.Content as DependencyObject, found);
                return;
        }

        foreach (var child in LogicalTreeHelper.GetChildren(node))
        {
            CollectSurfaces(child as DependencyObject, found);
        }
    }

    /// <summary>
    /// The reads of one loader that joins several: the parts that answered are drawn, and <see cref="Finish"/> marks the ones that failed.
    /// Order: <see cref="SettleAsync"/> the join, ask <see cref="Answered"/> once per read, draw, <see cref="Finish"/>.
    /// <c>hasRange</c> is false for a page that reads the newest state, not a range.
    /// </summary>
    private sealed class LoadParts(ViewerServerTab tab, ViewerLoadTimer? timer, string surface, bool hasRange = true)
    {
        private readonly List<(string Read, Exception Failure, bool HasRange, FrameworkElement[] Surfaces)> _failed = [];
        private bool _anyAnswered;

        /// <summary>Waits for the join. A failed read does not throw here, a cancelled load does.</summary>
        internal static async Task SettleAsync(Task join)
        {
            var cancel = ViewerReadScope.Current;
            try
            {
                await join;
            }
            catch (Exception) when (!cancel.IsCancellationRequested)
            {
                /* Answered finds the failure on the read's own task. */
            }

            cancel.ThrowIfCancellationRequested();
        }

        /// <summary>True when the settled read has a result to draw. A failed one is kept with the surfaces it feeds, for <see cref="Finish"/>.</summary>
        internal bool Answered(Task read, string name, params FrameworkElement[] surfaces) => Answered(read, name, hasRange, surfaces);

        /// <summary>The same for a read that has a range of its own, or none, unlike the rest of its page.</summary>
        internal bool Answered(Task read, string name, bool readHasRange, params FrameworkElement[] surfaces)
        {
            if (read.IsCompletedSuccessfully)
            {
                _anyAnswered = true;
                /* A reload outside the tab's own refresh releases no earlier mark, and an answer without rows would keep its text. */
                foreach (var fed in surfaces)
                {
                    tab.ReleaseMark(fed, beforeFill: true);
                }

                return true;
            }

            /* A cancelled read of a load that is not cancelled is a timeout, so a failure. */
            _failed.Add((name, read.Exception?.InnerException ?? new TaskCanceledException(read), readHasRange, surfaces));
            return false;
        }

        /// <summary>Marks what the failed reads feed. Throws the first failure when no read answered, else reports each one and leaves the rest current.</summary>
        internal void Finish()
        {
            ViewerReadScope.Current.ThrowIfCancellationRequested();
            foreach (var (name, failure, readHasRange, surfaces) in _failed)
            {
                var read = timer?.FailedRead(failure);
                var text = NotLoadedText(surface, read?.Phase ?? name, failure, readHasRange);
                foreach (var fed in surfaces)
                {
                    tab.MarkNotLoaded(fed, text);
                }

                if (_anyAnswered)
                {
                    var report = ViewerRefreshFailure.Report($"{tab._server.DisplayName}: {surface}", read?.Phase ?? name, read?.Ms ?? 0, failure, hasRange: readHasRange);
                    tab._partialFailureText ??= report;
                }
            }

            if (_failed.Count > 0 && !_anyAnswered)
            {
                ExceptionDispatchInfo.Throw(_failed[0].Failure);
            }
        }
    }
}
