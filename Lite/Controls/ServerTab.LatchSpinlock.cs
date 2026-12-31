/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The Latches &amp; Spinlocks tab, the Lite port of the Darling viewer's consolidated tab. The latch wait-time trend and the
/// spinlock collisions trend for the TOP 5 contenders stack vertically, each above a collapsed Expander with its per-class
/// latest-snapshot grid. The cumulative-delta tables store no sample_interval_seconds, so the per-second rates are computed in
/// SQL from the per-contender LAG interval, as in the Wait Stats trend. Loads on tab activation via RefreshVisibleTabAsync.
/// </summary>
public partial class ServerTab : UserControl
{
    private ChartHoverHelper? _latchStatsHover;
    private ChartHoverHelper? _spinlockStatsHover;

    /* One shared grouped-trend renderer serves BOTH the latch and spinlock charts; built lazily and bound to the
       tab's display zone (GetPickerZone). */
    private GroupedTrendChartRenderer? _latchSpinlockRendererField;
    private GroupedTrendChartRenderer LatchSpinlockRenderer =>
        _latchSpinlockRendererField ??= new GroupedTrendChartRenderer(_chartHelper, t => t, GetPickerZone);

    /// <summary>Applies the shared chrome + hover to the latch/spinlock charts up front (constructor),
    /// so they don't flash white before the tab's first load — matching the CPU/Memory charts.</summary>
    private void InitializeLatchSpinlockCharts()
    {
        ApplyTheme(LatchStatsChart);
        LatchStatsChart.Refresh();
        ApplyTheme(SpinlockStatsChart);
        SpinlockStatsChart.Refresh();

        _latchStatsHover = new ChartHoverHelper(LatchStatsChart, "ms/sec", displayZone: GetPickerZone);
        _spinlockStatsHover = new ChartHoverHelper(SpinlockStatsChart, "/sec", displayZone: GetPickerZone);
    }

    /// <summary>
    /// Loads the consolidated tab over the toolbar's window: the four reads (latch and spinlock trend and snapshot) fire
    /// concurrently, then the two charts and their Expander grids render.
    /// </summary>
    private async System.Threading.Tasks.Task<string?> RefreshLatchSpinlockAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var failed = new TabReadFailures();
        var unjudged = new List<DataGrid>();
        try
        {
            var latchTrendTask = Helpers.MethodProfiler.TimeAsync("LatchSpinlock.LatchTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatchStatsTrendAsync(_serverId, hoursBack, fromDate, toDate), failed.Of("the latch wait trend"))));
            var latchSnapshotTask = Helpers.MethodProfiler.TimeAsync("LatchSpinlock.LatchSnapshot", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatchStatsSnapshotAsync(_serverId, hoursBack, fromDate, toDate), failed.Of("latch statistics"))));
            var spinlockTrendTask = Helpers.MethodProfiler.TimeAsync("LatchSpinlock.SpinlockTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetSpinlockStatsTrendAsync(_serverId, hoursBack, fromDate, toDate), failed.Of("the spinlock trend"))));
            var spinlockSnapshotTask = Helpers.MethodProfiler.TimeAsync("LatchSpinlock.SpinlockSnapshot", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetSpinlockStatsSnapshotAsync(_serverId, hoursBack, fromDate, toDate), failed.Of("spinlock statistics"))));

            await System.Threading.Tasks.Task.WhenAll(latchTrendTask, latchSnapshotTask, spinlockTrendTask, spinlockSnapshotTask);

            UpdateLatchStatsChart(latchTrendTask.Result ?? [], hoursBack, fromDate, toDate);
            var range = (hoursBack, fromDate, toDate);
            BlankUntilJudged(LatchStatsGrid, latchSnapshotTask.Result?.Count ?? 0, range);
            _latchStatsFilterMgr!.UpdateData(latchSnapshotTask.Result ?? []);
            UpdateSpinlockStatsChart(spinlockTrendTask.Result ?? [], hoursBack, fromDate, toDate);
            BlankUntilJudged(SpinlockStatsGrid, spinlockSnapshotTask.Result?.Count ?? 0, range);
            _latchRangeJudged = null;
            _spinlockStatsFilterMgr!.UpdateData(spinlockSnapshotTask.Result ?? []);
            if (latchSnapshotTask.Result is { Count: 0 }) unjudged.Add(LatchStatsGrid);
            if (spinlockSnapshotTask.Result is { Count: 0 }) unjudged.Add(SpinlockStatsGrid);
            /* Said before the coverage notes, whose reads can fail too, and again after them. */
            void Failed()
            {
                if (latchTrendTask.Result is null) ChartPanel.ShowUnwatched(LatchStatsChart, failed.Text("the latch wait trend"));
                if (spinlockTrendTask.Result is null) ChartPanel.ShowUnwatched(SpinlockStatsChart, failed.Text("the spinlock trend"));
                ShowGridReadFailure(LatchStatsGrid, latchSnapshotTask.Result?.Count, failed.Text("latch statistics"));
                ShowGridReadFailure(SpinlockStatsGrid, spinlockSnapshotTask.Result?.Count, failed.Text("spinlock statistics"));
            }

            Failed();

            /* #4966: both trends draw a flat zero over an empty stretch, so each says where its collector's coverage starts.
               The probes run after the charts and grids are bound; one that throws costs only its note. */
            var latchTrendRows = latchTrendTask.Result?.Count ?? 0;
            var latchWatched = await RefreshStoredWindowBannerAsync(QueryWindowRelation.LatchStats, LatchStatsWindowTruncatedBanner, hoursBack, fromDate, toDate, latchTrendRows);
            ShowEmptyChartWatched(LatchStatsChart, LatchStatsWindowTruncatedBanner, latchTrendRows == 0, latchWatched);
            ShowEmptySnapshotWatched(LatchStatsGrid, latchSnapshotTask.Result?.Count ?? 0, latchWatched);
            unjudged.Remove(LatchStatsGrid);

            var spinlockTrendRows = spinlockTrendTask.Result?.Count ?? 0;
            var spinlockWatched = await RefreshStoredWindowBannerAsync(QueryWindowRelation.SpinlockStats, SpinlockStatsWindowTruncatedBanner, hoursBack, fromDate, toDate, spinlockTrendRows);
            ShowEmptyChartWatched(SpinlockStatsChart, SpinlockStatsWindowTruncatedBanner, spinlockTrendRows == 0, spinlockWatched);
            ShowEmptySnapshotWatched(SpinlockStatsGrid, spinlockSnapshotTask.Result?.Count ?? 0, spinlockWatched);
            unjudged.Remove(SpinlockStatsGrid);
            _latchRangeJudged = range;
            Failed();
            return failed.First;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            var failure = LogReadFailure("the Latches & Spinlocks tab", ex);
            foreach (var grid in unjudged)
            {
                ShowEmptySnapshotWatched(grid, 0, PerformanceMonitor.Common.WatchVerdict.Unknown);
            }

            return failed.First ?? failure;
        }
    }

    private const string NotJudgedText = " ";

    /* The picked range that both grids' sentences were last judged for. */
    private (int, DateTime?, DateTime?)? _latchRangeJudged;

    /// <summary>#13934: an empty snapshot grid says nothing until <see cref="ShowEmptySnapshotWatched"/> knows whether the range was watched. A refresh
    /// of the same range keeps the sentence of an empty grid.</summary>
    private void BlankUntilJudged(DataGrid grid, int rowCount, (int, DateTime?, DateTime?) range)
    {
        if (rowCount == 0 && (grid.Items.Count > 0 || _latchRangeJudged != range))
        {
            s_ownTextUnderFailure.Remove(grid); // the text from before a failed read is not judged for this range
            PerformanceMonitor.Ui.EmptyState.SetText(grid, NotJudgedText);
        }
    }

    /// <summary>An empty snapshot grid gives the watched-range sentence, or the default text for a watched range (#13021).</summary>
    private static void ShowEmptySnapshotWatched(DataGrid grid, int rowCount, PerformanceMonitor.Common.WatchVerdict? watched)
    {
        if (rowCount == 0)
        {
            PerformanceMonitor.Ui.EmptyState.SetText(grid, watched?.Sentence);
            PerformanceMonitor.Ui.EmptyState.Show(grid, isEmpty: true);
        }
    }

    /// <summary>The latch wait-time trend: one ms/sec series per top-5 latch class (heaviest first so it
    /// takes the first palette color), a flat labelled zero-line when the window has no data. Mirrors
    /// <see cref="UpdateLockWaitTrendChart"/>.</summary>
    private void UpdateLatchStatsChart(List<LatchStatsTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        GivePlotBack(LatchStatsChart, data.Count > 0);

        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        LatchSpinlockRenderer.Render(LatchStatsChart, _latchStatsHover, data,
            d => d.CollectionTime, d => d.LatchClass, d => d.WaitTimeMsPerSecond,
            "Latch Waits", "ms/sec", ChartXStart(rangeStart, rangeEnd), rangeEnd.ToOADate());
        if (data.Count > 0) KeepPlottedInView(LatchStatsChart, rangeStart, rangeEnd);
    }

    /// <summary>The spinlock collisions trend: one collisions/sec series per top-5 spinlock (heaviest
    /// first), a flat labelled zero-line when the window has no data. Collision analog of
    /// <see cref="UpdateLatchStatsChart"/>.</summary>
    private void UpdateSpinlockStatsChart(List<SpinlockStatsTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        GivePlotBack(SpinlockStatsChart, data.Count > 0);

        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        LatchSpinlockRenderer.Render(SpinlockStatsChart, _spinlockStatsHover, data,
            d => d.CollectionTime, d => d.SpinlockName, d => d.CollisionsPerSecond,
            "Spinlock Collisions", "count/sec", ChartXStart(rangeStart, rangeEnd), rangeEnd.ToOADate());
        if (data.Count > 0) KeepPlottedInView(SpinlockStatsChart, rangeStart, rangeEnd);
    }

    /// <summary>Tears down the latch/spinlock hover helpers (mirrors the other tabs' dispose) so their
    /// tooltip popups + chart event handlers don't outlive a closed server tab.</summary>
    public void DisposeLatchSpinlockHelpers()
    {
        _latchStatsHover?.Dispose();
        _spinlockStatsHover?.Dispose();
    }

    /// <summary>
    /// A snapshot grid inside an expander on a page that scrolls as one: a wheel over a grid that cannot scroll further in the wheel's
    /// direction moves the page (<see cref="PageScroll.ForwardWheel"/>). The page keeps the wheel over its plots for zoom, so the
    /// forwarding is wired on the grids alone.
    /// </summary>
    private void SnapshotGrid_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e)
    {
        for (var up = sender as System.Windows.DependencyObject; up is not null; up = System.Windows.Media.VisualTreeHelper.GetParent(up))
        {
            if (up is System.Windows.Controls.ScrollViewer page)
            {
                PageScroll.ForwardWheel(page, e);
                return;
            }
        }
    }
}
