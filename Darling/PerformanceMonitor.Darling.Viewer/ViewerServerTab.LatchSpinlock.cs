/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Latches &amp; Spinlocks inner tab: per-second trend charts for the top 5 latch classes (by delta wait time) and
/// spinlocks (by delta collisions), each above a collapsed Expander with its latest-snapshot grid. Rates are computed in
/// SQL from the row's stored <c>sample_interval_seconds</c> (V127, #3595, the <c>LAG</c> interval is the fallback for older rows).
/// The snapshot grids show a restart's (0, 0) as "—" with an Interval (sec) column, never a delta of 0
/// (#3653 A7, <c>DeltaSeriesShaping.ReadableDelta</c>, shared with Lite).
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _latchStatsHover;
    private ChartHoverHelper? _spinlockStatsHover;

    /* One shared grouped-trend renderer serves BOTH the latch and spinlock charts; built lazily with the
       identity projection and the viewer's display zone (mirrors the CpuScheduler renderer's per-app wiring). */
    private GroupedTrendChartRenderer? _latchSpinlockRendererField;
    private GroupedTrendChartRenderer LatchSpinlockRenderer =>
        _latchSpinlockRendererField ??= new GroupedTrendChartRenderer(_chartHelper, static utc => utc, ViewerTimeHelper.CurrentDisplayZone);

    /// <summary>Applies the shared chrome + hover to the latch/spinlock charts up front (constructor),
    /// so they don't flash white before the tab's first load — matching the CPU/Memory charts.</summary>
    private void InitializeLatchSpinlockCharts()
    {
        ApplyTheme(LatchStatsChart);
        LatchStatsChart.Refresh();
        ApplyTheme(SpinlockStatsChart);
        SpinlockStatsChart.Refresh();

        _latchStatsHover = new ChartHoverHelper(LatchStatsChart, "ms/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _spinlockStatsHover = new ChartHoverHelper(SpinlockStatsChart, "/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Loads the consolidated tab (latch and spinlock trends and snapshots) over the toolbar's window, with the four reads
    /// concurrent, then renders the two charts and their Expander grids.
    /// </summary>
    private async Task LoadLatchSpinlockAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        /* Four reads in flight for the join below; the two data-start probes run after it under their own scope (#4966). */
        using var readFanOut = ViewerReadFanOut.Of(4);

        var latchTrendTask = _dataService.GetLatchStatsTrendAsync(_server.ServerId, startUtc, endUtc);
        var latchSnapshotTask = _dataService.GetLatchStatsSnapshotAsync(_server.ServerId, startUtc, endUtc);
        var spinlockTrendTask = _dataService.GetSpinlockStatsTrendAsync(_server.ServerId, startUtc, endUtc);
        var spinlockSnapshotTask = _dataService.GetSpinlockStatsSnapshotAsync(_server.ServerId, startUtc, endUtc);

        /* #8549: each read is booked by name (Track hands the task back unchanged), the chart and grid draws are client steps. */
        _ = timer?.Track("latch trend read", latchTrendTask);
        _ = timer?.Track("latch snapshot read", latchSnapshotTask);
        _ = timer?.Track("spinlock trend read", spinlockTrendTask);
        _ = timer?.Track("spinlock snapshot read", spinlockSnapshotTask);

        await LoadParts.SettleAsync(Task.WhenAll(latchTrendTask, latchSnapshotTask, spinlockTrendTask, spinlockSnapshotTask));

        /* The join is over: free its width before the probes read again, so they are priced against two reads, not four finished ones. */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Latches & Spinlocks");
        var latchTrend = parts.Answered(latchTrendTask, "latch trend read", LatchStatsChart, LatchStatsTruncationBanner) ? latchTrendTask.Result : null;
        var latchSnapshot = parts.Answered(latchSnapshotTask, "latch snapshot read", LatchStatsGrid) ? latchSnapshotTask.Result : null;
        var spinlockTrend = parts.Answered(spinlockTrendTask, "spinlock trend read", SpinlockStatsChart, SpinlockStatsTruncationBanner) ? spinlockTrendTask.Result : null;
        var spinlockSnapshot = parts.Answered(spinlockSnapshotTask, "spinlock snapshot read", SpinlockStatsGrid) ? spinlockSnapshotTask.Result : null;

        /* #13021: read before the draw, because an empty chart's flat zero line is a claim that the range was watched. */
        string? latchUnwatched;
        string? spinlockUnwatched;
        using (ViewerReadFanOut.Of(2))
        {
            var latchWatchedTask = latchTrend is { Count: 0 } || latchSnapshot is { Count: 0 }
                ? Timed(timer, "Latch watched range read", UnwatchedSentenceAsync("latch_stats", startUtc, endUtc)) : Task.FromResult<string?>(null);
            var spinlockWatchedTask = spinlockTrend is { Count: 0 } || spinlockSnapshot is { Count: 0 }
                ? Timed(timer, "Spinlock watched range read", UnwatchedSentenceAsync("spinlock_stats", startUtc, endUtc)) : Task.FromResult<string?>(null);
            await Task.WhenAll(latchWatchedTask, spinlockWatchedTask);
            latchUnwatched = latchWatchedTask.Result;
            spinlockUnwatched = spinlockWatchedTask.Result;
        }

        var latchChartUnwatched = latchTrend is { Count: 0 } ? latchUnwatched : null;
        var spinlockChartUnwatched = spinlockTrend is { Count: 0 } ? spinlockUnwatched : null;
        if (latchTrend is not null)
        {
            ClientStep(timer, "latch chart draw", () =>
            {
                RenderLatchStatsChart(latchTrend);
                ChartPanel.ShowUnwatched(LatchStatsChart, latchChartUnwatched);
            });
        }

        if (latchSnapshot is not null)
        {
            ClientStep(timer, "latch grid bind", () => BindSnapshotGrid(LatchStatsGrid, latchSnapshot, latchUnwatched));
        }

        if (spinlockTrend is not null)
        {
            ClientStep(timer, "spinlock chart draw", () =>
            {
                RenderSpinlockStatsChart(spinlockTrend);
                ChartPanel.ShowUnwatched(SpinlockStatsChart, spinlockChartUnwatched);
            });
        }

        if (spinlockSnapshot is not null)
        {
            ClientStep(timer, "spinlock grid bind", () => BindSnapshotGrid(SpinlockStatsGrid, spinlockSnapshot, spinlockUnwatched));
        }

        parts.Finish();

        /* #4966: each chart draws a flat zero over an empty stretch, so each says where its collector's coverage starts. The probes stay OUT
           of the join above: a probe that throws costs the chart's note (DataStartOrNullAsync catches it), never the rows. */
        using var probeFanOut = ViewerReadFanOut.Of(2);
        var latchDataStartTask = latchTrend is null ? null : _dataService.GetLatchStatsDataStartAsync(_server.ServerId, startUtc, endUtc);
        var spinlockDataStartTask = spinlockTrend is null ? null : _dataService.GetSpinlockStatsDataStartAsync(_server.ServerId, startUtc, endUtc);

        if (latchDataStartTask is not null)
        {
            _ = timer?.Track("latch data start read", latchDataStartTask);
        }

        if (spinlockDataStartTask is not null)
        {
            _ = timer?.Track("spinlock data start read", spinlockDataStartTask);
        }

        if (latchDataStartTask is not null)
        {
            /* #13021: a chart that carries the watched-range sentence needs no second note over it. */
            var latchDataStart = await DataStartOrNullAsync(latchDataStartTask, "Latch Stats");
            UpdateTruncationBanner(LatchStatsTruncationBanner, latchChartUnwatched is null ? latchDataStart : null, startUtc);
        }

        if (spinlockDataStartTask is not null)
        {
            var spinlockDataStart = await DataStartOrNullAsync(spinlockDataStartTask, "Spinlock Stats");
            UpdateTruncationBanner(SpinlockStatsTruncationBanner, spinlockChartUnwatched is null ? spinlockDataStart : null, startUtc);
        }
    }

    /// <summary>Binds a snapshot grid; an empty one gives <paramref name="unwatched"/>, or the default text for a watched range (#13021).</summary>
    private static void BindSnapshotGrid<T>(System.Windows.Controls.DataGrid grid, List<T> rows, string? unwatched)
    {
        EmptyState.SetText(grid, unwatched);
        grid.ItemsSource = rows;
        EmptyState.Show(grid, rows.Count == 0);
    }

    private void RenderLatchStatsChart(List<LatchStatsTrendPoint> data)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        LatchSpinlockRenderer.Render(LatchStatsChart, _latchStatsHover, data,
            d => d.CollectionTime, d => d.LatchClass, d => d.WaitTimeMsPerSecond,
            "Latch Waits", "ms/sec",
            ChartXStart(startUtc, endUtc), endUtc.ToOADate());
        if (data.Count > 0) KeepPlottedInView(LatchStatsChart, startUtc, endUtc);
    }

    private void RenderSpinlockStatsChart(List<SpinlockStatsTrendPoint> data)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        LatchSpinlockRenderer.Render(SpinlockStatsChart, _spinlockStatsHover, data,
            d => d.CollectionTime, d => d.SpinlockName, d => d.CollisionsPerSecond,
            "Spinlock Collisions", "count/sec",
            ChartXStart(startUtc, endUtc), endUtc.ToOADate());
        if (data.Count > 0) KeepPlottedInView(SpinlockStatsChart, startUtc, endUtc);
    }

    /// <summary>Tears down the latch/spinlock hover helpers (mirrors the other tabs' dispose) so their
    /// tooltip popups + chart event handlers don't outlive a closed server tab.</summary>
    public void DisposeLatchSpinlockHelpers()
    {
        _latchStatsHover?.Dispose();
        _spinlockStatsHover?.Dispose();
    }

    /// <summary>
    /// A snapshot grid inside an expander on the page that scrolls as one: a wheel over a grid that cannot scroll further
    /// in the wheel's direction moves the page instead (<see cref="PageScroll.ForwardWheel"/>). The page keeps the wheel over its
    /// plots for their zoom, so the forwarding is wired on the grids alone.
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
