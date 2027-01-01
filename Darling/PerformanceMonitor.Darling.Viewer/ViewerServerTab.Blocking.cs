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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Blocking inner tab, on Lite's sub-tab structure. Chart bodies copy Lite's <c>ServerTab.Charts.cs</c>. Deviations:
/// the time axis plots the naive-UTC instant labelled in <see cref="ViewerTimeHelper.CurrentDisplayZone"/> rather than
/// Lite's per-server <c>UtcOffsetMinutes</c> shift, and the toolbar window supplies the X range. No chart drill-downs.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>#6878: the Blocking Trends chart's left-axis title. It is drawn rotated along a plot only about 80 px long at 1366x768, so it stays short enough that
    /// <see cref="PerformanceMonitor.Ui.ChartAxisTitle.Fit"/> keeps all of it. The answering collector (blocked-process-report or DMV snapshot) is named in the legend entry instead,
    /// where there is a whole line of width for it.</summary>
    internal const string BlockingTrendAxisTitle = "reports/min";

    /// <summary>#8151: the collector that answered a severity chart (blocked-process-report or DMV snapshot), for the card subtitle now that the Y axis shows only the unit.
    /// Empty when no row names one, so nothing answered and nothing is named.</summary>
    internal static string BlockingSourceNote(IEnumerable<string?> sources) =>
        PerformanceMonitor.Common.BlockingWaits.Combine(sources) is { } source ? "Source: " + PerformanceMonitor.Ui.BlockingSourceLabel.Words(source) : string.Empty;

    private ChartHoverHelper? _lockWaitTrendHover;
    private ChartHoverHelper? _blockingTrendHover;
    private ChartHoverHelper? _deadlockTrendHover;
    private ChartHoverHelper? _blockingDurationHover;
    private ChartHoverHelper? _blockingTotalDurationHover;
    private ChartHoverHelper? _deadlockWaitHover;
    private ChartHoverHelper? _deadlockTotalWaitHover;
    private ChartHoverHelper? _currentWaitsDurationHover;
    private ChartHoverHelper? _currentWaitsBlockedHover;

    /* Blocking sub-tab order (mirrors LoadBlockingAsync's switch + Lite's BlockingSubTabControl): Trends,
       Blocking Stats, Current Waits, Blocked Process Reports, Deadlocks. Named so the chart drill-downs
       (OnBlockingDrillDown / OnDeadlockDrillDown) target the right sub-tab without a magic literal; the
       Blocking Stats severity sub-tab sits right after Trends (its count-only sibling). */
    private const int BlockingTrendsSubTabIndex = 0;
    private const int BlockingStatsSubTabIndex = 1;
    private const int BlockingCurrentWaitsSubTabIndex = 2;
    private const int BlockedProcessReportsSubTabIndex = 3;
    private const int DeadlocksSubTabIndex = 4;

    /// <summary>
    /// Applies the shared chrome to the Blocking trend charts and wires hover tooltips. Called from the constructor after
    /// <c>InitializeComponent</c> so the charts do not flash white before the first load.
    /// </summary>
    private void InitializeBlockingCharts()
    {
        ApplyTheme(LockWaitTrendChart);
        LockWaitTrendChart.Refresh();
        ApplyTheme(BlockingTrendChart);
        BlockingTrendChart.Refresh();
        ApplyTheme(DeadlockTrendChart);
        DeadlockTrendChart.Refresh();
        ApplyTheme(BlockingDurationChart);
        BlockingDurationChart.Refresh();
        ApplyTheme(BlockingTotalDurationChart);
        BlockingTotalDurationChart.Refresh();
        ApplyTheme(DeadlockWaitChart);
        DeadlockWaitChart.Refresh();
        ApplyTheme(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Refresh();
        ApplyTheme(CurrentWaitsDurationChart);
        CurrentWaitsDurationChart.Refresh();
        ApplyTheme(CurrentWaitsBlockedChart);
        CurrentWaitsBlockedChart.Refresh();

        _lockWaitTrendHover = new ChartHoverHelper(LockWaitTrendChart, "ms/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _blockingTrendHover = new ChartHoverHelper(BlockingTrendChart, PerformanceMonitor.Ui.BlockingTrendLabels.ReportsUnit, displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _deadlockTrendHover = new ChartHoverHelper(DeadlockTrendChart, "deadlocks", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _blockingDurationHover = new ChartHoverHelper(BlockingDurationChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _blockingTotalDurationHover = new ChartHoverHelper(BlockingTotalDurationChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _deadlockWaitHover = new ChartHoverHelper(DeadlockWaitChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _deadlockTotalWaitHover = new ChartHoverHelper(DeadlockTotalWaitChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _currentWaitsDurationHover = new ChartHoverHelper(CurrentWaitsDurationChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _currentWaitsBlockedHover = new ChartHoverHelper(CurrentWaitsBlockedChart, "sessions", displayZone: ViewerTimeHelper.CurrentDisplayZone);

        /* The Blocked Process Reports + Deadlocks sub-tabs each carry a UTC slicer; dragging it re-reads
           its grid over the selection (Lite's OnBlockingSlicerChanged / OnDeadlockSlicerChanged). */
        BlockingSlicer.RangeChanged += OnBlockingSlicerChanged;
        DeadlockSlicer.RangeChanged += OnDeadlockSlicerChanged;
    }

    /// <summary>
    /// A Blocking sub-tab switch reloads through the overlap-guarded <see cref="RefreshActiveInnerTabAsync"/>, which
    /// dispatches to <see cref="LoadBlockingAsync"/> and loads only the newly visible sub-tab. Gated on
    /// <see cref="System.Windows.FrameworkElement.IsLoaded"/> and the sub-TabControl's own selection so build-time and
    /// bubbled selections are ignored.
    /// </summary>
    private async void BlockingSubTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!ReferenceEquals(e.OriginalSource, BlockingSubTabs) || !IsLoaded)
        {
            return;
        }

        /* A chart drill-down (Blocking / Deadlocks trend charts) switches this sub-tab programmatically and
           runs its own targeted read; skip the generic loader so it doesn't race that. */
        if (_suppressDrillDownAutoRefresh)
        {
            return;
        }

        await RefreshAfterSubTabPickAsync();
    }

    /// <summary>
    /// Loads only the active sub-tab (Lite's subTabOnly gating): Trends and Current Waits read their series concurrently,
    /// Blocked Process Reports reads the XE-with-DMV-fallback grid. All window on the toolbar range.
    /// </summary>
    private async Task LoadBlockingAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        switch (BlockingSubTabs.SelectedIndex)
        {
            case BlockingTrendsSubTabIndex:
            {
                /* Six reads in flight: the three trend series and the three charts' data-start probes (#4966). */
                using var readFanOut = ViewerReadFanOut.Of(6);

                /* #9112: every read of the active sub-tab is named on the load's clock, and its draws are named client steps. */
                var lockWaitTask = Timed(timer, "Lock Wait trend read", _dataService.GetLockWaitTrendAsync(_server.ServerId, startUtc, endUtc));
                var blockingTask = Timed(timer, "Blocking trend read", _dataService.GetBlockingTrendAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
                var deadlockTask = Timed(timer, "Deadlock trend read", _dataService.GetDeadlockTrendAsync(_server.ServerId, startUtc, endUtc));
                /* #4966: each chart has its own floor (wait_stats, the blocked-process-report sources, deadlocks), so each has its own probe
                   and banner. The probes start beside the reads and stay OUT of any join, so one that throws costs only its chart's note. */
                var lockWaitStartTask = Timed(timer, "Lock Wait trend data start read", _dataService.GetLockWaitTrendDataStartAsync(_server.ServerId, startUtc, endUtc));
                var blockingStartTask = Timed(timer, "Blocking trend data start read", _dataService.GetBlockingTrendDataStartAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
                var deadlockStartTask = Timed(timer, "Deadlock trend data start read", _dataService.GetDeadlocksDataStartAsync(_server.ServerId, startUtc, endUtc));

                /* #5022: a join that throws skips the banner steps below, so the probes would go unawaited. Each call watches one probe and
                   passes the join on, so all three are watched, and a probe that fails later is a warning and not an unobserved Error. */
                await LoadParts.SettleAsync(AwaitReadWatchingProbeAsync(
                    AwaitReadWatchingProbeAsync(
                        AwaitReadWatchingProbeAsync(Task.WhenAll(lockWaitTask, blockingTask, deadlockTask), lockWaitStartTask, "Lock Wait Trend"),
                        blockingStartTask, "Blocking Trend"),
                    deadlockStartTask, "Deadlock Trend"));

                /* The six are done: the banner steps below only await probes already running. */
                readFanOut.Release();

                /* #13846: null is a read that failed. Nothing more is asked about it and its chart is marked, not drawn. */
                var parts = new LoadParts(this, timer, "Blocking Trends");
                var lockWaits = parts.Answered(lockWaitTask, "Lock Wait trend", LockWaitTrendChart, LockWaitTrendTruncationBanner) ? lockWaitTask.Result : null;
                var blocking = parts.Answered(blockingTask, "Blocking trend", BlockingTrendChart, BlockingTrendTruncationBanner) ? blockingTask.Result : null;
                var deadlocks = parts.Answered(deadlockTask, "Deadlock trend", DeadlockTrendChart, DeadlockTrendTruncationBanner) ? deadlockTask.Result : null;
                /* #12948: read before the draw, because an empty chart's flat zero line is a claim that the range was watched. */
                var lockWaitsUnwatched = lockWaits is not { Count: 0 } ? null
                    : await Timed(timer, "Lock Wait trend watched range read", UnwatchedSentenceAsync("wait_stats", startUtc, endUtc));
                var blockingUnwatched = blocking is not { Count: 0 } ? null
                    : await Timed(timer, "Blocking trend watched range read", UnwatchedOrLossAsync("blocked_process_report", NoBlockedProcessReportsText, startUtc, endUtc, "dmv_blocking_snapshot"));
                var deadlocksUnwatched = deadlocks is not { Count: 0 } ? null
                    : await Timed(timer, "Deadlock trend watched range read", UnwatchedOrLossAsync("deadlocks", NoDeadlocksText, startUtc, endUtc));
                var (blockingSpans, deadlockSpans) = await UnwatchedSpansAsync([.. (blocking ?? []).Select(b => b.Source)], deadlocks is { Count: > 0 }, startUtc, endUtc, timer);
                if (lockWaits is not null)
                {
                    ClientStep(timer, "Lock Wait trend chart draw", () =>
                    {
                        RenderLockWaitTrendChart(lockWaits);
                        ChartPanel.ShowUnwatched(LockWaitTrendChart, lockWaitsUnwatched);
                    });
                }

                if (blocking is not null)
                {
                    ClientStep(timer, "Blocking trend chart draw", () =>
                    {
                        RenderBlockingTrendChart(blocking, blockingSpans);
                        ChartPanel.ShowUnwatched(BlockingTrendChart, blockingUnwatched);
                    });
                }

                if (deadlocks is not null)
                {
                    ClientStep(timer, "Deadlock trend chart draw", () =>
                    {
                        RenderDeadlockTrendChart(deadlocks, deadlockSpans);
                        ChartPanel.ShowUnwatched(DeadlockTrendChart, deadlocksUnwatched);
                    });
                }

                parts.Finish();
                /* Lock Wait is a rate series: its points are date_bin bucket starts clamped to the window start, not events, so a point
                   can sit before the real first collection. Its note names the coverage start alone (the Current Waits pattern). */
                if (lockWaits is not null)
                {
                    UpdateTruncationBanner(LockWaitTrendTruncationBanner, await DataStartOrNullAsync(lockWaitStartTask, "Lock Wait Trend"), startUtc);
                }

                if (blocking is not null)
                {
                    await ShowEventDataStartAsync(BlockingTrendTruncationBanner, blockingStartTask, "Blocking Trend", startUtc, ViewerBlockingChartsDataStart.BlockingTrendTimesDrawn(blocking));
                }

                if (deadlocks is not null)
                {
                    await ShowEventDataStartAsync(DeadlockTrendTruncationBanner, deadlockStartTask, "Deadlock Trend", startUtc, ViewerBlockingChartsDataStart.BlockingTrendTimesDrawn(deadlocks));
                }

                await ShowScopeNotesAsync(timer);
                break;
            }
            case BlockingStatsSubTabIndex:
            {
                /* Five reads in flight: the three below and the two floors' data-start probes (#4966). */
                using var readFanOut = ViewerReadFanOut.Of(5);

                /* Blocking SEVERITY: the duration aggregate reconciles with the count trend (same XE→DMV
                   source selection); the deadlock COUNT is the cheap sibling of the Trends tab's deadlock
                   trend, summed here for the summary strip. The deadlock SEVERITY aggregate (victim_count +
                   total/max/avg wait, parsed on-the-fly from deadlock_graph_xml) is drawn from the SAME
                   v_deadlocks window as the count (deadlock_time in the window, plus the collection_time
                   floor), so the two reconcile in period. */
                var durationStatsTask = Timed(timer, "Blocking duration read", _dataService.GetBlockingDurationStatsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
                var deadlockCountTask = Timed(timer, "Deadlock count read", _dataService.GetDeadlockTrendAsync(_server.ServerId, startUtc, endUtc));
                var deadlockSeverityTask = Timed(timer, "Deadlock severity read", _dataService.GetDeadlockSeverityStatsAsync(_server.ServerId, startUtc, endUtc));
                /* #4966: the blocking pair draws from the blocked-process-report sources and the deadlock pair from deadlocks, so each pair has its
                   own probe and banner. The probes stay OUT of any join: one that throws costs only its pair's note. */
                var blockingStartTask = Timed(timer, "Blocking data start read", _dataService.GetBlockingChartDataStartAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
                var deadlockStartTask = Timed(timer, "Deadlock data start read", _dataService.GetDeadlocksDataStartAsync(_server.ServerId, startUtc, endUtc));

                /* #5022: as in Trends, each call watches one probe and passes the join on. */
                await LoadParts.SettleAsync(AwaitReadWatchingProbeAsync(
                    AwaitReadWatchingProbeAsync(Task.WhenAll(durationStatsTask, deadlockCountTask, deadlockSeverityTask), blockingStartTask, "Blocking Stats (blocking)"),
                    deadlockStartTask, "Blocking Stats (deadlocks)"));

                /* The five are done: the banner steps below only await probes already running. */
                readFanOut.Release();

                /* #13846: null is a read that failed, as in Trends. The count feeds the strip alone. */
                var parts = new LoadParts(this, timer, "Blocking Stats");
                var durationStats = parts.Answered(durationStatsTask, "Blocking duration", BlockingDurationChart, BlockingTotalDurationChart, BlockingStatsBlockingTruncationBanner)
                    ? durationStatsTask.Result : null;
                var deadlockCounts = parts.Answered(deadlockCountTask, "Deadlock count") ? deadlockCountTask.Result : null;
                var deadlockSeverity = parts.Answered(deadlockSeverityTask, "Deadlock severity", DeadlockWaitChart, DeadlockTotalWaitChart, BlockingStatsDeadlockTruncationBanner)
                    ? deadlockSeverityTask.Result : null;
                var noBlocking = durationStats is { Count: 0 };
                var noDeadlocks = (deadlockCounts is not null || deadlockSeverity is not null)
                    && deadlockCounts is not { Count: > 0 } && deadlockSeverity is not { Count: > 0 };
                /* #12948: read before the draw, because a flat zero line and a 0 in the strip claim that the range was watched. */
                var statsUnwatched = await Timed(timer, "Blocking stats watched range read", _dataService.BlockingStatsUnwatchedAsync(
                    _server.ServerId, hasBlocking: !noBlocking, hasDeadlocks: !noDeadlocks, startUtc, endUtc, BannerTime));
                /* #13066: the charts only, because the strip turns its zeros into "--" for an unwatched range and lost events leave them as they are. */
                var blockingNote = statsUnwatched.Blocking ?? (!noBlocking ? null
                    : await Timed(timer, "Blocking stats lost events read", _dataService.LossSentenceAsync(_server.ServerId, "blocked_process_report", NoBlockedProcessReportsText, startUtc, endUtc, BannerTime)));
                var deadlocksNote = statsUnwatched.Deadlocks ?? (!noDeadlocks || deadlockSeverity is null ? null
                    : await Timed(timer, "Deadlock stats lost events read", _dataService.LossSentenceAsync(_server.ServerId, "deadlocks", NoDeadlocksText, startUtc, endUtc, BannerTime)));
                var (blockingSpans, deadlockSpans) = await UnwatchedSpansAsync([.. (durationStats ?? []).Select(b => b.Source)], deadlockSeverity is { Count: > 0 }, startUtc, endUtc, timer);
                ClientStep(timer, "Blocking stats chart draw", () =>
                {
                    if (durationStats is not null)
                    {
                        RenderBlockingDurationChart(durationStats, blockingSpans);
                        RenderBlockingTotalDurationChart(durationStats, blockingSpans);
                        ChartPanel.ShowUnwatched(BlockingDurationChart, blockingNote);
                        ChartPanel.ShowUnwatched(BlockingTotalDurationChart, blockingNote);
                    }

                    if (deadlockSeverity is not null)
                    {
                        RenderDeadlockWaitChart(deadlockSeverity, deadlockSpans);
                        RenderDeadlockTotalWaitChart(deadlockSeverity, deadlockSpans);
                        ChartPanel.ShowUnwatched(DeadlockWaitChart, deadlocksNote);
                        ChartPanel.ShowUnwatched(DeadlockTotalWaitChart, deadlocksNote);
                    }

                    UpdateBlockingStatsSummary(durationStats, deadlockCounts, deadlockSeverity, statsUnwatched);
                });
                parts.Finish();
                if (durationStats is not null)
                {
                    await ShowEventDataStartAsync(
                        BlockingStatsBlockingTruncationBanner, blockingStartTask, "Blocking Stats (blocking)", startUtc,
                        durationStats.Where(p => p.EventCount > 0).Select(p => (DateTime?)p.Time));
                }

                if (deadlockSeverity is not null)
                {
                    await ShowEventDataStartAsync(
                        BlockingStatsDeadlockTruncationBanner, deadlockStartTask, "Blocking Stats (deadlocks)", startUtc,
                        deadlockSeverity.Select(p => (DateTime?)p.Time));
                }

                await ShowScopeNotesAsync(timer);
                break;
            }
            case BlockingCurrentWaitsSubTabIndex:
            {
                using var readFanOut = ViewerReadFanOut.Of(3);

                /* waiting_tasks keeps 7 days by default, and a custom range can reach past it, or past a server
                   added since: say where coverage starts (the Queries tab's "Showing since" banner) rather than
                   draw a shorter range as if it were the whole. Both charts read waiting_tasks, so one banner
                   covers them. */
                var dataStartTask = Timed(timer, "Current Waits data start read", _dataService.GetWaitingTasksDataStartAsync(_server.ServerId, startUtc, endUtc));
                var durationTask = Timed(timer, "Current Waits duration read", _dataService.GetWaitingTaskTrendAsync(_server.ServerId, startUtc, endUtc));
                var blockedTask = Timed(timer, "Current Waits blocked sessions read", _dataService.GetBlockedSessionTrendAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
                await LoadParts.SettleAsync(AwaitReadWatchingProbeAsync(Task.WhenAll(durationTask, blockedTask), dataStartTask, "Current Waits"));

                /* The three are done; the banner step below awaits the probe alone, so it is not priced against the width of reads that finished. */
                readFanOut.Release();

                /* #13846: null is a read that failed, as in Trends. The banner covers both charts, so it stays while one is drawn. */
                var parts = new LoadParts(this, timer, "Current Waits");
                var duration = parts.Answered(durationTask, "Current Waits duration", CurrentWaitsDurationChart) ? durationTask.Result : null;
                var blocked = parts.Answered(blockedTask, "Current Waits blocked sessions", CurrentWaitsBlockedChart) ? blockedTask.Result : null;
                var waitsUnwatched = await Timed(timer, "Current Waits watched range read", _dataService.CurrentWaitsUnwatchedAsync(
                    _server.ServerId, hasDuration: duration is not { Count: 0 }, hasBlocked: blocked is not { Count: 0 }, startUtc, endUtc, BannerTime, SelectedDatabaseFilter is { Count: > 0 }));
                ClientStep(timer, "Current Waits chart draw", () =>
                {
                    if (duration is not null)
                    {
                        RenderCurrentWaitsDurationChart(duration);
                        ChartPanel.ShowUnwatched(CurrentWaitsDurationChart, waitsUnwatched.Duration);
                    }

                    if (blocked is not null)
                    {
                        RenderCurrentWaitsBlockedChart(blocked);
                        ChartPanel.ShowUnwatched(CurrentWaitsBlockedChart, waitsUnwatched.Blocked);
                    }
                });
                parts.Finish();
                UpdateTruncationBanner(CurrentWaitsTruncationBanner, await DataStartOrNullAsync(dataStartTask, "Current Waits"), startUtc);
                break;
            }
            case BlockedProcessReportsSubTabIndex:
                await LoadBlockedProcessReportsAsync(startUtc, endUtc, timer);
                break;
            case DeadlocksSubTabIndex:
            default:
                await LoadDeadlocksAsync(startUtc, endUtc, timer);
                break;
        }
    }

    private const string NoBlockedProcessReportsText = "No blocked process reports in this window.";
    private const string NoDeadlocksText = PerformanceMonitor.Common.DeadlockGridEmptyText.NoDeadlocks;

    /// <summary>
    /// The Blocked Process Reports range's <see cref="BlockedProcessReportsNoteAsync"/>, read at most once: the grid and its slicer share it.
    /// </summary>
    private Lazy<Task<string?>> BlockedProcessReportsNote(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer) =>
        new(() => Timed(timer, "Blocked Process Reports watched range read", BlockedProcessReportsNoteAsync(startUtc, endUtc)));

    /// <summary>
    /// <see cref="EmptyCaptureNoteAsync"/> with the sentence that reports are off, except after an engine gap. The grid also lists DMV
    /// snapshot rows, so either collector watches it.
    /// </summary>
    private async Task<string?> BlockedProcessReportsNoteAsync(DateTime startUtc, DateTime endUtc)
    {
        var (gap, visibility) = await EngineGapStateAsync("blocked_process_report", 0, (startUtc, endUtc));
        if (visibility == Visibility.Visible)
        {
            return gap;
        }

        var note = await UnwatchedOrLossAsync("blocked_process_report", NoBlockedProcessReportsText, startUtc, endUtc, "dmv_blocking_snapshot");
        return await _dataService.ReportsOffTextAsync(_server.ServerId, note ?? NoBlockedProcessReportsText, startUtc, endUtc, _server.IsCloudSql) ?? note;
    }

    /// <summary><see cref="BlockedProcessReportsNote"/> for the Deadlocks grid and its slicer.</summary>
    private Lazy<Task<string?>> DeadlocksNote(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer) =>
        new(() => Timed(timer, "Deadlocks watched range read", EmptyCaptureNoteAsync("deadlocks", NoDeadlocksText, startUtc, endUtc)));

    /// <summary>
    /// Words an empty grid before its rows are bound, so it never shows an all-clear for a range that was not watched (#12948).
    /// </summary>
    private static async Task SetGridEmptyTextAsync(DataGrid grid, int rowCount, Lazy<Task<string?>> note, string ownText)
    {
        EmptyState.SetText(grid, rowCount == 0 ? await note.Value ?? ownText : ownText);
    }

    private void EmptyFailedBlockedProcessGrid()
    {
        EmptyState.SetText(BlockedProcessReportGrid, GridNotLoadedText);
        _blockedProcessFilterMgr!.UpdateData([]);
        BlockedProcessReportsTruncationBanner.Visibility = Visibility.Collapsed;
    }

    private void EmptyFailedDeadlockGrid()
    {
        EmptyState.SetText(DeadlockGrid, GridNotLoadedText);
        _deadlockFilterMgr!.UpdateData([]);
        DeadlocksTruncationBanner.Visibility = Visibility.Collapsed;
    }

    /// <summary>
    /// Loads the Blocked Process Reports sub-tab: the XE-preferred, DMV-fallback grid bound through the filter manager (so
    /// column filters survive a refresh) plus the UTC slicer over the same window. Dragging the slicer re-reads the grid
    /// (<see cref="OnBlockingSlicerChanged"/>). The Npgsql reads are async, so there is no Task.Run wrap.
    /// </summary>
    private async Task LoadBlockedProcessReportsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var mine = _blockedProcessReads.BeginLoad(startUtc, endUtc);
        try
        {
            /* #4966: say where the reports start (the Queries tab's "Showing since" banner), the earlier of the collector's
               coverage and the earliest report shown (an event time can reach before the server was added). */
            var dataStartTask = Timed(timer, "Blocked Process Reports data start read", _dataService.GetBlockedProcessReportsDataStartAsync(_server.ServerId, startUtc, endUtc));
            var dataReadTask = Timed(timer, "Blocked Process Reports read", QueriesReadsOverride?.BlockedProcessLoad?.Invoke(startUtc, endUtc) ?? _dataService.ReadRecentBlockedProcessReportsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Blocked Process Reports");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            var note = BlockedProcessReportsNote(startUtc, endUtc, timer);
            if (rows.Count == 0)
            {
                await AwaitReadWatchingProbeAsync(note.Value, dataStartTask, "Blocked Process Reports");
            }

            /* #13502: a drag or a load that began later keeps its rows. */
            if (mine.TakeGrid())
            {
                await SetGridEmptyTextAsync(BlockedProcessReportGrid, rows.Count, note, NoBlockedProcessReportsText);
                ClientStep(timer, "Blocked Process Reports grid build", () => _blockedProcessFilterMgr!.UpdateData(rows));
            }

            await Task.WhenAny(dataStartTask);
            /* The strip counts every event, so it starts with the coverage and not at the grid's row cap (#13851). */
            var coverageStart = mine.IsNewest
                ? (await ShowEventDataStartAsync(BlockedProcessReportsTruncationBanner, dataStartTask, "Blocked Process Reports", startUtc, rows.Select(r => r.EventTime), ViewerDataService.BlockedProcessReportsRowCap, read.CappedSourceStartUtc)).Start
                : await DataStartOrNullAsync(dataStartTask, "Blocked Process Reports");

            await ShowScopeNotesAsync(timer);
            if (!mine.OwnsStrip)
            {
                return;
            }

            await LoadBlockingSlicerAsync(mine, startUtc, endUtc, coverageStart, note, timer);
            if (mine.GridNeedsWholeRange(BlockingSlicer.IsNarrowed))
            {
                OnBlockingSlicerChanged(null, new SlicerRangeEventArgs(startUtc, endUtc));
            }
        }
        catch (Exception ex)
        {
            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, BlockingSlicer, EmptyFailedBlockedProcessGrid))
            {
                SettleFailedStrip(mine, BlockingSlicer);
            }

            throw;
        }
    }

    /// <summary>
    /// A master target's blocking and deadlock lists and charts keep its server-wide rows while its counts skip the databases
    /// monitored as their own servers; one line on each of the four sub-tabs says so. Shown only when the same resolver the card
    /// uses returns a non-empty list (<see cref="ViewerDataService.SeparatelyMonitoredListNoteFor"/>). With a database filter set, the
    /// two sub-tabs that chart deadlocks also say that the filter does not limit those charts (#13967). The Deadlocks list obeys it.
    /// </summary>
    private async Task ShowScopeNotesAsync(ViewerLoadTimer? timer = null)
    {
        var note = ViewerDataService.SeparatelyMonitoredListNoteFor(await Timed(timer, "separately monitored read", _dataService.GetSeparatelyMonitoredAsync(_server.ServerId)));
        foreach (var line in new[] { BlockingTrendsSeparatelyMonitoredNote, BlockingStatsSeparatelyMonitoredNote, BlockingSeparatelyMonitoredNote, DeadlockSeparatelyMonitoredNote })
        {
            var chartsDeadlocks = line == BlockingTrendsSeparatelyMonitoredNote || line == BlockingStatsSeparatelyMonitoredNote;
            var text = DeadlockScopeNote.WithScreenNote(note, chartsDeadlocks && SelectedDatabaseFilter is not null);
            line.Text = text ?? "";
            line.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
        }
    }

    /// <summary>
    /// Loads the Deadlocks sub-tab: reads recent deadlock events, parses each graph into per-process rows off the UI thread
    /// (CPU-bound XML work, Lite #1193), binds them through the filter manager, and loads the UTC slicer.
    /// </summary>
    private async Task LoadDeadlocksAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var mine = _deadlockReads.BeginLoad(startUtc, endUtc);
        try
        {
            /* #4966: the same banner as Blocked Process Reports, over the deadlocks' own time. */
            var dataStartTask = Timed(timer, "Deadlocks data start read", _dataService.GetDeadlocksDataStartAsync(_server.ServerId, startUtc, endUtc));
            var dataReadTask = Timed(timer, "Deadlocks read", QueriesReadsOverride?.DeadlockLoad?.Invoke(startUtc, endUtc) ?? _dataService.GetRecentDeadlocksAsync(_server.ServerId, startUtc, endUtc));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Deadlocks");
            var rows = dataReadTask.Result;
            var (details, ownText) = await ParseDeadlocksOffUiThreadAsync(rows);
            var note = DeadlocksNote(startUtc, endUtc, timer);
            if (rows.Count == 0)
            {
                await AwaitReadWatchingProbeAsync(note.Value, dataStartTask, "Deadlocks");
            }

            /* #13502: a drag or a load that began later keeps its rows. */
            if (mine.TakeGrid())
            {
                EmptyState.SetText(DeadlockGrid, ownText);
                await SetGridEmptyTextAsync(DeadlockGrid, rows.Count, note, ownText);
                ClientStep(timer, "Deadlocks grid build", () => _deadlockFilterMgr!.UpdateData(details));
            }

            await Task.WhenAny(dataStartTask);
            /* The strip counts every event, so it starts with the coverage and not at the grid's row cap (#13851). */
            var coverageStart = mine.IsNewest
                ? (await ShowEventDataStartAsync(DeadlocksTruncationBanner, dataStartTask, "Deadlocks", startUtc, rows.Select(r => r.DeadlockTime), ViewerDataService.DeadlocksRowCap)).Start
                : await DataStartOrNullAsync(dataStartTask, "Deadlocks");

            await ShowScopeNotesAsync(timer);
            if (!mine.OwnsStrip)
            {
                return;
            }

            await LoadDeadlockSlicerAsync(mine, startUtc, endUtc, coverageStart, note, timer);
            if (mine.GridNeedsWholeRange(DeadlockSlicer.IsNarrowed))
            {
                OnDeadlockSlicerChanged(null, new SlicerRangeEventArgs(startUtc, endUtc));
            }
        }
        catch (Exception ex)
        {
            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, DeadlockSlicer, EmptyFailedDeadlockGrid))
            {
                SettleFailedStrip(mine, DeadlockSlicer);
            }

            throw;
        }
    }

    /// <summary>
    /// #5847: the Alert Details "open the full chain" link: shows the Blocked Process Reports or Deadlocks grid over a window
    /// around the alert's time. Holds the window on the toolbar and switches tabs before the first await, under
    /// <see cref="_suppressDrillDownAutoRefresh"/>, so any refresh that sees the Blocking tab reads this window, then loads the grid.
    /// </summary>
    internal async Task DeepLinkToIncidentAsync(AlertChainView view, DateTime fromUtc, DateTime toUtc)
    {
        SetToolbarWindowUtc(fromUtc, toUtc);
        _suppressDrillDownAutoRefresh = true;
        try
        {
            InnerTabs.SelectedIndex = BlockingInnerTabIndex;
            BlockingSubTabs.SelectedIndex = view == AlertChainView.Deadlocks ? DeadlocksSubTabIndex : BlockedProcessReportsSubTabIndex;
        }
        finally
        {
            _suppressDrillDownAutoRefresh = false;
        }

        ShowPickedChoice();
        /* This server's clock, so the picker draws the held window in the tab's display zone. */
        await RefreshServerClockAsync();
        ApplyServerClockToHelper();
        RefreshRangePicker();

        if (view == AlertChainView.Deadlocks)
        {
            await LoadDeadlocksAsync(fromUtc, toUtc);
        }
        else
        {
            await LoadBlockedProcessReportsAsync(fromUtc, toUtc);
        }
    }

    /// <summary>#6390 S6: the inner tab an alert's Triage link opens (<see cref="AlertChainLink.TabFor"/>), or -1 for none.</summary>
    internal static int InnerTabIndexFor(AlertServerTab tab) => tab switch
    {
        AlertServerTab.Overview => OverviewInnerTabIndex,
        AlertServerTab.WaitStats => WaitStatsInnerTabIndex,
        AlertServerTab.Queries => QueriesInnerTabIndex,
        AlertServerTab.Cpu => CpuInnerTabIndex,
        AlertServerTab.Memory => MemoryInnerTabIndex,
        AlertServerTab.FileIo => FileIoInnerTabIndex,
        AlertServerTab.TempDb => TempDbInnerTabIndex,
        AlertServerTab.Blocking => BlockingInnerTabIndex,
        AlertServerTab.RunningJobs => RunningJobsInnerTabIndex,
        AlertServerTab.Configuration => ConfigurationInnerTabIndex,
        AlertServerTab.SystemEvents => SystemEventsInnerTabIndex,
        AlertServerTab.CollectionHealth => HealthInnerTabIndex,
        AlertServerTab.PgOverview => PgOverviewInnerTabIndex,
        AlertServerTab.PgActivity => PgActivityInnerTabIndex,
        AlertServerTab.PgVacuum => PgVacuumInnerTabIndex,
        AlertServerTab.PgWaits => PgWaitsInnerTabIndex,
        AlertServerTab.PgReplication => PgReplicationInnerTabIndex,
        _ => -1
    };

    /// <summary>
    /// #6390: the Triage link, which shows the tab an alert's metric belongs on over a window around the alert's time. Same
    /// steps as <see cref="DeepLinkToIncidentAsync"/>: hold the window on the toolbar, switch the inner tab under
    /// <see cref="_suppressDrillDownAutoRefresh"/>, then load the showing tab.
    /// </summary>
    internal async Task DeepLinkToTabAsync(AlertServerTab tab, DateTime fromUtc, DateTime toUtc)
    {
        var index = InnerTabIndexFor(tab);
        if (index < 0)
        {
            return;
        }

        SetToolbarWindowUtc(fromUtc, toUtc);
        _suppressDrillDownAutoRefresh = true;
        try
        {
            InnerTabs.SelectedIndex = index;
        }
        finally
        {
            _suppressDrillDownAutoRefresh = false;
        }

        ShowPickedChoice();
        await RefreshServerClockAsync();
        ApplyServerClockToHelper();
        RefreshRangePicker();
        await RefreshActiveInnerTabAsync();
    }

    // ── Blocking / Deadlock slicers (W1e) ──

    private string _blockingSlicerMetric = "Events";
    private List<TimeSliceBucket>? _blockingSlicerData;

    /// <summary>The loads and drags of each grid: an older one that finishes late writes nothing (#12948, #13502).</summary>
    private readonly StripGridReads _blockedProcessReads;
    private readonly StripGridReads _deadlockReads;

    private async Task LoadBlockingSlicerAsync(StripGridReads.Ticket mine, DateTime startUtc, DateTime endUtc, DateTime? coverageStart, Lazy<Task<string?>> note, ViewerLoadTimer? timer = null)
    {
        var data = await Timed(timer, "Blocking slicer read", _dataService.GetBlockingSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        var emptyNote = data.Count == 0 ? await note.Value : null;
        var runs = await EventStripRunsAsync(EventSeries.BlockingCollectors(data.Exists(b => b.FromSnapshots)), startUtc, endUtc, data.Count, timer);
        /* A newer load owns the strip. */
        if (!mine.TakeStrip())
        {
            return;
        }

        _blockingSlicerData = data;
        _blockingSlicerMetric = "Events";
        if (data.Count == 0)
            BlockingSlicer.ShowEmpty(emptyNote ?? NoBlockedProcessReportsText);
        else
            BlockingSlicer.LoadData(data, "Blocking Events", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc), runs, StripStoredStart(coverageStart, startUtc));
    }

    private async Task LoadDeadlockSlicerAsync(StripGridReads.Ticket mine, DateTime startUtc, DateTime endUtc, DateTime? coverageStart, Lazy<Task<string?>> note, ViewerLoadTimer? timer = null)
    {
        var data = await Timed(timer, "Deadlock slicer read", _dataService.GetDeadlockSlicerDataAsync(_server.ServerId, startUtc, endUtc));
        var emptyNote = data.Count == 0 ? await note.Value : null;
        var runs = await EventStripRunsAsync(["deadlocks"], startUtc, endUtc, data.Count, timer);
        /* A newer load owns the strip. */
        if (!mine.TakeStrip())
        {
            return;
        }

        if (data.Count == 0)
            DeadlockSlicer.ShowEmpty(emptyNote ?? NoDeadlocksText);
        else
            DeadlockSlicer.LoadData(data, DeadlockScopeNote.StripLabel(SelectedDatabaseFilter is not null), startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc), runs, StripStoredStart(coverageStart, startUtc));
    }

    /// <summary>The slicer sends UTC bounds; the viewer's reads take naive UTC directly (no clock shift).</summary>
    private async void OnBlockingSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        if (!_blockedProcessReads.TryBeginPick(e.Carried, out var mine))
        {
            return;
        }

        var timer = new ViewerLoadTimer();
        try
        {
            var dataStartTask = _dataService.GetBlockedProcessReportsDataStartAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.BlockedProcessPick?.Invoke(e.ReadStartUtc, e.EndUtc) ?? _dataService.ReadRecentBlockedProcessReportsAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Blocked Process Reports");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            var note = BlockedProcessReportsNote(e.StartUtc, e.EndUtc, timer);
            if (rows.Count == 0)
            {
                await AwaitReadWatchingProbeAsync(note.Value, dataStartTask, "Blocked Process Reports");
            }

            /* #12948: a newer drag, or a newer load that has drawn, owns the grid, so this one's rows and words are dropped. */
            if (!mine.TakeGrid())
            {
                return;
            }

            await SetGridEmptyTextAsync(BlockedProcessReportGrid, rows.Count, note, NoBlockedProcessReportsText);
            _blockedProcessFilterMgr!.UpdateData(rows);
            await Task.WhenAny(dataStartTask);
            if (!mine.IsNewest)
            {
                return;
            }

            await ShowEventDataStartAsync(BlockedProcessReportsTruncationBanner, dataStartTask, "Blocked Process Reports", e.StartUtc, rows.Select(r => r.EventTime), ViewerDataService.BlockedProcessReportsRowCap, read.CappedSourceStartUtc);
        }
        catch (Exception ex)
        {
            EmptyAfterFailedRead(mine, ex, isLoad: false, BlockingSlicer, EmptyFailedBlockedProcessGrid);
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Blocking > Blocked Process Reports", timer, ex, hasRange: true);
            /* #13019: an older drag's failure is logged only, a newer read owns the grid. */
            if (mine.IsNewest)
            {
                StatusChanged?.Invoke(failure);
            }
        }
        finally
        {
            mine.EndPick();
        }
    }

    private async void OnDeadlockSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        if (!_deadlockReads.TryBeginPick(e.Carried, out var mine))
        {
            return;
        }

        var timer = new ViewerLoadTimer();
        try
        {
            var dataStartTask = _dataService.GetDeadlocksDataStartAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.DeadlockPick?.Invoke(e.ReadStartUtc, e.EndUtc) ?? _dataService.GetRecentDeadlocksAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Deadlocks");
            var rows = dataReadTask.Result;
            var (details, ownText) = await ParseDeadlocksOffUiThreadAsync(rows);
            var note = DeadlocksNote(e.StartUtc, e.EndUtc, timer);
            if (details.Count == 0)
            {
                await AwaitReadWatchingProbeAsync(note.Value, dataStartTask, "Deadlocks");
            }

            /* #12948: a newer drag, or a newer load that has drawn, owns the grid, so this one's rows and words are dropped. */
            if (!mine.TakeGrid())
            {
                return;
            }

            EmptyState.SetText(DeadlockGrid, ownText);
            await SetGridEmptyTextAsync(DeadlockGrid, details.Count, note, ownText);
            _deadlockFilterMgr!.UpdateData(details);
            await Task.WhenAny(dataStartTask);
            if (!mine.IsNewest)
            {
                return;
            }

            await ShowEventDataStartAsync(DeadlocksTruncationBanner, dataStartTask, "Deadlocks", e.StartUtc, rows.Select(r => r.DeadlockTime), ViewerDataService.DeadlocksRowCap);
        }
        catch (Exception ex)
        {
            EmptyAfterFailedRead(mine, ex, isLoad: false, DeadlockSlicer, EmptyFailedDeadlockGrid);
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Blocking > Deadlocks", timer, ex, hasRange: true);
            /* #13019: an older drag's failure is logged only, a newer read owns the grid. */
            if (mine.IsNewest)
            {
                StatusChanged?.Invoke(failure);
            }
        }
        finally
        {
            mine.EndPick();
        }
    }

    /// <summary>
    /// Re-metrics the blocking slicer overlay to the sorted column (Lite's BlockedProcessReportGrid_Sorting):
    /// sorting the grid by wait / blocker / blocked / database swaps the slicer's aggregate curve to match.
    /// </summary>
    private void BlockedProcessReportGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_blockingSlicerData == null || _blockingSlicerData.Count == 0) return;

        var col = e.Column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col))
        {
            if (e.Column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b)
                col = b.Path.Path;
        }
        var (metric, label) = col switch
        {
            "WaitTimeMs" => ("TotalCpu", "Total Wait (sec)"),
            "BlockingSpid" => ("TotalElapsed", "Distinct Blockers"),
            "BlockedSpid" => ("TotalReads", "Distinct Blocked"),
            "DatabaseName" => ("TotalLogicalReads", "Distinct Databases"),
            _ => ("Events", "Blocking Events"),
        };

        if (metric == _blockingSlicerMetric) return;
        _blockingSlicerMetric = metric;

        foreach (var bucket in _blockingSlicerData)
        {
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "TotalElapsed" => bucket.TotalElapsed,
                "TotalReads" => bucket.TotalReads,
                "TotalLogicalReads" => bucket.TotalLogicalReads,
                _ => bucket.SessionCount,
            };
        }

        BlockingSlicer.UpdateMetric(label);
    }

    /* Parse each deadlock graph into its per-process rows on the thread pool — CPU-bound XML work that
       would hitch the dispatcher on the Blocking tab (Lite's #1193 fix). Only the grid bind stays on the UI.
       EmptyText words an empty grid. The caller writes it once it owns the grid. */
    private async Task<(List<DeadlockProcessDetail> Details, string EmptyText)> ParseDeadlocksOffUiThreadAsync(List<ViewerDeadlockRow> rows)
    {
        /* #1319: deadlocks have no database_name column (the per-process DB is inside the graph XML), so
           the global database filter is applied client-side on the parsed per-process rows. Snapshot the
           selection on the UI thread; empty = All (unfiltered). */
        var selected = _selectedDatabases.Count == 0
            ? null
            : new HashSet<string>(_selectedDatabases, StringComparer.Ordinal);
        var (parsed, shown) = await Task.Run(() =>
        {
            var details = DeadlockProcessDetail.ParseFromRows(rows);
            return (details.Count, selected == null
                ? details
                : details.Where(d => selected.Contains(d.DatabaseName)).ToList());
        });
        return (shown, PerformanceMonitor.Common.DeadlockGridEmptyText.For(rows.Count, parsed, shown.Count));
    }

    /// <summary>
    /// "View Blocked Query Plan" and "View Blocking Query Plan" for a blocked-process report row: opens the best-effort plan the
    /// row carries (blocked_process_reports.blocked_query_plan_xml and blocking_query_plan_xml, #1368) in the shared Plan
    /// Viewer, with no live SQL. The menu items are gated per row on Has*QueryPlan, and the guard here covers the DMV-snapshot
    /// fallback rows, which never carry a plan. The headless viewer cannot recover plans from the cache as Lite does.
    /// </summary>
    private void ViewBlockedQueryPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        if (FindParentDataGrid(menuItem)?.CurrentItem is not ViewerBlockedProcessRow row || !row.HasBlockedQueryPlan) return;
        _ = OpenPlanTab(row.BlockedQueryPlanXml!, $"Blocked Plan - SPID {row.BlockedSpid}", row.BlockedSqlText);
    }

    private void ViewBlockingQueryPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        if (FindParentDataGrid(menuItem)?.CurrentItem is not ViewerBlockedProcessRow row || !row.HasBlockingQueryPlan) return;
        _ = OpenPlanTab(row.BlockingQueryPlanXml!, $"Blocking Plan - SPID {row.BlockingSpid}", row.BlockingSqlText);
    }

    internal void RenderLockWaitTrendChart(List<LockWaitTrendPoint> data)
    {
        ClearChart(LockWaitTrendChart);
        ApplyTheme(LockWaitTrendChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _lockWaitTrendHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(LockWaitTrendChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Lock Waits";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("LockWaits"));
            zeroLine.MarkerSize = 0;
            LockWaitTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            LockWaitTrendChart.Plot.Axes.SetLimitsX(ChartXStart(LockWaitTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(LockWaitTrendChart);
            LockWaitTrendChart.Plot.YLabel("ms/sec");
            SetChartYLimitsWithLegendPadding(LockWaitTrendChart, 0, 1);
            ShowChartLegend(LockWaitTrendChart);
            LockWaitTrendChart.Refresh();
            return;
        }

        var grouped = data.GroupBy(d => d.WaitType).ToList();
        double globalMax = 0;

        for (int i = 0; i < grouped.Count; i++)
        {
            var group = grouped[i];
            var times = group.Select(t => t.CollectionTime.ToOADate()).ToArray();
            var values = group.Select(t => t.WaitTimeMsPerSecond).ToArray();

            var plot = LockWaitTrendChart.Plot.Add.TimeSeries(times, values);
            plot.LegendText = group.Key;
            plot.Color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
            ChartStyle.StyleScatter(plot);
            _lockWaitTrendHover?.Add(plot, group.Key);

            if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());
        }

        LockWaitTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        LockWaitTrendChart.Plot.Axes.SetLimitsX(ChartXStart(LockWaitTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(LockWaitTrendChart);
        LockWaitTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(LockWaitTrendChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(LockWaitTrendChart);
        LockWaitTrendChart.Refresh();
    }

    internal void RenderBlockingTrendChart(List<BlockingTrendPoint> data, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(BlockingTrendChart);
        ApplyTheme(BlockingTrendChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _blockingTrendHover?.Clear();
        EmptyState.Show(BlockingTrendChart, data.Count == 0, "No lock wait lasted long enough to count as an incident. Shorter lock waits show only in the lock wait chart above.", clearOfBaseline: true);
        if (data.Count == 0)
        {
            /* No blocking events — show a flat line at zero so the chart looks active */
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(BlockingTrendChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = PerformanceMonitor.Ui.BlockingTrendLabels.PerMinute;
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
            zeroLine.MarkerSize = 0;
            BlockingTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            BlockingTrendChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(BlockingTrendChart);
            BlockingTrendChart.Plot.YLabel(BlockingTrendAxisTitle);
            PerformanceMonitor.Ui.ChartStyle.UseCountAxis(BlockingTrendChart); // #7606: a count, whole-number ticks
            SetChartYLimitsWithLegendPadding(BlockingTrendChart, 0, 1);
            ShowChartLegend(BlockingTrendChart);
            BlockingTrendChart.Refresh();
            return;
        }

        var plot = PerformanceMonitor.Ui.EventSeries.Add(BlockingTrendChart.Plot, data.Select(d => (d.Time, (double)d.Count)), rangeStart, rangeEnd, unwatched, ChartPalette.SeriesColor("Blocking"), dots: false);
        /* #7219: the read counts blocked-process reports, or the blocked sessions of each DMV snapshot when the window holds no reports; name the arm that answered. */
        var sources = data.Select(d => d.Source).ToList();
        plot.LegendText = PerformanceMonitor.Ui.BlockingTrendLabels.LegendFor(sources);
        if (_blockingTrendHover != null) _blockingTrendHover.Unit = PerformanceMonitor.Ui.BlockingTrendLabels.UnitFor(sources);
        _blockingTrendHover?.Add(plot, PerformanceMonitor.Ui.BlockingTrendLabels.HoverNameFor(sources));

        BlockingTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        BlockingTrendChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingTrendChart);
        BlockingTrendChart.Plot.YLabel(PerformanceMonitor.Ui.BlockingTrendLabels.AxisUnitFor(sources));
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(BlockingTrendChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(BlockingTrendChart, 0, data.Max(d => d.Count));
        ShowChartLegend(BlockingTrendChart);
        BlockingTrendChart.Refresh();
    }

    internal void RenderDeadlockTrendChart(List<BlockingTrendPoint> data, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(DeadlockTrendChart);
        ApplyTheme(DeadlockTrendChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _deadlockTrendHover?.Clear();
        EmptyState.Show(DeadlockTrendChart, data.Count == 0, NoDeadlocksText, clearOfBaseline: true);
        if (data.Count == 0)
        {
            /* No deadlocks — show a flat line at zero so the chart looks active */
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(DeadlockTrendChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Deadlocks";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
            zeroLine.MarkerSize = 0;
            DeadlockTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            DeadlockTrendChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(DeadlockTrendChart);
            DeadlockTrendChart.Plot.YLabel("count");
            PerformanceMonitor.Ui.ChartStyle.UseCountAxis(DeadlockTrendChart); // #7606: a count, whole-number ticks
            SetChartYLimitsWithLegendPadding(DeadlockTrendChart, 0, 1);
            ShowChartLegend(DeadlockTrendChart);
            DeadlockTrendChart.Refresh();
            return;
        }

        var plot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockTrendChart.Plot, data.Select(d => (d.Time, (double)d.Count)), rangeStart, rangeEnd, unwatched, ChartPalette.SeriesColor("Deadlocks"), dots: false);
        plot.LegendText = "Deadlocks";
        _deadlockTrendHover?.Add(plot, "Deadlocks");

        DeadlockTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        DeadlockTrendChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockTrendChart);
        DeadlockTrendChart.Plot.YLabel("count");
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(DeadlockTrendChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(DeadlockTrendChart, 0, data.Max(d => d.Count));
        ShowChartLegend(DeadlockTrendChart);
        DeadlockTrendChart.Refresh();
    }

    /// <summary>
    /// Max and Avg block duration (ms) per minute, the per-incident severity signal. Two series on one ms axis. Total duration
    /// is on its own chart (<see cref="RenderBlockingTotalDurationChart"/>) because its magnitude dwarfs these.
    /// </summary>
    internal void RenderBlockingDurationChart(List<BlockingDurationStatsPoint> data, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(BlockingDurationChart);
        ViewerChartCards.SetSubtitle(BlockingDurationChart, null); // #8151: nothing drawn, nothing named
        ApplyTheme(BlockingDurationChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _blockingDurationHover?.Clear();
        EmptyState.Show(BlockingDurationChart, data.Count == 0, "No blocking durations in this window.", clearOfBaseline: true);
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(BlockingDurationChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Max Block Duration";
            zeroLine.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
            zeroLine.MarkerSize = 0;
            BlockingDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            BlockingDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(BlockingDurationChart);
            BlockingDurationChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(BlockingDurationChart, 0, 1);
            ShowChartLegend(BlockingDurationChart);
            BlockingDurationChart.Refresh();
            return;
        }

        var maxPlot = PerformanceMonitor.Ui.EventSeries.Add(BlockingDurationChart.Plot, data.Select(d => (d.Time, (double)d.MaxDurationMs)), rangeStart, rangeEnd, unwatched, SeriesColors[0], dots: true);
        maxPlot.LegendText = "Max Block Duration";
        _blockingDurationHover?.Add(maxPlot, "Max Block Duration");

        var avgPlot = PerformanceMonitor.Ui.EventSeries.Add(BlockingDurationChart.Plot, data.Select(d => (d.Time, d.AvgDurationMs)), rangeStart, rangeEnd, unwatched, SeriesColors[1], dots: true);
        avgPlot.LegendText = "Avg Block Duration";
        _blockingDurationHover?.Add(avgPlot, "Avg Block Duration");

        double globalMax = data.Max(d => d.MaxDurationMs);

        BlockingDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        BlockingDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingDurationChart);
        BlockingDurationChart.Plot.YLabel("ms");
        ViewerChartCards.SetSubtitle(BlockingDurationChart, BlockingSourceNote(data.Select(d => d.Source)));
        SetChartYLimitsWithLegendPadding(BlockingDurationChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(BlockingDurationChart);
        BlockingDurationChart.Refresh();
    }

    /// <summary>
    /// Total block duration (ms) per minute, the sum of every block's wait in the bucket. Its own chart and axis so it does
    /// not swamp the Max/Avg chart, colored with the blocking identity like the Trends blocking-incident chart.
    /// </summary>
    private void RenderBlockingTotalDurationChart(List<BlockingDurationStatsPoint> data, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(BlockingTotalDurationChart);
        ViewerChartCards.SetSubtitle(BlockingTotalDurationChart, null); // #8151: nothing drawn, nothing named
        ApplyTheme(BlockingTotalDurationChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _blockingTotalDurationHover?.Clear();
        EmptyState.Show(BlockingTotalDurationChart, data.Count == 0, "No blocking durations in this window.", clearOfBaseline: true);
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(BlockingTotalDurationChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Total Block Duration";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
            zeroLine.MarkerSize = 0;
            BlockingTotalDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            BlockingTotalDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTotalDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(BlockingTotalDurationChart);
            BlockingTotalDurationChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(BlockingTotalDurationChart, 0, 1);
            ShowChartLegend(BlockingTotalDurationChart);
            BlockingTotalDurationChart.Refresh();
            return;
        }

        var plot = PerformanceMonitor.Ui.EventSeries.Add(BlockingTotalDurationChart.Plot, data.Select(d => (d.Time, (double)d.TotalDurationMs)), rangeStart, rangeEnd, unwatched, ChartPalette.SeriesColor("Blocking"), dots: true);
        plot.LegendText = "Total Block Duration";
        _blockingTotalDurationHover?.Add(plot, "Total Block Duration");

        double globalMax = data.Max(d => d.TotalDurationMs);

        BlockingTotalDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        BlockingTotalDurationChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTotalDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingTotalDurationChart);
        BlockingTotalDurationChart.Plot.YLabel("ms");
        ViewerChartCards.SetSubtitle(BlockingTotalDurationChart, BlockingSourceNote(data.Select(d => d.Source)));
        SetChartYLimitsWithLegendPadding(BlockingTotalDurationChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(BlockingTotalDurationChart);
        BlockingTotalDurationChart.Refresh();
    }

    /// <summary>
    /// Max and Avg deadlock wait (ms) per minute, how long the deadlocked processes waited before the monitor broke the cycle.
    /// The deadlock analog of <see cref="RenderBlockingDurationChart"/>. Total wait is on its own chart
    /// (<see cref="RenderDeadlockTotalWaitChart"/>) because its magnitude dwarfs these.
    /// </summary>
    private void RenderDeadlockWaitChart(List<DeadlockSeverityStatsPoint> data, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(DeadlockWaitChart);
        ApplyTheme(DeadlockWaitChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _deadlockWaitHover?.Clear();
        EmptyState.Show(DeadlockWaitChart, data.Count == 0, "No deadlock wait times in this window.", clearOfBaseline: true);
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(DeadlockWaitChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Max Deadlock Wait";
            zeroLine.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
            zeroLine.MarkerSize = 0;
            DeadlockWaitChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            DeadlockWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(DeadlockWaitChart);
            DeadlockWaitChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(DeadlockWaitChart, 0, 1);
            ShowChartLegend(DeadlockWaitChart);
            DeadlockWaitChart.Refresh();
            return;
        }

        var maxPlot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockWaitChart.Plot, data.Select(d => (d.Time, (double)d.MaxWaitMs)), rangeStart, rangeEnd, unwatched, SeriesColors[0], dots: true);
        maxPlot.LegendText = "Max Deadlock Wait";
        _deadlockWaitHover?.Add(maxPlot, "Max Deadlock Wait");

        var avgPlot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockWaitChart.Plot, data.Select(d => (d.Time, d.AvgWaitMs)), rangeStart, rangeEnd, unwatched, SeriesColors[1], dots: true);
        avgPlot.LegendText = "Avg Deadlock Wait";
        _deadlockWaitHover?.Add(avgPlot, "Avg Deadlock Wait");

        double globalMax = data.Max(d => d.MaxWaitMs);

        DeadlockWaitChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        DeadlockWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockWaitChart);
        DeadlockWaitChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(DeadlockWaitChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(DeadlockWaitChart);
        DeadlockWaitChart.Refresh();
    }

    /// <summary>
    /// Total deadlock wait (ms) per minute, the sum over every deadlocked process in the bucket. Its own chart and axis so it
    /// does not swamp the Max/Avg chart, colored with the Deadlocks identity. The analog of
    /// <see cref="RenderBlockingTotalDurationChart"/>.
    /// </summary>
    private void RenderDeadlockTotalWaitChart(List<DeadlockSeverityStatsPoint> data, IReadOnlyList<(double From, double To)>? unwatched = null)
    {
        ClearChart(DeadlockTotalWaitChart);
        ApplyTheme(DeadlockTotalWaitChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _deadlockTotalWaitHover?.Clear();
        EmptyState.Show(DeadlockTotalWaitChart, data.Count == 0, "No deadlock wait times in this window.", clearOfBaseline: true);
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(DeadlockTotalWaitChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Total Deadlock Wait";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
            zeroLine.MarkerSize = 0;
            DeadlockTotalWaitChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            DeadlockTotalWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTotalWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(DeadlockTotalWaitChart);
            DeadlockTotalWaitChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(DeadlockTotalWaitChart, 0, 1);
            ShowChartLegend(DeadlockTotalWaitChart);
            DeadlockTotalWaitChart.Refresh();
            return;
        }

        var plot = PerformanceMonitor.Ui.EventSeries.Add(DeadlockTotalWaitChart.Plot, data.Select(d => (d.Time, (double)d.TotalWaitMs)), rangeStart, rangeEnd, unwatched, ChartPalette.SeriesColor("Deadlocks"), dots: true);
        plot.LegendText = "Total Deadlock Wait";
        _deadlockTotalWaitHover?.Add(plot, "Total Deadlock Wait");

        double globalMax = data.Max(d => d.TotalWaitMs);

        DeadlockTotalWaitChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        DeadlockTotalWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTotalWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(DeadlockTotalWaitChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Refresh();
    }

    /// <summary>
    /// Window rollup strip for the Blocking Stats sub-tab: blocking events, total, max and avg block duration (the avg is
    /// event-weighted, total / events, not a mean of per-minute averages), the deadlock count, and the severity rollup
    /// (victim processes and total deadlock wait). The severity values are parsed from <c>deadlock_graph_xml</c> over the same
    /// v_deadlocks window so they reconcile with the count. A null list is a read that failed, and its values show "--". Durations use the viewer's blocking wait-time format.
    /// </summary>
    private void UpdateBlockingStatsSummary(
        List<BlockingDurationStatsPoint>? stats,
        List<BlockingTrendPoint>? deadlocks,
        List<DeadlockSeverityStatsPoint>? deadlockSeverity,
        (string? Blocking, string? Deadlocks) unwatched)
    {
        long totalEvents = stats?.Sum(s => (long)s.EventCount) ?? 0;
        long totalDuration = stats?.Sum(s => s.TotalDurationMs) ?? 0;
        long maxDuration = stats is { Count: > 0 } ? stats.Max(s => s.MaxDurationMs) : 0;
        long totalDeadlocks = deadlocks?.Sum(d => (long)d.Count) ?? 0;
        long avgDuration = totalEvents > 0 ? (long)Math.Round((double)totalDuration / totalEvents) : 0;
        long totalVictims = deadlockSeverity?.Sum(d => (long)d.VictimCount) ?? 0;
        long totalDeadlockWait = deadlockSeverity?.Sum(d => d.TotalWaitMs) ?? 0;

        BlockingStatsEventCountText.Text = stats is null ? "--" : CountOrUnwatched(totalEvents, unwatched.Blocking);
        BlockingStatsTotalDurationText.Text = totalEvents > 0 ? ViewerDataService.FormatWaitTime(totalDuration) : "--";
        BlockingStatsMaxDurationText.Text = totalEvents > 0 ? ViewerDataService.FormatWaitTime(maxDuration) : "--";
        BlockingStatsAvgDurationText.Text = totalEvents > 0 ? ViewerDataService.FormatWaitTime(avgDuration) : "--";
        BlockingStatsDeadlockCountText.Text = deadlocks is null ? "--" : CountOrUnwatched(totalDeadlocks, unwatched.Deadlocks);
        BlockingStatsDeadlockVictimsText.Text = deadlockSeverity is null ? "--" : CountOrUnwatched(totalVictims, unwatched.Deadlocks);
        BlockingStatsDeadlockWaitText.Text = deadlockSeverity is { Count: > 0 } && (deadlocks is null || totalDeadlocks > 0) ? ViewerDataService.FormatWaitTime(totalDeadlockWait) : "--";
    }

    /// <summary>A strip count, or "--" when the range behind a count of none was not watched to its end (#12948).</summary>
    internal static string CountOrUnwatched(long count, string? unwatched) =>
        count == 0 && unwatched is not null ? "--" : count.ToString("N0");

    /// <summary>
    /// #7571: the Waiting Tasks chart's bars. The read returns one row per collection time and wait type, so each time gets
    /// one bar position with the wait types stacked, since a line per wait type joined points hours apart into a ramp. Returns
    /// the tallest stack for the Y limit. Static so a test can draw it without the control.
    /// </summary>
    internal static double AddWaitingTaskBars(ScottPlot.Plot plot, ChartHoverHelper? hover, List<WaitingTaskTrendPoint> data, double windowStartOa, double windowEndOa)
        => StackedBarTrend.Add(plot, hover, data, d => d.CollectionTime, d => d.WaitType, d => d.TotalWaitMs, windowStartOa, windowEndOa);

    /// <summary>#7571: the Blocked Sessions chart's bars, one stack per collection time with the databases stacked on it (see <see cref="AddWaitingTaskBars"/>).
    /// A bar is an average per collection, so the axis shows decimals when one is a fraction (#13858).</summary>
    internal static double AddBlockedSessionBars(ScottPlot.Plot plot, ChartHoverHelper? hover, List<BlockedSessionTrendPoint> data, double windowStartOa, double windowEndOa)
    {
        PerformanceMonitor.Ui.ChartStyle.UseAverageCountAxis(plot, data.Select(d => d.BlockedCount));
        return StackedBarTrend.Add(plot, hover, data, d => d.CollectionTime, d => d.DatabaseName, d => d.BlockedCount, windowStartOa, windowEndOa);
    }

    private void RenderCurrentWaitsDurationChart(List<WaitingTaskTrendPoint> data)
    {
        ClearChart(CurrentWaitsDurationChart);
        ApplyTheme(CurrentWaitsDurationChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _currentWaitsDurationHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(CurrentWaitsDurationChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Current Waits";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("CurrentWaits"));
            zeroLine.MarkerSize = 0;
            CurrentWaitsDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            CurrentWaitsDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(CurrentWaitsDurationChart);
            CurrentWaitsDurationChart.Plot.YLabel("ms");
            SetChartYLimitsWithLegendPadding(CurrentWaitsDurationChart, 0, 1);
            ShowChartLegend(CurrentWaitsDurationChart);
            CurrentWaitsDurationChart.Refresh();
            return;
        }

        /* #7571: a bar at each collection time, stacked by wait type. A line per key joined moments hours apart into a ramp. */
        double globalMax = AddWaitingTaskBars(CurrentWaitsDurationChart.Plot, _currentWaitsDurationHover, data, rangeStart.ToOADate(), rangeEnd.ToOADate());

        CurrentWaitsDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        CurrentWaitsDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsDurationChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(CurrentWaitsDurationChart);
        CurrentWaitsDurationChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(CurrentWaitsDurationChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(CurrentWaitsDurationChart);
        CurrentWaitsDurationChart.Refresh();
    }

    private void RenderCurrentWaitsBlockedChart(List<BlockedSessionTrendPoint> data)
    {
        ClearChart(CurrentWaitsBlockedChart);
        ApplyTheme(CurrentWaitsBlockedChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _currentWaitsBlockedHover?.Clear();
        if (data.Count == 0)
        {
            var zeroLine = PerformanceMonitor.Ui.ChartAxisStart.Baseline(CurrentWaitsBlockedChart.Plot.Add.Scatter(
                new[] { rangeStart.ToOADate(), rangeEnd.ToOADate() },
                new[] { 0.0, 0.0 }));
            zeroLine.LegendText = "Blocked Sessions";
            zeroLine.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("BlockedSessions"));
            zeroLine.MarkerSize = 0;
            CurrentWaitsBlockedChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            CurrentWaitsBlockedChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsBlockedChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(CurrentWaitsBlockedChart);
            CurrentWaitsBlockedChart.Plot.YLabel("count");
            PerformanceMonitor.Ui.ChartStyle.UseCountAxis(CurrentWaitsBlockedChart); // #7606: a count, whole-number ticks
            SetChartYLimitsWithLegendPadding(CurrentWaitsBlockedChart, 0, 1);
            ShowChartLegend(CurrentWaitsBlockedChart);
            CurrentWaitsBlockedChart.Refresh();
            return;
        }

        /* #7571: a bar at each collection time, stacked by database. A line per key joined moments hours apart into a ramp. */
        double globalMax = AddBlockedSessionBars(CurrentWaitsBlockedChart.Plot, _currentWaitsBlockedHover, data, rangeStart.ToOADate(), rangeEnd.ToOADate());

        CurrentWaitsBlockedChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        CurrentWaitsBlockedChart.Plot.Axes.SetLimitsX(ChartXStart(CurrentWaitsBlockedChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(CurrentWaitsBlockedChart);
        CurrentWaitsBlockedChart.Plot.YLabel("count");
        SetChartYLimitsWithLegendPadding(CurrentWaitsBlockedChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(CurrentWaitsBlockedChart);
        CurrentWaitsBlockedChart.Refresh();
    }

    /// <summary>Tears down the Blocking trend hover helpers; called from the single Dispose() in Charts.cs.</summary>
    private void DisposeBlockingHelpers()
    {
        _lockWaitTrendHover?.Dispose();
        _blockingTrendHover?.Dispose();
        _deadlockTrendHover?.Dispose();
        _blockingDurationHover?.Dispose();
        _blockingTotalDurationHover?.Dispose();
        _deadlockWaitHover?.Dispose();
        _deadlockTotalWaitHover?.Dispose();
        _currentWaitsDurationHover?.Dispose();
        _currentWaitsBlockedHover?.Dispose();
    }
}
