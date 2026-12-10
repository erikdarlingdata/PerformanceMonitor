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
/// The Blocking inner tab — upgraded to Lite's sub-tab structure (ServerTab.xaml:1435-1469): "Trends"
/// (lock-wait rate, blocking incidents, deadlocks) and "Current Waits" (waiting-task duration by wait
/// type, blocked sessions by database) precede the existing "Blocked Process Reports" grid, which is
/// re-hosted unchanged as the third sub-tab. The five trend-chart bodies are COPIES of Lite's
/// <c>ServerTab.Charts.cs</c> Update* methods, reads rewired to <see cref="ViewerDataService"/> Postgres.
/// Two render-body deviations from Lite: (1) the time axis plots the naive-UTC instant and labels it in
/// <see cref="ViewerTimeHelper.CurrentDisplayZone"/> instead of Lite's per-server <c>UtcOffsetMinutes</c> shift;
/// (2) the per-server toolbar's settable window supplies the X-axis range. The spike-plot /
/// zero-line-when-empty shapes, the fixed
/// <see cref="ChartPalette.SeriesColor"/> identities for the single-series charts, and the cycling
/// <see cref="ChartPalette"/> colors for the multi-series charts are preserved. W1e adds Lite's full
/// Blocked Process Reports grid (widened + slicer + block-chain viewer) and the Deadlocks sub-tab
/// (deadlock-graph viewer); chart drill-downs remain deferred (no Active Queries surface yet).
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>#6878: the Blocking Trends chart's left-axis title. It is drawn rotated along a plot only about 80 px long at 1366x768, so it stays short enough that
    /// <see cref="PerformanceMonitor.Ui.ChartAxisTitle.Fit"/> keeps all of it. The answering collector (blocked-process-report or DMV snapshot) is named in the legend entry instead,
    /// where there is a whole line of width for it.</summary>
    internal const string BlockingTrendAxisTitle = "reports/min";

    /// <summary>#8151: the same title when the DMV snapshot answered and the points are snapshot rows, not reports.</summary>
    internal const string BlockingTrendSnapshotAxisTitle = "snapshots/min";

    /// <summary>#8151: the collector that answered a severity chart (blocked-process-report or DMV snapshot), for the card subtitle now that the Y axis shows only the unit.
    /// Empty when no row names one, so nothing answered and nothing is named.</summary>
    internal static string BlockingSourceNote(IEnumerable<string?> sources)
    {
        foreach (var source in sources)
        {
            if (source is PerformanceMonitor.Ui.BlockingSourceLabel.BlockedProcessReport or PerformanceMonitor.Ui.BlockingSourceLabel.DmvSnapshot)
                return "Source: " + source;
        }

        return string.Empty;
    }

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
    /// Applies the shared chrome to the five Blocking trend charts and wires their hover tooltips
    /// (Lite's per-chart units). Called from the constructor after <c>InitializeComponent</c> so the
    /// charts don't flash white before the tab's first load.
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
    /// A Blocking sub-tab switch reloads through the shell's overlap-guarded
    /// <see cref="RefreshActiveInnerTabAsync"/> (the Blocking tab is the active inner tab whenever its
    /// sub-tabs are visible, so the loader dispatches to <see cref="LoadBlockingAsync"/> and loads only
    /// the newly-visible sub-tab). Gated on <see cref="System.Windows.FrameworkElement.IsLoaded"/> and
    /// the sub-TabControl's own selection so build-time and bubbled selections are ignored.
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
    /// Loads the Blocking tab's ACTIVE sub-tab only (mirrors Lite's subTabOnly gating): Trends reads the
    /// three trend series concurrently, Current Waits reads the two current-waits series concurrently,
    /// and Blocked Process Reports reads the XE-with-DMV-fallback grid. All window on the toolbar's
    /// settable range.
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
                var blockingStartTask = Timed(timer, "Blocking trend data start read", _dataService.GetBlockingChartDataStartAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
                var deadlockStartTask = Timed(timer, "Deadlock trend data start read", _dataService.GetDeadlocksDataStartAsync(_server.ServerId, startUtc, endUtc));

                /* #5022: a join that throws skips the banner steps below, so the probes would go unawaited. Each call watches one probe and
                   passes the join on, so all three are watched, and a probe that fails later is a warning and not an unobserved Error. */
                await AwaitReadWatchingProbeAsync(
                    AwaitReadWatchingProbeAsync(
                        AwaitReadWatchingProbeAsync(Task.WhenAll(lockWaitTask, blockingTask, deadlockTask), lockWaitStartTask, "Lock Wait Trend"),
                        blockingStartTask, "Blocking Trend"),
                    deadlockStartTask, "Deadlock Trend");

                /* The six are done: the banner steps below only await probes already running. */
                readFanOut.Release();

                var lockWaits = lockWaitTask.Result;
                var blocking = blockingTask.Result;
                var deadlocks = deadlockTask.Result;
                ClientStep(timer, "Lock Wait trend chart draw", () => RenderLockWaitTrendChart(lockWaits));
                ClientStep(timer, "Blocking trend chart draw", () => RenderBlockingTrendChart(blocking));
                ClientStep(timer, "Deadlock trend chart draw", () => RenderDeadlockTrendChart(deadlocks));
                /* Lock Wait is a rate series: its points are date_bin bucket starts clamped to the window start, not events, so a point
                   can sit before the real first collection. Its note names the coverage start alone (the Current Waits pattern). */
                UpdateTruncationBanner(LockWaitTrendTruncationBanner, await DataStartOrNullAsync(lockWaitStartTask, "Lock Wait Trend"), startUtc);
                await ShowEventDataStartAsync(BlockingTrendTruncationBanner, blockingStartTask, "Blocking Trend", startUtc, ViewerBlockingChartsDataStart.BlockingTrendTimesDrawn(blocking));
                await ShowEventDataStartAsync(DeadlockTrendTruncationBanner, deadlockStartTask, "Deadlock Trend", startUtc, ViewerBlockingChartsDataStart.BlockingTrendTimesDrawn(deadlocks));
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
                await AwaitReadWatchingProbeAsync(
                    AwaitReadWatchingProbeAsync(Task.WhenAll(durationStatsTask, deadlockCountTask, deadlockSeverityTask), blockingStartTask, "Blocking Stats (blocking)"),
                    deadlockStartTask, "Blocking Stats (deadlocks)");

                /* The five are done: the banner steps below only await probes already running. */
                readFanOut.Release();

                var durationStats = durationStatsTask.Result;
                var deadlockCounts = deadlockCountTask.Result;
                var deadlockSeverity = deadlockSeverityTask.Result;
                ClientStep(timer, "Blocking stats chart draw", () =>
                {
                    RenderBlockingDurationChart(durationStats);
                    RenderBlockingTotalDurationChart(durationStats);
                    RenderDeadlockWaitChart(deadlockSeverity);
                    RenderDeadlockTotalWaitChart(deadlockSeverity);
                    UpdateBlockingStatsSummary(durationStats, deadlockCounts, deadlockSeverity);
                });
                await ShowEventDataStartAsync(
                    BlockingStatsBlockingTruncationBanner, blockingStartTask, "Blocking Stats (blocking)", startUtc,
                    durationStats.Where(p => p.EventCount > 0).Select(p => (DateTime?)p.Time));
                await ShowEventDataStartAsync(
                    BlockingStatsDeadlockTruncationBanner, deadlockStartTask, "Blocking Stats (deadlocks)", startUtc,
                    deadlockSeverity.Select(p => (DateTime?)p.Time));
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
                await AwaitReadWatchingProbeAsync(Task.WhenAll(durationTask, blockedTask), dataStartTask, "Current Waits");

                /* The three are done; the banner step below awaits the probe alone, so it is not priced against the width of reads that finished. */
                readFanOut.Release();

                var duration = await durationTask;
                var blocked = await blockedTask;
                ClientStep(timer, "Current Waits chart draw", () =>
                {
                    RenderCurrentWaitsDurationChart(duration);
                    RenderCurrentWaitsBlockedChart(blocked);
                });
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

    /// <summary>
    /// Loads the Blocked Process Reports sub-tab (W1e Lite parity): the widened XE-preferred / DMV-fallback
    /// grid bound through the filter manager (so active column filters survive the refresh) plus the UTC
    /// slicer over the same window. The grid reads the full window; dragging the slicer re-reads it
    /// over the selection (<see cref="OnBlockingSlicerChanged"/>). The Npgsql reads are genuinely async, so
    /// unlike Lite's DuckDB path there is no Task.Run wrap.
    /// </summary>
    private async Task LoadBlockedProcessReportsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #4966: say where the reports start (the Queries tab's "Showing since" banner), the earlier of the collector's
           coverage and the earliest report shown (an event time can reach before the server was added). */
        var dataStartTask = Timed(timer, "Blocked Process Reports data start read", _dataService.GetBlockedProcessReportsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Blocked Process Reports read", _dataService.ReadRecentBlockedProcessReportsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Blocked Process Reports");
        var read = dataReadTask.Result;
        var rows = read.Rows;
        ClientStep(timer, "Blocked Process Reports grid build", () => _blockedProcessFilterMgr!.UpdateData(rows));
        await ShowEventDataStartAsync(BlockedProcessReportsTruncationBanner, dataStartTask, "Blocked Process Reports", startUtc, rows.Select(r => r.EventTime), ViewerDataService.BlockedProcessReportsRowCap, read.CappedSourceStartUtc);
        await ShowSeparatelyMonitoredNotesAsync(timer);
        await LoadBlockingSlicerAsync(startUtc, endUtc, timer);
    }

    /// <summary>
    /// A master target's Blocking and Deadlocks lists keep its server-wide rows while its counts skip the databases
    /// monitored as their own servers; one line above each grid says so. Shown only when the same resolver the card
    /// uses returns a non-empty list (<see cref="ViewerDataService.SeparatelyMonitoredListNoteFor"/>).
    /// </summary>
    private async Task ShowSeparatelyMonitoredNotesAsync(ViewerLoadTimer? timer = null)
    {
        var note = ViewerDataService.SeparatelyMonitoredListNoteFor(await Timed(timer, "separately monitored read", _dataService.GetSeparatelyMonitoredAsync(_server.ServerId)));
        BlockingSeparatelyMonitoredNote.Text = note ?? "";
        BlockingSeparatelyMonitoredNote.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
        DeadlockSeparatelyMonitoredNote.Text = note ?? "";
        DeadlockSeparatelyMonitoredNote.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>
    /// Loads the Deadlocks sub-tab (W1e Lite parity): reads the recent deadlock events, parses each graph
    /// into per-process detail rows OFF the UI thread (Lite's #1193 fix — the graph walk is CPU-bound XML
    /// work), binds them through the filter manager, and loads the UTC slicer.
    /// </summary>
    private async Task LoadDeadlocksAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #4966: the same banner as Blocked Process Reports, over the deadlocks' own time. */
        var dataStartTask = Timed(timer, "Deadlocks data start read", _dataService.GetDeadlocksDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Deadlocks read", _dataService.GetRecentDeadlocksAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Deadlocks");
        var rows = dataReadTask.Result;
        var details = await ParseDeadlocksOffUiThreadAsync(rows);
        ClientStep(timer, "Deadlocks grid build", () => _deadlockFilterMgr!.UpdateData(details));
        await ShowEventDataStartAsync(DeadlocksTruncationBanner, dataStartTask, "Deadlocks", startUtc, rows.Select(r => r.DeadlockTime), ViewerDataService.DeadlocksRowCap);
        await ShowSeparatelyMonitoredNotesAsync(timer);
        await LoadDeadlockSlicerAsync(startUtc, endUtc, timer);
    }

    /// <summary>
    /// #5847: the Alert Details window's "open the full chain" link: show the Blocked Process Reports or Deadlocks grid over a
    /// window around the alert's time, where the full statements and the reports are. The day drill's mechanism: hold the
    /// window on the toolbar and switch the tabs before the first await, under <see cref="_suppressDrillDownAutoRefresh"/>,
    /// so any refresh that sees the Blocking tab also reads this window; then load the grid over it.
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
    /// #6390 S6, the viewer's Triage link: show the tab an alert's metric belongs on over a window around the alert's time. The same
    /// steps <see cref="DeepLinkToIncidentAsync"/> takes: hold the window on the toolbar, switch the inner tab under
    /// <see cref="_suppressDrillDownAutoRefresh"/>, then load the tab that is showing over the window the toolbar holds.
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

        await RefreshServerClockAsync();
        ApplyServerClockToHelper();
        RefreshRangePicker();
        await RefreshActiveInnerTabAsync();
    }

    // ── Blocking / Deadlock slicers (W1e) ──

    private string _blockingSlicerMetric = "Events";
    private List<TimeSliceBucket>? _blockingSlicerData;
    private List<TimeSliceBucket>? _deadlockSlicerData;

    private async Task LoadBlockingSlicerAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var data = await Timed(timer, "Blocking slicer read", _dataService.GetBlockingSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        _blockingSlicerData = data;
        _blockingSlicerMetric = "Events";
        if (data.Count == 0)
            BlockingSlicer.ShowEmpty("No blocked process reports in the selected time window.");
        else
            BlockingSlicer.LoadData(data, "Blocking Events", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc));
    }

    private async Task LoadDeadlockSlicerAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var data = await Timed(timer, "Deadlock slicer read", _dataService.GetDeadlockSlicerDataAsync(_server.ServerId, startUtc, endUtc));
        _deadlockSlicerData = data;
        if (data.Count == 0)
            DeadlockSlicer.ShowEmpty("No deadlocks in the selected time window.");
        else
            DeadlockSlicer.LoadData(data, "Deadlocks", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc));
    }

    /// <summary>The slicer sends UTC bounds; the viewer's reads take naive UTC directly (no clock shift).</summary>
    private async void OnBlockingSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        try
        {
            var dataStartTask = _dataService.GetBlockedProcessReportsDataStartAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", _dataService.ReadRecentBlockedProcessReportsAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Blocked Process Reports");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            _blockedProcessFilterMgr!.UpdateData(rows);
            await ShowEventDataStartAsync(BlockedProcessReportsTruncationBanner, dataStartTask, "Blocked Process Reports", e.StartUtc, rows.Select(r => r.EventTime), ViewerDataService.BlockedProcessReportsRowCap, read.CappedSourceStartUtc);
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Blocking > Blocked Process Reports", timer, ex, hasRange: true));
        }
    }

    private async void OnDeadlockSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        try
        {
            var dataStartTask = _dataService.GetDeadlocksDataStartAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", _dataService.GetRecentDeadlocksAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Deadlocks");
            var rows = dataReadTask.Result;
            _deadlockFilterMgr!.UpdateData(await ParseDeadlocksOffUiThreadAsync(rows));
            await ShowEventDataStartAsync(DeadlocksTruncationBanner, dataStartTask, "Deadlocks", e.StartUtc, rows.Select(r => r.DeadlockTime), ViewerDataService.DeadlocksRowCap);
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Blocking > Deadlocks", timer, ex, hasRange: true));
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
       would hitch the dispatcher on the Blocking tab (Lite's #1193 fix). Only the grid bind stays on the UI. */
    private Task<List<DeadlockProcessDetail>> ParseDeadlocksOffUiThreadAsync(List<ViewerDeadlockRow> rows)
    {
        /* #1319: deadlocks have no database_name column (the per-process DB is inside the graph XML), so
           the global database filter is applied client-side on the parsed per-process rows. Snapshot the
           selection on the UI thread; empty = All (unfiltered). */
        var selected = _selectedDatabases.Count == 0
            ? null
            : new HashSet<string>(_selectedDatabases, StringComparer.OrdinalIgnoreCase);
        return Task.Run(() =>
        {
            var details = DeadlockProcessDetail.ParseFromRows(rows);
            return selected == null
                ? details
                : details.Where(d => selected.Contains(d.DatabaseName)).ToList();
        });
    }

    /// <summary>
    /// "View Blocked Query Plan" / "View Blocking Query Plan" for a blocked-process report row: opens the
    /// BEST-EFFORT plan the row already carries (blocked_process_reports.blocked_query_plan_xml /
    /// blocking_query_plan_xml, #1368 / V7) in the shared Plan Viewer host — NO live SQL, the same
    /// stored-plan surface Top Queries uses. The context items are gated per row on Has*QueryPlan (a NULL
    /// plan shows them disabled), so these only fire with a captured plan; the guard here is belt-and-braces
    /// (and covers the DMV-snapshot fallback rows, which never carry a plan). Lite recovered these plans
    /// live from the monitored server's cache — the headless viewer can't, so only the stored plan shows,
    /// and Lite's "Get Actual Plan" has no viewer equivalent (omitted everywhere).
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

    internal void RenderBlockingTrendChart(List<BlockingTrendPoint> data)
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

        /* Build arrays with zero baseline between data points for spike effect */
        var expandedTimes = new List<double>();
        var expandedCounts = new List<double>();

        /* Add zero at start */
        expandedTimes.Add(rangeStart.ToOADate());
        expandedCounts.Add(0);

        foreach (var point in data.OrderBy(d => d.Time))
        {
            var time = point.Time.ToOADate();
            /* Go to zero just before the spike */
            expandedTimes.Add(time - 0.0001);
            expandedCounts.Add(0);
            /* Spike up */
            expandedTimes.Add(time);
            expandedCounts.Add(point.Count);
            /* Back to zero just after */
            expandedTimes.Add(time + 0.0001);
            expandedCounts.Add(0);
        }

        /* Add zero at end */
        expandedTimes.Add(rangeEnd.ToOADate());
        expandedCounts.Add(0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingTrendChart.Plot.Add.Scatter(expandedTimes.ToArray(), expandedCounts.ToArray()), expandedTimes[2]); /* synthetic spike baseline (±0.0001d offsets), NOT a cadence series - gap-breaking would lock onto the artificial deltas (#1944 review) */
        /* #7219: the read counts blocked-process reports, or DMV snapshot rows when the window holds no reports; name the arm that answered. */
        var sources = data.Select(d => d.Source).ToList();
        plot.LegendText = PerformanceMonitor.Ui.BlockingTrendLabels.LegendFor(sources);
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
        plot.MarkerSize = 0; /* No markers, just lines */
        if (_blockingTrendHover != null) _blockingTrendHover.Unit = PerformanceMonitor.Ui.BlockingTrendLabels.UnitFor(sources);
        _blockingTrendHover?.Add(plot, PerformanceMonitor.Ui.BlockingTrendLabels.HoverNameFor(sources));

        BlockingTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        BlockingTrendChart.Plot.Axes.SetLimitsX(ChartXStart(BlockingTrendChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(BlockingTrendChart);
        BlockingTrendChart.Plot.YLabel(PerformanceMonitor.Ui.BlockingTrendLabels.AnsweredBySnapshot(sources) ? BlockingTrendSnapshotAxisTitle : BlockingTrendAxisTitle);
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(BlockingTrendChart); // #7606: a count, whole-number ticks
        SetChartYLimitsWithLegendPadding(BlockingTrendChart, 0, data.Max(d => d.Count));
        ShowChartLegend(BlockingTrendChart);
        BlockingTrendChart.Refresh();
    }

    internal void RenderDeadlockTrendChart(List<BlockingTrendPoint> data)
    {
        ClearChart(DeadlockTrendChart);
        ApplyTheme(DeadlockTrendChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _deadlockTrendHover?.Clear();
        EmptyState.Show(DeadlockTrendChart, data.Count == 0, "No deadlocks in the selected time window.", clearOfBaseline: true);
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

        /* Build arrays with zero baseline between data points for spike effect */
        var expandedTimes = new List<double>();
        var expandedCounts = new List<double>();

        /* Add zero at start */
        expandedTimes.Add(rangeStart.ToOADate());
        expandedCounts.Add(0);

        foreach (var point in data.OrderBy(d => d.Time))
        {
            var time = point.Time.ToOADate();
            /* Go to zero just before the spike */
            expandedTimes.Add(time - 0.0001);
            expandedCounts.Add(0);
            /* Spike up */
            expandedTimes.Add(time);
            expandedCounts.Add(point.Count);
            /* Back to zero just after */
            expandedTimes.Add(time + 0.0001);
            expandedCounts.Add(0);
        }

        /* Add zero at end */
        expandedTimes.Add(rangeEnd.ToOADate());
        expandedCounts.Add(0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockTrendChart.Plot.Add.Scatter(expandedTimes.ToArray(), expandedCounts.ToArray()), expandedTimes[2]); /* synthetic spike baseline (±0.0001d offsets), NOT a cadence series - gap-breaking would lock onto the artificial deltas (#1944 review) */
        plot.LegendText = "Deadlocks";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
        plot.MarkerSize = 0; /* No markers, just lines */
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
    /// Max + Avg block duration (ms) per minute — the per-incident severity signal (how long an individual
    /// block lasts). Two connected-scatter series on one shared ms axis (Max ≥ Avg, comparable magnitudes),
    /// mirroring the Current Waits duration chart's render idiom. Total duration lands on its own chart
    /// (<see cref="RenderBlockingTotalDurationChart"/>) because its aggregate magnitude dwarfs these.
    /// </summary>
    internal void RenderBlockingDurationChart(List<BlockingDurationStatsPoint> data)
    {
        ClearChart(BlockingDurationChart);
        ViewerChartCards.SetSubtitle(BlockingDurationChart, null); // #8151: nothing drawn, nothing named
        ApplyTheme(BlockingDurationChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _blockingDurationHover?.Clear();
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

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var maxValues = PadEnds(ordered.Select(d => (double)d.MaxDurationMs).ToArray(), 0, 0);
        var avgValues = PadEnds(ordered.Select(d => d.AvgDurationMs).ToArray(), 0, 0);

        var maxPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingDurationChart.Plot.Add.TimeSeries(times, maxValues), times[1]);
        maxPlot.LegendText = "Max Block Duration";
        maxPlot.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
        ChartStyle.StyleScatter(maxPlot);
        _blockingDurationHover?.Add(maxPlot, "Max Block Duration");

        var avgPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingDurationChart.Plot.Add.TimeSeries(times, avgValues), times[1]);
        avgPlot.LegendText = "Avg Block Duration";
        avgPlot.Color = ScottPlot.Color.FromHex(SeriesColors[1]);
        ChartStyle.StyleScatter(avgPlot);
        _blockingDurationHover?.Add(avgPlot, "Avg Block Duration");

        double globalMax = maxValues.Length > 0 ? maxValues.Max() : 0;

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
    /// Total block duration (ms) per minute — the aggregate volume×severity signal (the sum of every block's
    /// wait time in the bucket). Single connected-scatter series on its own chart/axis so its magnitude
    /// doesn't swamp the per-incident Max/Avg chart; colored with the blocking identity so it reads as a
    /// sibling of the Trends tab's blocking-incident chart.
    /// </summary>
    private void RenderBlockingTotalDurationChart(List<BlockingDurationStatsPoint> data)
    {
        ClearChart(BlockingTotalDurationChart);
        ViewerChartCards.SetSubtitle(BlockingTotalDurationChart, null); // #8151: nothing drawn, nothing named
        ApplyTheme(BlockingTotalDurationChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _blockingTotalDurationHover?.Clear();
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

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var totals = PadEnds(ordered.Select(d => (double)d.TotalDurationMs).ToArray(), 0, 0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(BlockingTotalDurationChart.Plot.Add.TimeSeries(times, totals), times[1]);
        plot.LegendText = "Total Block Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking"));
        ChartStyle.StyleScatter(plot);
        _blockingTotalDurationHover?.Add(plot, "Total Block Duration");

        double globalMax = totals.Length > 0 ? totals.Max() : 0;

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
    /// Max + Avg deadlock wait (ms) per minute — the per-process deadlock severity signal (how long the
    /// deadlocked processes had waited before the monitor broke the cycle). Two connected-scatter series on one
    /// shared ms axis (Max ≥ Avg, comparable magnitudes), the deadlock analog of
    /// <see cref="RenderBlockingDurationChart"/>. Total deadlock wait lands on its own chart
    /// (<see cref="RenderDeadlockTotalWaitChart"/>) because its aggregate magnitude dwarfs these.
    /// </summary>
    private void RenderDeadlockWaitChart(List<DeadlockSeverityStatsPoint> data)
    {
        ClearChart(DeadlockWaitChart);
        ApplyTheme(DeadlockWaitChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _deadlockWaitHover?.Clear();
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

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var maxValues = PadEnds(ordered.Select(d => (double)d.MaxWaitMs).ToArray(), 0, 0);
        var avgValues = PadEnds(ordered.Select(d => d.AvgWaitMs).ToArray(), 0, 0);

        var maxPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockWaitChart.Plot.Add.TimeSeries(times, maxValues), times[1]);
        maxPlot.LegendText = "Max Deadlock Wait";
        maxPlot.Color = ScottPlot.Color.FromHex(SeriesColors[0]);
        ChartStyle.StyleScatter(maxPlot);
        _deadlockWaitHover?.Add(maxPlot, "Max Deadlock Wait");

        var avgPlot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockWaitChart.Plot.Add.TimeSeries(times, avgValues), times[1]);
        avgPlot.LegendText = "Avg Deadlock Wait";
        avgPlot.Color = ScottPlot.Color.FromHex(SeriesColors[1]);
        ChartStyle.StyleScatter(avgPlot);
        _deadlockWaitHover?.Add(avgPlot, "Avg Deadlock Wait");

        double globalMax = maxValues.Length > 0 ? maxValues.Max() : 0;

        DeadlockWaitChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        DeadlockWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockWaitChart);
        DeadlockWaitChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(DeadlockWaitChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(DeadlockWaitChart);
        DeadlockWaitChart.Refresh();
    }

    /// <summary>
    /// Total deadlock wait (ms) per minute — the aggregate signal (the sum of every deadlocked process's wait
    /// time in the bucket). Single connected-scatter series on its own chart/axis so its magnitude doesn't
    /// swamp the per-process Max/Avg chart; colored with the Deadlocks identity so it reads as a sibling of the
    /// Trends tab's deadlock-count chart. The deadlock analog of <see cref="RenderBlockingTotalDurationChart"/>.
    /// </summary>
    private void RenderDeadlockTotalWaitChart(List<DeadlockSeverityStatsPoint> data)
    {
        ClearChart(DeadlockTotalWaitChart);
        ApplyTheme(DeadlockTotalWaitChart);

        var (winStartUtc, winEndUtc) = GetWindowUtc();
        var rangeStart = winStartUtc;
        var rangeEnd = winEndUtc;

        _deadlockTotalWaitHover?.Clear();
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

        var ordered = data.OrderBy(d => d.Time).ToList();
        var times = PadEnds(ordered.Select(d => d.Time.ToOADate()).ToArray(), rangeStart.ToOADate(), rangeEnd.ToOADate());
        var totals = PadEnds(ordered.Select(d => (double)d.TotalWaitMs).ToArray(), 0, 0);

        var plot = PerformanceMonitor.Ui.ChartAxisStart.PaddedFrom(DeadlockTotalWaitChart.Plot.Add.TimeSeries(times, totals), times[1]);
        plot.LegendText = "Total Deadlock Wait";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks"));
        ChartStyle.StyleScatter(plot);
        _deadlockTotalWaitHover?.Add(plot, "Total Deadlock Wait");

        double globalMax = totals.Length > 0 ? totals.Max() : 0;

        DeadlockTotalWaitChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        DeadlockTotalWaitChart.Plot.Axes.SetLimitsX(ChartXStart(DeadlockTotalWaitChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
        ReapplyAxisColors(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Plot.YLabel("ms");
        SetChartYLimitsWithLegendPadding(DeadlockTotalWaitChart, 0, globalMax > 0 ? globalMax : 1);
        ShowChartLegend(DeadlockTotalWaitChart);
        DeadlockTotalWaitChart.Refresh();
    }

    /// <summary>
    /// Prepends <paramref name="lead"/> and appends <paramref name="trail"/> so a sparse connected-scatter
    /// series spans the whole selected window instead of ending at its last event. Pass the window's
    /// rangeStart/rangeEnd for the times array and 0/0 for value arrays (no activity = zero duration). The
    /// window-pinned analog of the Trends charts' zero-baseline expansion — keeps all four Blocking-Stats
    /// charts aligned to the shared window rather than each ending at its own last data point.
    /// </summary>
    private static double[] PadEnds(double[] values, double lead, double trail)
    {
        var result = new double[values.Length + 2];
        result[0] = lead;
        Array.Copy(values, 0, result, 1, values.Length);
        result[^1] = trail;
        return result;
    }

    /// <summary>
    /// Window-rollup summary strip for the Blocking Stats sub-tab: total blocking events, total / max / avg
    /// block duration (the avg is EVENT-weighted — total ÷ events — not a mean of the per-minute averages),
    /// the deadlock COUNT, and the deadlock SEVERITY rollup (total victim processes + total deadlock wait) over
    /// the window. The deadlock count is the cheap incident signal; the victim_count / total-deadlock-wait are
    /// parsed on-the-fly from <c>deadlock_graph_xml</c> over the SAME v_deadlocks window (so they reconcile in
    /// period), the Darling equivalent of the Dashboard's <c>victim_count</c> / <c>total_deadlock_wait_time_ms</c>.
    /// Durations render with the viewer's blocking wait-time format (ms under a second, else sec).
    /// </summary>
    private void UpdateBlockingStatsSummary(
        List<BlockingDurationStatsPoint> stats,
        List<BlockingTrendPoint> deadlocks,
        List<DeadlockSeverityStatsPoint> deadlockSeverity)
    {
        long totalEvents = stats.Sum(s => (long)s.EventCount);
        long totalDuration = stats.Sum(s => s.TotalDurationMs);
        long maxDuration = stats.Count > 0 ? stats.Max(s => s.MaxDurationMs) : 0;
        long totalDeadlocks = deadlocks.Sum(d => (long)d.Count);
        long avgDuration = totalEvents > 0 ? (long)Math.Round((double)totalDuration / totalEvents) : 0;
        long totalVictims = deadlockSeverity.Sum(d => (long)d.VictimCount);
        long totalDeadlockWait = deadlockSeverity.Sum(d => d.TotalWaitMs);

        BlockingStatsEventCountText.Text = totalEvents.ToString("N0");
        BlockingStatsTotalDurationText.Text = totalEvents > 0 ? ViewerDataService.FormatWaitTime(totalDuration) : "--";
        BlockingStatsMaxDurationText.Text = totalEvents > 0 ? ViewerDataService.FormatWaitTime(maxDuration) : "--";
        BlockingStatsAvgDurationText.Text = totalEvents > 0 ? ViewerDataService.FormatWaitTime(avgDuration) : "--";
        BlockingStatsDeadlockCountText.Text = totalDeadlocks.ToString("N0");
        BlockingStatsDeadlockVictimsText.Text = totalVictims.ToString("N0");
        BlockingStatsDeadlockWaitText.Text = totalDeadlocks > 0 ? ViewerDataService.FormatWaitTime(totalDeadlockWait) : "--";
    }

    /// <summary>
    /// #7571: the Waiting Tasks chart's bars. The read returns one row per collection time and wait type, so each time
    /// gets one bar position with the wait types stacked on it; a line per wait type joined moments hours apart into a
    /// ramp. Returns the tallest stack for the Y limit. Static so a test can draw it without the control.
    /// </summary>
    internal static double AddWaitingTaskBars(ScottPlot.Plot plot, ChartHoverHelper? hover, List<WaitingTaskTrendPoint> data, double windowStartOa, double windowEndOa)
        => StackedBarTrend.Add(plot, hover, data, d => d.CollectionTime, d => d.WaitType, d => d.TotalWaitMs, windowStartOa, windowEndOa);

    /// <summary>#7571: the Blocked Sessions chart's bars, one stack per collection time with the databases stacked on it (see <see cref="AddWaitingTaskBars"/>).</summary>
    internal static double AddBlockedSessionBars(ScottPlot.Plot plot, ChartHoverHelper? hover, List<BlockedSessionTrendPoint> data, double windowStartOa, double windowEndOa)
        => StackedBarTrend.Add(plot, hover, data, d => d.CollectionTime, d => d.DatabaseName, d => d.BlockedCount, windowStartOa, windowEndOa);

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
        PerformanceMonitor.Ui.ChartStyle.UseCountAxis(CurrentWaitsBlockedChart); // #7606: a count, whole-number ticks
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
