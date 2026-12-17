/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using CollectorEngineCapability = PerformanceMonitor.Collectors.CollectorEngineCapability;
using RefreshCoordinator = PerformanceMonitor.Ui.RefreshCoordinator;
using RefreshScope = PerformanceMonitor.Ui.RefreshScope;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>
    /// Public entry point to trigger a data refresh from outside.
    /// Loads only the visible tab — other tabs load on demand when clicked.
    /// </summary>
    public async void RefreshData()
    {
        /* #9366: the server tab opening on its tab is a pick. */
        await RefreshAllDataAsync(LoadStarter.TabPick);
    }

    /* Deadlock-graph XML parsing (XElement.Parse + deep Descendants traversal per row) is heavy
       enough to hitch the dispatcher on the Blocking tab; run it on the thread pool so only the
       grid bind stays on the UI thread. */
    private Task<List<DeadlockProcessDetail>> ParseDeadlocksOffUiThreadAsync(List<DeadlockRow> rows)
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
    /// The current toolbar window as (hoursBack, fromUtc, toUtc) -- the single derivation shared by the data refresh and
    /// the per-chart Revert / double-click axis re-pin, so both read the same window. A preset leaves from/to null
    /// (charts fall back to now - hoursBack); any other range (a calendar period, a sub-hour span, a typed or
    /// picked range, 'since') is the pair of naive-UTC instants it resolves to (#4766, #5562), handed to every read as
    /// it is: no clock takes part, so the read, the slicer and the alert badge all see the same two instants whichever
    /// display zone the picker shows. A fixed range holds its instants itself, so a display-mode switch changes only the text.
    /// </summary>
    private (int hoursBack, DateTime? fromUtc, DateTime? toUtc) GetCurrentWindowUtc()
    {
        /* #5562: resolved against the clock now, so a live range slides; the one pure mapping is LiteTimeRange.WindowFor. */
        return LiteTimeRange.WindowFor(CurrentRange());
    }

    /// <summary>
    /// Reads this server's clock (from <c>server_properties</c>) again. Awaited at the start of every refresh
    /// rather than cached for the tab's life: a server that moves to a new zone, or upgrades to an engine that
    /// reports a zone id, is picked up on the next refresh (#4766). A failed read, or nothing collected yet,
    /// keeps the clock the tab already has (the fixed offset the connect probe read until the first collected
    /// row arrives). A visible tab also installs the clock as the process-wide one, so its grids and chart
    /// labels convert with it.
    /// </summary>
    internal async System.Threading.Tasks.Task RefreshServerClockAsync()
    {
        try
        {
            var clock = await Task.Run(() => _dataService.GetServerClockAsync(_serverId));
            if (clock is not null)
            {
                _serverClock = clock;
                if (IsVisible)
                {
                    ServerTimeHelper.ActiveServerClock = clock;
                }
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Debug("ServerTab", $"[{_server.DisplayName}] server clock read failed, keeping the current clock: {ex.Message}");
        }
    }

    /// <summary>When the server was first collected (#7386): the start the charts' X axis may not go before. Null when it is not
    /// known, and then the axis stays as picked.</summary>
    internal DateTime? ServerDataStartUtc { get; set; }

    /// <summary>The oldest instant the store holds data from for this server (<see cref="LocalDataService.GetOldestRetainedAsync"/>):
    /// its oldest <c>collection_log</c> row, archived or hot, which is what the time range picker's "Data starts" note names. Null
    /// until the first read, or when the server has no row yet, and the note then falls back to the archive's static retention
    /// edge.</summary>
    internal DateTime? OldestRetainedUtc { get; set; }

    /// <summary>Reads the server's data start for the charts (#7386), once for the whole tab, with the refresh that is about to
    /// draw them. The read is kept per server for <see cref="LocalDataService.ServerDataStartMaxAge"/> and never opens the Parquet
    /// archive (<see cref="LocalDataService.GetServerDataStartAsync"/>). A failed read leaves the axis as picked.</summary>
    private async System.Threading.Tasks.Task RefreshServerDataStartAsync(int hoursBack, DateTime? fromDate)
    {
        try
        {
            var windowStartUtc = fromDate ?? DateTime.UtcNow.AddHours(-hoursBack);
            ServerDataStartUtc = await Task.Run(() => _dataService.GetServerDataStartAsync(_serverId, windowStartUtc));
            CorrelatedLanes.ServerDataStartUtc = ServerDataStartUtc;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            ServerDataStartUtc = null;
            CorrelatedLanes.ServerDataStartUtc = null;
            AppLogger.Debug("ServerTab", $"[{_server.DisplayName}] server data start read failed, the charts keep the picked range: {ex.Message}");
        }
    }

    /// <summary>
    /// #11757: reads the oldest instant the store holds data from for the picker's "Data starts" note, and redraws the picker. The
    /// read opens the Parquet archive once per archive view generation and at most once per
    /// <see cref="LocalDataService.ServerDataStartMaxAge"/> (<see cref="LocalDataService.GetOldestRetainedAsync"/>), so a pass that
    /// finds it stale pays for the archive read. The note is not an input of any tab's rows, so the pass reads it after the tab's
    /// load (<see cref="ReadTabThenAsync"/>) and the rows do not wait for it. A failed read leaves the note at the retention edge.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshOldestRetainedAsync()
    {
        try
        {
            OldestRetainedUtc = await Task.Run(() => _dataService.GetOldestRetainedAsync(_serverId));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            OldestRetainedUtc = null;
            AppLogger.Debug("ServerTab", $"[{_server.DisplayName}] oldest retained read failed, the picker's note stays at the retention edge: {ex.Message}");
        }

        ApplyDataStart();
        RangePicker.Refresh();
    }

    /// <summary>
    /// #11847: starts every part before awaiting any, so independent store reads overlap and the whole costs its slowest part. Each
    /// part is an async method that reads and then paints, so each paints as its own read returns. A part that fails does not stop
    /// the others: every part is awaited (none is left unobserved), and the first failure is rethrown after, as the caller's catch
    /// expects. Painting stays on the caller's thread, because every part resumes on it. internal (not private) so the overlap is
    /// pinned without a WPF control or a store.
    /// </summary>
    internal static async Task RunOverlappedAsync(params Func<Task>[] parts)
    {
        var started = new Task[parts.Length];
        for (var i = 0; i < parts.Length; i++)
        {
            started[i] = parts[i]();
        }

        Exception? first = null;
        foreach (var task in started)
        {
            try
            {
                await task;
            }
            catch (Exception ex)
            {
                first ??= ex;
            }
        }

        if (first is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(first).Throw();
        }
    }

    /// <summary>
    /// #11847: the small reads a pass makes before the tab's own: the engine facts (edition and version), the charts' data start, and
    /// the collector runs when the tab words its empty states by them. They take nothing from each other and start together, with
    /// one exception: the collector runs read nothing on an Azure SQL Database, and the engine facts are what say whether this is
    /// one, so when the edition is still unknown they run after the engine facts. A superseded pass (<paramref name="ct"/>) does
    /// not start that late read. The X axis start is read here, before the tab's loader draws any chart.
    /// </summary>
    internal static async Task ReadTabPreludeAsync(
        Func<Task> readEngineFacts, Func<Task> readDataStart, Func<Task>? readCollectorRuns, bool collectorRunsNeedEngineFacts, CancellationToken ct)
    {
        if (readCollectorRuns is null || collectorRunsNeedEngineFacts)
        {
            await RunOverlappedAsync(readEngineFacts, readDataStart);
            if (readCollectorRuns is not null && !ct.IsCancellationRequested)
            {
                await readCollectorRuns();
            }

            return;
        }

        await RunOverlappedAsync(readEngineFacts, readDataStart, readCollectorRuns);
    }

    /// <summary>
    /// #11847: the Memory Overview's three reads. The summary read and the two trend reads take nothing from each other, so they
    /// start together, and the summary paints when its read returns, the chart when both of its reads have. A failed read costs its
    /// own part: the summary still paints when the chart's read failed.
    /// </summary>
    internal static Task LoadMemoryOverviewAsync<TStats, TTrend, TGrantTrend>(
        Func<Task<TStats>> readStats, Func<Task<TTrend>> readTrend, Func<Task<TGrantTrend>> readGrantTrend,
        Action<TStats> paintSummary, Action<TTrend, TGrantTrend> paintChart) =>
        RunOverlappedAsync(
            async () => paintSummary(await readStats()),
            async () =>
            {
                var trendTask = readTrend();
                var grantTrendTask = readGrantTrend();
                await Task.WhenAll(trendTask, grantTrendTask);
                paintChart(trendTask.Result, grantTrendTask.Result);
            });

    /// <summary>
    /// #11847: the CPU tab's two sub-tabs. The utilization read and the CPU Scheduler sub-tab's loader (its own reads, its own
    /// paint) start together, and the chart paints when its read returns. A failed utilization read does not stop the scheduler.
    /// </summary>
    internal static Task LoadCpuTabAsync<TCpu>(Func<Task<TCpu>> readCpu, Action<TCpu> paintCpu, Func<Task> loadScheduler) =>
        RunOverlappedAsync(
            async () => paintCpu(await readCpu()),
            loadScheduler);

    /// <summary>
    /// #11757: runs <paramref name="readTab"/>, then <paramref name="afterTab"/> unless the pass was superseded meanwhile, and returns
    /// the tab's result. What a pass reads for its surroundings (the picker's note) goes in <paramref name="afterTab"/>, so the
    /// tab's rows are not held back by it. internal (not private) so the order is pinned without a WPF control or a store.
    /// </summary>
    internal static async Task<T> ReadTabThenAsync<T>(Func<Task<T>> readTab, Func<Task> afterTab, CancellationToken ct)
    {
        var result = await readTab();
        if (!ct.IsCancellationRequested)
        {
            await afterTab();
        }

        return result;
    }

    /// <summary>
    /// #11757: the Refresh button re-collects the on-load collectors (the remote reads of database config, database-scoped config,
    /// trace flags, server properties and server config, each waiting for this server's turn) and then reads the tab. A tab whose rows
    /// come from none of those (<paramref name="passReadsRecollected"/> false) starts its read while the re-collection runs, so the
    /// Refresh waits for the slower of the two and not for their sum. A tab that does read them (Overview's server facts, the
    /// configuration tabs, the engine edition the plan grids word themselves by) keeps the order: re-collection first. Both finish
    /// before this returns, so the button stays disabled until the re-collection is done either way. internal (not private) so the
    /// order is pinned without a WPF control or a store.
    /// </summary>
    internal static async Task RecollectAlongsideAsync(Func<Task>? recollect, Func<Task> pass, bool passReadsRecollected)
    {
        if (recollect is null)
        {
            await pass();
            return;
        }

        if (passReadsRecollected)
        {
            await recollect();
            await pass();
            return;
        }

        var recollecting = recollect();
        try
        {
            await pass();
        }
        finally
        {
            await recollecting;
        }
    }

    /// <summary>#11757: the sub-tab of the Queries tab that lists Query Store by Duration.</summary>
    private const int QueryStoreByDurationSubTabIndex = 4;

    /// <summary>
    /// #11757: whether the tab now showing reads what the Refresh button re-collects. Query Store by Duration reads the Query Store
    /// stats, the comparison and the window probes, none of the five collectors' tables, so it is the one tab that does not wait for
    /// them. Every other tab keeps the re-collection first.
    /// </summary>
    private bool TabReadsRecollected() =>
        MainTabControl.SelectedIndex != QueriesTabIndex || QueriesSubTabControl.SelectedIndex != QueryStoreByDurationSubTabIndex;

    /// <summary>The X axis start of a time chart over [start, end] (#7386), in the charts' OLE automation dates.</summary>
    internal double ChartXStart(double startOa, double endOa) => ChartAxisStart.XStart(startOa, endOa, ServerDataStartUtc);

    /// <summary><see cref="ChartXStart(double, double)"/> for a window held as instants.</summary>
    internal double ChartXStart(DateTime startUtc, DateTime endUtc) => ChartXStart(startUtc.ToOADate(), endUtc.ToOADate());

    /// <summary>The X axis start of a chart whose series are already on <paramref name="plot"/> (#7386): never later than the earliest
    /// point it drew, whichever relation fed it (an hourly tier, a collector with its own retention), so no plotted point is hidden.</summary>
    internal double ChartXStart(ScottPlot.Plot plot, double startOa, double endOa) => ChartAxisStart.XStart(startOa, endOa, ServerDataStartUtc, plot);

    /// <summary><see cref="ChartXStart(ScottPlot.Plot, double, double)"/> for a window held as instants.</summary>
    internal double ChartXStart(ScottPlot.Plot plot, DateTime startUtc, DateTime endUtc) => ChartXStart(plot, startUtc.ToOADate(), endUtc.ToOADate());

    /// <summary>For a chart a shared renderer drew with the axis start it was given up front: moves the left edge back when the
    /// renderer plotted a point older than that start (#7386), and refreshes the chart.</summary>
    internal void KeepPlottedInView(ScottPlot.WPF.WpfPlot chart, DateTime startUtc, DateTime endUtc)
    {
        MarkAllZero(chart); // #8144: the shared renderers do not go through ShowChartLegend here
        if (ChartAxisStart.WidenToPlotted(chart.Plot, startUtc.ToOADate(), endUtc.ToOADate(), ServerDataStartUtc))
        {
            chart.Refresh();
        }
    }

    /// <summary>Shows the shared note above a master target's Blocking or Deadlocks list when it has separately monitored
    /// sibling databases; the lists keep master's server-wide rows while the counts skip them. Hidden otherwise.</summary>
    private void ApplySeparatelyMonitoredListNote(System.Windows.Controls.TextBlock noteText)
    {
        var note = PerformanceMonitorLite.Analysis.SeparatelyMonitoredScope.ListNote(_serverId);
        noteText.Text = note ?? "";
        noteText.Visibility = note is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
    }

    /* #5371: one refresh pass in flight per tab, and the newest request that arrives meanwhile runs when it ends. The
       tab switch, the toolbar's time-range and filter changes, the manual button and the timer all go through this one
       coordinator. Before it, MainTabControl_SelectionChanged checked _isRefreshing but never set it, so a timer tick
       that fired while a tab-switch read was waiting started a second full refresh on top (a field trace ran 484 s),
       and the same check dropped a tab switch or range change that arrived during a refresh. */
    private RefreshCoordinator? _refreshCoordinator;

    private RefreshCoordinator Refresher => _refreshCoordinator ??= new RefreshCoordinator(
        RunRefreshPassAsync,
        ex =>
        {
            ConnectionStatusText.Text = $"Error: {DuckDbMemoryLimitSetting.Describe(ex)}";
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] refresh failed: {ex}");
        });

    /// <summary>A user gesture (range or filter change, manual refresh, tab became visible): refresh everything, latest request wins.</summary>
    private Task RefreshAllDataAsync()
    {
        /* #5371: a manual refresh, a range or filter change and the return to a tab that went stale while hidden ask for a
           fresh answer, so they drop the Collection Health memo. */
        _dataService.InvalidateCollectionHealthMemo();
        return Refresher.RequestAsync(RefreshScope.Full);
    }

    /// <summary>
    /// #11757: <see cref="RefreshAllDataAsync()"/> for a gesture of the user's, which stamps the pick first so the load the pass ends
    /// with is written as a load line that names <paramref name="starter"/>. The timer's tick goes through
    /// <see cref="RefreshAllDataOnTimerAsync"/>, which stamps nothing and writes no line.
    /// </summary>
    private Task RefreshAllDataAsync(LoadStarter starter)
    {
        StampFirstLoadPick(starter);
        return RefreshAllDataAsync();
    }

    /// <summary>The timer tick: refresh everything unless a pass is already running or waiting, which makes it redundant.</summary>
    private Task RefreshAllDataOnTimerAsync()
    {
        /* #5371: a tick at ANY auto-refresh setting (30, 60 or 300 seconds) reads fresh Collection Health data, so it drops the
           memo first. The memo is for a second request inside one refresh interval from a different trigger: a tab switch,
           or the coordinator's replay of a pass a newer request superseded. */
        _dataService.InvalidateCollectionHealthMemo();
        /* #11757: an idle coordinator starts the tick's pass inside this call, and that pass takes the mark in RunRefreshPassAsync.
           A tick that finds a pass running or waiting starts none, so it marks nothing. */
        _timerPassStarting = !Refresher.IsRunning;
        try
        {
            return Refresher.PollAsync();
        }
        finally
        {
            _timerPassStarting = false;
        }
    }

    /// <summary>#11757: true only while an idle coordinator starts the timer's pass, so the pass that starts then, and no replay, is the timer's.</summary>
    private bool _timerPassStarting;

    /// <summary>#11757: true while the pass the timer started runs. Its tab load neither takes nor clears a stamp the user left.</summary>
    private bool _passFromTimer;

    /// <summary>A tab or sub-tab switch (or a drill that loaded a tab): reload just the tab now showing, latest request wins.</summary>
    private Task RefreshVisibleTabOnlyAsync()
    {
        /* #5371: a tab or sub-tab switch does NOT drop the Collection Health memo: the tick that read it is at most one
           refresh interval old, and the switch is the second request the memo exists to absorb. */
        return Refresher.RequestAsync(RefreshScope.VisibleTab);
    }

    private async Task RunRefreshPassAsync(RefreshScope scope, CancellationToken ct)
    {
        /* #11757: the coordinator runs one pass at a time and calls this synchronously when it starts the tick's pass, so the mark
           is the origin of this pass alone. A replay of a user's request finds it clear. */
        _passFromTimer = _timerPassStarting;

        /* #11847: every store read this pass starts takes the pass's token (ReadScope), so a newer request that supersedes the pass
           interrupts the read it is waiting on and the replay starts at once instead of queueing behind it. The change stays inside
           this async method: the coordinator and the dispatcher handler that called it run outside the scope. */
        ReadScope.Enter(ct);

        /* #5562: a live range slides and the collector's cadence can be edited, so the picker's text and notes are
           redrawn at the start of every pass. */
        RefreshRangeNotes();

        if (scope == RefreshScope.VisibleTab)
        {
            /* The window and the selected tab are read now, at the pass's own start, so a replay loads whatever is
               selected when it runs, not what was selected when the request was made. */
            var (tabHoursBack, tabFromDate, tabToDate) = GetCurrentWindowUtc();
            var failedReads = await RefreshVisibleTabAsync(tabHoursBack, tabFromDate, tabToDate, ct);
            /* #8647: when this read is the first half of a split Full replay, the chrome half that follows words the status line,
               so it needs to know which Overview lanes this read could not read. */
            _tabHalfFailedReads = ct.IsCancellationRequested ? null : failedReads;
            /* A tab switch writes no "Last refresh" stamp, but an Overview lane that did not read is still named on the status
               line. A superseded pass leaves the line to its replay. */
            if (failedReads is not null && !ct.IsCancellationRequested)
                ConnectionStatusText.Text = $"Error: {failedReads}";
            return;
        }

        if (scope == RefreshScope.Surround)
        {
            /* #8647: the chrome half of a Full replay whose tab read already ran: clock, range picker, badges, status line. */
            var tabHalfFailedReads = _tabHalfFailedReads;
            _tabHalfFailedReads = null;
            await RefreshEverythingAsync(ct, readVisibleTab: false, tabHalfFailedReads);
            return;
        }

        _tabHalfFailedReads = null;
        await RefreshEverythingAsync(ct);
    }

    /// <summary>The Overview lanes the last tab-only read could not read, held for the chrome half of a split replay (#8647).</summary>
    private string? _tabHalfFailedReads;

    private async Task RefreshEverythingAsync(CancellationToken ct, bool readVisibleTab = true, string? tabHalfFailedReads = null)
    {
        /* _isRefreshing now only means "this pass is repainting": the grids' selection handlers read it so a refresh
           does not clear a slicer overlay. It no longer
           doubles as the in-flight guard (the coordinator is that), and everything that can throw sits inside the try,
           so the flag cannot be left set by a failed clock read or picker render. */
        _isRefreshing = true;
        try
        {
            /* Read the clock again first: every conversion below (the pickers' rendering, the chart X values) goes
               through it, and it is never cached for the life of the tab (#4766). Never throws. */
            await RefreshServerClockAsync();
            if (ct.IsCancellationRequested) return;

            /* The server's zone can change under the held range (its clock was just read again, or another tab switched
               the display mode), so the picker is drawn again in the current zone before the window is read. */
            RangePicker.Refresh();

            /* The window is the held range as UTC instants (#4766): every read below takes the same two instants. */
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            using var _profiler = Helpers.MethodProfiler.StartTiming($"ServerTab-{_server?.DisplayName}");

            var status = await RefreshStagesAsync(
                () => readVisibleTab ? RefreshVisibleTabIfShownAsync(hoursBack, fromDate, toDate, ct) : Task.FromResult(tabHalfFailedReads),
                RefreshBadgesAsync,
                LastRefreshText,
                ct);
            if (status is not null)
                ConnectionStatusText.Text = _awaitingFirstCollection && !status.StartsWith("Error", StringComparison.Ordinal) ? ConnectingStatusText : status;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            ConnectionStatusText.Text = $"Error: {DuckDbMemoryLimitSetting.Describe(ex)}";
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshAllDataAsync failed: {ex}");
        }
        finally
        {
            _isRefreshing = false;
        }
    }

    /// <summary>
    /// The stages of a full refresh pass, in order: the visible tab's reads, then the alert and permission badges, then the
    /// status line. The badges run whether or not an Overview lane read failed, so a failed lane costs its own chart and the
    /// "Last refresh" stamp, never the badges. The status line is the failed reads as an error, or otherwise the stamp, which
    /// <paramref name="lastRefreshText"/> reads after the badges so it is the pass's end. Null when a newer request superseded
    /// this pass (a tab switch, a range change): it carries this pass's scope, so the badges and the status line are done by
    /// its replay, and writing them now would only be stale. internal (not private) so the ordering is pinned without a WPF
    /// control or a store.
    /// </summary>
    internal static async Task<string?> RefreshStagesAsync(
        Func<Task<string?>> refreshVisibleTab, Func<Task> refreshBadges, Func<string> lastRefreshText, CancellationToken ct)
    {
        var failedReads = await refreshVisibleTab();
        if (ct.IsCancellationRequested) return null;

        await refreshBadges();
        if (ct.IsCancellationRequested) return null;

        return failedReads is null ? lastRefreshText() : $"Error: {failedReads}";
    }

    /// <summary>
    /// When this server tab isn't the selected one, its charts/grids aren't on screen: skip the heavy sub-tab data refresh and
    /// mark it dirty so the sub-tab is refreshed when the tab is selected again (IsVisibleChanged). Returns the Overview lane
    /// reads that failed, named for the status line, and otherwise null.
    /// </summary>
    private async Task<string?> RefreshVisibleTabIfShownAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct)
    {
        if (IsVisible)
            return await RefreshVisibleTabAsync(hoursBack, fromDate, toDate, ct);

        _refreshPendingWhileHidden = true;
        return null;
    }

    /// <summary>The two badges every full pass keeps current, whichever tab is visible.</summary>
    private async Task RefreshBadgesAsync()
    {
        /* Always keep the alert badge current even when the Blocking tab is not visible.
           RefreshAlertCountsAsync reads this tab's own held UTC window (GetCurrentWindowUtc). */
        if (MainTabControl.SelectedIndex != BlockingTabIndex)
            await RefreshAlertCountsAsync();

        /* #1591: same reasoning as the alert badge above — a permission-denied collector is only visible on the Collection
           Health tab, which is precisely why it went unnoticed. Badge it from every tab. */
        await RefreshPermissionDeniedBadgeAsync();
    }

    /// <summary>
    /// #4766: the time is the refresh instant read in the tab's display zone, and the label beside it names that zone at that
    /// same instant on the TAB's own clock, so the two agree in all three display modes and on either side of a daylight-saving
    /// change (DateTime.Now is this machine's zone, whatever the label, and the active clock follows whichever tab is selected).
    /// </summary>
    private string LastRefreshText()
    {
        var refreshedUtc = DateTime.UtcNow;
        var tz = ServerTimeHelper.GetTimezoneLabel(ServerTimeHelper.CurrentDisplayMode, _serverClock, refreshedUtc);
        var refreshedAt = PerformanceMonitor.Ui.DisplayZone.ToDisplay(refreshedUtc, GetPickerZone());
        return $"Last refresh: {refreshedAt:HH:mm:ss} ({tz})";
    }

    /// <summary>
    /// The engine edition this tab uses: the connection check's answer when it has one, and otherwise the newest collected
    /// <c>server_properties</c> row's, read through <paramref name="readStoredEdition"/>. Only the unknown edition (0, from
    /// a check that failed) asks the store. A failed store read stays unknown, and the unknown edition makes no claim.
    /// </summary>
    internal static async System.Threading.Tasks.Task<int> ResolveEngineEditionAsync(int checkedEdition, Func<System.Threading.Tasks.Task<int>> readStoredEdition)
    {
        if (checkedEdition != CollectorEngineCapability.UnknownEngineEdition)
        {
            return checkedEdition;
        }

        try
        {
            return await readStoredEdition();
        }
        catch (Exception) when (!ReadScope.IsCancelled)
        {
            return CollectorEngineCapability.UnknownEngineEdition;
        }
    }

    /// <summary>
    /// Fills in the engine edition when the connection check could not read it (<see cref="ResolveEngineEditionAsync"/>), then the
    /// server's major version, and words the plan-correction grids once both are known. Awaited before every tab load, so the Azure SQL
    /// Database texts never depend on that one check, and a no-op once both facts are known.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshEngineEditionAsync()
    {
        var knownEdition = _engineEdition;
        var knownVersion = _sqlMajorVersion;

        /* #11847: the edition and the version are two reads that take nothing from each other, so they start together. */
        await RunOverlappedAsync(
            async () =>
            {
                if (_engineEdition == CollectorEngineCapability.UnknownEngineEdition)
                {
                    _engineEdition = await ResolveEngineEditionAsync(_engineEdition, () => Task.Run(() => _dataService.GetSqlEngineEditionAsync(_serverId)));

                    /* The constructor decided the msdb warning from the connection check's edition, which was unknown. */
                    RunningJobsMsdbWarning.Visibility = RunningJobsMsdbWarningVisibility(_hasMsdbAccess, _isAzureSqlDatabase, _awsRdsKind);
                }
            },
            /* The version is the other engine fact the plan-correction grids word themselves by, read from the same stored row. The grids
               are worded after both reads: an Azure SQL Database or Managed Instance stores product version 12.0.x, so a tab opened while
               its connection check failed would otherwise take the version alone for SQL Server 2014, and nothing re-words the grids later. */
            RefreshSqlMajorVersionAsync);

        if (_engineEdition != knownEdition || _sqlMajorVersion != knownVersion)
        {
            ApplyPlanCorrectionEmptyTexts(PlanCorrectionTarget());
        }
    }

    /// <summary>#9232: one INFO line per tab (per Queries sub-tab) the first time its load completes, so a slow first open can be read from the log.</summary>
    private TabFirstLoad? _tabFirstLoad;

    /* #9366: the line runs from the pick to the first drawn row. The draw is the Dispatcher pass at Loaded priority, which runs
       after the layout and render the grid's new rows queued. */
    private TabFirstLoad FirstLoad => _tabFirstLoad ??= new TabFirstLoad(
        line => AppLogger.Info("ServerTab", $"[{_server.DisplayName}] {line}"),
        afterRender: () => Dispatcher.InvokeAsync(static () => { }, System.Windows.Threading.DispatcherPriority.Loaded).Task,
        /* #11847: Info only when the switch took TabFirstLoad.InfoThresholdMs or more, and a switch cut short is logged as well. */
        writeQuick: line => AppLogger.Debug("ServerTab", $"[{_server.DisplayName}] {line}"),
        logUnpainted: true);

    /// <summary>The key and label the tab now showing is tracked under by <see cref="TabFirstLoad"/>. A null key is not tracked.</summary>
    private (string? Key, string Label) CurrentFirstLoadKey()
    {
        var tabIndex = MainTabControl.SelectedIndex;
        /* No sub-tab picked yet: the load is not a sub-tab's first open, so it is not tracked (#9232). */
        string? loadKey = tabIndex != QueriesTabIndex ? $"tab {tabIndex}"
            : QueriesSubTabControl.SelectedIndex < 0 ? null
            : $"tab {tabIndex}/{QueriesSubTabControl.SelectedIndex}";
        var loadLabel = (MainTabControl.SelectedItem as TabItem)?.Header as string ?? loadKey ?? "Queries";
        if (tabIndex == QueriesTabIndex && (QueriesSubTabControl.SelectedItem as TabItem)?.Header is string subTabLabel)
            loadLabel = $"{loadLabel} > {subTabLabel}";
        return (loadKey, loadLabel);
    }

    /// <summary>#9366: stamps the moment the tab or sub-tab now showing was picked (or the server tab opened on it).
    /// #11757: a Refresh and a range pick stamp it too, so the load they start is written with <paramref name="starter"/> named.</summary>
    private void StampFirstLoadPick(LoadStarter starter = LoadStarter.TabPick) => FirstLoad.Pick(CurrentFirstLoadKey().Key, starter);

    /// <summary>Reads the tab now showing. Returns the Overview lane reads that failed, named for the status line, and otherwise null.</summary>
    private async System.Threading.Tasks.Task<string?> RefreshVisibleTabAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct = default)
    {
        var passStartedAt = FirstLoad.Timestamp();

        /* #11847: the small reads before the tab's own (engine edition and version, the charts' data start, the collector runs)
           start together, so the prelude costs its slowest read and not their sum. Collector runs wait for the engine facts only
           when the edition is still unknown: an Azure SQL Database skips that read, and the edition read is what decides it. */
        await ReadTabPreludeAsync(
            RefreshEngineEditionAsync,
            () => RefreshServerDataStartAsync(hoursBack, fromDate),
            TabReadsCollectorRuns(MainTabControl.SelectedIndex) ? RefreshCollectorRunsAsync : null,
            collectorRunsNeedEngineFacts: _engineEdition == CollectorEngineCapability.UnknownEngineEdition,
            ct);

        /* #5371: the token is the pass's "a newer request superseded me" signal. The stage boundaries are where a superseded pass
           stops: it does not start a read for a tab nobody is looking at. #11847: the tab loaders below take no token, but the
           pass runs in a ReadScope on this token, so the read one of them is waiting on is interrupted too. */
        if (ct.IsCancellationRequested) return null;

        /* #9232: the tab's reads are timed from here, once per tab (per Queries sub-tab), and logged when the first one completes.
           #9366: the logged total runs from the pick to the first drawn row, with the steps above and the wait before this pass split out. */
        var (loadKey, loadLabel) = CurrentFirstLoadKey();

        string? failedReads = null;
        /* #11757: the picker's note reads the archive when its answer is stale, and no tab's rows need it, so it runs after the tab's load. */
        await ReadTabThenAsync(() => FirstLoad.RunAsync(loadKey, loadLabel, async () =>
        {
        switch (MainTabControl.SelectedIndex)
        {
            case 0: failedReads = await RefreshOverviewAsync(hoursBack, fromDate, toDate); break;
            case 1: await RefreshWaitStatsAsync(hoursBack, fromDate, toDate); break;
            /* #11757: Query Store by Duration takes the pass's token, so a pass a newer request superseded stops; the other sub-tabs read as they always have. */
            case QueriesTabIndex:
                if (QueriesSubTabControl.SelectedIndex == QueryStoreByDurationSubTabIndex) await RefreshQueryStoreByDurationAsync(hoursBack, fromDate, toDate, ct);
                else await RefreshQueriesAsync(hoursBack, fromDate, toDate);
                break;
            case 3: break; // Plan Viewer — no queries
            case 4: await RefreshCpuAsync(hoursBack, fromDate, toDate); break;
            case 5: await RefreshMemoryAsync(hoursBack, fromDate, toDate); break;
            case 6: await RefreshFileIoAsync(hoursBack, fromDate, toDate); break;
            case 7: await RefreshTempDbAsync(hoursBack, fromDate, toDate); break;
            case BlockingTabIndex: await RefreshBlockingAsync(hoursBack, fromDate, toDate); break;
            case 9: await RefreshPerfmonAsync(hoursBack, fromDate, toDate); break;
            case 10: await RefreshRunningJobsAsync(hoursBack, fromDate, toDate); break;
            case 11: await RefreshConfigurationAsync(hoursBack, fromDate, toDate); break;
            case 12: await RefreshDailySummaryAsync(hoursBack, fromDate, toDate); break;
            case 13: await RefreshLatchSpinlockAsync(hoursBack, fromDate, toDate); break;
            case 14: await RefreshSessionStatsAsync(hoursBack, fromDate, toDate); break;
            case 15: await RefreshCollectionHealthAsync(hoursBack, fromDate, toDate, ct); break;
            case 16: await RefreshSystemEventsAsync(hoursBack, fromDate, toDate); break;
            case 17: await RefreshConfigChangesAsync(hoursBack, fromDate, toDate); break;
            case 18: await RefreshLongQueriesAsync(hoursBack, fromDate, toDate); break;
        }
            return 0;
        }, () => ct.IsCancellationRequested, passStartedAt, timerPass: _passFromTimer), async () =>
        {
            /* #8647: a read that ended without being superseded has had its say; whatever still says "Loading..." never got an answer. */
            ResolveFirstPaintLoading();
            await RefreshOldestRetainedAsync();
        }, ct);

        return failedReads;
    }

    /// <summary>
    /// Lightweight alert-only refresh — fetches blocking + deadlock counts and fires AlertCountsChanged.
    /// Runs on every timer tick when the Blocking tab is NOT visible so the tab badge stays current.
    ///
    /// <para>Derives its own window instead of taking the caller's: <see cref="GetCurrentWindowUtc"/> reads THIS
    /// tab's toolbar, a preset's hours or the naive-UTC pair the tab holds for a custom range (#4766). Every other
    /// windowed read here sits behind the <c>IsVisible</c> gate; the badge is the one that runs for a background
    /// tab, whose server can be in a different zone from the one on screen. The window is UTC instants, so no clock
    /// takes part and the badge counts the same window as the tab's own grids, whichever display zone is showing.</para>
    /// </summary>
    private async System.Threading.Tasks.Task RefreshAlertCountsAsync()
    {
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
            var (blockingCount, deadlockCount, latestEventTime) = await Task.Run(() => _dataService.GetAlertCountsAsync(_serverId, hoursBack, fromDate, toDate));
            AlertCountsChanged?.Invoke(blockingCount, deadlockCount, latestEventTime);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshAlertCountsAsync failed: {ex.Message}");
        }
    }

    /// <summary>
    /// #1591: badges the Collection Health tab header with the number of collectors refused on their latest attempt after their last success (#7241).
    /// Runs on every refresh, like the alert badge, so an empty tab caused by a missing grant is discoverable
    /// without knowing to go looking for it. Never throws — a failed badge must not break the refresh.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshPermissionDeniedBadgeAsync()
    {
        /* Lite's own database after a fatal error, read from memory rather than the database, which is the thing
           that failed. While nothing can be stored, the header says so in place of the permission badge. */
        var localDatabase = _dataService.LocalDatabaseHealth;
        LocalDatabaseBanner.Text = localDatabase.StatusLine ?? string.Empty;
        LocalDatabaseBanner.Visibility = localDatabase.StatusLine is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
        if (localDatabase.CollectionStopped)
        {
            CollectionHealthTab.Header = "Collection Health (stopped)";
            return;
        }

        try
        {
            /* #7241: a collector this server's engine does not run is never counted, the rule the grid and Darling's badge follow. */
            var engineEdition = _engineEdition;
            var awsRdsKind = _awsRdsKind;
            var sqlMajorVersion = _sqlMajorVersion;
            var displayName = _server.DisplayName;
            var denied = await Task.Run(() => _dataService.GetPermissionDeniedCollectorCountAsync(_serverId,
                name => CollectorEngineCapability.NotCollectedMessage(displayName, engineEdition, engineKind: null, name, awsRdsKind, sqlMajorVersion: sqlMajorVersion) is not null));
            CollectionHealthTab.Header = denied > 0
                ? $"Collection Health ({denied} no permission)"
                : "Collection Health";
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshPermissionDeniedBadgeAsync failed: {ex.Message}");
        }
    }

    /* ───────────────────────────── Per-tab refresh methods ───────────────────────────── */

    /// <summary>Tab 1 — Wait Stats</summary>
    private async System.Threading.Tasks.Task RefreshWaitStatsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var waitTypesTask = Task.Run(() => _dataService.GetDistinctWaitTypesForPickerAsync(_serverId, hoursBack, fromDate, toDate));
            await waitTypesTask;
            PopulateWaitTypePicker(waitTypesTask.Result);
            await UpdateWaitStatsChartFromPickerAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshWaitStatsAsync failed: {ex.Message}");
        }
    }

    /// <summary>
    /// #11757: the stages of one Query Store by Duration pass, in the order they run: the grid read, the rows handed to the grid together with the
    /// strip's load, the comparison, then the truncation banner. The token is the pass's "a newer request superseded me" signal, and it is
    /// checked after the grid read and before each later stage, so a superseded pass hands no rows, starts no strip, comparison or banner read
    /// and draws nothing. A stage that is already running is stopped by its own token, not here. internal (not private) so the order is pinned
    /// without a WPF control or a store.
    /// </summary>
    internal static async Task RunQueryStoreByDurationStagesAsync<T>(
        Func<Task<T>> readGrid, Action<T> handRows, Action startStrip, Func<Task> readComparison, Func<Task> readBanner, CancellationToken ct)
    {
        var rows = await readGrid();
        if (ct.IsCancellationRequested) return;

        handRows(rows);
        if (ct.IsCancellationRequested) return;

        startStrip();
        if (ct.IsCancellationRequested) return;

        await readComparison();
        if (ct.IsCancellationRequested) return;

        await readBanner();
    }

    /// <summary>
    /// #11757: the Query Store by Duration sub-tab of the Queries tab, read with the pass's token. The token goes to the read gate (a read still
    /// waiting leaves the queue), to the grid read and to the strip's read, and the stages after the grid read check it
    /// (<see cref="RunQueryStoreByDurationStagesAsync{T}"/>), so a pass a Refresh superseded stops where it is and the replay loads the tab.
    /// The grid read goes through <see cref="QueryStoreKeptAnswer"/>: when its probes show nothing the read reads has changed, the kept answer is handed
    /// to the same stages and no read runs.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshQueryStoreByDurationAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct)
    {
        try
        {
            var windowStart = default(DateTime);
            var windowEnd = default(DateTime);
            /* #11757: the grid read goes through the kept answer. An answer served again skips the read gate and the read; a read goes through the gate as before. */
            var queryTagChoice = _queryTagChoice;
            var databases = SelectedDatabaseFilter;
            var key = QueryStoreGridKey.For(_serverId, hoursBack, fromDate, toDate, queryTagChoice, databases, top: 50);
            await RunQueryStoreByDurationStagesAsync(
                () => Task.Run(() => _queryStoreKept.ReadAsync(_dataService, key,
                    asOf => QueryStoreReads.RunAsync(() => QueryTagGrid.ReadAsync(_dataService, _serverId, queryTagChoice, tags => _dataService.GetQueryStoreTopQueriesAsync(_serverId, hoursBack, 50, fromDate, toDate, databases, asOfUtc: asOf, tags: tags, ct: ct)), ct), ct)),
                qsRows =>
                {
                    _queryStoreFilterMgr!.UpdateData(qsRows);
                    TabFirstLoad.RowsHanded();
                    SetDefaultSortIfNone(QueryStoreGrid, "TotalDurationMs", ListSortDirection.Descending);
                    /* #4284: UTC comparison and banner window, computed once -- see the twin comment
                       on the Top Queries case above. */
                    (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                },
                () => { _ = LoadQueryStoreSlicerAsync(ct); },
                () => RefreshQueryStoreComparisonAsync(windowStart, windowEnd),
                () => RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStoreStats, QueryStoreWindowTruncatedBanner, windowStart, windowEnd, ct: ct),
                ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            /* #11757: a newer request superseded this pass and its token stopped a read, in the gate's queue or in its statement; the replay
               loads the tab, and this pass draws nothing. #11847: the stop reaches the first-load line, which says "cancelled" for a read
               that was interrupted. */
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshQueryStoreByDurationAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 2 — Queries</summary>
    private async System.Threading.Tasks.Task RefreshQueriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* Only the visible sub-tab is read. */
            switch (QueriesSubTabControl.SelectedIndex)
            {
                case 0: // Performance Trends — 4 trend charts
                    var qdt = Helpers.MethodProfiler.TimeAsync("QueryPerformance.QueryDurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetQueryDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    var pdt = Helpers.MethodProfiler.TimeAsync("QueryPerformance.ProcDurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetProcedureDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    var qsdt = Helpers.MethodProfiler.TimeAsync("QueryPerformance.QsDurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetQueryStoreDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    var ect = Helpers.MethodProfiler.TimeAsync("QueryPerformance.ExecutionTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetExecutionCountTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    var disc = Helpers.MethodProfiler.TimeAsync("QueryPerformance.Discontinuities", () => Task.Run(() => SafeDiscontinuitiesAsync(hoursBack, fromDate, toDate)));
                    /* #9232: each chart is drawn when ITS read (and the small discontinuity read) lands, not after the slowest of the five. */
                    await System.Threading.Tasks.Task.WhenAll(
                        LandedPanels.DrawAsync(qdt, disc, (trend, markers) => UpdateQueryDurationTrendChart(trend, hoursBack, fromDate, toDate, markers)),
                        LandedPanels.DrawAsync(pdt, disc, (trend, markers) => UpdateProcDurationTrendChart(trend, hoursBack, fromDate, toDate, markers)),
                        LandedPanels.DrawAsync(qsdt, disc, (trend, markers) => UpdateQueryStoreDurationTrendChart(trend, hoursBack, fromDate, toDate, markers)),
                        LandedPanels.DrawAsync(ect, disc, (trend, markers) => UpdateExecutionCountTrendChart(trend, hoursBack, fromDate, toDate, markers)));
                    break;
                case ActiveQueriesSubTabIndex: // Active Queries
                    var includeMonitor = ActiveQueriesIncludeMonitor;
                    var snapshots = await Task.Run(() => _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter, includeMonitor: includeMonitor));
                    _querySnapshotsFilterMgr!.UpdateData(snapshots);
                    LiveSnapshotIndicator.Text = "";
                    _ = LoadActiveQueriesSlicerAsync();
                    {
                        /* Where the stored snapshots start, over the SAME UTC window the grid just read
                           (GetLatestQuerySnapshotsAsync goes through GetTimeRange like the three grids below). */
                        var (windowStart4, windowEnd4) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QuerySnapshots, ActiveQueriesWindowTruncatedBanner, windowStart4, windowEnd4);
                    }
                    break;
                case TopQueriesByDurationSubTabIndex: // Top Queries by Duration
                    /* One pair of instants for the grid read, the strip load, the comparison and the banner. */
                    var (topQueriesStart, topQueriesEnd) = QueriesWindowUtc(hoursBack, fromDate, toDate, DateTime.UtcNow);
                    var queryStats = await ReadTopQueriesAsync(0, topQueriesStart, topQueriesEnd);
                    _queryStatsFilterMgr!.UpdateData(queryStats);
                    TabFirstLoad.RowsHanded();
                    UpdateQueryStatsEmptyMessage(queryStats.Count);
                    SetDefaultSortIfNone(QueryStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
                    _ = LoadQueryStatsSlicerAsync(topQueriesStart, topQueriesEnd);
                    {
                        /* #4284: the comparison and the banner both read UTC collection_time, so they
                           share the SAME UTC window GetTopQueriesByCpuAsync just read -- computed once and handed to both. */
                        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(0, topQueriesStart, topQueriesEnd);
                        await RefreshQueryStatsComparisonAsync(windowStart, windowEnd);
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStats, QueryStatsWindowTruncatedBanner, windowStart, windowEnd);
                    }
                    break;
                case 3: // Top Procedures by Duration
                    var (procStats, procLeftOut) = await ReadTopProceduresAsync(hoursBack, fromDate, toDate);
                    _procStatsFilterMgr!.UpdateData(procStats);
                    TabFirstLoad.RowsHanded();
                    SetDefaultSortIfNone(ProcedureStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
                    _ = LoadProcStatsSlicerAsync();
                    {
                        /* #4284: UTC comparison and banner window, computed once -- see the twin comment
                           on the Top Queries case above. */
                        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                        await RefreshProcStatsComparisonAsync(windowStart, windowEnd);
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.ProcedureStats, ProcStatsWindowTruncatedBanner, windowStart, windowEnd);
                        await UpdateProcStatsLeftOutBannerAsync(procStats.Count, procLeftOut, windowStart, windowEnd);
                    }
                    break;
                case 4: // Query Store by Duration: the pass reads it through RefreshQueryStoreByDurationAsync (#11757), never through this switch
                    break;
                case 5: // Plan Corrections
                    var planCorrections = await Task.Run(() => SafeQueryAsync(() => _dataService.GetPlanCorrectionsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter)));
                    _planCorrectionFilterMgr!.UpdateData(planCorrections);
                    SetDefaultSortIfNone(PlanCorrectionGrid, "Score", ListSortDirection.Descending);
                    /* #4966: where the stored plan corrections start, over the SAME UTC window the grid read. */
                    await RefreshPlanCorrectionsBannerAsync(planCorrections, hoursBack, fromDate, toDate);
                    break;
                case 6: // Query Heatmap
                    var hmMetric = (HeatmapMetric)HeatmapMetricCombo.SelectedIndex;
                    var hmData = await Task.Run(() => _dataService.GetQueryHeatmapAsync(_serverId, hmMetric, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
                    AppLogger.Info("ServerTab", $"[{_server.DisplayName}] Heatmap: {hmData.TimeBuckets.Length} time buckets, {hmData.Intensities.GetLength(0)}x{hmData.Intensities.GetLength(1)} grid");
                    /* #11264: the read ends here, so the "First load of ..." line does not count the chart build or the banner probe as read time. */
                    TabFirstLoad.RowsHanded();
                    UpdateQueryHeatmapChart(hmData);
                    /* #4966: where the stored query_stats rows start, over the SAME UTC window the heatmap read, worded from the
                       first column of the chart just drawn. */
                    await RefreshQueryHeatmapBannerAsync(hmData, hoursBack, fromDate, toDate);
                    break;
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshQueriesAsync failed: {ex.Message}");
        }
    }

    /// <summary>
    /// #4231: probes the shared window-floor helper (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>)
    /// for one of the <see cref="QueryWindowRelation"/> relations and updates that
    /// surface's "Showing since &lt;time&gt;" banner —
    /// the SAME probe and the same truncation verdict (<see cref="McpQueryTools.IsWindowTruncated"/>) the
    /// matching MCP tool uses, so the grid and the tool never disagree about whether a window was cut short.
    /// Every surface that carries the banner reaches it here: the three Queries grids, Active Queries, Current Waits,
    /// the Query Heatmap, Memory Pressure Events and Plan Corrections (the last one through
    /// <see cref="RefreshCappedGridBannerAsync{T}"/>, when its read is under its cap), and, over the toolbar's window, the
    /// System Events, Default Trace and Config Changes grids (through <c>RefreshStoredWindowBannerAsync</c>) and the two
    /// grids that read a capped page, the Collection Log and Long Queries (through the cap-aware step, like Plan
    /// Corrections). Called from the sub-tab switches
    /// below, from the slicer handlers in ServerTab.Slicers.cs, from the Active Queries
    /// drill-downs in ServerTab.DrillDown.cs and from the helpers in ServerTab.QueriesDataStart.cs — a slicer drag
    /// re-reads the same grid over a narrower window, which
    /// can itself start after the raw table's floor, so it needs the same disclosure. A probe that throws costs
    /// only the banner (<see cref="ProbeWindowFloorOrNullAsync"/> hides it and logs): the callers' own try/catch
    /// would otherwise skip whatever follows the probe, such as the Query Stats grid bind after the Active Queries
    /// banner, or the Locking tab's slicers and tab-badge counts after the Current Waits banner.
    ///
    /// <para>#4279: <paramref name="startUtc"/>/<paramref name="endUtc"/> MUST be the same UTC window the
    /// matching grid read (<see cref="LocalDataService.GetQueriesTabWindowUtc"/>, or a slicer's own
    /// <c>SlicerRangeEventArgs.StartUtc</c>/<c>EndUtc</c>) -- <see cref="LocalDataService.GetQueryWindowFloorAsync"/>
    /// compares them straight against UTC <c>collection_time</c>, with no offset conversion of its own. A
    /// server-local pair here silently shifts the probed window by the server's UTC offset.</para>
    ///
    /// <para>#4966: a window no longer than the 90-minute slack (<see cref="McpQueryTools.CanWindowBeTruncated"/>) can
    /// never get a coverage note, so the probe is not called for it: the banner is hidden and its text cleared, as for
    /// any window the probe finds nothing to report on.</para>
    ///
    /// <para>#4989: a capped grid under its cap hands <paramref name="earliestRowShownUtc"/>, the oldest of its rows by the
    /// time each is shown on. The notice then names the earlier of the probe's floor and that row
    /// (<see cref="EarlierOfFloorAndRowShown"/>): the Long Queries grid shows each completion at its event time, which on a
    /// server's first run can be up to <see cref="PerformanceMonitor.Collectors.CollectorContext.EventFallbackWindow"/> before the run that stored it,
    /// and the probe measures the run's time. The Query Heatmap hands the start of the first column it drew
    /// (<see cref="FirstColumnDrawn"/>, #4966), which holds the data start and so starts up to one column before it.
    /// Every other caller leaves it out and gets the probe's floor as before.</para>
    /// </summary>
    private async System.Threading.Tasks.Task RefreshWindowTruncatedBannerAsync(QueryWindowRelation relation, TextBlock banner, DateTime startUtc, DateTime endUtc, DateTime? earliestRowShownUtc = null, bool includeAlsoCovered = true, CancellationToken ct = default)
    {
        var floor = await ProbeWindowFloorOrNullAsync(
            () => Task.Run(() => _dataService.GetQueryWindowFloorAsync(relation, _serverId, startUtc, endUtc, includeAlsoCovered: includeAlsoCovered, cancellationToken: ct)),
            $"[{_server.DisplayName}] {relation}", startUtc, endUtc, ct);
        ApplyWindowFloorToBanner(banner, EarlierOfFloorAndRowShown(floor, earliestRowShownUtc), startUtc, GetPickerZone());
    }

    /// <summary>
    /// #4989: the floor a capped grid's notice is worded from when its read stayed UNDER its cap: the probe's floor
    /// (<paramref name="probedFloor"/>), or the oldest row the grid shows (<paramref name="earliestRowShownUtc"/>) when that is
    /// earlier, so a notice never names a time later than a row on the screen. The Query Heatmap passes the start of its
    /// first column (#4966), so a notice never names a time later than a column on the screen either. The same rule as the
    /// Darling viewer's event grids and heatmap (<c>ViewerEventDataStart.Of</c>). A null floor stays null: the probe found nothing to report on, its failure
    /// hides the banner, and a window no longer than the slack never gets one, and a row shown does not change any of those.
    /// For a grid whose rows are shown on the probe's own column (the Collection Log and Plan Corrections) the probe's floor is
    /// never later than its oldest row, so this returns the floor unchanged.
    /// </summary>
    internal static DateTime? EarlierOfFloorAndRowShown(DateTime? probedFloor, DateTime? earliestRowShownUtc) =>
        probedFloor is DateTime floor && earliestRowShownUtc is DateTime shown && shown < floor ? shown : probedFloor;

    /// <summary>The oldest of a capped grid's <paramref name="rows"/> by <paramref name="rowTimeUtc"/>, or null when it shows none.</summary>
    internal static DateTime? EarliestRowShown<T>(IReadOnlyCollection<T> rows, Func<T, DateTime> rowTimeUtc) =>
        rows.Count == 0 ? null : rows.Min(rowTimeUtc);

    /// <summary>
    /// The answer of a window-floor probe, or null when the probe throws, or when the window is no longer than the
    /// slack (<see cref="McpQueryTools.CanWindowBeTruncated"/>): such a window can never get a coverage note, so the
    /// probe is not called at all (#4966). The probe is only the banner's disclosure, so
    /// its failure must not unwind the refresh past what follows it: the null goes on to
    /// <see cref="ApplyWindowFloorToBanner"/>, for which a null floor hides the banner and clears its text (a "Showing
    /// since" from the last read does not outlive the answer it came from), the failure is logged at Warn, and the
    /// refresh goes on. <c>internal static</c> with the probe passed in so the tests drive a throwing probe, and count
    /// the calls a short window makes, without building the UserControl.
    /// </summary>
    internal static async System.Threading.Tasks.Task<DateTime?> ProbeWindowFloorOrNullAsync(
        Func<System.Threading.Tasks.Task<DateTime?>> probe, string what, DateTime startUtc, DateTime endUtc, CancellationToken ct = default)
    {
        if (!McpQueryTools.CanWindowBeTruncated(startUtc, endUtc))
        {
            return null;
        }

        try
        {
            return await probe();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            /* #5371: the pass was superseded and its token stopped the probe; that is not a failed probe to log and hide the banner for. */
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"{what} data-start probe failed, so no \"Showing since\" banner is shown: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// #4966: the floor a CAPPED grid's "Showing since" banner is worded from. A read that returned as many rows as
    /// its cap (<paramref name="rowCap"/>, newest first) is cut short, so its reach is its oldest row,
    /// by time, not by position, whatever the store holds: that is where the grid starts, even when the store covers
    /// the whole range. Below its cap a read holds everything the store has in the range, and the probed floor
    /// (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>, null included) stands. A <paramref name="rowCap"/> of
    /// zero or less means the read has no cap. A capped floor gets NO slack: the read dropped rows for certain, so its
    /// verdict is <see cref="ApplyCappedWindowFloorToBanner"/>'s (the banner shows whenever the oldest row shown is later
    /// than the window's start), while a probed floor keeps <see cref="ApplyWindowFloorToBanner"/>'s 90-minute slack,
    /// which absorbs a first collection that lands a little after the window starts. The ONE
    /// decision for every capped grid: <see cref="RefreshCappedGridBannerAsync{T}"/> calls it, and the grids that read
    /// the newest N rows (Plan Corrections, the Collection Log and Long Queries now; Blocked Process Reports and
    /// Deadlocks as they adopt it) pass their rows, their cap and the time their rows are shown and capped on.
    /// </summary>
    internal static DateTime? CapAwareWindowFloor<T>(DateTime? probedFloor, IReadOnlyCollection<T> rows, int rowCap, Func<T, DateTime> rowTimeUtc, DateTime? cappedSourceOldestUtc = null)
    {
        DateTime? capStart = rowCap > 0 && rows.Count >= rowCap ? rows.Min(rowTimeUtc) : null;

        /* #4966: a grid fed by two reads (Blocked Process Reports: XE reports and DMV snapshots) can hold fewer rows than its
           cap while ONE of its reads filled its own, because the merge drops rows. That read's oldest event time bounds the
           grid the same way, and when both name one the later wins, since the grid is complete only from there. */
        if (cappedSourceOldestUtc is DateTime sourceOldest && (capStart is not DateTime named || sourceOldest > named))
        {
            capStart = sourceOldest;
        }

        return capStart ?? probedFloor;
    }

    /// <summary>
    /// #4966: the banner step for a grid whose read is capped at its newest <paramref name="rowCap"/> rows. A read that
    /// reached its cap (<see cref="CapAwareWindowFloor{T}"/> answers its oldest row) is worded from that row and needs
    /// no probe, and no slack: its reach is what the grid shows, whatever the store holds, and the banner shows whenever
    /// that oldest row is later than the window's start (<see cref="ApplyCappedWindowFloorToBanner"/>), even on a range
    /// of an hour. Below its cap it is the shared step,
    /// <see cref="RefreshWindowTruncatedBannerAsync"/>, with its probe, as for every other grid, handed the oldest row the
    /// grid shows so that the notice never names a time later than it (<see cref="EarlierOfFloorAndRowShown"/>, #4989). The decision itself is
    /// <see cref="CappedGridBannerAsync{T}"/>, which this hands the two ways out: the banner worded in the tab's picker
    /// zone from the oldest row, and that shared step.
    /// </summary>
    private System.Threading.Tasks.Task RefreshCappedGridBannerAsync<T>(
        QueryWindowRelation relation, TextBlock banner, DateTime startUtc, DateTime endUtc,
        IReadOnlyCollection<T> rows, int rowCap, Func<T, DateTime> rowTimeUtc, DateTime? cappedSourceOldestUtc = null, CancellationToken ct = default) =>
        CappedGridBannerAsync(rows, rowCap, rowTimeUtc,
            oldestRowShown => ApplyCappedWindowFloorToBanner(banner, oldestRowShown, startUtc, GetPickerZone()),
            () => RefreshWindowTruncatedBannerAsync(relation, banner, startUtc, endUtc, EarliestRowShown(rows, rowTimeUtc), ct: ct),
            cappedSourceOldestUtc);

    /// <summary>
    /// #4966: the decision inside <see cref="RefreshCappedGridBannerAsync{T}"/>. A read that reached its cap
    /// (<see cref="CapAwareWindowFloor{T}"/>) hands its oldest row to <paramref name="wordFromOldestRow"/> and never
    /// calls <paramref name="probeStep"/>; a read under its cap returns what <paramref name="probeStep"/> returns and
    /// words nothing itself. <c>internal static</c> with the two ways out passed in, as
    /// <see cref="ProbeWindowFloorOrNullAsync"/> takes its probe, so the tests run this body without building the
    /// UserControl. The banner stays out of it: every <see cref="ApplyWindowFloorToBanner"/> and
    /// <see cref="ApplyCappedWindowFloorToBanner"/> call in the tab files is handed the tab's own picker zone, and this
    /// is not a tab.
    /// </summary>
    internal static System.Threading.Tasks.Task CappedGridBannerAsync<T>(
        IReadOnlyCollection<T> rows, int rowCap, Func<T, DateTime> rowTimeUtc,
        Action<DateTime> wordFromOldestRow, Func<System.Threading.Tasks.Task> probeStep, DateTime? cappedSourceOldestUtc = null)
    {
        if (CapAwareWindowFloor(null, rows, rowCap, rowTimeUtc, cappedSourceOldestUtc) is DateTime oldestRowShown)
        {
            wordFromOldestRow(oldestRowShown);
            return System.Threading.Tasks.Task.CompletedTask;
        }

        return probeStep();
    }

    /// <summary>
    /// The verdict and the banner for one PROBE result: the SAME 90-minute slack
    /// (<see cref="McpQueryTools.IsWindowTruncated"/>) the MCP tools use, which absorbs a first collection that lands a
    /// little after the window starts, then the "Showing since" text. A floor at or
    /// before the window's start (the store reaches back to it, however quiet the window's own start was) and a null
    /// floor both hide the banner. Null means the window holds nothing to report: no row for the three Queries grids
    /// and the Query Heatmap, and for Active Queries, Current Waits, Plan Corrections and Memory Pressure Events no row
    /// and no logged run of the collector either (a covered window
    /// in which nothing ran or waited answers the start, not null, so it too shows no banner). The same step serves
    /// every surface that carries the banner (the three Queries grids, Plan Corrections, the Query Heatmap, Active
    /// Queries, Current Waits and Memory Pressure Events). A capped grid whose read hit its cap does not come through
    /// here: it is judged by <see cref="ApplyCappedWindowFloorToBanner"/>, with no slack (a capped grid under its cap
    /// does come through here, by way of its probe). <c>internal static</c> so the tests drive it, with a real probe
    /// result, without building the UserControl.
    /// </summary>
    internal static bool ApplyWindowFloorToBanner(TextBlock banner, DateTime? floor, DateTime startUtc, TimeZoneInfo zone)
    {
        var truncated = McpQueryTools.IsWindowTruncated(floor, startUtc);
        SetWindowTruncatedBanner(banner, truncated, floor ?? startUtc, zone);
        return truncated;
    }

    /// <summary>
    /// #4966: the verdict and the banner for a CAPPED read's oldest row (<see cref="CapAwareWindowFloor{T}"/>), with NO
    /// slack. The 90-minute slack of <see cref="ApplyWindowFloorToBanner"/> belongs to the coverage probe: it absorbs a
    /// first collection that lands a little after the window starts. A grid that filled its row cap dropped rows for
    /// certain, so its banner shows whenever the oldest row it shows is later than the window's start (on a range of an
    /// hour too), and an oldest row at or before the start hides it. Worded from that row, in <paramref name="zone"/>.
    /// <c>internal static</c> so the tests drive it without building the UserControl.
    /// </summary>
    internal static bool ApplyCappedWindowFloorToBanner(TextBlock banner, DateTime oldestRowShown, DateTime startUtc, TimeZoneInfo zone)
    {
        var truncated = oldestRowShown > startUtc;
        SetWindowTruncatedBanner(banner, truncated, oldestRowShown, zone);
        return truncated;
    }

    /// <summary>
    /// #4231 Ruled comment: "the WPF ... grids show 'Showing since &lt;time&gt;' in the header when the window
    /// is cut short" — same words Darling's twin uses. Formats the instant <paramref name="effectiveStart"/> with
    /// DisplayZone.Format in <paramref name="zone"/>, the tab's own display zone (#4766), the way
    /// QueryStatsComparisonBanner / ProcStatsComparisonBanner / QueryStoreComparisonBanner format their
    /// baseline range on these same tabs: never the active server's clock, which follows whichever tab is
    /// selected. internal (not private) so QueryWindowTruncationTests can pin the
    /// truncated/not-truncated text without instantiating the UserControl (WPF objects still need an STA
    /// thread to construct, which the test provides; the text itself is plain string formatting).
    /// </summary>
    internal static void SetWindowTruncatedBanner(TextBlock banner, bool truncated, DateTime effectiveStart, TimeZoneInfo zone)
    {
        banner.Visibility = truncated ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        banner.Text = truncated
            ? $"Showing since {PerformanceMonitor.Ui.DisplayZone.Format(effectiveStart, zone, "yyyy-MM-dd HH:mm:ss")}"
            : string.Empty;
    }

    /// <summary>Tab 0 — Overview (Correlated Timeline Lanes). Returns the lane reads that failed, named for the status line, and
    /// otherwise null: a lane that did not read is drawn as failed, and the pass puts the failed reads on the status line in place
    /// of "Last refresh" once the badges have run, so the failure costs the badges nothing.</summary>
    private async System.Threading.Tasks.Task<string?> RefreshOverviewAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        return await ReadOverviewAsync(() =>
        {
            /* #4296, #4766: the lanes plot the UTC instant, and the comparison is "the same wall-clock hours N days
               earlier" on the clock of the server THIS tab monitors -- read once, so the range and the refresh use
               the same one, and taken from the tab, not from ServerTimeHelper.ActiveServerClock, which follows the
               selected tab and would put another server's hours on this one. GetOverviewComparisonRange
               (CorrelatedTimelineLanesControl.xaml.cs) builds the current window and the reference from the same
               utcNow, so a preset range is sampled once, and hands back the UTC bounds and the day count. */
            var clock = _serverClock;
            (DateTime FromUtc, DateTime ToUtc, int Days)? comparison = CompareToCombo == null
                ? null
                : CorrelatedTimelineLanesControl.GetOverviewComparisonRange(
                    CompareToCombo.SelectedIndex, hoursBack, fromDate, toDate, DateTime.UtcNow, clock);
            return CorrelatedLanes.RefreshAsync(hoursBack, fromDate, toDate, clock, comparison);
        }, ex => AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshOverviewAsync failed: {ex}"));
    }

    /// <summary>
    /// #7837: runs the Overview's refresh and names a failure for the status line. The lanes control handles each lane read's
    /// own failure and returns the lanes that did not read; an exception that leaves it anyway (the setup before the reads, the
    /// axis and plot code after them) can leave the lanes part drawn, and returning null for it made the pass call the tab
    /// refreshed and write "Last refresh". It returns the failure instead, so the status line shows an error. A cancellation is
    /// not a failure: it is logged and returns null, as before. internal (not private) so it is tested without a WPF control.
    /// </summary>
    internal static async System.Threading.Tasks.Task<string?> ReadOverviewAsync(Func<System.Threading.Tasks.Task<string?>> refreshLanes, Action<Exception> log)
    {
        try
        {
            return await refreshLanes();
        }
        catch (OperationCanceledException ex)
        {
            log(ex);
            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            log(ex);
            return $"Overview lanes did not refresh: {ex.Message}";
        }
    }

    /// <summary>Tab 4 — CPU</summary>
    private async System.Threading.Tasks.Task RefreshCpuAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* #8169: CPU Scheduler is a sub-tab of CPU now; both sub-tabs load when CPU is shown, as in the Viewer. #11847: their reads
               start together, each sub-tab paints when its own reads return. */
            await LoadCpuTabAsync(
                () => Task.Run(() => _dataService.GetCpuUtilizationAsync(_serverId, hoursBack, fromDate, toDate, frame: CpuTimeFrame.Utc)),
                cpu => UpdateCpuChart(cpu, hoursBack, fromDate, toDate),
                () => RefreshCpuSchedulerAsync(hoursBack, fromDate, toDate));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshCpuAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 5 — Memory</summary>
    private async System.Threading.Tasks.Task RefreshMemoryAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* Only the visible sub-tab is read. */
            switch (MemorySubTabControl.SelectedIndex)
            {
                case 0: // Overview — memory stats + trend
                    /* #11847: the three reads start together and each part paints when its reads return. */
                    await LoadMemoryOverviewAsync(
                        () => Task.Run(() => _dataService.GetLatestMemoryStatsAsync(_serverId)),
                        () => Task.Run(() => _dataService.GetMemoryTrendAsync(_serverId, hoursBack, fromDate, toDate)),
                        () => Task.Run(() => _dataService.GetMemoryGrantTrendAsync(_serverId, hoursBack, fromDate, toDate)),
                        memStats => UpdateMemorySummary(memStats),
                        (memTrend, memGrantTrend) => UpdateMemoryChart(memTrend, memGrantTrend, hoursBack, fromDate, toDate));
                    break;
                case 1: // Memory Clerks
                    var clerkTypes = await Task.Run(() => _dataService.GetDistinctMemoryClerkTypesForPickerAsync(_serverId, hoursBack, fromDate, toDate));
                    PopulateMemoryClerkPicker(clerkTypes);
                    await UpdateMemoryClerksChartFromPickerAsync();
                    break;
                case 2: // Memory Grants
                    var grantChart = await Task.Run(() => _dataService.GetMemoryGrantChartDataAsync(_serverId, hoursBack, fromDate, toDate));
                    UpdateMemoryGrantCharts(grantChart, hoursBack, fromDate, toDate);
                    break;
                case 3: // Memory Pressure Events
                    var pressureEvents = await Task.Run(() => _dataService.GetMemoryPressureEventsAsync(_serverId, hoursBack, fromDate, toDate));
                    UpdateMemoryPressureEventsChart(pressureEvents, hoursBack, fromDate, toDate);
                    /* #4966: where the stored events start, over the SAME UTC window the chart read. */
                    await RefreshMemoryPressureEventsBannerAsync(hoursBack, fromDate, toDate);
                    break;
                case 4: // Plan Cache (#8169: under Memory, as in the Viewer)
                    await RefreshPlanCacheAsync(hoursBack, fromDate, toDate);
                    break;
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshMemoryAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 6 — File I/O</summary>
    private async System.Threading.Tasks.Task RefreshFileIoAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var fileIoTrendTask = Helpers.MethodProfiler.TimeAsync("FileIo.LatencyTrend", () => Task.Run(() => _dataService.GetFileIoLatencyTrendAsync(_serverId, hoursBack, fromDate, toDate, databaseNames: SelectedDatabaseFilter)));
            var fileIoThroughputTask = Helpers.MethodProfiler.TimeAsync("FileIo.ThroughputTrend", () => Task.Run(() => _dataService.GetFileIoThroughputTrendAsync(_serverId, hoursBack, fromDate, toDate, databaseNames: SelectedDatabaseFilter)));

            await System.Threading.Tasks.Task.WhenAll(fileIoTrendTask, fileIoThroughputTask);

            UpdateFileIoCharts(fileIoTrendTask.Result, hoursBack, fromDate, toDate);
            UpdateFileIoThroughputCharts(fileIoThroughputTask.Result, hoursBack, fromDate, toDate);
            /* #9099: a SQL Server older than the supported floor does not run file_io_stats, so the empty charts say why. */
            ShowEngineGap(FileIoNoDataMessage, "file_io_stats", fileIoTrendTask.Result.Count, engineAxisOnly: true);
            ShowEngineGap(FileIoThroughputNoDataMessage, "file_io_stats", fileIoThroughputTask.Result.Count, engineAxisOnly: true);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshFileIoAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 7 — TempDB</summary>
    private async System.Threading.Tasks.Task RefreshTempDbAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var tempDbTask = Helpers.MethodProfiler.TimeAsync("TempDb.Trend", () => Task.Run(() => _dataService.GetTempDbTrendAsync(_serverId, hoursBack, fromDate, toDate)));
            var tempDbFileIoTask = Helpers.MethodProfiler.TimeAsync("TempDb.FileIoTrend", () => Task.Run(() => _dataService.GetTempDbFileIoTrendAsync(_serverId, hoursBack, fromDate, toDate)));
            /* #8881: who holds the oldest open tempdb log transaction as of the chart's newest collection. */
            var tempDbHolderTask = Helpers.MethodProfiler.TimeAsync("TempDb.LogHolder", () => Task.Run(() => _dataService.GetNewestTempDbLogHolderAsync(_serverId, hoursBack, fromDate, toDate)));

            await System.Threading.Tasks.Task.WhenAll(tempDbTask, tempDbFileIoTask, tempDbHolderTask);

            UpdateTempDbChart(tempDbTask.Result, hoursBack, fromDate, toDate);
            SetCardNote(TempDbChart, TempDbLogHolderLine.Build(tempDbHolderTask.Result, includeLogin: true));
            UpdateTempDbSizeChart(tempDbTask.Result, hoursBack, fromDate, toDate);
            UpdateTempDbFileIoChart(tempDbFileIoTask.Result, hoursBack, fromDate, toDate);
            await ShowTempDbOutcomeAsync(tempDbTask.Result.Count);
            (TempDbFileIoNoDataMessage.Text, TempDbFileIoNoDataMessage.Visibility) =
                TempDbFileIoGapState(_server.DisplayName, _isAzureSqlDatabase, tempDbFileIoTask.Result.Count);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshTempDbAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 8 — Blocking</summary>
    private async System.Threading.Tasks.Task RefreshBlockingAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* Only the visible sub-tab is read, then the alert counts. */
            switch (BlockingSubTabControl.SelectedIndex)
            {
                case 0: // Trends — 3 trend charts
                    var lwt = Helpers.MethodProfiler.TimeAsync("Locking.LockWaitTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLockWaitTrendAsync(_serverId, hoursBack, fromDate, toDate))));
                    var bt = Helpers.MethodProfiler.TimeAsync("Locking.BlockingTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetBlockingTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    var dt = Helpers.MethodProfiler.TimeAsync("Locking.DeadlockTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetDeadlockTrendAsync(_serverId, hoursBack, fromDate, toDate))));
                    await System.Threading.Tasks.Task.WhenAll(lwt, bt, dt);
                    UpdateLockWaitTrendChart(lwt.Result, hoursBack, fromDate, toDate);
                    UpdateBlockingTrendChart(bt.Result, hoursBack, fromDate, toDate);
                    UpdateDeadlockTrendChart(dt.Result, hoursBack, fromDate, toDate);
                    await RefreshBlockingTrendsBannersAsync(lwt.Result, bt.Result, dt.Result, hoursBack, fromDate, toDate, SelectedDatabaseFilter);
                    break;
                case 1: // Current Waits — 2 charts
                    var cwd = Helpers.MethodProfiler.TimeAsync("Locking.WaitingTaskTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetWaitingTaskTrendAsync(_serverId, hoursBack, fromDate, toDate))));
                    var cwb = Helpers.MethodProfiler.TimeAsync("Locking.BlockedSessionTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetBlockedSessionTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    await System.Threading.Tasks.Task.WhenAll(cwd, cwb);
                    UpdateCurrentWaitsDurationChart(cwd.Result, hoursBack, fromDate, toDate);
                    UpdateCurrentWaitsBlockedChart(cwb.Result, hoursBack, fromDate, toDate);
                    {
                        /* Where the stored waiting-task rows start, over the SAME UTC window both charts read
                           (GetWaitingTaskTrendAsync and GetBlockedSessionTrendAsync both take it from GetTimeRange). */
                        var (windowStart5, windowEnd5) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.WaitingTasks, CurrentWaitsWindowTruncatedBanner, windowStart5, windowEnd5);
                    }
                    break;
                case BlockedProcessReportsSubTabIndex: // Blocked Process Reports
                    var bprRead = await Task.Run(() => _dataService.ReadRecentBlockedProcessReportsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
                    var bpr = bprRead.Rows;
                    using (Helpers.MethodProfiler.StartTiming("Locking.BindBlockedGrid"))
                        _blockedProcessFilterMgr!.UpdateData(bpr);
                    ApplySeparatelyMonitoredListNote(BlockedProcessReportNoteText);
                    {
                        /* Where the stored blocked-process coverage starts (#4966), over the SAME UTC window the grid read
                           resolves from GetTimeRange. */
                        var (windowStart6, windowEnd6) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                        await RefreshCappedGridBannerAsync(QueryWindowRelation.BlockedProcessReports, BlockedProcessReportsWindowTruncatedBanner, windowStart6, windowEnd6, bpr, LocalDataService.BlockedProcessReportGridCap, BlockedProcessRowTimeUtc, bprRead.CappedSourceStartUtc);
                    }
                    await LoadBlockingSlicerAsync();
                    break;
                case DeadlocksSubTabIndex: // Deadlocks
                    var dlr = await Task.Run(() => _dataService.GetRecentDeadlocksAsync(_serverId, hoursBack, fromDate, toDate));
                    var dlrDetails = await ParseDeadlocksOffUiThreadAsync(dlr);
                    using (Helpers.MethodProfiler.StartTiming("Locking.BindDeadlockGrid"))
                        _deadlockFilterMgr!.UpdateData(dlrDetails);
                    ApplySeparatelyMonitoredListNote(DeadlockNoteText);
                    {
                        /* Where the stored deadlock coverage starts (#4966), over the SAME UTC window the grid read
                           resolves from GetTimeRange. */
                        var (windowStart7, windowEnd7) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                        await RefreshCappedGridBannerAsync(QueryWindowRelation.Deadlocks, DeadlocksWindowTruncatedBanner, windowStart7, windowEnd7, dlr, LocalDataService.DeadlockGridCap, DeadlockRowTimeUtc);
                    }
                    await LoadDeadlockSlicerAsync();
                    break;
                case 4: // Blocking Stats — blocking + deadlock severity (4 charts + summary strip)
                    var bdsStats = Helpers.MethodProfiler.TimeAsync("Locking.BlockingDurationStats", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetBlockingDurationStatsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter))));
                    var bdsCount = Helpers.MethodProfiler.TimeAsync("Locking.DeadlockTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetDeadlockTrendAsync(_serverId, hoursBack, fromDate, toDate))));
                    var bdsSeverity = Helpers.MethodProfiler.TimeAsync("Locking.DeadlockSeverityStats", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetDeadlockSeverityStatsAsync(_serverId, hoursBack, fromDate, toDate))));
                    await System.Threading.Tasks.Task.WhenAll(bdsStats, bdsCount, bdsSeverity);
                    UpdateBlockingDurationChart(bdsStats.Result, hoursBack, fromDate, toDate);
                    UpdateBlockingTotalDurationChart(bdsStats.Result, hoursBack, fromDate, toDate);
                    UpdateDeadlockWaitChart(bdsSeverity.Result, hoursBack, fromDate, toDate);
                    UpdateDeadlockTotalWaitChart(bdsSeverity.Result, hoursBack, fromDate, toDate);
                    UpdateBlockingStatsSummary(bdsStats.Result, bdsCount.Result, bdsSeverity.Result);
                    await RefreshBlockingStatsBannersAsync(bdsStats.Result, bdsSeverity.Result, hoursBack, fromDate, toDate, SelectedDatabaseFilter);
                    break;
            }
            /* Always keep alert badge current when Blocking tab is visible */
            await RefreshAlertCountsAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshBlockingAsync failed: {ex.Message}");
        }
    }

    // ── Blocking Slicer ──

    private string _blockingSlicerMetric = "Events";
    private List<TimeSliceBucket>? _blockingSlicerData;

    private async System.Threading.Tasks.Task LoadBlockingSlicerAsync()
    {
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var data = await Task.Run(() => _dataService.GetBlockingSlicerDataAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
            _blockingSlicerData = data;
            _blockingSlicerMetric = "Events";
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
                BlockingSlicer.ShowEmpty("No blocked process reports in the selected time window.");
            else
                BlockingSlicer.LoadData(data, "Blocking Events", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] LoadBlockingSlicerAsync failed: {ex.Message}");
        }
    }

    // ── Deadlock Slicer ──

    private async System.Threading.Tasks.Task LoadDeadlockSlicerAsync()
    {
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var data = await Task.Run(() => _dataService.GetDeadlockSlicerDataAsync(_serverId, hoursBack, fromDate, toDate));
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
                DeadlockSlicer.ShowEmpty("No deadlocks in the selected time window.");
            else
                DeadlockSlicer.LoadData(data, "Deadlocks", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] LoadDeadlockSlicerAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 9 — Perfmon</summary>
    private async System.Threading.Tasks.Task RefreshPerfmonAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var perfmonCountersTask = Task.Run(() => _dataService.GetDistinctPerfmonCountersForPickerAsync(_serverId, hoursBack, fromDate, toDate));
            await perfmonCountersTask;
            PopulatePerfmonPicker(perfmonCountersTask.Result);
            await UpdatePerfmonChartFromPickerAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshPerfmonAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 10 — Running Jobs</summary>
    private async System.Threading.Tasks.Task RefreshRunningJobsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* Not through SafeQueryAsync: that turns a failed read into an empty list, and an empty grid then says "No SQL Agent jobs are
               running." about a read that never answered. A failed read shows its own error below instead. */
            LocalDataService.RunningJobsRead read;
            try
            {
                /* #11264: a read that waits behind a store write says so at once, in the empty grid's place, rather than showing nothing
                   until the hold ends. ShowEngineGap puts the tab's own words back (the Tag holds them) when the read answers. */
                read = await Task.Run(() => _dataService.ReadRunningJobsAsync(_serverId, onStoreBusy: () => Dispatcher.BeginInvoke(() =>
                {
                    if (RunningJobsGrid.Items.Count > 0) return; /* rows from an earlier load stay on screen */
                    RunningJobsNoDataMessage.Tag ??= RunningJobsNoDataMessage.Text;
                    RunningJobsNoDataMessage.Text = "Waiting for a store write to finish. The running jobs show when it ends.";
                    RunningJobsNoDataMessage.Visibility = System.Windows.Visibility.Visible;
                })));
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled) /* #11933: a superseded pass's interrupted read is not a failed read */
            {
                AppLogger.Info("ServerTab", $"[{_server.DisplayName}] Running jobs read failed: {ex.Message}");
                _runningJobsFilterMgr!.UpdateData(new List<RunningJobRow>());
                RunningJobsNoDataMessage.Tag ??= RunningJobsNoDataMessage.Text; /* the words kept for when the read works again */
                RunningJobsNoDataMessage.Text = RunningJobsReadFailedText(ex);
                RunningJobsNoDataMessage.Visibility = System.Windows.Visibility.Visible;
                return;
            }

            _runningJobsFilterMgr!.UpdateData(read.Jobs);
            await RefreshRunningJobsSkippedNoteAsync();
            var bannerShows = RunningJobsMsdbWarning.Visibility == System.Windows.Visibility.Visible;
            /* D20: an empty grid says no job is running, unless the login cannot read msdb (then the warning above the grid says
               why the grid is empty, and "no jobs running" would be a claim nobody checked) or the not-collected note applies. */
            ShowEngineGap(RunningJobsNoDataMessage, "running_jobs", read.Jobs.Count, keepsOwnEmptyText: !bannerShows);
            /* An empty grid whose collector has not collected within the freshness bound says that instead (no gap note or banner wins). */
            if (read.Jobs.Count == 0 && !bannerShows && read.LastGoodCollection is DateTime lastGood
                && RunningJobsNoDataMessage.Tag is string ownText && RunningJobsNoDataMessage.Text == ownText)
            {
                ShowRunningJobsNotCurrent(lastGood);
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshRunningJobsAsync failed: {ex.Message}");
        }
    }

    /// <summary>
    /// The Running Jobs empty text when the collector has not collected within its freshness bound: the last good collection, worded
    /// the way the tab words its other times (#8307: the Collection Health format on the tab's server clock), in place of the jobs.
    /// </summary>
    internal void ShowRunningJobsNotCurrent(DateTime lastGoodCollectionUtc)
    {
        RunningJobsNoDataMessage.Text = RunningJobsCurrency.NotCurrentNote(lastGoodCollectionUtc, utc => CollectionHealthTime.Format(utc, _serverClock));
        RunningJobsNoDataMessage.Visibility = System.Windows.Visibility.Visible;
    }

    /// <summary>Tab 11 — Configuration</summary>
    private async System.Threading.Tasks.Task RefreshConfigurationAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var serverConfigTask = Helpers.MethodProfiler.TimeAsync("Config.ServerConfig", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestServerConfigAsync(_serverId))));
            var databaseConfigTask = Helpers.MethodProfiler.TimeAsync("Config.DatabaseConfig", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestDatabaseConfigAsync(_serverId, SelectedDatabaseFilter))));
            var databaseScopedConfigTask = Helpers.MethodProfiler.TimeAsync("Config.DatabaseScopedConfig", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestDatabaseScopedConfigAsync(_serverId, SelectedDatabaseFilter))));
            var queryStoreHealthTask = Helpers.MethodProfiler.TimeAsync("Config.QueryStoreHealth", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestQueryStoreHealthAsync(_serverId, SelectedDatabaseFilter))));
            var automaticTuningTask = Helpers.MethodProfiler.TimeAsync("Config.AutomaticTuning", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestAutomaticTuningAsync(_serverId, SelectedDatabaseFilter))));
            var traceFlagsTask = Helpers.MethodProfiler.TimeAsync("Config.TraceFlags", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestTraceFlagsAsync(_serverId))));

            await System.Threading.Tasks.Task.WhenAll(serverConfigTask, databaseConfigTask, databaseScopedConfigTask, queryStoreHealthTask, automaticTuningTask, traceFlagsTask);

            _serverConfigFilterMgr!.UpdateData(serverConfigTask.Result);
            ShowEngineGap(ServerConfigNoDataMessage, "server_config", serverConfigTask.Result.Count);
            _databaseConfigFilterMgr!.UpdateData(databaseConfigTask.Result);
            _dbScopedConfigFilterMgr!.UpdateData(databaseScopedConfigTask.Result);
            /* #8576: each Query Store row says how old it is once it is older than its collector's cadence. */
            var healthInterval = _queryStoreHealthSchedule()?.FrequencyMinutes is int healthMinutes and > 0
                ? healthMinutes
                : PerformanceMonitor.Collectors.CollectorScheduleDefaults.All["query_store_health"].FrequencyMinutes;
            foreach (var healthRow in queryStoreHealthTask.Result)
            {
                healthRow.CollectorIntervalMinutes = healthInterval;
            }

            _queryStoreHealthFilterMgr!.UpdateData(queryStoreHealthTask.Result);
            _automaticTuningFilterMgr!.UpdateData(automaticTuningTask.Result);
            _traceFlagsFilterMgr!.UpdateData(traceFlagsTask.Result);
            ShowEngineGap(TraceFlagsNoDataMessage, "trace_flags", traceFlagsTask.Result.Count, keepsOwnEmptyText: true);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshConfigurationAsync failed: {ex.Message}");
        }
    }

    /// <summary>Tab 12 — Daily Summary (Performance Calendar month heatmap).</summary>
    private async System.Threading.Tasks.Task RefreshDailySummaryAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        await LoadCalendarMonthAsync(DailyCalendar.DisplayMonth);
    }

    /// <summary>Tab 17 — Collection Health</summary>
    private async System.Threading.Tasks.Task RefreshCollectionHealthAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct = default)
    {
        try
        {
            var collectionHealthTask = Helpers.MethodProfiler.TimeAsync("CollectionHealth.Health", readLogsOwnCancellation: true, operation: () => Task.Run(() => SafeQueryAsync(() => _dataService.GetCollectionHealthAsync(_serverId, allowMemo: true, memoLifetime: TimeSpan.FromSeconds(App.AutoRefreshIntervalSeconds), cancellationToken: ct), ct)));
            var collectionLogTask = Helpers.MethodProfiler.TimeAsync("CollectionHealth.Log", readLogsOwnCancellation: true, operation: () => Task.Run(() => SafeQueryAsync(() => _dataService.GetRecentCollectionLogAsync(_serverId, hoursBack, fromDate, toDate, cancellationToken: ct), ct)));
            /* #4989: the Duration Trends chart reads its own buckets over the whole range, beside the grid's read. The grid's
               page is the newest CollectionLogGridCap runs, a sliver of a long range, so the chart is not fed from it. */
            var collectorDurationTask = Helpers.MethodProfiler.TimeAsync("CollectionHealth.DurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetCollectorDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, cancellationToken: ct), ct)));

            /* #5643: the late cycles of the last 24 h, beside the grids' reads and independent of the range picker. A failed read
               leaves the line saying nothing is known rather than the all-clear. */
            var skippedCyclesTask = Task.Run(async () =>
            {
                try { return (SkippedCycleSummary?)await _dataService.GetSkippedCycleSummaryAsync(_serverId, cancellationToken: ct); }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex) when (!ReadScope.IsCancelled)
                {
                    AppLogger.Info("ServerTab", $"[{_server.DisplayName}] GetSkippedCycleSummaryAsync failed: {ex.Message}");
                    return null;
                }
            });

            await System.Threading.Tasks.Task.WhenAll(collectionHealthTask, collectionLogTask, collectorDurationTask);

            /* #5371: a pass a newer request superseded while only one of the three reads was still running ends here: the replay
               loads the tab, so repainting the grids and the chart, and probing the data start, would only be overwritten. */
            ct.ThrowIfCancellationRequested();

            /* #4766: every row reads its time on THIS tab's server clock, not on whichever clock is active when the
               grid renders. Both grids sit in this server's own tab, so the two are the same while the tab is showing,
               and the stamped one also holds when the display mode flips or another tab is selected first. */
            var tabClock = _serverClock;
            foreach (var row in collectionHealthTask.Result) row.Clock = tabClock;
            ApplyEngineGate(collectionHealthTask.Result, _server.DisplayName, _engineEdition, _awsRdsKind, _sqlMajorVersion);
            foreach (var row in collectionLogTask.Result) row.Clock = tabClock;

            SkippedCyclesSummary.Text = (await skippedCyclesTask)?.SummaryLine(tabClock) ?? "Skipped cycles in 24 h: could not be read";
            /* #8101: one connection failure that reached several collectors in one cycle is worded once above the grid, in the
               rows' own zone, rather than left as one ERROR on each of their rows with nothing to join them. */
            var connectionFailureLine = CollectionConnectionFailures.SummaryLine(
                collectionHealthTask.Result.Select(row => new CollectorErrorSample(row.CollectorName, row.LastErrorTime, row.LastError, row.ErrorCount)),
                utc => CollectionHealthTime.Format(utc, tabClock));
            ConnectionFailureSummary.Text = connectionFailureLine ?? string.Empty;
            ConnectionFailureSummary.Visibility = connectionFailureLine is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
            _collectionHealthFilterMgr!.UpdateData(collectionHealthTask.Result);
            _collectionLogFilterMgr!.UpdateData(collectionLogTask.Result);
            UpdateCollectorDurationChart(collectorDurationTask.Result, hoursBack, fromDate, toDate);
            /* #4989: the grid reads only the newest CollectionLogGridCap runs, so its notice goes through the cap-aware step. */
            var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
            await RefreshCappedGridBannerAsync(QueryWindowRelation.CollectionLog, CollectionLogWindowTruncatedBanner, windowStart, windowEnd, collectionLogTask.Result, LocalDataService.CollectionLogGridCap, row => row.CollectionTime, ct: ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            /* #5371: a newer request superseded this pass and its token interrupted the Health or Log read; the replay loads the tab.
               #11847: the stop reaches the first-load line, which says "cancelled" for a read that was interrupted. */
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshCollectionHealthAsync failed: {ex}");
        }
    }

    /// <summary>
    /// Wraps a query in a try/catch so it returns an empty list on failure instead of faulting.
    /// </summary>
    internal static async Task<List<T>> SafeQueryAsync<T>(Func<Task<List<T>>> query, CancellationToken ct = default)
    {
        try
        {
            return await query();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            /* #5371: the pass was superseded and its read stopped on purpose; that is not a failed query to swallow into an empty list. */
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"Trend query failed: {ex.Message}");
            return new List<T>();
        }
    }

    /// <summary>
    /// The Performance Trends window's baseline discontinuities (#3653 A5), on <see cref="SafeQueryAsync"/>'s
    /// discipline: a store that cannot answer this read still gets its four series drawn, unmarked, rather
    /// than an empty tab. Same window arguments as the four trend reads beside it, so the markers and the
    /// points describe one span.
    /// </summary>
    private async Task<IReadOnlyList<PerformanceMonitor.Collectors.BaselineDiscontinuity>> SafeDiscontinuitiesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            return await _dataService.GetBaselineDiscontinuitiesAsync(_serverId, hoursBack, fromDate, toDate);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"Baseline-discontinuity read failed; trend charts drawn without markers: {ex.Message}");
            return Array.Empty<PerformanceMonitor.Collectors.BaselineDiscontinuity>();
        }
    }
}
