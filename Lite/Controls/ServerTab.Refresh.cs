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
using PerformanceMonitorLite.Analysis;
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

    private System.Threading.Tasks.Task<string> BlockedProcessGridTextAsync(int rowCount, (DateTime StartUtc, DateTime EndUtc) range, PerformanceMonitor.Ui.StripGridReads.Ticket mine) =>
        !mine.IsNewest ? Task.FromResult(NoBlockedProcessReportsText) : EmptyGridTextAsync(rowCount, NoBlockedProcessReportsText, () =>
            StripReadAsync("BlockedProcessNote", range.StartUtc, () =>
                BlockedProcessGridNoteAsync(_dataService, _serverId, _server.DisplayName, () => GridNoteAsync("blocked_process_report", range),
                    range.StartUtc, range.EndUtc, GetPickerZone(), _awsRdsKind, _sqlMajorVersion, _isCloudSql)));

    /// <summary>
    /// The note of the empty Blocked Process Reports grid, or null. The grid also lists DMV snapshot rows, so either collector watches
    /// it, and <paramref name="reportNote"/>, about the report collector alone, gives way to a snapshot collector that watched the
    /// range (#13447). A refused report collector is named first all the same (#13645).
    /// </summary>
    internal static async System.Threading.Tasks.Task<string?> BlockedProcessGridNoteAsync(
        LocalDataService dataService, int serverId, string serverName, Func<System.Threading.Tasks.Task<string?>> reportNote, DateTime startUtc, DateTime endUtc,
        TimeZoneInfo zone, PerformanceMonitor.Collectors.AwsRdsKind awsRdsKind, int sqlMajorVersion, bool isCloudSql = false)
    {
        if (await BlockedProcessRefusalAsync(dataService, serverId, serverName, startUtc, endUtc) is { } refusal)
        {
            return refusal;
        }

        var note = await reportNote();
        if (note is not null
            && !(await System.Threading.Tasks.Task.Run(() => dataService.JudgeWatchedRangeAsync(serverId, "dmv_blocking_snapshot", startUtc, endUtc,
                t => PerformanceMonitor.Ui.DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss")))).OutweighsRefusal)
        {
            return note;
        }

        var unwatched = (await JudgeRelationAsync(dataService, serverId, QueryWindowRelation.BlockedProcessReports, startUtc, endUtc, zone,
            awsRdsKind: awsRdsKind, sqlMajorVersion: sqlMajorVersion, overRows: false))?.Sentence;
        return await ReportsOffTextAsync(dataService, serverId, serverName, unwatched ?? NoBlockedProcessReportsText, startUtc, endUtc, isCloudSql) ?? unwatched;
    }

    /// <summary><paramref name="text"/> with the sentence that blocked process reports are off, or null when they are not known to be off
    /// over the range. A failed read makes no claim.</summary>
    private static async System.Threading.Tasks.Task<string?> ReportsOffTextAsync(
        LocalDataService dataService, int serverId, string serverName, string text, DateTime startUtc, DateTime endUtc, bool isCloudSql)
    {
        try
        {
            return await System.Threading.Tasks.Task.Run(() => dataService.ReportsOffWithSnapshotCoverAsync(serverId, startUtc, endUtc))
                ? BlockedProcessThresholdOffNote.EmptyText(text, endUtc, isCloudSql)
                : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{serverName}] the blocked process threshold read failed: {ex.Message}");
            return null;
        }
    }

    /// <summary>Why the server refused the blocked process report collector over the range, for the grid and its strip, or null. A failed read
    /// makes no claim.</summary>
    internal static async System.Threading.Tasks.Task<string?> BlockedProcessRefusalAsync(
        LocalDataService dataService, int serverId, string serverName, DateTime startUtc, DateTime endUtc)
    {
        try
        {
            return await System.Threading.Tasks.Task.Run(() => SkippedRunNoteAsync(dataService, serverId, serverName, "blocked_process_report", (startUtc, endUtc)));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{serverName}] blocked_process_report run history read failed: {ex.Message}");
            return null;
        }
    }

    private System.Threading.Tasks.Task<string> SnapshotGridTextAsync(
        PerformanceMonitor.Ui.StripGridReads.Ticket mine, int rowCount, (DateTime StartUtc, DateTime EndUtc) range, DateTime? readStartUtc = null)
    {
        const string ownText = "No active queries in this window.";
        if (!mine.IsNewest) return Task.FromResult(ownText);
        /* A strip selection hands the start its rows were read from, so a run at the left edge counts for the note as it does for the rows. */
        var picked = SelectedDatabaseFilter ?? [];
        return EmptyGridTextAsync(rowCount, ownText, async () =>
        {
            var note = await GridNoteAsync("query_snapshots", range) ?? (await JudgeCollectorAsync("query_snapshots", range.StartUtc, range.EndUtc))?.Sentence;
            return (await SnapshotRangeReachAsync(readStartUtc ?? range.StartUtc, range.EndUtc, picked)).EmptyText(note, ownText);
        });
    }

    /// <summary>#13720: what the snapshot runs of the range did not read. Only an Azure SQL Database server is read database by database, and
    /// a failed read says nothing.</summary>
    private async System.Threading.Tasks.Task<PerformanceMonitor.Collectors.SnapshotRangeReach> SnapshotRangeReachAsync(
        DateTime startUtc, DateTime endUtc, IReadOnlyList<string> picked)
    {
        if (!_isAzureSqlDatabase) return PerformanceMonitor.Collectors.SnapshotRangeReach.Complete;

        try
        {
            return await System.Threading.Tasks.Task.Run(() => _dataService.GetSnapshotRangeReachAsync(_serverId, startUtc, endUtc, picked));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] the query snapshot runs could not be read: {ex.Message}");
            return PerformanceMonitor.Collectors.SnapshotRangeReach.Complete;
        }
    }

    private System.Threading.Tasks.Task<string> ProcStatsGridTextAsync(PerformanceMonitor.Ui.StripGridReads.Ticket mine, int rowCount, (DateTime StartUtc, DateTime EndUtc) range) =>
        WatchedGridTextAsync(mine, "procedure_stats", rowCount, "No procedure executions in this window.", range);

    /// <summary>The own text of the Top Queries and the Query Store grid.</summary>
    private const string NoRowsInWindowText = "No rows in this window.";

    /* Deadlock-graph XML parsing (XElement.Parse + deep Descendants traversal per row) is heavy
       enough to hitch the dispatcher on the Blocking tab; run it on the thread pool so only the
       grid bind stays on the UI thread. The grid takes the own text with the rows, so a read that draws nothing words nothing. */
    private async Task<(List<DeadlockProcessDetail> Details, string OwnText)> ParseDeadlocksOffUiThreadAsync(List<DeadlockRow> rows)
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
    /// The toolbar window as (hoursBack, fromUtc, toUtc), shared by the data refresh and the per-chart re-pin. A preset leaves
    /// from/to null. Any other range is the pair of naive-UTC instants it resolves to (#4766, #5562), so no clock takes part.
    /// </summary>
    private (int hoursBack, DateTime? fromUtc, DateTime? toUtc) GetCurrentWindowUtc()
    {
        /* #5562: resolved against the clock now, so a live range slides; the one pure mapping is LiteTimeRange.WindowFor. */
        return LiteTimeRange.WindowFor(CurrentRange());
    }

    /// <summary>
    /// Reads this server's clock again at the start of every refresh, so a zone change is picked up (#4766). A failed read
    /// keeps the clock the tab has. A visible tab also installs it as the process-wide clock.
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
    /// #11757: reads the oldest instant the store holds for the picker's "Data starts" note and redraws the picker. The read
    /// is cached for <see cref="LocalDataService.ServerDataStartMaxAge"/> (<see cref="LocalDataService.GetOldestRetainedAsync"/>)
    /// and runs after the tab's load (<see cref="ReadTabThenAsync"/>). A failed read leaves the note at the retention edge.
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
    /// #11847: starts every part before awaiting any, so independent reads overlap. Every part is awaited and the first failure
    /// is rethrown after. internal so the overlap can be tested without a WPF control or a store.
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
    /// #11847: the small reads before the tab's own (engine facts, data start, collector runs). They start together, except
    /// that collector runs read nothing on an Azure SQL Database, so they wait for the engine facts while the edition is
    /// unknown. A superseded pass (<paramref name="ct"/>) does not start that late read.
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
    /// #11847: the Memory Overview's reads start together. The summary paints when its read returns, the chart when both of its
    /// reads have. A failed read costs only its own part.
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
    /// #11757: runs <paramref name="readTab"/>, then <paramref name="afterTab"/> unless the pass was superseded, and returns
    /// the tab's result. internal so the order can be tested without a WPF control or a store.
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
    /// #11757: the Refresh button re-collects the on-load collectors, then reads the tab. A tab whose rows come from none of
    /// them (<paramref name="passReadsRecollected"/> false) starts its read during the re-collection. A tab that reads them
    /// keeps the order: re-collection first. Both finish before this returns. internal so the order can be tested.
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
    /// #11757: whether the tab now showing reads what the Refresh button re-collects. Query Store by Duration reads none of
    /// those tables, so it does not wait for the re-collection.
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

    /// <summary>Shows the shared note above a master target's blocking or deadlock list or charts when it has separately monitored
    /// sibling databases; they keep master's server-wide rows while the counts skip them. With a database filter set, a sub-tab that
    /// <paramref name="chartsDeadlocks"/> also says that the filter does not limit those charts (#13967). The Deadlocks list obeys it.</summary>
    private void ApplyScopeNote(System.Windows.Controls.TextBlock noteText, bool chartsDeadlocks)
    {
        var note = PerformanceMonitor.Common.DeadlockScopeNote.WithScreenNote(
            PerformanceMonitorLite.Analysis.SeparatelyMonitoredScope.ListNote(_serverId), chartsDeadlocks && SelectedDatabaseFilter is not null);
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
            ResolveFirstPaintLoading(failed: true);
        },
        () => IsShown());

    /// <summary>Whether this server tab is on screen. A test sets it for a tab that is in no window.</summary>
    internal Func<bool> IsShown { get; set; }

    private void OnShownOrHidden()
    {
        if (!IsShown())
        {
            /* A move to another parent hides the tab for a moment, so the coordinator looks again once the move is over. */
            Dispatcher.InvokeAsync(Refresher.StopTabReadIfHidden);
        }
        else if (Refresher.TakeOwedTabRead())
        {
            /* #9366: coming back to this server tab is the pick its owed read answers. */
            _ = RefreshAllDataAsync(LoadStarter.TabPick);
        }
    }

    /// <summary>A user gesture (range or filter change, manual refresh, tab became visible): refresh everything, latest request wins.</summary>
    private Task RefreshAllDataAsync()
    {
        /* #5371: a manual refresh, a range or filter change and the return to a tab that went stale while hidden ask for a
           fresh answer, so they drop the Collection Health memo. */
        _dataService.InvalidateCollectionHealthMemo();
        return Refresher.RequestAsync(RefreshScope.Full);
    }

    /// <summary>
    /// #11757: <see cref="RefreshAllDataAsync()"/> for a user gesture. It stamps the pick first so the load line names
    /// <paramref name="starter"/>. The timer's tick goes through <see cref="RefreshAllDataOnTimerAsync"/> and writes no line.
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
        ReadScope.Enter(ct, pass: ct);
        var errorBefore = _readErrorShown;

        /* #5562: a live range slides and the collector's cadence can be edited, so the picker's text and notes are
           redrawn at the start of every pass. */
        RefreshRangeNotes();

        if (scope == RefreshScope.VisibleTab)
        {
            /* The window and the selected tab are read now, at the pass's own start, so a replay loads whatever is
               selected when it runs, not what was selected when the request was made. */
            EnterPickedRead();
            var (tabHoursBack, tabFromDate, tabToDate) = GetCurrentWindowUtc();
            var (tabRead, failedReads) = await RefreshVisibleTabIfShownAsync(tabHoursBack, tabFromDate, tabToDate, ct);
            /* #8647: when this read is the first half of a split Full replay, the chrome half that follows words the status line,
               so it needs to know which Overview lanes this read could not read. */
            _tabHalfFailedReads = ct.IsCancellationRequested ? null : failedReads;
            /* A tab switch writes no "Last refresh" stamp. A superseded pass leaves the line to its replay. */
            if (tabRead && failedReads is null && !ct.IsCancellationRequested && !ReadFailedSince(errorBefore))
                ClearReadError();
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

    private string? _readErrorShown;
    private string? _statusUnderReadError;

    /// <summary>#13796: a failed read on the status line. The line it covers comes back with the next read that works and writes
    /// no "Last refresh" of its own: a tab-only pass, a pick on a strip, a drill-down or a live snapshot.</summary>
    private void ShowReadError(string failedReads)
    {
        if (_readErrorShown is null || ConnectionStatusText.Text != _readErrorShown) _statusUnderReadError = ConnectionStatusText.Text;
        ConnectionStatusText.Text = _readErrorShown = $"Error: {failedReads}";
    }

    private void ClearReadError()
    {
        if (_readErrorShown is not null && ConnectionStatusText.Text == _readErrorShown) ConnectionStatusText.Text = _statusUnderReadError;
        _readErrorShown = null;
    }

    /// <summary>
    /// #13796: true when a read put its failure on the status line after <paramref name="errorBefore"/> was taken. A pass whose own read was
    /// superseded by that one, a heatmap pick or a drill-down, reports no failure and must leave the line alone.
    /// </summary>
    private bool ReadFailedSince(string? errorBefore) => _readErrorShown is not null && !ReferenceEquals(_readErrorShown, errorBefore);

    /// <summary>The reads the last tab-only read could not make, held for the chrome half of a split replay (#8647).</summary>
    private string? _tabHalfFailedReads;

    private async Task RefreshEverythingAsync(CancellationToken ct, bool readVisibleTab = true, string? tabHalfFailedReads = null)
    {
        /* _isRefreshing now only means "this pass is repainting": the grids' selection handlers read it so a refresh
           does not clear a slicer overlay. It no longer
           doubles as the in-flight guard (the coordinator is that), and everything that can throw sits inside the try,
           so the flag cannot be left set by a failed clock read or picker render. */
        _isRefreshing = true;
        var errorBefore = _readErrorShown;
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
            EnterPickedRead();
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            using var _profiler = Helpers.MethodProfiler.StartTiming($"ServerTab-{_server?.DisplayName}");

            var status = await RefreshStagesAsync(
                async () => readVisibleTab ? (await RefreshVisibleTabIfShownAsync(hoursBack, fromDate, toDate, ct)).FailedReads : tabHalfFailedReads,
                RefreshBadgesAsync,
                LastRefreshText,
                ct);
            /* A failed read is on the line since it failed, and a pick that drew during the badges has taken it off (#13796). */
            if (status is not null && !status.StartsWith("Error: ", StringComparison.Ordinal) && !ReadFailedSince(errorBefore))
                ConnectionStatusText.Text = _awaitingFirstCollection ? ConnectingStatusText : status;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            ShowReadError(DuckDbMemoryLimitSetting.Describe(ex));
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshAllDataAsync failed: {ex}");
            if (!ct.IsCancellationRequested) ResolveFirstPaintLoading(failed: true);
        }
        finally
        {
            _isRefreshing = false;
        }
    }

    /// <summary>
    /// The stages of a full refresh pass: the visible tab's reads, the alert and permission badges, then the status line. The
    /// badges run even when an Overview lane failed. <paramref name="lastRefreshText"/> is read after the badges. Null when a
    /// newer request superseded this pass, whose replay does the badges and status line. internal so the order can be tested.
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
    /// #13886: every pass reads the sub-tab through here. A hidden server tab skips the read, or has it stopped, and reads when it is
    /// shown again (<see cref="OnShownOrHidden"/>). Read is false then, and FailedReads names the reads that failed.
    /// </summary>
    private async Task<(bool Read, string? FailedReads)> RefreshVisibleTabIfShownAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct)
    {
        string? failedReads = null;
        var read = await Refresher.ReadTabAsync(async tabToken =>
        {
            /* The read's own token, so hiding the tab stops it and leaves the badges after it their scope. */
            ReadScope.Enter(tabToken);
            failedReads = await RefreshVisibleTabAsync(hoursBack, fromDate, toDate, tabToken);
        }, ct);
        return (read, read ? failedReads : null);
    }

    /// <summary>The two badges every full pass keeps current, whichever tab is visible.</summary>
    private async Task RefreshBadgesAsync()
    {
        /* Always keep the alert badge current even when the Blocking tab is not visible. On screen, that tab's own read raises it.
           RefreshAlertCountsAsync reads this tab's own held UTC window (GetCurrentWindowUtc). */
        if (MainTabControl.SelectedIndex != BlockingTabIndex || !IsShown())
            await RefreshAlertCountsAsync();

        /* #1591: same reasoning as the alert badge above — a permission-denied collector is only visible on the Collection
           Health tab, which is precisely why it went unnoticed. Badge it from every tab. */
        await RefreshPermissionDeniedBadgeAsync();
    }

    /// <summary>
    /// #4766: the time is the refresh instant in the tab's display zone, and the label names that zone at the same instant on
    /// the tab's own clock. DateTime.Now is this machine's zone, whatever the label.
    /// </summary>
    private string LastRefreshText()
    {
        var refreshedUtc = DateTime.UtcNow;
        var tz = ServerTimeHelper.GetTimezoneLabel(ServerTimeHelper.CurrentDisplayMode, _serverClock, refreshedUtc);
        var refreshedAt = PerformanceMonitor.Ui.DisplayZone.ToDisplay(refreshedUtc, GetPickerZone());
        return $"Last refresh: {refreshedAt:HH:mm:ss} ({tz})";
    }

    /// <summary>
    /// The engine edition this tab uses: the connection check's answer, otherwise the newest collected <c>server_properties</c>
    /// row's, read through <paramref name="readStoredEdition"/>. A failed store read stays unknown, which makes no claim.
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
    /// major version, and words the plan-correction grids once both are known. A no-op once both are known.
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
            ShowMasterFiguresNote();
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

    /// <summary>Reads the tab now showing. Puts the reads that failed on the status line and returns them, otherwise null.</summary>
    private async System.Threading.Tasks.Task<string?> RefreshVisibleTabAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct = default)
    {
        var passStartedAt = FirstLoad.Timestamp();
        ShowFirstPaintLoading(MainTabControl.SelectedItem as TabItem); // #13885: also the landing tab, and a range set while the tab was hidden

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

        await RefreshNothingCollectedAsync();
        if (_nothingCollected)
        {
            /* #12900: there is no data start to name on the charts. */
            ServerDataStartUtc = null;
            CorrelatedLanes.ServerDataStartUtc = null;
            ApplyDataStart();
        }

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
            case 1: failedReads = await RefreshWaitStatsAsync(hoursBack, fromDate, toDate); break;
            /* #11757: Query Store by Duration takes the pass's token, so a pass a newer request superseded stops; the other sub-tabs read as they always have. */
            case QueriesTabIndex:
                failedReads = QueriesSubTabControl.SelectedIndex == QueryStoreByDurationSubTabIndex
                    ? await RefreshQueryStoreByDurationAsync(hoursBack, fromDate, toDate, ct)
                    : await RefreshQueriesAsync(hoursBack, fromDate, toDate);
                break;
            case 3: break; // Plan Viewer — no queries
            case 4: failedReads = await RefreshCpuAsync(hoursBack, fromDate, toDate); break;
            case 5: failedReads = await RefreshMemoryAsync(hoursBack, fromDate, toDate); break;
            case 6: failedReads = await RefreshFileIoAsync(hoursBack, fromDate, toDate); break;
            case 7: failedReads = await RefreshTempDbAsync(hoursBack, fromDate, toDate); break;
            case BlockingTabIndex: failedReads = await RefreshBlockingAsync(hoursBack, fromDate, toDate); break;
            case 9: failedReads = await RefreshPerfmonAsync(hoursBack, fromDate, toDate); break;
            case 10: failedReads = await RefreshRunningJobsAsync(hoursBack, fromDate, toDate); break;
            case 11: failedReads = await RefreshConfigurationAsync(hoursBack, fromDate, toDate); break;
            case 12: failedReads = await RefreshDailySummaryAsync(hoursBack, fromDate, toDate); break;
            case 13: failedReads = await RefreshLatchSpinlockAsync(hoursBack, fromDate, toDate); break;
            case 14: failedReads = await RefreshSessionStatsAsync(hoursBack, fromDate, toDate); break;
            case 15: failedReads = await RefreshCollectionHealthAsync(hoursBack, fromDate, toDate, ct); break;
            case 16: failedReads = await RefreshSystemEventsAsync(hoursBack, fromDate, toDate); break;
            case 17: failedReads = await RefreshConfigChangesAsync(hoursBack, fromDate, toDate); break;
            case 18: failedReads = await RefreshLongQueriesAsync(hoursBack, fromDate, toDate); break;
        }
            return 0;
        }, () => ct.IsCancellationRequested, passStartedAt, timerPass: _passFromTimer, left: () => Refresher.TabReadStopped), async () =>
        {
            /* #13796: before the next await, in which a pick can draw good rows and clear the line. */
            if (failedReads is not null) ShowReadError(failedReads);
            /* #8647: a read that ended without being superseded has had its say; whatever still says "Loading..." never got an answer. */
            ResolveFirstPaintLoading();
            ApplyNothingCollectedNote();
            await RefreshOldestRetainedAsync();
        }, ct);

        return failedReads;
    }

    /// <summary>
    /// Alert-only refresh: blocking and deadlock counts, firing AlertCountsChanged. Runs on every timer tick when the Blocking
    /// tab is not visible. It derives its own window with <see cref="GetCurrentWindowUtc"/> (#4766) because it runs for background
    /// tabs, whose server can be in another zone. UTC instants keep the badge on the same window as the tab's grids.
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
    /// #1591: badges the Collection Health tab header with the collectors refused on their latest attempt after their last
    /// success (#7241), so a missing grant is discoverable. Never throws, a failed badge must not break the refresh.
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
    private async System.Threading.Tasks.Task<string?> RefreshWaitStatsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        /* The old note names another read's range, also when this list read fails (#13813). A chart read still running is of that range too. */
        _waitStatsPickerGen++;
        ShowNoLineNote(WaitTypeNoteText, PickerLimits.NoWaitIntervalLead, []);
        try
        {
            var pick = _waitStatsPickerGen;
            var (waitTypes, failure) = await ReadOrFailAsync("the wait types",
                () => Task.Run(() => _dataService.GetDistinctWaitTypesForPickerAsync(_serverId, hoursBack, fromDate, toDate)));
            if (ReadScope.IsCancelled) return null;
            if (waitTypes is null)
            {
                /* A tick since this load began draws the new range itself. An older run is told that it is superseded. */
                if (pick == _waitStatsPickerGen)
                {
                    _waitStatsPickerGen++;
                    EmptyWaitStatsChart(failure!);
                }

                return failure;
            }

            PopulateWaitTypePicker(waitTypes);
            return await UpdateWaitStatsChartFromPickerAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the wait stats", ex);
        }
    }

    /// <summary>
    /// #11757: the stages of one Query Store by Duration pass: grid read, rows handed to the grid with the strip's load,
    /// comparison, truncation banner. The token is checked after the grid read and before each later stage, so a superseded
    /// pass draws nothing. A running stage is stopped by its own token. internal so the order can be tested.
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
    /// #11757: the Query Store by Duration sub-tab, read with the pass's token. The token goes to the read gate, the grid read
    /// and the strip's read, and later stages check it (<see cref="RunQueryStoreByDurationStagesAsync{T}"/>). The grid read goes
    /// through <see cref="QueryStoreKeptAnswer"/>, which hands the kept answer to the same stages when its probes show no change.
    /// </summary>
    private async System.Threading.Tasks.Task<string?> RefreshQueryStoreByDurationAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct)
    {
        var mine = BeginLoad(_queryStoreGridReads, hoursBack, fromDate, toDate, CurrentComparisonChoice);
        TimeRangeSlicerControl? unreadStrip = QueryStoreSlicer; // the strip's own load settles it once started
        var strip = Task.CompletedTask;
        var (pickedStart, pickedEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var comparison = BeginComparison(4, pickedStart, pickedEnd);
        try
        {
            var windowStart = default(DateTime);
            var windowEnd = default(DateTime);
            System.Threading.Tasks.Task<DateTime?>? storedStart = null;
            var emptyText = NoRowsInWindowText;
            /* #11757: the grid read goes through the kept answer. An answer served again skips the read gate and the read; a read goes through the gate as before. */
            var queryTagChoice = _queryTagChoice;
            var databases = SelectedDatabaseFilter;
            var key = QueryStoreGridKey.For(_serverId, hoursBack, fromDate, toDate, queryTagChoice, databases, top: 50);
            await RunQueryStoreByDurationStagesAsync(
                async () =>
                {
                    var read = await Task.Run(() => _queryStoreKept.ReadAsync(_dataService, key,
                    asOf => QueryStoreReads.RunAsync(() => QueryTagGrid.ReadAsync(_dataService, _serverId, queryTagChoice, tags => _dataService.GetQueryStoreTopQueriesAsync(_serverId, hoursBack, 50, fromDate, toDate, databases, asOfUtc: asOf, tags: tags, ct: ct)), ct), ct));
                    emptyText = await WatchedGridTextAsync(mine, "query_store", read.Rows.Count, NoRowsInWindowText, (pickedStart, pickedEnd));
                    return read;
                },
                answer =>
                {
                    var qsRows = answer.Rows;
                    if (mine.TakeGrid())
                    {
                        EndQueriesFailure(QueryStoreByDurationSubTabIndex, qsRows.Count);
                        PerformanceMonitor.Ui.EmptyState.SetText(QueryStoreGrid, emptyText);
                        BindQueryStoreRows(qsRows);
                        KeepRowsRange(QueryStoreGrid, answer.StartUtc, answer.EndUtc);
                        _queryStoreGridRows = qsRows.Count;
                    }

                    TabFirstLoad.RowsHanded();
                    SetDefaultSortIfNone(QueryStoreGrid, "TotalDurationMs", ListSortDirection.Descending);
                    /* #4284: UTC comparison and banner window, computed once -- see the twin comment
                       on the Top Queries case above. */
                    (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                },
                () =>
                {
                    unreadStrip = null;
                    storedStart = ReadStoredStartAsync(QueryWindowRelation.QueryStoreStats, windowStart, windowEnd);
                    strip = LoadQueryStoreSlicerAsync(mine, storedStart);
                },
                async () =>
                {
                    await StripBeforeComparisonAsync(comparison, mine, QueryStoreSlicer, strip, ct);
                    if (mine.IsNewest) await RefreshQueryStoreComparisonAsync(comparison, windowStart, windowEnd);
                    await NewerPickAsync(comparison, mine, ct);
                },
                async () =>
                {
                    if (!mine.IsNewest) return;
                    await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStoreStats, QueryStoreWindowTruncatedBanner, windowStart, windowEnd, mine: mine, storedStartRead: storedStart, ct: ct);
                    if (!mine.IsNewest) return;
                    HideBannerSaidByStrip(QueryStoreSlicer, QueryStoreWindowTruncatedBanner, _queryStoreGridRows);
                },
                ct);
            return null;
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
            var failed = FailQueriesLoad(QueryStoreByDurationSubTabIndex, mine, unreadStrip, ex, comparison);
            await NewerPickAsync(comparison, mine, ct);
            return mine.NewerPickDrew ? null : failed;
        }
    }

    /// <summary>Tab 2 — Queries. Returns the read that failed, worded for the status line, otherwise null (#13796).</summary>
    private async System.Threading.Tasks.Task<string?> RefreshQueriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        PerformanceMonitor.Ui.StripGridReads.Ticket? mine = null;
        TimeRangeSlicerControl? unreadStrip = null; // null again once the strip's own load, which settles the strip, has started
        BegunComparison? comparison = null;
        IDisposable? bars = null;
        var subTab = QueriesSubTabControl.SelectedIndex;
        try
        {
            /* Only the visible sub-tab is read. */
            switch (subTab)
            {
                case 0: // Performance Trends — 4 trend charts
                    var trendErrors = new Exception?[4]; // why each of the four failed
                    var qdt = Helpers.MethodProfiler.TimeAsync("QueryPerformance.QueryDurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetQueryDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => trendErrors[0] = ex)));
                    var pdt = Helpers.MethodProfiler.TimeAsync("QueryPerformance.ProcDurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetProcedureDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => trendErrors[1] = ex)));
                    var qsdt = Helpers.MethodProfiler.TimeAsync("QueryPerformance.QsDurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetQueryStoreDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => trendErrors[2] = ex)));
                    var ect = Helpers.MethodProfiler.TimeAsync("QueryPerformance.ExecutionTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetExecutionCountTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => trendErrors[3] = ex)));
                    var disc = Helpers.MethodProfiler.TimeAsync("QueryPerformance.Discontinuities", () => Task.Run(() => SafeDiscontinuitiesAsync(hoursBack, fromDate, toDate)));
                    var (trendStart, trendEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                    /* Query Duration and Executions both come from query_stats, so they share one verdict. */
                    var queriesUnwatched = new Lazy<Task<string?>>(() => TrendUnwatchedAsync("query_stats", trendStart, trendEnd));
                    /* #9232: each chart is drawn when ITS read (and the small discontinuity read) lands, not after the slowest of the five. */
                    await System.Threading.Tasks.Task.WhenAll(
                        LandedPanels.DrawAsync(WithWatchAsync(qdt, "the query duration trend", () => queriesUnwatched.Value, () => trendErrors[0]), disc, (trend, markers) =>
                        {
                            UpdateQueryDurationTrendChart(trend.Points, hoursBack, fromDate, toDate, markers);
                            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(QueryDurationTrendChart, trend.Unwatched);
                        }),
                        LandedPanels.DrawAsync(WithWatchAsync(pdt, "the procedure duration trend", () => TrendUnwatchedAsync("procedure_stats", trendStart, trendEnd), () => trendErrors[1]), disc, (trend, markers) =>
                        {
                            UpdateProcDurationTrendChart(trend.Points, hoursBack, fromDate, toDate, markers);
                            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(ProcDurationTrendChart, trend.Unwatched);
                        }),
                        LandedPanels.DrawAsync(WithWatchAsync(qsdt, "the Query Store duration trend", () => TrendUnwatchedAsync("query_store", trendStart, trendEnd), () => trendErrors[2]), disc, (trend, markers) =>
                        {
                            UpdateQueryStoreDurationTrendChart(trend.Points, hoursBack, fromDate, toDate, markers);
                            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(QueryStoreDurationTrendChart, trend.Unwatched);
                        }),
                        LandedPanels.DrawAsync(WithWatchAsync(ect, "the execution count trend", () => queriesUnwatched.Value, () => trendErrors[3]), disc, (trend, markers) =>
                        {
                            UpdateExecutionCountTrendChart(trend.Points, hoursBack, fromDate, toDate, markers);
                            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(ExecutionCountTrendChart, trend.Unwatched);
                        }));
                    if (Array.Find(trendErrors, e => e is not null) is not null) return SubTabNotRead(subTab);
                    break;
                case ActiveQueriesSubTabIndex: // Active Queries
                    var activeMine = BeginLoad(_activeQueriesReads, hoursBack, fromDate, toDate);
                    (mine, unreadStrip) = (activeMine, ActiveQueriesSlicer);
                    var includeMonitor = ActiveQueriesIncludeMonitor;
                    var snapshots = await StripReadAsync("ActiveQueries", fromDate, () => Task.Run(() => _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter, includeMonitor: includeMonitor)));
                    var snapshotsText = await SnapshotGridTextAsync(activeMine, snapshots.Count, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate));
                    if (activeMine.TakeGrid())
                    {
                        EndQueriesFailure(ActiveQueriesSubTabIndex, snapshots.Count);
                        PerformanceMonitor.Ui.EmptyState.SetText(QuerySnapshotsGrid, snapshotsText);
                        _querySnapshotsFilterMgr!.UpdateData(snapshots);
                        LiveLine.StoredRows(activeMine);
                        LiveSnapshotIndicator.Text = LiveLine.Text;
                    }

                    unreadStrip = null;
                    /* Where the stored snapshots start, over the SAME UTC window the grid just read
                       (GetLatestQuerySnapshotsAsync goes through GetTimeRange like the three grids below). */
                    var (windowStart4, windowEnd4) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                    var snapshotsStart = ReadStoredStartAsync(QueryWindowRelation.QuerySnapshots, windowStart4, windowEnd4);
                    _ = LoadActiveQueriesSlicerAsync(activeMine, snapshotsStart);
                    if (activeMine.IsNewest)
                    {
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QuerySnapshots, ActiveQueriesWindowTruncatedBanner, windowStart4, windowEnd4, overRows: snapshots.Count > 0, mine: activeMine, storedStartRead: snapshotsStart);
                        if (activeMine.IsNewest) HideBannerSaidByStrip(ActiveQueriesSlicer, ActiveQueriesWindowTruncatedBanner, snapshots.Count);
                    }
                    break;
                case TopQueriesByDurationSubTabIndex: // Top Queries by Duration
                    /* One pair of instants for the grid read, the strip load, the comparison and the banner. */
                    var (topQueriesStart, topQueriesEnd) = QueriesWindowUtc(hoursBack, fromDate, toDate, DateTime.UtcNow);
                    var statsMine = _queryStatsReads.BeginLoad(topQueriesStart, topQueriesEnd, CurrentComparisonChoice);
                    (mine, unreadStrip, bars) = (statsMine, QueryStatsSlicer, _cpuByDatabase?.WaitForPage());
                    var statsComparison = BeginComparison(TopQueriesByDurationSubTabIndex, topQueriesStart, topQueriesEnd);
                    comparison = statsComparison;
                    var (statsDatabases, statsTag) = (SelectedDatabaseFilter, _queryTagChoice);
                    var queryStats = await ReadTopQueriesAsync(0, topQueriesStart, topQueriesEnd);
                    var statsText = await WatchedGridTextAsync(statsMine, "query_stats", queryStats.Count, NoRowsInWindowText, (topQueriesStart, topQueriesEnd));
                    if (statsMine.TakeGrid())
                    {
                        EndQueriesFailure(TopQueriesByDurationSubTabIndex, queryStats.Count);
                        PerformanceMonitor.Ui.EmptyState.SetText(QueryStatsGrid, statsText);
                        _queryStatsFilterMgr!.UpdateData(queryStats);
                        KeepRowsRange(QueryStatsGrid, topQueriesStart, topQueriesEnd);
                        RenewCpuByDatabase(statsMine.Choice!, topQueriesStart, topQueriesEnd, statsDatabases, statsTag);
                        UpdateQueryStatsEmptyMessage(queryStats.Count);
                    }

                    TabFirstLoad.RowsHanded();
                    SetDefaultSortIfNone(QueryStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
                    unreadStrip = null;
                    var statsStart = ReadStoredStartAsync(QueryWindowRelation.QueryStats, topQueriesStart, topQueriesEnd);
                    await StripBeforeComparisonAsync(statsComparison, statsMine, QueryStatsSlicer, LoadQueryStatsSlicerAsync(topQueriesStart, topQueriesEnd, statsMine, statsStart));
                    if (statsMine.IsNewest)
                    {
                        /* #4284: the comparison and the banner both read UTC collection_time, so they
                           share the SAME UTC window GetTopQueriesByCpuAsync just read -- computed once and handed to both. */
                        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(0, topQueriesStart, topQueriesEnd);
                        await RefreshQueryStatsComparisonAsync(statsComparison, windowStart, windowEnd);
                        await NewerPickAsync(statsComparison, statsMine);
                        if (!statsMine.IsNewest) break;
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStats, QueryStatsWindowTruncatedBanner, windowStart, windowEnd, mine: statsMine, storedStartRead: statsStart);
                        if (statsMine.IsNewest) HideBannerSaidByStrip(QueryStatsSlicer, QueryStatsWindowTruncatedBanner, queryStats.Count);
                    }
                    break;
                case TopProceduresSubTabIndex:
                    /* One pair of instants for the grid read, the range its history windows open with, the comparison and the banner (#13618). */
                    var (topProcsStart, topProcsEnd) = QueriesWindowUtc(hoursBack, fromDate, toDate, DateTime.UtcNow);
                    var procMine = _procStatsReads.BeginLoad(topProcsStart, topProcsEnd, CurrentComparisonChoice);
                    (mine, unreadStrip) = (procMine, ProcStatsSlicer);
                    var procComparison = BeginComparison(TopProceduresSubTabIndex, topProcsStart, topProcsEnd);
                    comparison = procComparison;
                    var (procStats, procLeftOut) = await ReadTopProceduresAsync(0, topProcsStart, topProcsEnd);
                    var procText = await ProcStatsGridTextAsync(procMine, procStats.Count, (topProcsStart, topProcsEnd));
                    if (procMine.TakeGrid())
                    {
                        EndQueriesFailure(TopProceduresSubTabIndex, procStats.Count);
                        PerformanceMonitor.Ui.EmptyState.SetText(ProcedureStatsGrid, procText);
                        _procStatsFilterMgr!.UpdateData(procStats);
                        KeepRowsRange(ProcedureStatsGrid, topProcsStart, topProcsEnd);
                    }

                    TabFirstLoad.RowsHanded();
                    SetDefaultSortIfNone(ProcedureStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
                    unreadStrip = null;
                    var procsStart = ReadStoredStartAsync(QueryWindowRelation.ProcedureStats, topProcsStart, topProcsEnd);
                    await StripBeforeComparisonAsync(procComparison, procMine, ProcStatsSlicer, LoadProcStatsSlicerAsync(procMine, procsStart));
                    if (procMine.IsNewest)
                    {
                        /* #4284: UTC comparison and banner window, computed once -- see the twin comment
                           on the Top Queries case above. */
                        var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(0, topProcsStart, topProcsEnd);
                        await RefreshProcStatsComparisonAsync(procComparison, windowStart, windowEnd);
                        await NewerPickAsync(procComparison, procMine);
                        if (!procMine.IsNewest) break;
                        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.ProcedureStats, ProcStatsWindowTruncatedBanner, windowStart, windowEnd, overRows: procStats.Count > 0, mine: procMine, storedStartRead: procsStart);
                        if (!procMine.IsNewest) break;
                        HideBannerSaidByStrip(ProcStatsSlicer, ProcStatsWindowTruncatedBanner, procStats.Count);
                        await UpdateProcStatsLeftOutBannerAsync(procStats.Count, procLeftOut, windowStart, windowEnd, procMine);
                    }
                    break;
                case 4: // Query Store by Duration: the pass reads it through RefreshQueryStoreByDurationAsync (#11757), never through this switch
                    break;
                case 5: // Plan Corrections
                    Exception? correctionsError = null;
                    var planCorrections = await Task.Run(() => SafeQueryAsync(() => _dataService.GetPlanCorrectionsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => correctionsError = ex));
                    _planCorrectionFilterMgr!.UpdateData(planCorrections ?? []);
                    var correctionsFailure = correctionsError is null ? ReadFailedText("plan corrections") : ReadFailedText("plan corrections", correctionsError);
                    ShowGridReadFailure(PlanCorrectionGrid, planCorrections?.Count, correctionsFailure);
                    if (planCorrections is null)
                    {
                        PlanCorrectionsWindowTruncatedBanner.Visibility = System.Windows.Visibility.Collapsed;
                        return SubTabNotRead(subTab);
                    }

                    SetDefaultSortIfNone(PlanCorrectionGrid, "Score", ListSortDirection.Descending);
                    /* #4966: where the stored plan corrections start, over the SAME UTC window the grid read. */
                    var planTarget = PlanCorrectionTarget();
                    /* Where the version has no automatic tuning, the grid already says so. */
                    if (PerformanceMonitor.Collectors.PlanCorrectionCollector.Instance.AppliesTo(planTarget))
                        await ShowEmptyGridWatchedAsync(PlanCorrectionGrid, PlanCorrectionsWindowTruncatedBanner, "plan_correction", planCorrections.Count, PlanCorrectionsOwnText(planTarget),
                            () => RefreshPlanCorrectionsBannerAsync(planCorrections, hoursBack, fromDate, toDate), LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate));
                    else
                        await RefreshPlanCorrectionsBannerAsync(planCorrections, hoursBack, fromDate, toDate);
                    break;
                case QueryStoreRegressionsSubTabIndex:
                    return await LoadQueryStoreRegressionsAsync(hoursBack, fromDate, toDate);
                case QueryHeatmapSubTabIndex:
                    return await LoadQueryHeatmapAsync(hoursBack, fromDate, toDate);
            }

            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            var failed = FailQueriesLoad(subTab, mine, unreadStrip, ex, comparison);
            await NewerPickAsync(comparison, mine);
            return mine is { NewerPickDrew: true } ? null : failed;
        }
        finally
        {
            bars?.Dispose();
        }
    }

    /// <summary>
    /// #4231: probes <see cref="LocalDataService.GetQueryWindowFloorAsync"/> and updates the "Showing since" banner, with
    /// the same probe and verdict (<see cref="McpQueryTools.IsWindowTruncated"/>) as the matching MCP tool. A throwing probe
    /// costs only the banner (<see cref="ProbeWindowFloorOrNullAsync"/>), not the caller's try.
    /// <para>#4279: <paramref name="startUtc"/>/<paramref name="endUtc"/> must be the grid's UTC window: the probe compares
    /// them with UTC <c>collection_time</c>.</para>
    /// <para>#4966: inside the slack (<see cref="McpQueryTools.CanWindowBeTruncated"/>) the probe is skipped.</para>
    /// <para>#4989: a capped grid under its cap passes <paramref name="earliestRowShownUtc"/>, and the earlier of that and
    /// the floor is named (<see cref="EarlierOfFloorAndRowShown"/>): Long Queries shows event time, up to
    /// <see cref="PerformanceMonitor.Collectors.CollectorContext.EventFallbackWindow"/> before the storing run. The Query
    /// Heatmap passes its first column's start (<see cref="FirstColumnDrawn"/>, #4966).</para>
    /// <para>#13851: a load that already reads the start for its strip hands it over as <paramref name="storedStartRead"/>.</para>
    /// </summary>
    private async System.Threading.Tasks.Task<WatchVerdict?> RefreshWindowTruncatedBannerAsync(QueryWindowRelation relation, TextBlock banner, DateTime startUtc, DateTime endUtc, DateTime? earliestRowShownUtc = null, bool includeAlsoCovered = true, bool overRows = true, PerformanceMonitor.Ui.StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null, CancellationToken ct = default)
    {
        var floor = storedStartRead is not null ? await storedStartRead : await ProbeWindowFloorOrNullAsync(
            () => ReadBannerFloorAsync(_dataService, relation, _serverId, startUtc, endUtc, includeAlsoCovered, cancellationToken: ct),
            $"[{_server.DisplayName}] {relation}", startUtc, endUtc, ct);
        var watched = await JudgeRelationForBannerAsync(relation, startUtc, endUtc, includeAlsoCovered, overRows, ct);
        /* #13019: a newer read owns the grid, so its banner stays. */
        if (mine is { IsNewest: false })
        {
            return watched;
        }

        ApplyWindowFloorToBanner(banner, EarlierOfFloorAndRowShown(floor, earliestRowShownUtc), startUtc, GetPickerZone(), watched, endUtc);
        return watched;
    }

    /// <summary>The stored start a grid's banner and its strip name. For the blocked process reports a failed run stored nothing, so only a good one counts (#14556).</summary>
    internal static System.Threading.Tasks.Task<DateTime?> ReadBannerFloorAsync(
        LocalDataService dataService, QueryWindowRelation relation, int serverId, DateTime startUtc, DateTime endUtc,
        bool includeAlsoCovered = true, ServerClock? serverClock = null, CancellationToken cancellationToken = default) =>
        Task.Run(() => dataService.GetQueryWindowFloorAsync(relation, serverId, startUtc, endUtc, serverClock, includeAlsoCovered,
            goodRunsOnly: relation == QueryWindowRelation.BlockedProcessReports, cancellationToken: cancellationToken));

    /// <summary><see cref="JudgeRelationAsync"/> with this tab's server facts and display zone.</summary>
    private async System.Threading.Tasks.Task<WatchVerdict?> JudgeRelationForBannerAsync(
        QueryWindowRelation relation, DateTime startUtc, DateTime endUtc, bool includeAlsoCovered = true, bool overRows = true, CancellationToken ct = default)
    {
        var zone = GetPickerZone();
        var watched = await Task.Run(() => JudgeRelationAsync(_dataService, _serverId, relation, startUtc, endUtc, zone, includeAlsoCovered, _awsRdsKind, _sqlMajorVersion, overRows));
        ct.ThrowIfCancellationRequested();
        return watched;
    }

    /// <summary>
    /// #12948: how much of the window the relation's collectors watched, worded for a banner above rows in <paramref name="zone"/>.
    /// Null, no claim, for a relation the probe reads by rows alone, for collectors that never run on this engine (the grid's own
    /// note says so) and for a cancelled read. Either source of a two-source relation can show the window was watched.
    /// </summary>
    internal static async System.Threading.Tasks.Task<WatchVerdict?> JudgeRelationAsync(
        LocalDataService dataService, int serverId, QueryWindowRelation relation, DateTime startUtc, DateTime endUtc, TimeZoneInfo zone,
        bool includeAlsoCovered = true, PerformanceMonitor.Collectors.AwsRdsKind awsRdsKind = PerformanceMonitor.Collectors.AwsRdsKind.None, int sqlMajorVersion = 0, bool overRows = true)
    {
        WatchVerdict? verdict = null;
        foreach (var source in new QueryWindowRelation?[] { relation, includeAlsoCovered ? LocalDataService.QueryWindowRelationAlsoCoveredBy(relation) : null })
        {
            if (source is not { } from
                || LocalDataService.QueryWindowRelationCollector(from) is not { } collector
                || await McpEngineCapability.NotCollectedStatusAsync(dataService, serverId, "", collector, awsRdsKind, sqlMajorVersion) is not null)
            {
                continue;
            }

            var one = await Task.Run(() => dataService.JudgeWatchedRangeAsync(serverId, collector, startUtc, endUtc,
                t => PerformanceMonitor.Ui.DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss"), overRows));
            verdict = verdict is null ? one : WatchVerdict.Either(verdict, one);
        }

        return ReadScope.IsCancelled ? null : verdict;
    }

    /// <summary>
    /// #4989: the floor a capped grid's notice is worded from when its read stayed under its cap: <paramref name="probedFloor"/>,
    /// or <paramref name="earliestRowShownUtc"/> when earlier, so a notice never names a time later than a row on screen. The
    /// Query Heatmap passes its first column's start (#4966). Same rule as the Darling viewer (<c>ViewerEventDataStart.Of</c>).
    /// A null floor stays null.
    /// </summary>
    internal static DateTime? EarlierOfFloorAndRowShown(DateTime? probedFloor, DateTime? earliestRowShownUtc) =>
        probedFloor is DateTime floor && earliestRowShownUtc is DateTime shown && shown < floor ? shown : probedFloor;

    /// <summary>The oldest of a capped grid's <paramref name="rows"/> by <paramref name="rowTimeUtc"/>, or null when it shows none.</summary>
    internal static DateTime? EarliestRowShown<T>(IReadOnlyCollection<T> rows, Func<T, DateTime> rowTimeUtc) =>
        rows.Count == 0 ? null : rows.Min(rowTimeUtc);

    /// <summary>
    /// The answer of a window-floor probe, or null when it throws or when the window is within the slack
    /// (<see cref="McpQueryTools.CanWindowBeTruncated"/>, #4966, probe not called). The probe only discloses, so a failure is
    /// logged at Warn and the null hides the banner (<see cref="ApplyWindowFloorToBanner"/>) instead of unwinding the refresh.
    /// internal with the probe passed in so tests can drive it without the UserControl.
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
    /// #4966: the floor for a capped grid's "Showing since" banner. A read filling <paramref name="rowCap"/> (newest first)
    /// reaches only its oldest row, and gets no slack (<see cref="ApplyCappedWindowFloorToBanner"/>). Below the cap the
    /// probed floor stands, null included, with the slack of <see cref="ApplyWindowFloorToBanner"/>. Cap 0 or less: none.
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
    /// #4966: the banner step for a grid whose read is capped at its newest <paramref name="rowCap"/> rows. A read at its cap
    /// (<see cref="CapAwareWindowFloor{T}"/>) is worded from its oldest row with no probe and no slack
    /// (<see cref="ApplyCappedWindowFloorToBanner"/>). Below its cap it is <see cref="RefreshWindowTruncatedBannerAsync"/>,
    /// handed the oldest row shown (<see cref="EarlierOfFloorAndRowShown"/>, #4989). The decision is <see cref="CappedGridBannerAsync{T}"/>.
    /// </summary>
    private async System.Threading.Tasks.Task<WatchVerdict?> RefreshCappedGridBannerAsync<T>(
        QueryWindowRelation relation, TextBlock banner, DateTime startUtc, DateTime endUtc,
        IReadOnlyCollection<T> rows, int rowCap, Func<T, DateTime> rowTimeUtc, DateTime? cappedSourceOldestUtc = null, PerformanceMonitor.Ui.StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null, CancellationToken ct = default)
    {
        WatchVerdict? watched = null;
        await CappedGridBannerAsync(rows, rowCap, rowTimeUtc,
            oldestRowShown => ApplyCappedWindowFloorToBanner(banner, oldestRowShown, startUtc, GetPickerZone()),
            async () => watched = await RefreshWindowTruncatedBannerAsync(relation, banner, startUtc, endUtc, EarliestRowShown(rows, rowTimeUtc), overRows: rows.Count > 0, mine: mine, storedStartRead: storedStartRead, ct: ct),
            cappedSourceOldestUtc);
        return watched;
    }

    /// <summary>
    /// #4966: the decision inside <see cref="RefreshCappedGridBannerAsync{T}"/>. A read at its cap
    /// (<see cref="CapAwareWindowFloor{T}"/>) hands its oldest row to <paramref name="wordFromOldestRow"/> and never calls
    /// <paramref name="probeStep"/>. A read under its cap returns what <paramref name="probeStep"/> returns. internal with the
    /// two ways out passed in so tests can run it without the UserControl.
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
    /// The verdict and banner for one probe result: the 90-minute slack of <see cref="McpQueryTools.IsWindowTruncated"/> (as the
    /// MCP tools use), then the "Showing since" text. A floor at or before the window's start and a null floor (nothing to report
    /// on) both hide the banner, unless <paramref name="watched"/> says the window was not watched (#12948): then its sentence shows.
    /// A window that only started late and was watched to <paramref name="endUtc"/> keeps "Showing since". A capped grid at its cap goes through <see cref="ApplyCappedWindowFloorToBanner"/> instead.
    /// internal so tests can drive it without the UserControl.
    /// </summary>
    internal static bool ApplyWindowFloorToBanner(TextBlock banner, DateTime? floor, DateTime startUtc, TimeZoneInfo zone,
        WatchVerdict? watched = null, DateTime? endUtc = null)
    {
        var truncated = McpQueryTools.IsWindowTruncated(floor, startUtc);
        SetWindowTruncatedBanner(banner, truncated, floor ?? startUtc, zone);
        if (watched?.Sentence is not { } sentence)
        {
            return truncated;
        }

        if (truncated && watched.ToUtc is { } to && to >= endUtc)
        {
            /* #12948: a late start with a hole after it: the start keeps its words and the hole is named too. */
            banner.Text += watched.GapSentence is { } hole ? ". " + hole : "";
        }
        else
        {
            banner.Text = CollectorWords.InWords(sentence); // #12805: a name in words, as in the empty texts
            banner.Visibility = System.Windows.Visibility.Visible;
        }

        banner.TextWrapping = System.Windows.TextWrapping.Wrap;
        return true;
    }

    /// <summary>
    /// #4966: the verdict and banner for a capped read's oldest row (<see cref="CapAwareWindowFloor{T}"/>), with no slack. A grid
    /// that filled its cap dropped rows for certain, so the banner shows whenever its oldest row is later than the window's
    /// start. Worded from that row in <paramref name="zone"/>. internal so tests can drive it without the UserControl.
    /// </summary>
    internal static bool ApplyCappedWindowFloorToBanner(TextBlock banner, DateTime oldestRowShown, DateTime startUtc, TimeZoneInfo zone)
    {
        var truncated = oldestRowShown > startUtc;
        SetWindowTruncatedBanner(banner, truncated, oldestRowShown, zone);
        return truncated;
    }

    /// <summary>
    /// #4231: shows "Showing since &lt;time&gt;" (the words Darling's twin uses). Formats <paramref name="effectiveStart"/> with
    /// DisplayZone.Format in <paramref name="zone"/>, the tab's own display zone (#4766), never the active server's clock, which
    /// follows whichever tab is selected. internal so tests can pin the text without instantiating the UserControl.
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
    /// failure. An exception that leaves it anyway (setup before the reads, axis and plot code after) is returned, so the pass does
    /// not write "Last refresh". A cancellation is logged and returns null. internal so it is tested without a WPF control.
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
    private async System.Threading.Tasks.Task<string?> RefreshCpuAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* #8169: CPU Scheduler is a sub-tab of CPU now; both sub-tabs load when CPU is shown, as in the Viewer. #11847: their reads
               start together, each sub-tab paints when its own reads return. */
            string? cpuFailure = null;
            string? schedulerFailure = null;
            await LoadCpuTabAsync(
                () => ReadOrFailAsync("the CPU utilization", () => Task.Run(() => _dataService.GetCpuUtilizationAsync(_serverId, hoursBack, fromDate, toDate, frame: CpuTimeFrame.Utc))),
                cpu =>
                {
                    if (ReadScope.IsCancelled) return;
                    UpdateCpuChart(cpu.Value ?? [], hoursBack, fromDate, toDate);
                    ShowChartsRead(cpuFailure = cpu.Failure, CpuChart);
                },
                async () => schedulerFailure = await RefreshCpuSchedulerAsync(hoursBack, fromDate, toDate));
            return JoinFailures(cpuFailure, schedulerFailure);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the CPU data", ex);
        }
    }

    /// <summary>Tab 5 — Memory</summary>
    private async System.Threading.Tasks.Task<string?> RefreshMemoryAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* Only the visible sub-tab is read. */
            switch (MemorySubTabControl.SelectedIndex)
            {
                case 0: // Overview — memory stats + trend
                    /* #11847: the three reads start together and each part paints when its reads return. */
                    var overview = new string?[3];
                    await LoadMemoryOverviewAsync(
                        () => ReadOrFailAsync("the memory figures", () => Task.Run(() => _dataService.GetLatestMemoryStatsAsync(_serverId))),
                        () => ReadOrFailAsync("the memory trend", () => Task.Run(() => _dataService.GetMemoryTrendAsync(_serverId, hoursBack, fromDate, toDate))),
                        () => ReadOrFailAsync("the memory grant trend", () => Task.Run(() => _dataService.GetMemoryGrantTrendAsync(_serverId, hoursBack, fromDate, toDate))),
                        memStats =>
                        {
                            if (ReadScope.IsCancelled) return;
                            overview[0] = memStats.Failure;
                            UpdateMemorySummary(memStats.Value);
                            if (memStats.Failure is not null) MemoryCollectedText.Text = memStats.Failure;
                        },
                        (memTrend, memGrantTrend) =>
                        {
                            if (ReadScope.IsCancelled) return;
                            (overview[1], overview[2]) = (memTrend.Failure, memGrantTrend.Failure);
                            UpdateMemoryChart(memTrend.Value, memGrantTrend.Value, hoursBack, fromDate, toDate);
                            /* The grant line alone still stands on the chart, so the failure of the others goes to the card. */
                            var grantsAlone = memTrend.Failure is not null && memGrantTrend.Value is { Count: > 0 };
                            var note = grantsAlone ? memTrend.Failure : memGrantTrend.Failure;
                            ShowChartsRead(grantsAlone ? null : memTrend.Failure, MemoryChart);
                            SetCardNote(MemoryChart, note, note);
                        });
                    return JoinFailures(overview);
                case MemoryClerksSubTabIndex:
                    var clerksPick = _memoryClerksPickerGen;
                    var (clerkTypes, clerksFailure) = await ReadOrFailAsync("the memory clerk types",
                        () => Task.Run(() => _dataService.GetDistinctMemoryClerkTypesForPickerAsync(_serverId, hoursBack, fromDate, toDate)));
                    if (ReadScope.IsCancelled) return null;
                    if (clerkTypes is null)
                    {
                        if (clerksPick == _memoryClerksPickerGen)
                        {
                            _memoryClerksPickerGen++;
                            EmptyMemoryClerks(clerksFailure!);
                        }

                        return clerksFailure;
                    }

                    PopulateMemoryClerkPicker(clerkTypes);
                    return await UpdateMemoryClerksChartFromPickerAsync();
                case 2: // Memory Grants
                    var (grantChart, grantsFailure) = await ReadOrFailAsync("the memory grants",
                        () => Task.Run(() => _dataService.GetMemoryGrantChartDataAsync(_serverId, hoursBack, fromDate, toDate)));
                    if (ReadScope.IsCancelled) return null;
                    UpdateMemoryGrantCharts(grantChart ?? [], hoursBack, fromDate, toDate);
                    ShowChartsRead(grantsFailure, MemoryGrantSizingChart, MemoryGrantActivityChart);
                    return grantsFailure;
                case 3: // Memory Pressure Events
                    var (pressureEvents, pressureFailure) = await ReadOrFailAsync("the memory pressure events",
                        () => Task.Run(() => _dataService.GetMemoryPressureEventsAsync(_serverId, hoursBack, fromDate, toDate)));
                    if (ReadScope.IsCancelled) return null;
                    if (pressureEvents is null)
                    {
                        EmptyMemoryPressureEvents(pressureFailure!, hoursBack, fromDate, toDate);
                        return pressureFailure;
                    }

                    UpdateMemoryPressureEventsChart(pressureEvents, hoursBack, fromDate, toDate);
                    /* #4966: where the stored events start, over the SAME UTC window the chart read. */
                    await ShowPanelNoteAsync(MemoryPressureEventsNoDataMessage, MemoryPressureEventsWindowTruncatedBanner,
                        () => RefreshMemoryPressureEventsBannerAsync(pressureEvents.Count(e => e.MemoryIndicatorsProcess >= 2 || e.MemoryIndicatorsSystem >= 2), hoursBack, fromDate, toDate));
                    break;
                case 4: // Plan Cache (#8169: under Memory, as in the Viewer)
                    return await RefreshPlanCacheAsync(hoursBack, fromDate, toDate);
                case 5: // Resource Semaphore
                    return await LoadResourceSemaphoreAsync(hoursBack, fromDate, toDate);
            }

            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the memory data", ex);
        }
    }

    /// <summary>Tab 6 — File I/O</summary>
    private async System.Threading.Tasks.Task<string?> RefreshFileIoAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var fileIoTrendTask = Helpers.MethodProfiler.TimeAsync("FileIo.LatencyTrend", () => ReadOrFailAsync("the file I/O latency", () => Task.Run(() => _dataService.GetFileIoLatencyTrendAsync(_serverId, hoursBack, fromDate, toDate, databaseNames: SelectedDatabaseFilter))));
            var fileIoThroughputTask = Helpers.MethodProfiler.TimeAsync("FileIo.ThroughputTrend", () => ReadOrFailAsync("the file I/O throughput", () => Task.Run(() => _dataService.GetFileIoThroughputTrendAsync(_serverId, hoursBack, fromDate, toDate, databaseNames: SelectedDatabaseFilter))));

            await System.Threading.Tasks.Task.WhenAll(fileIoTrendTask, fileIoThroughputTask);

            if (ReadScope.IsCancelled) return null;

            var (latency, latencyFailure) = fileIoTrendTask.Result;
            var (throughput, throughputFailure) = fileIoThroughputTask.Result;
            UpdateFileIoCharts(latency ?? [], hoursBack, fromDate, toDate);
            UpdateFileIoThroughputCharts(throughput ?? [], hoursBack, fromDate, toDate);
            /* #9099: a SQL Server older than the supported floor does not run file_io_stats, so the empty charts say why. */
            ShowEngineGap(FileIoNoDataMessage, "file_io_stats", latency?.Count ?? 0, engineAxisOnly: true);
            ShowEngineGap(FileIoThroughputNoDataMessage, "file_io_stats", throughput?.Count ?? 0, engineAxisOnly: true);
            ShowChartsRead(FileIoNoDataMessage.Visibility == System.Windows.Visibility.Visible ? null : latencyFailure, FileIoReadChart, FileIoWriteChart);
            ShowChartsRead(FileIoThroughputNoDataMessage.Visibility == System.Windows.Visibility.Visible ? null : throughputFailure, FileIoReadThroughputChart, FileIoWriteThroughputChart);
            SilenceChartsUnder(FileIoNoDataMessage, FileIoReadChart, FileIoWriteChart);
            SilenceChartsUnder(FileIoThroughputNoDataMessage, FileIoReadThroughputChart, FileIoWriteThroughputChart);
            return JoinFailures(latencyFailure, throughputFailure);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the file I/O data", ex);
        }
    }

    /// <summary>Tab 7 — TempDB</summary>
    private async System.Threading.Tasks.Task<string?> RefreshTempDbAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var tempDbTask = Helpers.MethodProfiler.TimeAsync("TempDb.Trend", () => ReadOrFailAsync("the tempdb usage", () => Task.Run(() => _dataService.GetTempDbTrendAsync(_serverId, hoursBack, fromDate, toDate))));
            var tempDbFileIoTask = Helpers.MethodProfiler.TimeAsync("TempDb.FileIoTrend", () => ReadOrFailAsync("the tempdb file latency", () => Task.Run(() => _dataService.GetTempDbFileIoTrendAsync(_serverId, hoursBack, fromDate, toDate))));
            /* #8881: who holds the oldest open tempdb log transaction as of the chart's newest collection. */
            string? holderFailure = null;
            var tempDbHolderTask = TempDbLogHolderLine.CaptionOrUnreadAsync(
                Helpers.MethodProfiler.TimeAsync("TempDb.LogHolder", () => Task.Run(() => _dataService.GetNewestTempDbLogHolderAsync(_serverId, hoursBack, fromDate, toDate))),
                ex => holderFailure = LogReadFailure("the tempdb log holder", ex),
                ReadScope.Current);

            await System.Threading.Tasks.Task.WhenAll(tempDbTask, tempDbFileIoTask, tempDbHolderTask);

            if (ReadScope.IsCancelled) return null;

            var (usage, usageFailure) = tempDbTask.Result;
            var (tempDbLatency, tempDbLatencyFailure) = tempDbFileIoTask.Result;
            UpdateTempDbChart(usage ?? [], hoursBack, fromDate, toDate);
            SetCardNote(TempDbChart, tempDbHolderTask.Result.Short, tempDbHolderTask.Result.Full);
            UpdateTempDbSizeChart(usage ?? [], hoursBack, fromDate, toDate);
            UpdateTempDbFileIoChart(tempDbLatency ?? [], hoursBack, fromDate, toDate);
            (TempDbFileIoNoDataMessage.Text, TempDbFileIoNoDataMessage.Visibility) =
                TempDbFileIoGapState(_server.DisplayName, _isAzureSqlDatabase, tempDbLatency?.Count ?? 0);
            ShowChartsRead(usageFailure, TempDbChart, TempDbSizeChart);
            ShowChartsRead(TempDbFileIoNoDataMessage.Visibility == System.Windows.Visibility.Visible ? null : tempDbLatencyFailure, TempDbFileIoChart);
            /* The outcome note explains a range with no rows. A failed read (any count above 0) does not know that there are none. */
            await ShowTempDbOutcomeAsync(usage?.Count ?? 1, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate));
            SilenceChartsUnder(TempDbNoDataMessage, TempDbChart);
            SilenceChartsUnder(TempDbFileIoNoDataMessage, TempDbFileIoChart);
            return JoinFailures(usageFailure, tempDbLatencyFailure, holderFailure);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the tempdb data", ex);
        }
    }

    /// <summary>Tab 8 — Blocking. Returns the read that failed, worded for the status line, otherwise null (#13806).</summary>
    private async System.Threading.Tasks.Task<string?> RefreshBlockingAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        PerformanceMonitor.Ui.StripGridReads.Ticket? mine = null;
        string? failure = null;
        var subTab = BlockingSubTabControl.SelectedIndex;
        try
        {
            /* Only the visible sub-tab is read, then the alert counts. */
            switch (subTab)
            {
                case 0: // Trends — 3 trend charts
                    string? lockWaitFailed = null, blockingFailed = null, deadlockFailed = null;
                    var lwt = Helpers.MethodProfiler.TimeAsync("Locking.LockWaitTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLockWaitTrendAsync(_serverId, hoursBack, fromDate, toDate), failed: ex => lockWaitFailed = ReadFailedText("the lock wait trend", ex))));
                    var bt = Helpers.MethodProfiler.TimeAsync("Locking.BlockingTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetBlockingTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => blockingFailed = ReadFailedText("the blocking trend", ex))));
                    var dt = Helpers.MethodProfiler.TimeAsync("Locking.DeadlockTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetDeadlockTrendAsync(_serverId, hoursBack, fromDate, toDate), failed: ex => deadlockFailed = ReadFailedText("the deadlock trend", ex))));
                    await System.Threading.Tasks.Task.WhenAll(lwt, bt, dt);
                    var (blockingRows, deadlockRows) = (bt.Result ?? [], dt.Result ?? []);
                    var (blockingSpans, deadlockSpans) = await UnwatchedSpansAsync([.. blockingRows.Select(b => b.Source)], deadlockRows.Count > 0, hoursBack, fromDate, toDate);
                    UpdateLockWaitTrendChart(lwt.Result ?? [], hoursBack, fromDate, toDate);
                    UpdateBlockingTrendChart(blockingRows, hoursBack, fromDate, toDate, blockingSpans);
                    UpdateDeadlockTrendChart(deadlockRows, hoursBack, fromDate, toDate, deadlockSpans);
                    failure = lockWaitFailed ?? blockingFailed ?? deadlockFailed;
                    /* Said before the notes, whose reads can fail too, and again after them, which can redraw the empty look. */
                    void TrendsFailed()
                    {
                        ShowChartFailure(LockWaitTrendChart, lockWaitFailed);
                        ShowChartFailure(BlockingTrendChart, blockingFailed);
                        ShowChartFailure(DeadlockTrendChart, deadlockFailed);
                    }

                    TrendsFailed();
                    ApplyScopeNote(BlockingTrendsNoteText, chartsDeadlocks: true);
                    try { await RefreshBlockingTrendsBannersAsync(lwt.Result ?? [], bt.Result ?? [], dt.Result ?? [], hoursBack, fromDate, toDate, SelectedDatabaseFilter); }
                    finally { TrendsFailed(); }
                    break;
                case 1: // Current Waits — 2 charts
                    string? waitsFailed = null, blockedFailed = null;
                    var cwd = Helpers.MethodProfiler.TimeAsync("Locking.WaitingTaskTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetWaitingTaskTrendAsync(_serverId, hoursBack, fromDate, toDate), failed: ex => waitsFailed = ReadFailedText("the waiting task durations", ex))));
                    var cwb = Helpers.MethodProfiler.TimeAsync("Locking.BlockedSessionTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetBlockedSessionTrendAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => blockedFailed = ReadFailedText("the blocked session counts", ex))));
                    await System.Threading.Tasks.Task.WhenAll(cwd, cwb);
                    UpdateCurrentWaitsDurationChart(cwd.Result ?? [], hoursBack, fromDate, toDate);
                    UpdateCurrentWaitsBlockedChart(cwb.Result ?? [], hoursBack, fromDate, toDate);
                    failure = waitsFailed ?? blockedFailed;
                    void WaitsFailed()
                    {
                        ShowChartFailure(CurrentWaitsDurationChart, waitsFailed);
                        ShowChartFailure(CurrentWaitsBlockedChart, blockedFailed);
                    }

                    WaitsFailed();
                    {
                        /* Where the stored waiting-task rows start, over the SAME UTC window both charts read
                           (GetWaitingTaskTrendAsync and GetBlockedSessionTrendAsync both take it from GetTimeRange). */
                        var (windowStart5, windowEnd5) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                        try { await RefreshCurrentWaitsBannerAsync(cwd.Result?.Count ?? 0, cwb.Result?.Count ?? 0, windowStart5, windowEnd5); }
                        finally { WaitsFailed(); }
                    }
                    break;
                case BlockedProcessReportsSubTabIndex: // Blocked Process Reports
                    var blockedMine = BeginLoad(_blockedProcessReads, hoursBack, fromDate, toDate);
                    mine = blockedMine;
                    var bprRead = await StripReadAsync("BlockedProcess", fromDate, () => Task.Run(() => _dataService.ReadRecentBlockedProcessReportsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter)));
                    var bpr = bprRead.Rows;
                    /* Where the stored blocked-process coverage starts (#4966), over the SAME UTC window the grid read
                       resolves from GetTimeRange. */
                    var (windowStart6, windowEnd6) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                    var blockedText = await BlockedProcessGridTextAsync(bpr.Count, (windowStart6, windowEnd6), blockedMine);
                    if (blockedMine.TakeGrid())
                    using (Helpers.MethodProfiler.StartTiming("Locking.BindBlockedGrid"))
                    {
                        EndBlockingFailure(subTab, bpr.Count, blockedText);
                        _blockedProcessFilterMgr!.UpdateData(bpr);
                    }
                    ApplyScopeNote(BlockedProcessReportNoteText, chartsDeadlocks: false);
                    var blockedStart = ReadStoredStartAsync(QueryWindowRelation.BlockedProcessReports, windowStart6, windowEnd6);
                    if (blockedMine.IsNewest)
                    {
                        await RefreshCappedGridBannerAsync(QueryWindowRelation.BlockedProcessReports, BlockedProcessReportsWindowTruncatedBanner, windowStart6, windowEnd6, bpr, LocalDataService.BlockedProcessReportGridCap, BlockedProcessRowTimeUtc, bprRead.CappedSourceStartUtc, mine: blockedMine, storedStartRead: blockedStart);
                    }
                    failure = await LoadBlockingSlicerAsync(blockedMine, blockedStart);
                    break;
                case DeadlocksSubTabIndex: // Deadlocks
                    var deadlockMine = BeginLoad(_deadlockReads, hoursBack, fromDate, toDate);
                    mine = deadlockMine;
                    var dlr = await StripReadAsync("Deadlock", fromDate, () => Task.Run(() => _dataService.GetRecentDeadlocksAsync(_serverId, hoursBack, fromDate, toDate)));
                    var (dlrDetails, deadlockOwnText) = await ParseDeadlocksOffUiThreadAsync(dlr);
                    /* Where the stored deadlock coverage starts (#4966), over the SAME UTC window the grid read
                       resolves from GetTimeRange. */
                    var (windowStart7, windowEnd7) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                    var deadlockText = await WatchedGridTextAsync(deadlockMine, "deadlocks", dlr.Count, deadlockOwnText, (windowStart7, windowEnd7));
                    if (deadlockMine.TakeGrid())
                    using (Helpers.MethodProfiler.StartTiming("Locking.BindDeadlockGrid"))
                    {
                        EndBlockingFailure(subTab, dlrDetails.Count, deadlockText);
                        _deadlockFilterMgr!.UpdateData(dlrDetails);
                    }
                    ApplyScopeNote(DeadlockNoteText, chartsDeadlocks: false);
                    var deadlocksStart = ReadStoredStartAsync(QueryWindowRelation.Deadlocks, windowStart7, windowEnd7);
                    if (deadlockMine.IsNewest)
                    {
                        await RefreshCappedGridBannerAsync(QueryWindowRelation.Deadlocks, DeadlocksWindowTruncatedBanner, windowStart7, windowEnd7, dlr, LocalDataService.DeadlockGridCap, DeadlockRowTimeUtc, mine: deadlockMine, storedStartRead: deadlocksStart);
                    }
                    failure = await LoadDeadlockSlicerAsync(deadlockMine, deadlocksStart);
                    break;
                case 4: // Blocking Stats — blocking + deadlock severity (4 charts + summary strip)
                    string? durationsFailed = null, countsFailed = null, severityFailed = null;
                    var bdsStats = Helpers.MethodProfiler.TimeAsync("Locking.BlockingDurationStats", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetBlockingDurationStatsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter), failed: ex => durationsFailed = ReadFailedText("the blocking durations", ex))));
                    var bdsCount = Helpers.MethodProfiler.TimeAsync("Locking.DeadlockTrend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetDeadlockTrendAsync(_serverId, hoursBack, fromDate, toDate), failed: ex => countsFailed = ReadFailedText("the deadlock count", ex))));
                    var bdsSeverity = Helpers.MethodProfiler.TimeAsync("Locking.DeadlockSeverityStats", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetDeadlockSeverityStatsAsync(_serverId, hoursBack, fromDate, toDate), failed: ex => severityFailed = ReadFailedText("the deadlock wait times", ex))));
                    await System.Threading.Tasks.Task.WhenAll(bdsStats, bdsCount, bdsSeverity);
                    var (durations, severity, counts) = (bdsStats.Result ?? [], bdsSeverity.Result ?? [], bdsCount.Result ?? []);
                    var (durationSpans, severitySpans) = await UnwatchedSpansAsync([.. durations.Select(b => b.Source)], severity.Count > 0, hoursBack, fromDate, toDate);
                    UpdateBlockingDurationChart(durations, hoursBack, fromDate, toDate, durationSpans);
                    UpdateBlockingTotalDurationChart(durations, hoursBack, fromDate, toDate, durationSpans);
                    UpdateDeadlockWaitChart(severity, hoursBack, fromDate, toDate, severitySpans);
                    UpdateDeadlockTotalWaitChart(severity, hoursBack, fromDate, toDate, severitySpans);
                    UpdateBlockingStatsSummary(durations, counts, severity);
                    failure = durationsFailed ?? severityFailed ?? countsFailed;
                    void StatsFailed()
                    {
                        ShowChartFailure(BlockingDurationChart, durationsFailed);
                        ShowChartFailure(BlockingTotalDurationChart, durationsFailed);
                        ShowChartFailure(DeadlockWaitChart, severityFailed);
                        ShowChartFailure(DeadlockTotalWaitChart, severityFailed);
                        if (bdsStats.Result is null) BlockingStatsEventCountText.Text = "--";
                        if (bdsCount.Result is null) BlockingStatsDeadlockCountText.Text = "--";
                        if (bdsSeverity.Result is null) BlockingStatsDeadlockVictimsText.Text = BlockingStatsDeadlockWaitText.Text = "--";
                    }

                    StatsFailed();
                    ApplyScopeNote(BlockingStatsNoteText, chartsDeadlocks: true);
                    try { await RefreshBlockingStatsBannersAsync(durations, severity, counts.Sum(d => (long)d.Count), hoursBack, fromDate, toDate, SelectedDatabaseFilter); }
                    finally { StatsFailed(); }
                    break;
            }
            /* Always keep alert badge current when Blocking tab is visible */
            await RefreshAlertCountsAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            var later = mine is null ? FailBlockingCharts(subTab, ex) : FailBlockingLoad(subTab, mine, ex);
            failure ??= later;
        }

        return failure ?? StandingBlockingFailure(subTab);
    }

    // ── Blocking Slicer ──

    private string _blockingSlicerMetric = "Events";
    private List<TimeSliceBucket>? _blockingSlicerData;

    /// <summary>Returns the failed read of the strip, worded for the status line, otherwise null.</summary>
    private async System.Threading.Tasks.Task<string?> LoadBlockingSlicerAsync(PerformanceMonitor.Ui.StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null)
    {
        if (mine is { OwnsStrip: false }) return null;
        var load = BeginStripLoad(BlockingSlicer);
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var data = await StripReadAsync("BlockingSlicer", fromDate, () => Task.Run(() => _dataService.GetBlockingSlicerDataAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter)));
            if (mine is { OwnsStrip: false }) return null;
            var runs = await EventStripRunsAsync(PerformanceMonitor.Ui.EventSeries.BlockingCollectors(data.Exists(b => b.FromSnapshots)), hoursBack, fromDate, toDate, data.Count);
            var storedStart = await StripStoredStartAsync(storedStartRead, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate).Item1);
            if (mine is { OwnsStrip: false }) return null; // #13019: a newer load owns the strip
            _blockingSlicerData = data;
            _blockingSlicerMetric = "Events";
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
            {
                var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                var outranks = NothingNote ?? await BlockedProcessRefusalAsync(_dataService, _serverId, _server.DisplayName, windowStart, windowEnd);
                await ShowEmptyStripWatchedAsync(BlockingSlicer, load, BlockedProcessReportsWindowTruncatedBanner, NoBlockedProcessReportsText, outranks,
                    () => JudgeRelationForBannerAsync(QueryWindowRelation.BlockedProcessReports, windowStart, windowEnd, overRows: false),
                    () => LossSentenceAsync("blocked_process_report", NoBlockedProcessReportsText, windowStart, windowEnd),
                    said => ReportsOffTextAsync(_dataService, _serverId, _server.DisplayName, said, windowStart, windowEnd, _isCloudSql));
                if (!ReadScope.IsCancelled) mine?.TakeStrip(); // after the wait, in which the earlier strip is still up
            }
            else
            {
                mine?.TakeStrip();
                BlockingSlicer.LoadData(data, "Blocking Events", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd), runs, storedStart);
            }

            if (mine?.GridNeedsWholeRange(BlockingSlicer.IsNarrowed) == true)
                OnBlockingSlicerChanged(BlockingSlicer, WholeRange(hoursBack, fromDate, toDate));
            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return FailBlockingStrip(BlockedProcessReportsSubTabIndex, mine, ex);
        }
    }

    // ── Deadlock Slicer ──

    /// <summary>Returns the failed read of the strip, worded for the status line, otherwise null.</summary>
    private async System.Threading.Tasks.Task<string?> LoadDeadlockSlicerAsync(PerformanceMonitor.Ui.StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null)
    {
        if (mine is { OwnsStrip: false }) return null;
        var load = BeginStripLoad(DeadlockSlicer);
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var data = await StripReadAsync("DeadlockSlicer", fromDate, () => Task.Run(() => _dataService.GetDeadlockSlicerDataAsync(_serverId, hoursBack, fromDate, toDate)));
            if (mine is { OwnsStrip: false }) return null;
            var runs = await EventStripRunsAsync(["deadlocks"], hoursBack, fromDate, toDate, data.Count);
            var storedStart = await StripStoredStartAsync(storedStartRead, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate).Item1);
            if (mine is { OwnsStrip: false }) return null; // #13019: a newer load owns the strip
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
            {
                var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                await ShowEmptyStripWatchedAsync(DeadlockSlicer, load, DeadlocksWindowTruncatedBanner, NoDeadlocksText, NothingNote,
                    () => JudgeRelationForBannerAsync(QueryWindowRelation.Deadlocks, windowStart, windowEnd, overRows: false),
                    () => LossSentenceAsync("deadlocks", NoDeadlocksText, windowStart, windowEnd));
                if (!ReadScope.IsCancelled) mine?.TakeStrip(); // after the wait, in which the earlier strip is still up
            }
            else
            {
                mine?.TakeStrip();
                DeadlockSlicer.LoadData(data, PerformanceMonitor.Common.DeadlockScopeNote.StripLabel(SelectedDatabaseFilter is not null), slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd), runs, storedStart);
            }

            if (mine?.GridNeedsWholeRange(DeadlockSlicer.IsNarrowed) == true)
                OnDeadlockSlicerChanged(DeadlockSlicer, WholeRange(hoursBack, fromDate, toDate));
            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return FailBlockingStrip(DeadlocksSubTabIndex, mine, ex);
        }
    }

    /// <summary>Tab 9 — Perfmon</summary>
    private async System.Threading.Tasks.Task<string?> RefreshPerfmonAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        /* The old note names another read's range, also when this list read fails (#13813). A chart read still running is of that range too. */
        _perfmonPickerGen++;
        ShowNoLineNote(PerfmonNoteText, PickerLimits.NoCounterValueLead, []);
        var gen = _perfmonPickerGen;
        try
        {
            var perfmonCountersTask = Task.Run(() => _dataService.GetDistinctPerfmonCountersForPickerAsync(_serverId, hoursBack, fromDate, toDate));
            await perfmonCountersTask;
            PopulatePerfmonPicker(perfmonCountersTask.Result);
            return await UpdatePerfmonChartFromPickerAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            /* A pick made while the counter list was read owns the chart. */
            return gen == _perfmonPickerGen ? FailPerfmonChart("the Perfmon counters", ex) : _perfmonReadFailure;
        }
    }

    /// <summary>Tab 10 — Running Jobs</summary>
    private async System.Threading.Tasks.Task<string?> RefreshRunningJobsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            /* Not through SafeQueryAsync: this read says why it failed, with its own words, and keeps the empty text for later. */
            LocalDataService.RunningJobsRead read;
            try
            {
                /* #11264: a read that waits behind a store write says so at once, in the empty grid's place, rather than showing nothing
                   until the hold ends. ShowEngineGap puts the tab's own words back (the Tag holds them) when the read answers. */
                read = await Task.Run(() => _dataService.ReadRunningJobsAsync(_serverId, onStoreBusy: () => Dispatcher.BeginInvoke(() =>
                {
                    if (RunningJobsGrid.Items.Count > 0) return; /* rows from an earlier load stay on screen */
                    RunningJobsNoDataMessage.Tag ??= RunningJobsNoDataMessage.Text;
                    PerformanceMonitor.Ui.EmptyState.SetMessage(RunningJobsNoDataMessage, "Waiting for a store write to finish. The running jobs show when it ends.");
                    RunningJobsNoDataMessage.Visibility = System.Windows.Visibility.Visible;
                })));
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled) /* #11933: a superseded pass's interrupted read is not a failed read */
            {
                var failure = LogReadFailure("the running jobs", ex);
                _runningJobsFilterMgr!.UpdateData(new List<RunningJobRow>());
                RunningJobsNoDataMessage.Tag ??= RunningJobsNoDataMessage.Text; /* the words kept for when the read works again */
                PerformanceMonitor.Ui.EmptyState.SetMessage(RunningJobsNoDataMessage, failure);
                RunningJobsNoDataMessage.Visibility = System.Windows.Visibility.Visible;
                return failure;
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

            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the notes of the running jobs", ex);
        }
    }

    /// <summary>
    /// The Running Jobs empty text when the collector has not collected within its freshness bound: the last good collection, worded
    /// the way the tab words its other times (#8307: the Collection Health format on the tab's server clock), in place of the jobs.
    /// </summary>
    internal void ShowRunningJobsNotCurrent(DateTime lastGoodCollectionUtc)
    {
        PerformanceMonitor.Ui.EmptyState.SetMessage(RunningJobsNoDataMessage, RunningJobsCurrency.NotCurrentNote(lastGoodCollectionUtc, utc => CollectionHealthTime.Format(utc, _serverClock)));
        RunningJobsNoDataMessage.Visibility = System.Windows.Visibility.Visible;
    }

    /// <summary>The Configuration Audit grid, with its one sentence when the audit has no row.</summary>
    internal void ShowConfigAudit(List<ConfigAuditGridRow> rows)
    {
        _configAuditFilterMgr!.UpdateData(rows);
        ShowEngineGap(ConfigAuditNoDataMessage, "server_config", rows.Count);
    }

    /// <summary>Tab 11 — Configuration</summary>
    private async System.Threading.Tasks.Task<string?> RefreshConfigurationAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var failed = new TabReadFailures();
            var serverConfigTask = Helpers.MethodProfiler.TimeAsync("Config.ServerConfig", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestServerConfigAsync(_serverId), failed: failed.Of("the server configuration"))));
            var databaseConfigTask = Helpers.MethodProfiler.TimeAsync("Config.DatabaseConfig", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestDatabaseConfigAsync(_serverId, SelectedDatabaseFilter), failed: failed.Of("the database configuration"))));
            var databaseScopedConfigTask = Helpers.MethodProfiler.TimeAsync("Config.DatabaseScopedConfig", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestDatabaseScopedConfigAsync(_serverId, SelectedDatabaseFilter), failed: failed.Of("the database scoped configuration"))));
            var queryStoreHealthTask = Helpers.MethodProfiler.TimeAsync("Config.QueryStoreHealth", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestQueryStoreHealthAsync(_serverId, SelectedDatabaseFilter), failed: failed.Of("Query Store health"))));
            var automaticTuningTask = Helpers.MethodProfiler.TimeAsync("Config.AutomaticTuning", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestAutomaticTuningAsync(_serverId, SelectedDatabaseFilter), failed: failed.Of("automatic tuning"))));
            var traceFlagsTask = Helpers.MethodProfiler.TimeAsync("Config.TraceFlags", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetLatestTraceFlagsAsync(_serverId), failed: failed.Of("trace flags"))));

            var configAuditTask = Task.Run(() => SafeQueryAsync(() => ConfigAuditRows.ReadAsync(_configAuditAnalysis, _dataService, _serverId, _server.DisplayName), failed: failed.Of("the configuration audit")));

            await System.Threading.Tasks.Task.WhenAll(serverConfigTask, databaseConfigTask, databaseScopedConfigTask, queryStoreHealthTask, automaticTuningTask, traceFlagsTask, configAuditTask);

            _serverConfigFilterMgr!.UpdateData(serverConfigTask.Result ?? []);
            ShowEngineGap(ServerConfigNoDataMessage, "server_config", serverConfigTask.Result?.Count ?? 0);
            _databaseConfigFilterMgr!.UpdateData(databaseConfigTask.Result ?? []);
            _dbScopedConfigFilterMgr!.UpdateData(databaseScopedConfigTask.Result ?? []);
            /* #8576: each Query Store row says how old it is once it is older than its collector's cadence. */
            var healthInterval = _queryStoreHealthSchedule()?.FrequencyMinutes is int healthMinutes and > 0
                ? healthMinutes
                : PerformanceMonitor.Collectors.CollectorScheduleDefaults.All["query_store_health"].FrequencyMinutes;
            foreach (var healthRow in queryStoreHealthTask.Result ?? [])
            {
                healthRow.CollectorIntervalMinutes = healthInterval;
            }

            _queryStoreHealthFilterMgr!.UpdateData(queryStoreHealthTask.Result ?? []);
            ShowEngineGap(DatabaseConfigNoDataMessage, "database_config", databaseConfigTask.Result?.Count ?? 0);
            ShowEngineGap(DatabaseScopedConfigNoDataMessage, "database_scoped_config", databaseScopedConfigTask.Result?.Count ?? 0);
            ShowEngineGap(QueryStoreHealthNoDataMessage, "query_store_health", queryStoreHealthTask.Result?.Count ?? 0);
            _automaticTuningFilterMgr!.UpdateData(automaticTuningTask.Result ?? []);
            ShowGridReadFailure(AutomaticTuningGrid, automaticTuningTask.Result?.Count, failed.Text("automatic tuning"));
            _traceFlagsFilterMgr!.UpdateData(traceFlagsTask.Result ?? []);
            ShowConfigAudit(configAuditTask.Result ?? []);
            ShowEngineGap(TraceFlagsNoDataMessage, "trace_flags", traceFlagsTask.Result?.Count ?? 0, keepsOwnEmptyText: true);
            /* #13508: after the gap notes, which speak for a read that answered. */
            if (serverConfigTask.Result is null) ShowPanelReadFailed(ServerConfigNoDataMessage, "server_config", "the server configuration", failed.Error("the server configuration"));
            if (databaseConfigTask.Result is null) ShowPanelReadFailed(DatabaseConfigNoDataMessage, "database_config", "the database configuration", failed.Error("the database configuration"));
            if (databaseScopedConfigTask.Result is null) ShowPanelReadFailed(DatabaseScopedConfigNoDataMessage, "database_scoped_config", "the database scoped configuration", failed.Error("the database scoped configuration"));
            if (queryStoreHealthTask.Result is null) ShowPanelReadFailed(QueryStoreHealthNoDataMessage, "query_store_health", "Query Store health", failed.Error("Query Store health"));
            if (traceFlagsTask.Result is null) ShowPanelReadFailed(TraceFlagsNoDataMessage, "trace_flags", "trace flags", failed.Error("trace flags"));
            if (configAuditTask.Result is null) ShowPanelReadFailed(ConfigAuditNoDataMessage, "server_config", "the configuration audit", failed.Error("the configuration audit"));
            return failed.First;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the configuration", ex);
        }
    }

    /// <summary>Tab 12 — Daily Summary (Performance Calendar month heatmap).</summary>
    private async System.Threading.Tasks.Task<string?> RefreshDailySummaryAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        return await LoadCalendarMonthAsync(DailyCalendar.DisplayMonth);
    }

    /// <summary>Tab 17 — Collection Health</summary>
    private async System.Threading.Tasks.Task<string?> RefreshCollectionHealthAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, CancellationToken ct = default)
    {
        var failed = new TabReadFailures();
        try
        {
            /* A failed health read empties the grid, and the Sweep Pressure sub-tab must not read that as "no rows". */
            var healthReadFailed = false;
            var collectionHealthTask = Helpers.MethodProfiler.TimeAsync("CollectionHealth.Health", readLogsOwnCancellation: true, operation: () => Task.Run(() => SafeQueryAsync(async () =>
            {
                try { return await _dataService.GetCollectionHealthAsync(_serverId, allowMemo: true, memoLifetime: TimeSpan.FromSeconds(App.AutoRefreshIntervalSeconds), cancellationToken: ct); }
                catch { healthReadFailed = true; throw; }
            }, failed.Of("collection health"), ct)));
            var collectionLogTask = Helpers.MethodProfiler.TimeAsync("CollectionHealth.Log", readLogsOwnCancellation: true, operation: () => Task.Run(() => SafeQueryAsync(() => _dataService.GetRecentCollectionLogAsync(_serverId, hoursBack, fromDate, toDate, cancellationToken: ct), failed.Of("the collection log"), ct)));
            /* #4989: the Duration Trends chart reads its own buckets over the whole range, beside the grid's read. The grid's
               page is the newest CollectionLogGridCap runs, a sliver of a long range, so the chart is not fed from it. */
            var collectorDurationTask = Helpers.MethodProfiler.TimeAsync("CollectionHealth.DurationTrends", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetCollectorDurationTrendAsync(_serverId, hoursBack, fromDate, toDate, cancellationToken: ct), failed.Of("collector durations"), ct)));

            /* #5643: the late cycles of the last 24 h, beside the grids' reads and independent of the range picker. A failed read
               leaves the line saying nothing is known rather than the all-clear. */
            var skippedCyclesTask = Task.Run(async () =>
            {
                try { return (SkippedCycleSummary?)await _dataService.GetSkippedCycleSummaryAsync(_serverId, cancellationToken: ct); }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex) when (!ReadScope.IsCancelled)
                {
                    AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] GetSkippedCycleSummaryAsync failed: {ex.Message}");
                    failed.Of("skipped cycles")(ex);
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
            var healthRows = collectionHealthTask.Result ?? [];
            var logRows = collectionLogTask.Result ?? [];
            /* #13491: not after a failed health read, which would call every run-time collector missing. */
            if (!healthReadFailed) await AddMissedRunTimeRowsAsync(healthRows, ct);
            foreach (var row in healthRows) row.Clock = tabClock;
            ApplyEngineGate(healthRows, _server.DisplayName, _engineEdition, _awsRdsKind, _sqlMajorVersion);
            healthRows.RemoveAll(row => row.NoRunInWindow && row.EngineGated);
            foreach (var row in logRows) row.Clock = tabClock;

            SkippedCyclesSummary.Text = (await skippedCyclesTask)?.SummaryLine(tabClock) ?? "Skipped cycles in 24 h: could not be read";
            /* #8101: one connection failure that reached several collectors in one cycle is worded once above the grid, in the
               rows' own zone, rather than left as one ERROR on each of their rows with nothing to join them. */
            var connectionFailureLine = CollectionConnectionFailures.SummaryLine(
                healthRows.Select(row => new CollectorErrorSample(row.CollectorName, row.LastErrorTime, row.LastError, row.ErrorCount)),
                utc => CollectionHealthTime.Format(utc, tabClock));
            ConnectionFailureSummary.Text = connectionFailureLine ?? string.Empty;
            ConnectionFailureSummary.Visibility = connectionFailureLine is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
            _collectionHealthFilterMgr!.UpdateData(healthRows);
            ShowGridReadFailure(CollectionHealthGrid, collectionHealthTask.Result?.Count, failed.Text("collection health"));
            /* #12805: Recovered and Read source are hidden while no row fills them, as the web's hideWhenEmpty columns are. */
            CollectorRecoveredColumn.Visibility = healthRows.Any(row => !string.IsNullOrEmpty(row.RecoveredNote)) ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
            CollectorReadSourceColumn.Visibility = healthRows.Any(row => !string.IsNullOrEmpty(row.ReadSource)) ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
            _collectionLogFilterMgr!.UpdateData(logRows);
            ShowGridReadFailure(CollectionLogGrid, collectionLogTask.Result?.Count, failed.Text("the collection log"));
            ShowSweepPressure(healthRows, healthReadFailed, failed.Text("collection health"));
            ShowAlertingReads(AlertReadFailureCounter.Shared.ReadFor(_serverId.ToString()), tabClock);
            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(CollectorDurationChart, null);
            UpdateCollectorDurationChart(collectorDurationTask.Result ?? [], hoursBack, fromDate, toDate);
            if (collectorDurationTask.Result is null) PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(CollectorDurationChart, failed.Text("collector durations"));
            /* #4989: the grid reads only the newest CollectionLogGridCap runs, so its notice goes through the cap-aware step. */
            var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
            await RefreshCappedGridBannerAsync(QueryWindowRelation.CollectionLog, CollectionLogWindowTruncatedBanner, windowStart, windowEnd, logRows, LocalDataService.CollectionLogGridCap, row => row.CollectionTime, ct: ct);

            await ShowCollectorRunTimesAsync(healthRows, ct);
            return failed.First;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            /* #5371: a newer request superseded this pass and its token interrupted the Health or Log read; the replay loads the tab.
               #11847: the stop reaches the first-load line, which says "cancelled" for a read that was interrupted. */
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            var failure = LogReadFailure("the Collection Health tab", ex);
            return failed.First ?? failure;
        }
    }

    /// <summary>#13491: appends the run-time collectors the health window holds no run of. A failed read adds none and is logged.</summary>
    private async System.Threading.Tasks.Task AddMissedRunTimeRowsAsync(List<CollectorHealthRow> rows, CancellationToken ct)
    {
        if (_collectorRunTimes is null) return;
        try
        {
            rows.AddRange(await Task.Run(() => _collectorRunTimes.MissingRowsAsync(_dataService, _serverId, rows, ct), ct));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] missed collector runs could not be read: {ex.Message}");
        }
    }

    /// <summary>
    /// #12805: fills Run at, Next run and Run time after the grid is drawn, as the web's columns do. Each column is hidden
    /// while no row fills it. A failed read leaves them hidden and is logged.
    /// </summary>
    private async System.Threading.Tasks.Task ShowCollectorRunTimesAsync(List<CollectorHealthRow> rows, CancellationToken ct)
    {
        if (_collectorRunTimes is null) return;
        try
        {
            var readings = await Task.Run(() => _collectorRunTimes.ReadAsync(_dataService, _serverId, rows, DateTime.UtcNow), ct);
            ct.ThrowIfCancellationRequested();
            McpCollectorRunTimes.Apply(rows, readings);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] collector run times could not be read: {ex.Message}");
        }

        if (rows.Any(row => row.RunAt is not null)) _collectionHealthFilterMgr!.UpdateData(rows);
        CollectorRunAtColumn.Visibility = rows.Any(row => row.RunAt is not null) ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        CollectorNextRunColumn.Visibility = rows.Any(row => row.NextRunUtc is not null) ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        CollectorRunTimeNoteColumn.Visibility = rows.Any(row => row.SkippedDayNote is not null) ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
    }

    /// <summary>
    /// Wraps a query in a try/catch so it returns null on failure instead of faulting. Null is not "no rows": the caller says that
    /// the read failed (#13508).
    /// </summary>
    internal static Task<List<T>?> SafeQueryAsync<T>(Func<Task<List<T>>> query, CancellationToken ct = default) => SafeQueryAsync(query, static _ => { }, ct);

    /// <summary><see cref="SafeQueryAsync{T}(Func{Task{List{T}}}, CancellationToken)"/> that hands the failure over, for a surface that names the reason.</summary>
    internal static async Task<List<T>?> SafeQueryAsync<T>(Func<Task<List<T>>> query, Action<Exception> failed, CancellationToken ct = default)
    {
        try
        {
            return await query();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            /* #5371: the pass was superseded and its read stopped on purpose; that is not a failed query. */
            throw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"Trend query failed: {ex.Message}");
            failed(ex);
            return null;
        }
    }

    /// <summary>
    /// The Performance Trends window's baseline discontinuities (#3653 A5), on <see cref="SafeQueryAsync"/>'s discipline: a
    /// failed read still draws the four series, unmarked. Same window arguments as the four trend reads beside it.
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
