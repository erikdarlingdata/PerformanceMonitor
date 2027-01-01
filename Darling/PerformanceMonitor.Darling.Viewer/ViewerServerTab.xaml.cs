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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One monitored server's detail surface: a closable per-server tab hosting an inner tab strip (Overview, Queries, Blocking,
/// Collection Health and the rest). Loads are lazy per inner tab: <see cref="RefreshActiveInnerTabAsync"/> reloads only the
/// active tab, driven by the toolbar's auto-refresh timer (ViewerServerTab.TimeRange.cs) when this server tab is visible, and by
/// MainWindow's tab-activation reload.
/// </summary>
public partial class ViewerServerTab : UserControl
{
    /* The per-server data window is no longer a fixed 24-hour constant: it comes from the toolbar's
       time-range dropdown / custom From-To (see ViewerServerTab.TimeRange.cs). Every inner-tab load
       reads GetWindowUtc() / GetWindowHoursBack() instead of the removed s_dataWindow. */

    /* Inner-tab order: the main resource run mirrors Lite's ServerTab relative order (Overview, Wait Stats,
       Queries, Plan Viewer, CPU, Memory, File I/O, tempdb, Blocking, Perfmon, Session Stats, Running Jobs,
       Configuration, Configuration Changes), followed by a Darling-specific DIAGNOSTICS TAIL:
       Daily Summary -> System Events -> Latches & Spinlocks -> Collection Health. Latches & Spinlocks and
       System Events are Darling-only tabs grouped into that tail rather than the resource run. These index
       constants are the source of truth for SelectedIndex navigation (drill-downs), so they MUST match the
       <TabItem> order in ViewerServerTab.xaml. */
    internal const int OverviewInnerTabIndex = 0;
    internal const int WaitStatsInnerTabIndex = 1;
    internal const int QueriesInnerTabIndex = 2;
    internal const int PlanViewerInnerTabIndex = 3;
    internal const int CpuInnerTabIndex = 4;
    internal const int MemoryInnerTabIndex = 5;
    internal const int FileIoInnerTabIndex = 6;
    internal const int TempDbInnerTabIndex = 7;
    internal const int BlockingInnerTabIndex = 8;
    internal const int PerfmonInnerTabIndex = 9;
    internal const int SessionStatsInnerTabIndex = 10;
    internal const int RunningJobsInnerTabIndex = 11;
    internal const int ConfigurationInnerTabIndex = 12;
    internal const int ConfigChangesInnerTabIndex = 13;

    /* Diagnostics tail (Daily Summary -> System Events -> Latches & Spinlocks -> Collection Health): the
       reworked per-server tab order groups the two Darling-only diagnostic tabs (System Events, Latches &
       Spinlocks) with Daily Summary and Collection Health at the end, instead of scattering them through the
       resource run (Latches & Spinlocks was formerly at position 3, System Events dead last). */
    internal const int DailySummaryInnerTabIndex = 14;
    internal const int SystemEventsInnerTabIndex = 15;
    internal const int LatchSpinlockInnerTabIndex = 16;
    internal const int HealthInnerTabIndex = 17;

    /* #1496 Long Queries — the opt-in completion trace surface, appended after the diagnostics tail so no
       existing inner-tab index shifts (drill-down navigation keys on these constants). MUST remain the last
       SQL SERVER <TabItem> in ViewerServerTab.xaml's InnerTabs. */
    internal const int LongQueriesInnerTabIndex = 18;

    /* ── The PostgreSQL run (#2530) ───────────────────────────────────────────────────────────────
       Indices 19-25 CONTINUE the same TabControl rather than living in a second one, and every index
       above stays exactly where it was. That is the whole reason for the layout: for a PostgreSQL server
       the nineteen SQL Server TabItems are collapsed and these seven are shown, so the two sets never
       renumber each other and no drill-down that keys on a constant above can be broken by this feature.

       ViewerPostgresTabs is the registry these belong to — headers, panel-to-collector mapping and the
       framing notes live there, and ViewerPostgresTabsTests holds it to CollectorCatalog in both
       directions so a tenth PostgreSQL collector cannot ship without a screen. Keep these constants, the
       registry's InnerTabIndex values and the <TabItem> order in the XAML in step; two pins check it. */
    internal const int PgOverviewInnerTabIndex = 19;
    internal const int PgActivityInnerTabIndex = 20;
    internal const int PgVacuumInnerTabIndex = 21;
    internal const int PgWaitsInnerTabIndex = 22;
    internal const int PgIoInnerTabIndex = 23;
    internal const int PgReplicationInnerTabIndex = 24;
    internal const int PgStorageInnerTabIndex = 25;
    internal const int PgTimelineInnerTabIndex = 26;

    private readonly ViewerDataService _dataService;
    private DarlingServer _server;
    private readonly ViewerServerStore? _serverStore;

    private bool _refreshInFlight;
    private bool _refreshRequested;

    /// <summary>#9365: set by a loader whose chart read failed after its retry while the grid read held ("The time-range chart did not load.
    /// The grid is current."), so the load's status line says so in place of a plain "refreshed". Cleared at the start of each load.</summary>
    private string? _partialFailureText;

    /// <summary>#9365: the partial-failure text the last load left, for a test to read.</summary>
    internal string? PartialFailureText => _partialFailureText;

    /// <summary>#9365: the status line a finished load writes. A load whose chart read failed names what did not load and keeps the stamp
    /// the grid was read at; any other load says "refreshed" and the stamp.</summary>
    internal static string RefreshedStatus(string serverName, string? partialFailure, string stamp) =>
        partialFailure is null ? $"{serverName}: refreshed {stamp}" : $"{serverName}: {partialFailure} ({stamp})";

    /* #9194: the cancellation of the sub-tab load now running, and that sub-tab's name. Null between loads. A pick of another sub-tab
       cancels it, so the picked tab's read starts at once instead of waiting behind the one being left. */
    private BackgroundCancelSource? _loadPass;
    private string? _loadPassName;
    private string? _loadPassSurface;

    /// <summary>Test hook (#9194): awaited at the start of each sub-tab load, inside the load's cancellation scope, with the inner tab index
    /// and the token a pick of another sub-tab cancels. Holds a load without a store.</summary>
    internal Func<int, CancellationToken, Task>? LoadStartHook { get; set; }

    /// <summary>Test hook (#10103): awaited at the start of each refresh, before its first read and inside the refresh's guard, so a failure it
    /// raises escapes the refresh the way a client fault does.</summary>
    internal Func<Task>? RefreshStartHook { get; set; }

    /* #8549: when the refresh now queued (_refreshRequested) was first asked for, as a Stopwatch timestamp. The queued load's clock starts there. */
    private long _refreshQueuedAt;

    /* #1319: per-server global database filter (display-only). Empty set = "All" (unfiltered). */
    private readonly HashSet<string> _selectedDatabases = new(StringComparer.Ordinal); // As the reads compare: two databases can differ only by case (#13662).
    private List<SelectableItem> _databaseFilterItems = new();
    private bool _isUpdatingDatabaseFilterSelection;
    private int _databaseFilterTotalCount;
    private List<string>? _databaseFilterCollectedNames;
    private bool _databaseFilterDirty;

    /// <summary>The database filter as a reader argument: null (= All, unfiltered) when nothing is selected.</summary>
    private IReadOnlyList<string>? SelectedDatabaseFilter => _selectedDatabases.Count == 0 ? null : _selectedDatabases.ToList();

    /// <summary>Raised after a load so MainWindow can surface progress/errors in its status bar.</summary>
    public event Action<string>? StatusChanged;

    /* #8549: the first open's clock. A tab's first open spent its time before the landing sub-tab's own load began (the server clock, data start,
       freshness and permission reads, the picker, the tab's construction) and wrote no SlowLoad line, because the only clock started inside
       LoadInnerTabAsync. One clock now runs from the tab's activation to the first stamp and the landing load's reads book on it too. */
    private readonly System.Diagnostics.Stopwatch _constructClock = System.Diagnostics.Stopwatch.StartNew();
    private long _constructMs;
    private ViewerLoadTimer? _firstOpenTimer;
    private bool _firstOpenTaken;

    /// <summary>Where a slow first open's line goes: the Viewer log's "SlowLoad" source. A test swaps it to read the line.</summary>
    internal Action<string> SlowLoadSink { get; set; } = line => ViewerLogger.Warn("SlowLoad", line);

    /// <summary>The first open's slow-load threshold. A test lowers it to read a line without waiting three seconds.</summary>
    internal int FirstOpenSlowThresholdMs { get; set; } = ViewerLoadTimer.SlowLoadThresholdMs;

    /// <param name="preferences">
    /// The user's persisted viewer defaults (Settings window) that seed the toolbar: default window and auto-refresh
    /// on/off and interval. Null uses a default <see cref="ViewerPreferences"/> (24h / on / 1m).
    /// </param>
    public ViewerServerTab(ViewerDataService dataService, DarlingServer server, ViewerPreferences? preferences = null, ViewerServerStore? serverStore = null)
    {
        _dataService = dataService;
        _scheduleOverrides = new ViewerScheduleOverridesCache(
            async () => await dataService.GetCollectorSchedulesWithRunTimesAsync(),
            () => DateTime.UtcNow,
            ex => ViewerLogger.Warn("ViewerServerTab", $"collector schedule read failed, notes use the shipped cadence | {ex.GetType().Name}: {ex.Message}"));
        _server = server;
        _serverStore = serverStore;
        /* #13806: a strip drawn under another choice than the one of now takes no pick. */
        _queryStatsReads = new(() => CurrentComparisonChoice);
        _procStatsReads = new(() => CurrentComparisonChoice);
        _queryStoreReads = new(() => CurrentComparisonChoice);
        _activeQueriesReads = new(() => (CurrentComparisonChoice with { Compare = 0, Tag = null }, ActiveQueriesIncludeMonitor));
        _blockedProcessReads = new(() => CurrentComparisonChoice with { Compare = 0, Tag = null });
        _deadlockReads = new(() => CurrentComparisonChoice with { Compare = 0, Tag = null });
        /* #1319: seed the per-server database filter from the viewer registry (viewer-servers.json). */
        if (_serverStore != null)
        {
            foreach (var db in _serverStore.GetViewFilterDatabases(_server.ServerName))
            {
                _selectedDatabases.Add(db);
            }
        }
        InitializeComponent();
        foreach (var slicer in new[] { ActiveQueriesSlicer, QueryStatsSlicer, ProcStatsSlicer, QueryStoreSlicer, BlockingSlicer, DeadlockSlicer })
            slicer.DisplayZone = ViewerTimeHelper.CurrentDisplayZone; // #4766
        PerformanceMonitor.Ui.ChartPairLayout.Attach(CurrentWaitsScroll, CurrentWaitsGrid, CurrentWaitsFirstCard, CurrentWaitsSecondCard, CurrentWaitsGrid.RowDefinitions[2]); // #8219: side by side when the tab is too short for both stacked
        DataGridNumberHeaders.Apply(this); // #8223: a number column's header on the same edge as its values
        ViewerChartCards.Attach(this); // #8151: "0 throughout" in a card whose chart plots only zeros
        ApplyTheme(WaitStatsChart);
        _chartHelper.RefreshEmptyChart(WaitStatsChart, "Wait Stats", ""); // #8086: not the default -10 to 10 axes before the first read
        // #6652: the stacked-chart tabs scroll at small sizes; the wheel over a chart stays that chart's zoom.
        PerformanceMonitor.Ui.ChartLayout.KeepWheelOnPlot(
            QueryDurationTrendChart, ProcDurationTrendChart, QueryStoreDurationTrendChart, ExecutionCountTrendChart,
            FileIoReadChart, FileIoWriteChart, TempDbChart, TempDbSizeChart, TempDbFileIoChart,
            LockWaitTrendChart, BlockingTrendChart, DeadlockTrendChart,
            // #7385: the other chart groups that now scroll the same way
            MemoryGrantSizingChart, MemoryGrantActivityChart, FileIoReadThroughputChart, FileIoWriteThroughputChart,
            BlockingDurationChart, BlockingTotalDurationChart, DeadlockWaitChart, DeadlockTotalWaitChart,
            CurrentWaitsDurationChart, CurrentWaitsBlockedChart, LatchStatsChart, SpinlockStatsChart,
            BadPagesChart, DumpRequestsChart, AccessViolationsChart, WriteAccessViolationsChart,
            NonYieldingTasksChart, LatchWarningsChart, SickSpinlocksChart, CpuComparisonChart, CpuChart);
        /* #5565: every filtered grid below this tab keeps its column filters across a restart under this server. */
        ColumnFilterScope.SetServer(this, _server.ServerName);

        /* Per-server toolbar identity label (UpdateServer refreshes it after a rename (#7212)); the
           freshness readout to its right is filled on the first (and every) refresh from the shared
           collection-time read (UpdateServerFreshnessLabelAsync). */
        ServerNameText.Text = _server.DisplayName;
        ShowMasterFiguresNote();
        UpdateDatabaseFilterLabel();

        /* Column-filter managers for the Configuration sub-grids (copied from Lite's ServerTab filter
           wiring) — after InitializeComponent so the named grids exist. */
        InitializeFilterManagers();

        /* Overview lanes (copied from Lite): init the data service + server up front so the lanes theme
           their chrome and wire the correlated crosshair before the first load. Wire the lanes' own
           right-click "Show Active Queries at This Time" drill-down (every lane: CPU / Wait Stats /
           Blocking / Buffer Pool / I/O Latency) to the Active Queries loader — the lanes plot X as the
           UTC instant, so the event's argument is already naive UTC, the centre
           OnActiveQueriesDrillDown reads its window around. A later theme change reaches the lanes through
           OnThemeChanged (#8898). */
        OverviewLanes.Initialize(_dataService, _server.ServerId);
        OverviewLanes.ShowActiveQueriesRequested += OnActiveQueriesDrillDown;
        ThemeManager.ThemeChanged += OnThemeChanged; // #8898: released in Dispose

        /* CPU + tempdb inner-tab charts (copied from Lite): theme up front + wire hover. */
        InitializeCpuTempDbCharts();

        /* CPU Scheduler sub-tab chart (cpu_scheduler_stats parity): pressure trend + latest-snapshot grid. */
        InitializeCpuSchedulerChart();

        /* #2530: a PostgreSQL target gets the PostgreSQL tab set. Done here, once, from the server record
           the sidebar already loaded — not from an async probe — because the tab strip must be right on the
           FIRST paint: the web half's review found that moving this decision into an async callback broke
           the page's render model twice over, and the viewer has an even shorter path to get it right
           since the engine kind arrives with the server row itself. */
        ApplyEngineTabSet();

        /* Memory inner-tab charts (copied from Lite): same up-front theme + hover for the five Memory
           charts (Overview trend, Clerks, Grant sizing/activity, Pressure events). */
        InitializeMemoryCharts();

        /* Plan Cache sub-tab chart (plan_cache_stats parity, under Memory): single-use vs multi-use trend. */
        InitializePlanCacheChart();

        /* Latches & Spinlocks inner-tab charts (latch_stats/spinlock_stats parity): the two per-second
           contention trend charts, themed up front + hover. */
        InitializeLatchSpinlockCharts();

        /* Session Stats inner-tab chart (session_summary_stats parity): the server-wide session-count trend,
           themed up front + hover. */
        InitializeSessionStatsChart();

        /* File I/O + Blocking-trend inner-tab charts (copied from Lite): same up-front theme + hover. */
        InitializeFileIoCharts();
        InitializeBlockingCharts();

        /* Queries tab (W1f-1): the three grids' bar-cell maxima hook + slicer RangeChanged wiring
           (copied from Lite's ServerTab). After InitializeComponent so the named grids/slicers exist. */
        InitializeQueriesTab();

        /* Collection Health's Duration Trends chart (copied from Lite): up-front theme + hover. */
        InitializeCollectionHealthChart();

        /* #8103: a read-only seat sees Collection Health's write buttons off with the reason, before it clicks one. */
        InitializeCollectionHealthSeat();

        /* System Events inner tab (system_health parity): register the category grids' filter managers. */
        InitializeSystemEventsTab();

        /* System Events' Corruption + Contention counter charts (SYSTEM-component parity): theme the eight
           charts up front + wire hover, mirroring the Dashboard's SystemEventsContent. */
        InitializeSystemHealthCharts();

        /* Seed the toolbar's initial time window + auto-refresh state from the user's persisted defaults
           (the Settings window), replacing the XAML's hardcoded 24h / on / 1m. Set BEFORE
           InitializeAutoRefreshTimer, which reads AutoRefreshCheckBox + AutoRefreshIntervalCombo to decide
           whether and how fast to start the timer. Assigning SelectedIndex/IsChecked here is inert: the
           range handler no-ops while IsLoaded is false, and the checkbox handler no-ops while
           _autoRefreshTimer is still null — so seeding drives no premature reload or timer churn. */
        var toolbarDefaults = preferences ?? new ViewerPreferences();
        InitializeRangePicker(toolbarDefaults);
        AutoRefreshCheckBox.IsChecked = toolbarDefaults.AutoRefreshEnabled;
        AutoRefreshIntervalCombo.SelectedIndex = toolbarDefaults.AutoRefreshIntervalIndex;

        /* Per-server toolbar (this wave): start the auto-refresh timer at the toolbar's interval (seeded above). The
           settable window the shared time range picker drives replaces the removed 24-hour s_dataWindow constant. */
        InitializeAutoRefreshTimer();

        /* Seed the toolbar's Server/Local/UTC picker from the persisted global mode (MainWindow set
           ViewerTimeHelper.CurrentDisplayMode from ViewerAppSettings on startup). Suppressed inside
           SetDisplayModeSelection, and the handler no-ops before IsLoaded anyway, so this drives no reload. */
        SetDisplayModeSelection(ViewerTimeHelper.CurrentDisplayMode);

        /* Right-click chart drill-downs (ViewerServerTab.DrillDown.cs) + slicer overlay-on-select
           (ViewerServerTab.SlicerOverlay.cs). Wired LAST — after every Initialize*Charts has created its
           hover helpers, which the drill-down menus read for the nearest-series time. WireChartDrillDowns
           builds each drill-down chart's copy/save/export menu (BuildChartContextMenu) and adds the drill-down
           to it; WireChartContextMenus gives the same menu to every chart that has NO drill-down. */
        WireChartDrillDowns();
        WireChartContextMenus();
        WireSlicerOverlays();

        /* Per-row double-click history windows (ViewerServerTab.History.cs) on the three query grids — a
           different event from the SelectionChanged slicer overlay wired just above; both coexist. */
        WireHistoryDrillDowns();
        _constructMs = _constructClock.ElapsedMilliseconds;
    }

    /// <summary>#8549: starts the first open's clock when the shell makes this tab visible, so the wait behind another tab's refresh counts. A
    /// tab built in the background (a restored session) is not slow until the reader first shows it, so a later show restarts the clock until
    /// the first load has begun. The tab's construction time is carried in as the clock's starting stretch.</summary>
    internal void BeginFirstOpen()
    {
        _left = _stoppedLoad = false; // the selection that calls this loads the tab
        if (_firstOpenTaken)
        {
            return;
        }

        _firstOpenTimer = new ViewerLoadTimer(FirstOpenSlowThresholdMs, _constructMs);
        _firstOpenTimer.BookStep("tab construction", _constructMs);
    }

    /// <summary>#8549: the clock of a refresh that waited behind the one in flight. It starts at the moment the refresh was asked for, and the
    /// wait is booked as a phase, so the queued load's slow-load line counts the wait and names it.</summary>
    private ViewerLoadTimer QueuedRefreshTimer()
    {
        var waitedMs = (long)System.Diagnostics.Stopwatch.GetElapsedTime(_refreshQueuedAt).TotalMilliseconds;
        var timer = new ViewerLoadTimer(ViewerLoadTimer.SlowLoadThresholdMs, waitedMs);
        timer.BookPhaseEndingNow("waited for the refresh in flight", 0);
        return timer;
    }

    /// <summary>#11683: the time of the Queries sub-tab pick that asks for the refresh now starting, or 0 when no pick is waiting.</summary>
    private long _subTabPickedAt;

    /// <summary>#11683: the clock of a refresh a Queries sub-tab pick started. It starts at the pick, and the stretch between the pick and the
    /// refresh is booked as the step "sub-tab selection", so a load's line counts the work the pick did before the refresh began. Null when
    /// no pick is waiting. A pick is used once.</summary>
    private ViewerLoadTimer? PickedSubTabTimer()
    {
        var pickedAt = _subTabPickedAt;
        if (pickedAt == 0)
        {
            return null;
        }

        _subTabPickedAt = 0;
        var waitedMs = (long)System.Diagnostics.Stopwatch.GetElapsedTime(pickedAt).TotalMilliseconds;
        var timer = new ViewerLoadTimer(ViewerLoadTimer.SlowLoadThresholdMs, waitedMs);
        timer.BookStep("sub-tab selection", waitedMs);
        return timer;
    }

    /// <summary>The first open's clock for the load now starting, or null when this is not the tab's first load. Handed out once.</summary>
    private ViewerLoadTimer? TakeFirstOpenTimer()
    {
        if (_firstOpenTaken)
        {
            return null;
        }

        _firstOpenTaken = true;
        var timer = _firstOpenTimer;
        if (timer is null)
        {
            /* A host that never showed the tab through the shell (a test, a deep link): the clock starts at the first load. */
            timer = new ViewerLoadTimer(FirstOpenSlowThresholdMs, _constructMs);
            timer.BookStep("tab construction", _constructMs);
        }

        timer.Lead = "server tab first open > ";
        _firstOpenTimer = null;
        return timer;
    }

    /// <summary>The server this tab is bound to; MainWindow keys open tabs by this for dedupe/close.</summary>
    public int ServerId => _server.ServerId;

    /// <summary>The server record, for the tab header label and status text.</summary>
    public DarlingServer Server => _server;

    /// <summary>
    /// Swaps in the reloaded server record after a rename (#7212) or when the engine became known (#13530), so export file names and the Block Chain and Deadlock
    /// window titles use the new display name without reopening the tab. The id is unchanged, so every read keeps its key.
    /// </summary>
    public void UpdateServer(DarlingServer server)
    {
        ArgumentNullException.ThrowIfNull(server);
        var becamePostgres = server.IsPostgres && !_server.IsPostgres;
        _server = server;
        ServerNameText.Text = server.DisplayName;
        ShowMasterFiguresNote();
        if (becamePostgres)
        {
            _loadPass?.Cancel();
            _serverDataStartReadUtc = DateTime.MinValue;
            /* The selection this moves starts the refresh of a tab on screen. A tab off screen refreshes when it is shown. */
            ApplyEngineTabSet();
        }
        else
        {
            ShowEngineBadge();
        }

        ApplyPlanCorrectionEmptyTexts(PlanCorrectionTarget());
    }

    /// <summary>#13667: the line under the toolbar on the tabs that show figures of the <c>master</c> database, such as the lock waits on Blocking.</summary>
    private void ShowMasterFiguresNote()
    {
        var tab = InnerTabs.SelectedItem;
        MasterFiguresNote.Visibility = _server.ShowsMasterFigures
            && (tab == OverviewTab || tab == WaitStatsTab || tab == CpuTab || tab == MemoryTab || tab == TempDbTab || tab == PerfmonTab
                || tab == DailySummaryTab || tab == LatchesTab || tab == BlockingTab)
                ? Visibility.Visible
                : Visibility.Collapsed;
    }

    /// <summary>
    /// Lazy per-inner-tab load. SelectionChanged bubbles, so selections inside tab content (a grid) reach here: react only
    /// to the inner TabControl's own. Gated on <see cref="System.Windows.FrameworkElement.IsLoaded"/> so the selection raised
    /// while the TabControl is first built is ignored. MainWindow drives the initial load when it shows this tab.
    /// </summary>
    private async void InnerTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (ReferenceEquals(e.OriginalSource, InnerTabs))
        {
            ShowMasterFiguresNote();
        }

        if (!ReferenceEquals(e.OriginalSource, InnerTabs) || !IsLoaded)
        {
            return;
        }

        /* Compare works on three Queries sub-tabs only; off everywhere else (walk finding V10b). */
        UpdateCompareDropdownState();

        _alertReadsAsked = false; // #12805: opening a tab asks for the alerting reads again

        /* #8647: the sub-tab just picked says "Loading..." where its empty-state sentence goes until its first read returns. */
        ShowFirstPaintLoading();

        /* A drill-down navigation switches the inner tab programmatically and runs its own targeted read;
           skip the generic loader so it doesn't race that (mirrors the sub-tab handlers' guard). */
        if (_suppressDrillDownAutoRefresh)
        {
            return;
        }

        BeginPickedComparison(); // #13800: the choice can have changed on another tab
        await RefreshAfterSubTabPickAsync();
    }

    /// <summary>
    /// #9194: a sub-tab pick while another sub-tab's load runs. That load's reads are cancelled, so the picked tab's read
    /// starts as soon as they unwind. The cancelled load ends with no slow-load line and no error, and reloads when the reader
    /// returns to it. A read that runs without a token (a shared fetch, or a reader outside the Viewer's data service) is not cut
    /// short: the status line names the refresh the pick waits for.
    /// </summary>
    private string SubTabSurface() =>
        $"{InnerTabs.SelectedIndex}/{QueriesSubTabControl.SelectedIndex}/{FileIoSubTabs.SelectedIndex}/{BlockingSubTabs.SelectedIndex}/{SystemEventsSubTabControl.SelectedIndex}";

    private Task RefreshAfterSubTabPickAsync()
    {
        /* A selection event that leaves the surface as it was (a sub-tab's own first selection, raised when its content is first shown) is no
           pick: it must not cancel the load of the tab it is on. */
        if (_loadPass is { } pass && _loadPassName is { } leaving && _loadPassSurface != SubTabSurface())
        {
            pass.Cancel();
            StatusChanged?.Invoke($"{_server.DisplayName}: waiting for the {leaving} refresh to finish");
        }

        return RefreshActiveInnerTabAsync();
    }

    /// <summary>
    /// Loads the active inner tab with an overlap guard: a trigger mid-load sets <see cref="_refreshRequested"/> so the loop
    /// reloads. The auto-refresh tick is dropped instead (<see cref="AutoRefreshTickAsync"/>, #8810).
    /// <para>Runs through <see cref="Dispatcher.Invoke{TResult}(Func{TResult})"/> so awaits resume on this thread even without a
    /// synchronization context, or the load would touch the time range picker from the wrong thread (#8506).</para>
    /// </summary>
    public Task RefreshActiveInnerTabAsync() => Dispatcher.Invoke(RefreshActiveInnerTabUnderDispatcherContextAsync);

    /// <summary>The body of <see cref="RefreshActiveInnerTabAsync"/>, entered with the dispatcher's synchronization context current.</summary>
    private async Task RefreshActiveInnerTabUnderDispatcherContextAsync()
    {
        _left = false;
        _stoppedLoad = false;
        if (_refreshInFlight)
        {
            /* The pick is served by the load queued below, which has its own clock. */
            _subTabPickedAt = 0;
            if (!_refreshRequested)
            {
                _refreshQueuedAt = System.Diagnostics.Stopwatch.GetTimestamp();
            }

            _refreshRequested = true;
            return;
        }

        _refreshInFlight = true;
        /* #8549: the first load of the tab runs on the first open's clock, so the reads below, which run before or beside the landing
           sub-tab's own load, are booked by name. Null for every later refresh. */
        var open = TakeFirstOpenTimer();
        /* The clock of the load this refresh starts. A later refresh (a sub-tab pick, a range change, the auto-refresh tick) runs the same
           reads, so its clock starts here too: its slow-load line names them and its total counts the ones its sub-tab's load waits for. */
        var timer = open ?? PickedSubTabTimer() ?? new ViewerLoadTimer();
        /* #11683: a pick this refresh serves is used up here, also when the first open's clock serves it, so a later refresh (the
           auto-refresh tick, a range change) does not start its clock at a pick it did not answer. */
        _subTabPickedAt = 0;
        try
        {
            /* The time from the tab's activation to this point: the shell's refresh slot was taken by another tab's refresh, or its own
               chrome ran first. Booked as a wait, not a read or a UI step. */
            open?.BookPhaseEndingNow("waited for the shell to start this refresh", _constructMs);

            if (RefreshStartHook is { } startHook)
            {
                await startHook();
            }

            /* Point the process-wide time helper at THIS server's UTC offset before rendering — only the
               visible tab renders (the viewer's visible-only rule), so its offset wins. Loaded once, cached. */
            /* #7386: the server's data start, for the charts' X axis, is one cached read for the whole tab. It starts with the clock read. */
            using (ViewerReadFanOut.Of(2))
            {
                var clockRead = Timed(timer, "server clock read", RefreshServerClockAsync());
                var dataStartRead = Timed(timer, "server data start read", RefreshServerDataStartAsync());
                await Task.WhenAll(clockRead, dataStartRead);
            }

            /* The range picker's own data start runs beside the load, and is on the load's clock like the two reads below. */
            if (!PickerDataStartRead.IsCompleted)
            {
                _ = Timed(timer, "picker data start read", PickerDataStartRead);
            }

            ClientStep(timer, "apply server clock", ApplyServerClockToHelper);

            /* Refresh the toolbar freshness readout in the same pass (after the offset is applied so it renders
               in the active display mode). Non-critical chrome — its own try/catch keeps it off the load path.
               #8549: it fills the header, and the sub-tab's load reads nothing from it, so it starts here and runs beside that load
               instead of ahead of it. It writes the readout from this thread when its read answers. */
            var freshnessRead = Timed(timer, "server freshness read", UpdateServerFreshnessLabelAsync());

            /* #1591: same slot, same reasoning — a permission-denied collector is only visible on the Collection
               Health tab, which is why it went unnoticed. Badge it so it is discoverable from any tab.
               #8549: beside the load too. Each of the two is booked on the load's clock when it ends, so one that ends while the load
               runs is on the load's slow-load line with its own time. One still out when the load ends is not on that line, and the
               line's total, which stops at the load's end, never counts it. */
            var permissionRead = Timed(timer, "permission denied count read", UpdatePermissionDeniedBadgeAsync());

            /* #5562: redraw the picker's resolved range from the clock (a range that slides with now) and refresh its
               "collected every N minutes" note (set for the page on screen in the load loop below, before each tab's load). */
            ClientStep(timer, "range picker redraw", RefreshRangePicker);

            do
            {
                _refreshRequested = false;

                int loadedTab;
                do
                {
                    /* #9194: a pass after a sub-tab switch reads what was asked for up to now, so the switch's own ask is served by it
                       and does not load the picked tab a second time. */
                    _refreshRequested = false;
                    loadedTab = InnerTabs.SelectedIndex;
                    ShowFirstPaintLoading(); // #8647: also the landing sub-tab of the first open, which has no selection event
                    /* L3: a tab switched to during this load changes the page on screen, so its note is set here too, not only
                       at the top of the pass. */
                    await Timed(timer, "collection interval read", UpdateSampleIntervalAsync());
                    /* The first pass hands this refresh's clock on, so the sub-tab's reads land in the same line; a second pass
                       (the reader switched tabs mid-load) is an ordinary load on its own clock. */
                    bool stopped;
                    using (var pass = new BackgroundCancelSource())
                    {
                        if (_left)
                        {
                            _stoppedLoad = true;
                            pass.Cancel();
                        }

                        _loadPass = pass;
                        _loadPassSurface = SubTabSurface();
                        _loadPassName = InnerTabLoadName(loadedTab, InnerTabHeaderAt(loadedTab));
                        try
                        {
                            EnterPickedRead();
                            await LoadInnerTabAsync(loadedTab, timer, pass.Token);
                        }
                        finally
                        {
                            _loadPass = null;
                            _loadPassName = null;
                            _loadPassSurface = null;
                        }

                        stopped = pass.IsCancellationRequested;
                    }

                    timer = null;
                    /* #8647: whatever on the sub-tab still says "Loading..." after its read was never filled; it must not outlive the read. */
                    /* #13885: a load that is asked for already answers for the newer pick, so its "Loading..." stays. #13891: so does a stopped load's, for the
                       load of the return. */
                    if (InnerTabs.SelectedIndex == loadedTab && !_refreshRequested && !stopped) FirstPaint.Resolve((InnerTabs.SelectedItem as TabItem)?.Content as DependencyObject);
                }
                while (InnerTabs.SelectedIndex != loadedTab);

                /* #8549: the header's two reads are awaited here, so the refresh ends with the readout and the badge written. A refresh
                   already asked for loads first, with the reads still beside it, and one asked for while they are awaited is seen by
                   the check below, so it is served and not left behind. Awaiting them a second time costs nothing. */
                if (!_refreshRequested)
                {
                    await freshnessRead;
                    await permissionRead;
                }

                /* A refresh asked for while this one ran loads next. Its clock starts at the ask, with the wait behind this load booked. */
                timer = _refreshRequested ? QueuedRefreshTimer() : null;
            }
            while (_refreshRequested);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failure that escapes the refresh is reported by the shell under this server's name. The sub-tab it was loading is
               still on its loading look: "Loading..." does not outlive the refresh, and the Overview's lanes say they did not load. */
            EnterPickedRead(); // #13885: a pick made during the load is not read either
            FirstPaint.Resolve((InnerTabs.SelectedItem as TabItem)?.Content as DependencyObject, failed: true);
            ShowOverviewNotLoaded(InnerTabs.SelectedIndex);
            throw;
        }
        finally
        {
            _refreshInFlight = false;
        }
    }

    /// <summary>The Overview's lanes say they did not load when a refresh of the Overview failed before they read. A lane that drew keeps
    /// its data. A PostgreSQL server has no lanes: its Overview is a panel set that the first-paint look covers.</summary>
    private void ShowOverviewNotLoaded(int tabIndex)
    {
        if (tabIndex == OverviewInnerTabIndex && !_server.IsPostgres)
        {
            OverviewLanes.ShowUnloadedLanesFailed();
        }
    }

    /// <summary>
    /// #1591, #7241: badges the Collection Health tab header with the number of collectors refused on their latest attempt after
    /// their last success (<c>denied_since_last_success</c> in <c>get_collection_health</c>). Best-effort: a read failure leaves
    /// the plain header. <see cref="ViewerDataService.GetPermissionDeniedCollectorCountAsync"/> is uncached and runs on every
    /// refresh, from the collection-health rollup (#4226, #10111) or, when the rollup is unusable, a 7-day scan of <c>collection_log</c>.
    /// </summary>
    private async Task UpdatePermissionDeniedBadgeAsync()
    {
        /* #2530: Collection Health is a SQL Server tab and is collapsed for a PostgreSQL server, which
           gets the same answer on its own Overview tab instead. Writing a header nobody can see would be
           harmless; issuing the read every refresh to do it would not. */
        if (_server.IsPostgres)
        {
            return;
        }

        try
        {
            var denied = await _dataService.GetPermissionDeniedCollectorCountAsync(_server.ServerId);
            CollectionHealthTab.Header = denied > 0
                ? $"Collection Health ({denied} no permission)"
                : "Collection Health";
        }
        catch
        {
            /* Chrome only — never break the tab load over a badge. */
        }
    }

    /// <summary>
    /// Fills the toolbar's freshness readout with this server's newest collection time, in the active display mode. A server
    /// with no collection shows "no data collected yet", and one whose history retention dropped shows "no collection retained"
    /// (#3967), by the sidebar dot's registration rule. Best-effort: a read failure blanks the readout.
    /// </summary>
    private async Task UpdateServerFreshnessLabelAsync()
    {
        try
        {
            var freshness = await _dataService.GetServerCollectionStateAsync();
            var found = freshness.TryGetValue(_server.ServerId, out var state);
            ServerFreshnessText.Text = FreshnessLabel(
                found ? state.LastCollectionUtc : null,
                _server.RegisteredAt, DateTime.UtcNow, TabDisplayZone, _server.ConnectDownSince, _server.LastConnectError,
                attempted: found ? state.Attempted : _server.Attempted);
        }
        catch
        {
            ServerFreshnessText.Text = string.Empty;
        }
    }

    /// <summary>
    /// The toolbar's freshness text (#6135): when the newest collection landed, plus <see cref="FleetRollup.OfflineNote"/> for a server
    /// the Overview card calls Offline (the card's rule, <see cref="ServerSummaryItem.ClassifyFreshness(DateTime?, DateTime?, DateTime)"/>).
    /// The time is written in <paramref name="zone"/>, the tab's own server clock, because another server's tab may have set the
    /// process-wide clock by the time the awaited read returns.
    /// </summary>
    internal static string FreshnessLabel(
        DateTime? lastCollectionUtc, DateTime? registeredAtUtc, DateTime nowUtc, TimeZoneInfo? zone = null,
        DateTime? connectDownSinceUtc = null, string? lastConnectError = null, bool attempted = false)
    {
        connectDownSinceUtc = ServerHealthClassifier.EffectiveConnectDownSince(lastCollectionUtc, connectDownSinceUtc);
        var offline = ServerSummaryItem.ClassifyFreshness(lastCollectionUtc, registeredAtUtc, nowUtc, connectDownSinceUtc, attempted) == ServerFreshness.Offline;
        /* #7590: the service's connect failed. The header says so, with the last values' age and the error, in place of the age-based note. */
        if (connectDownSinceUtc.HasValue)
        {
            var known = ServerHealthClassifier.LastKnownLabel(lastCollectionUtc, nowUtc);
            return $"{ServerHealthClassifier.UnreachableReason(connectDownSinceUtc.Value, lastConnectError).TrimEnd('.')}. Values shown are {known}";
        }

        if (lastCollectionUtc is null)
        {
            /* #8464: a server the collectors reach and are refused by on every attempt is offline with nothing collected, so the header
               says the collectors fail rather than pointing at retention; "no collection retained" is the server whose history retention
               dropped, and "no data collected yet" the one no collector has reached. */
            return offline
                ? attempted ? "offline: collecting, but every collection fails" : "no collection retained"
                : "no data collected yet";
        }

        var collected = $"collected {ViewerTimeHelper.FormatForDisplay(lastCollectionUtc.Value, zone ?? ViewerTimeHelper.CurrentDisplayZone(), "yyyy-MM-dd HH:mm")}";
        return offline ? $"{collected}. {FleetRollup.OfflineNote}" : collected;
    }

    /// <param name="tabIndex">The inner tab to load.</param>
    /// <param name="loadTimer">The load's phase clock; null starts a new one. A test hands in its own to read the phases the load booked (#8549).</param>
    /// <param name="cancel">#9194: cancelled when the reader picks another sub-tab or leaves the tab (#13891). The store reads the load starts take it (<see cref="ViewerReadScope"/>),
    /// and a load it cancels ends with no status, no slow-load line and no draw after the cancel.</param>
    internal async Task LoadInnerTabAsync(int tabIndex, ViewerLoadTimer? loadTimer = null, CancellationToken cancel = default)
    {
        var timer = loadTimer ?? new ViewerLoadTimer();
        var cancelled = false;
        _partialFailureText = null;
        _pgActivityPass?.Cancel();
        ViewerReadScope.Enter(cancel);
        BeginLoadMarks(tabIndex);
        try
        {
            /* #9426: the slow-load line names the range this load asked for. */
            timer.Window = WindowText();
            if (LoadStartHook is { } hook)
            {
                await hook(tabIndex, cancel);
            }

            /* #6155: a PostgreSQL panel's healthy sentence needs to know whether the server is offline before it is written. */
            if (_server.IsPostgres)
            {
                await RefreshPgOfflineAsync();
            }

            switch (tabIndex)
            {
                case WaitStatsInnerTabIndex:
                    await LoadWaitStatsAsync(timer);
                    break;
                case LatchSpinlockInnerTabIndex:
                    await LoadLatchSpinlockAsync(timer);
                    break;
                case QueriesInnerTabIndex:
                    await LoadQueriesAsync(timer);
                    break;
                case PlanViewerInnerTabIndex:
                    /* No data feed: plans are pushed into the host by OpenPlanTab (a "View Plan" click),
                       not loaded on tab-switch. Explicit no-op so selecting it doesn't fall through to the
                       default Overview reload, and so the auto-refresh timer leaves any open plan tabs alone. */
                    break;
                case BlockingInnerTabIndex:
                    await LoadBlockingAsync(timer);
                    break;
                case PerfmonInnerTabIndex:
                    await LoadPerfmonAsync(timer);
                    break;
                case SessionStatsInnerTabIndex:
                    await LoadSessionStatsAsync(timer);
                    break;
                case RunningJobsInnerTabIndex:
                    await LoadRunningJobsAsync(timer);
                    break;
                case ConfigurationInnerTabIndex:
                    await LoadConfigurationAsync(timer);
                    break;
                case ConfigChangesInnerTabIndex:
                    await LoadConfigChangesAsync(timer);
                    break;
                case DailySummaryInnerTabIndex:
                    await LoadDailySummaryAsync(timer);
                    break;
                case HealthInnerTabIndex:
                    await LoadHealthAsync(timer);
                    break;
                case CpuInnerTabIndex:
                    await LoadCpuAsync(timer);
                    break;
                case MemoryInnerTabIndex:
                    await LoadMemoryAsync(timer);
                    break;
                case TempDbInnerTabIndex:
                    await LoadTempDbAsync(timer);
                    break;
                case FileIoInnerTabIndex:
                    await LoadFileIoAsync(timer);
                    break;
                case SystemEventsInnerTabIndex:
                    await LoadSystemEventsAsync(timer);
                    break;
                case LongQueriesInnerTabIndex:
                    await LoadLongQueriesAsync(timer);
                    break;

                /* #2530: the PostgreSQL run. Explicit arms, never the default: falling through to
                   LoadOverviewChartsAsync would point the SQL Server correlated-lane reads (CPU %, wait
                   ms/sec, buffer pool, file I/O latency — four collectors that cannot run on this engine)
                   at a PostgreSQL server and paint four permanently empty lanes, which is the exact defect
                   this issue is about. */
                case PgOverviewInnerTabIndex:
                    await LoadPgOverviewAsync(timer);
                    break;
                case PgActivityInnerTabIndex:
                    await LoadPgActivityAsync(timer);
                    break;
                case PgVacuumInnerTabIndex:
                    await LoadPgVacuumAsync(timer);
                    break;
                case PgWaitsInnerTabIndex:
                    await LoadPgWaitsAsync(timer);
                    break;
                case PgIoInnerTabIndex:
                    await LoadPgIoAsync(timer);
                    break;
                case PgReplicationInnerTabIndex:
                    await LoadPgReplicationAsync(timer);
                    break;
                case PgStorageInnerTabIndex:
                    await LoadPgStorageAsync(timer);
                    break;
                case PgTimelineInnerTabIndex:
                    await LoadPgTimelineAsync();
                    break;

                case OverviewInnerTabIndex:
                default:
                    await LoadOverviewChartsAsync(timer);
                    break;
            }

            if (!cancel.IsCancellationRequested)
            {
                ReleaseEarlierMarks(tabIndex);
            }

            /* #9426: wait for the layout and render pass the load's binds queued (the dispatcher's Background priority, behind render and ahead
               of idle), so the line's render share ends when the panel is drawn and not when the loader's own code returned. */
            await timer.SettleLayoutAsync(Dispatcher);

            /* A loader that swallowed the cancel (a read it treats as best-effort) must not stamp or write a line either. */
            cancel.ThrowIfCancellationRequested();

            /* #8549: a refresh queued behind this one reads the window the picker names now, and this load read the one before it,
               so it does not stamp "refreshed" over a header that already says the new range. The queued load stamps. */
            if (ViewerRangeRefreshStatus.StampsRefreshed(_refreshRequested))
            {
                /* #9365: a chart read that failed after its retry leaves the grid current. The line says which part did not load, with the
                   stamp the rest was read at, instead of a bare "refreshed" that reads as if nothing had gone wrong. */
                StatusChanged?.Invoke(RefreshedStatus(_server.DisplayName, _partialFailureText, ViewerTimeHelper.RefreshedStamp()));
            }

            /* #10111: after the stamp, so it waits no longer for this: the work the binds queued behind the render pass above (a grid's
               deferred container work, a chart's late draw) runs before the dispatcher is idle, and the line names how long it kept the
               UI thread. Every inner tab goes through here, so Top Queries, Top Procedures and Query Store read the same step. */
            await timer.SettleIdleAsync(Dispatcher);
        }
        catch (Exception) when (cancel.IsCancellationRequested)
        {
            /* #9194: the reader picked another sub-tab or left the tab. Not an error, and the half-read tab is read again when they come back. */
            cancelled = true;
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failed = timer.FailedRead(ex);
            var surface = string.IsNullOrEmpty(timer.Surface) ? InnerTabLoadName(tabIndex, InnerTabHeaderAt(tabIndex)) : timer.Surface;
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: {surface}", failed?.Phase, failed?.Ms ?? timer.ElapsedMs, ex, hasRange: true));
            ShowOverviewNotLoaded(tabIndex);
            MarkPageNotLoaded(tabIndex, surface, failed?.Phase, ex);
        }
        finally
        {
            /* Walk finding D15: a slow load (over ViewerLoadTimer.SlowLoadThresholdMs) names its tab and where the time went. */
            var surfaceName = InnerTabLoadName(tabIndex, InnerTabHeaderAt(tabIndex));
            /* #5555: this load's clock is a local handed down to the loaders this method calls (Walk finding D15: a loader wraps each
               store read in Timed(timer, ...)), not a field. A read that starts outside this load (a Daily Summary drill into
               Top Queries, a slicer drag) passes null, so it cannot append its phases to this load's line, finished or live, or
               rename it. */
            if (cancelled)
            {
                /* #9426: a load the reader replaced stops its clock and writes nothing, so no line carries a total that includes the wait for the newer one. */
                timer.Finish(surfaceName);
            }
            else
            {
                timer.FinishAndLog(surfaceName, slow => SlowLoadSink($"[{_server.DisplayName}] {slow}"));
            }
        }
    }

    /// <summary>#9426: the range the load reads, as the text the slow-load line shows: both bounds in UTC, never a server's own value.</summary>
    private string WindowText()
    {
        try
        {
            var (startUtc, endUtc) = GetWindowUtc();
            return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{startUtc:yyyy-MM-dd HH:mm} to {endUtc:yyyy-MM-dd HH:mm} UTC");
        }
        catch (Exception)
        {
            /* A diagnostic: a picker that cannot say its range leaves the line without one and never fails the load. */
            return "";
        }
    }

    /// <summary>The name a slow-load line gives a tab that sets no sub-surface of its own: the tab's header text, or its index
    /// when the header is not plain text or the tab is unknown.</summary>
    internal static string InnerTabLoadName(int tabIndex, object? header) =>
        header is string text && !string.IsNullOrWhiteSpace(text) ? text.Trim() : $"inner tab {tabIndex}";

    /// <summary>The header of the inner tab at <paramref name="tabIndex"/>, or null when the strip has no tab there: its selection is -1 until
    /// its template is applied, and an index read from it is not always a position in the list.</summary>
    private object? InnerTabHeaderAt(int tabIndex) =>
        tabIndex >= 0 && tabIndex < InnerTabs.Items.Count ? (InnerTabs.Items[tabIndex] as TabItem)?.Header : null;

    private async Task LoadOverviewChartsAsync(ViewerLoadTimer? timer = null)
    {
        /* The lanes control reads its own six feeds + four baselines concurrently over the toolbar's
           window: hours-back for a preset, or the custom From/To when the user picked a custom range
           (the lanes bound their own X-axis to it). Replaces wave-4's CPU-trend + wait-category charts. */
        var (fromDate, toDate) = GetOverviewCustomRange();
        var failedReads = await OverviewLanes.RefreshAsync(GetWindowHoursBack(), fromDate, toDate, timer);
        /* A lane that did not read is drawn as failed, and the tab is not refreshed: the status line names the reads instead. */
        if (failedReads is not null)
            throw new ViewerReadsFailedException(failedReads);
    }

    /* LoadHealthAsync now lives in ViewerServerTab.CollectionHealth.cs (W1i moved it there with the
       Collection Health sub-tabs), and LoadQueriesAsync now lives in ViewerServerTab.Queries.cs — it
       dispatches to the Queries tab's active sub-tab (Top Queries / Top Procedures / Query Store),
       loading that grid + its slicer + (when Compare is active) its comparison grid. */

    /* LoadBlockingAsync now lives in ViewerServerTab.Blocking.cs — it dispatches to the Blocking tab's
       active sub-tab (Trends / Current Waits / Blocked Process Reports) instead of loading the grid
       directly. */

    /* The Overview's rendering now lives entirely in the copied CorrelatedTimelineLanesControl
       (OverviewLanes); wave-4's RenderCpuTrend / RenderWaitCategoryTrend and their reads
       (ViewerDataService.Trends.cs) were superseded by the lanes and removed. */
}
