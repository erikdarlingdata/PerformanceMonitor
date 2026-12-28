/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Controls.Primitives;
using System.ComponentModel;
using System.Windows.Data;
using System.Windows.Threading;
using Microsoft.Data.SqlClient;
using Microsoft.Win32;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    private readonly ServerConnection _server;
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    public int ServerId => _serverId;
    public ServerConnection Server => _server;

    /// <summary>The server name line at the top of the tab (#7212). Only the text: the tab keeps its server record and its store key.</summary>
    public void ShowServerName(ServerConnection server)
    {
        ServerNameText.Text = server.ReadOnlyIntent ? $"{server.DisplayName} (Read-Only)" : server.DisplayName;
    }
    private readonly CredentialResolver _credentialResolver;
    private readonly DispatcherTimer _refreshTimer;
    /* #8367: the window whose Closed event stops _refreshTimer; see HookHostWindowClosed. */
    private Window? _hostWindow;
    private bool _refreshPendingWhileHidden;
    private bool _isRefreshing;
    /* Re-entrancy latch for the Ctrl+V plan-paste handler (#2870). #2837's async clipboard retry keeps the UI
       pump responsive but yields the thread for the ~175 ms can't-open retry window; the old Thread.Sleep had
       incidentally serialized input, so a HELD Ctrl+V (OS key-repeat) could put several reads in flight at once
       and open several "Pasted Plan" tabs. While a paste is running the repeat is dropped (its key is still
       claimed via e.Handled). */
    private bool _pasteInProgress;
    // Guards the visible-tab auto-refresh during an Active Queries drill-down:
    // SelectActiveQueriesForDrillDown() sets this before flipping to Queries → Active Queries so
    // MainTabControl_SelectionChanged skips its refresh and doesn't clobber the filtered snapshot
    // the drill-down loads next (async race).
    private bool _suppressActiveQueriesAutoRefresh;
    private readonly ChartRenderHelper _chartHelper = new();
    private FirstPaintLoading? _firstPaint;
    /// <summary>#8647: puts "Loading..." where a sub-tab's empty-state sentence goes until its first read returns, and takes it away when that pass ends.</summary>
    private FirstPaintLoading FirstPaint => _firstPaint ??= new FirstPaintLoading(_chartHelper, ApplyTheme,
        QueriesSubTabControl, CpuSubTabControl, MemorySubTabControl, BlockingSubTabControl, SystemEventsSubTabControl, ConfigChangesSubTabControl);
    private List<SelectableItem> _waitTypeItems = new();
    private List<string> _waitTypesByWaitTime = new();
    private List<SelectableItem> _perfmonCounterItems = new();
    /* #1319: per-server global database filter (display-only). Empty set = "All" (unfiltered). */
    private readonly HashSet<string> _selectedDatabases = new(StringComparer.Ordinal); // As the reads compare: two databases can differ only by case (#13662).
    private List<SelectableItem> _databaseFilterItems = new();
    private bool _isUpdatingDatabaseFilterSelection;
    /// <summary>The database filter as a reader argument: null (= All, unfiltered) when nothing is selected.</summary>
    private IReadOnlyList<string>? SelectedDatabaseFilter => _selectedDatabases.Count == 0 ? null : _selectedDatabases.ToList();
    private ChartHoverHelper? _waitStatsHover;
    private ChartHoverHelper? _perfmonHover;
    private ChartHoverHelper? _cpuHover;
    private ChartHoverHelper? _memoryHover;
    private ChartHoverHelper? _tempDbHover;
    private ChartHoverHelper? _tempDbSizeHover;
    private ChartHoverHelper? _tempDbFileIoHover;
    private ChartHoverHelper? _fileIoReadHover;
    private ChartHoverHelper? _fileIoWriteHover;
    private ChartHoverHelper? _fileIoReadThroughputHover;
    private ChartHoverHelper? _fileIoWriteThroughputHover;
    private ChartHoverHelper? _collectorDurationHover;
    private ChartHoverHelper? _queryDurationTrendHover;
    private ChartHoverHelper? _procDurationTrendHover;
    private ChartHoverHelper? _queryStoreDurationTrendHover;
    private ChartHoverHelper? _executionCountTrendHover;
    private ChartHoverHelper? _lockWaitTrendHover;
    private ChartHoverHelper? _blockingTrendHover;
    private ChartHoverHelper? _deadlockTrendHover;
    private ChartHoverHelper? _memoryClerksHover;
    private ChartHoverHelper? _memoryGrantSizingHover;
    private ChartHoverHelper? _memoryGrantActivityHover;
    private ChartHoverHelper? _memoryPressureEventsHover;
    private ChartHoverHelper? _currentWaitsDurationHover;
    private ChartHoverHelper? _currentWaitsBlockedHover;

    /* Query heatmap */
    private HeatmapResult? _lastHeatmapResult;
    private ScottPlot.Plottables.Heatmap? _heatmapPlottable;
    private System.Windows.Controls.Primitives.Popup? _heatmapPopup;
    private TextBlock? _heatmapPopupText;

    /* Memory clerks picker */
    private List<SelectableItem> _memoryClerkItems = new();
    private List<string> _memoryClerksBySize = new();
    private bool _isUpdatingMemoryClerkSelection;

    /* Column filtering */
    private readonly Dictionary<DataGrid, IDataGridFilterManager> _filterManagers = new();
    private DataGridFilterManager<QuerySnapshotRow>? _querySnapshotsFilterMgr;
    private DataGridFilterManager<QueryStatsRow>? _queryStatsFilterMgr;
    private DataGridFilterManager<ProcedureStatsRow>? _procStatsFilterMgr;
    private DataGridFilterManager<QueryStoreRow>? _queryStoreFilterMgr;
    private DataGridFilterManager<PlanCorrectionRow>? _planCorrectionFilterMgr;
    private DataGridFilterManager<BlockedProcessReportRow>? _blockedProcessFilterMgr;
    private DataGridFilterManager<DeadlockProcessDetail>? _deadlockFilterMgr;
    private DataGridFilterManager<RunningJobRow>? _runningJobsFilterMgr;
    private DataGridFilterManager<LongQueryCompletionRow>? _longQueryFilterMgr;
    private DataGridFilterManager<ServerConfigRow>? _serverConfigFilterMgr;
    private DataGridFilterManager<DatabaseConfigRow>? _databaseConfigFilterMgr;
    private DataGridFilterManager<DatabaseScopedConfigRow>? _dbScopedConfigFilterMgr;
    private DataGridFilterManager<QueryStoreHealthRow>? _queryStoreHealthFilterMgr;
    private DataGridFilterManager<AutomaticTuningRow>? _automaticTuningFilterMgr;
    private DataGridFilterManager<TraceFlagRow>? _traceFlagsFilterMgr;
    private DataGridFilterManager<ConfigAuditGridRow>? _configAuditFilterMgr;
    private readonly AnalysisService _configAuditAnalysis;
    private DataGridFilterManager<CollectorHealthRow>? _collectionHealthFilterMgr;
    private readonly PerformanceMonitorLite.Mcp.McpCollectorRunTimes? _collectorRunTimes;
    private DataGridFilterManager<CollectionLogRow>? _collectionLogFilterMgr;
    private DataGridFilterManager<LatchStatsSnapshotRow>? _latchStatsFilterMgr;
    private DataGridFilterManager<SpinlockStatsSnapshotRow>? _spinlockStatsFilterMgr;
    /* System Events tab: one filter manager per grid category (the two chart sub-tabs have no grid). */
    private DataGridFilterManager<SchedulerIssueRow>? _seSchedulerFilterMgr;
    private DataGridFilterManager<SevereErrorRow>? _seSevereErrorFilterMgr;
    private DataGridFilterManager<MemoryConditionsRow>? _seMemoryConditionsFilterMgr;
    private DataGridFilterManager<MemoryBrokerRow>? _seMemoryBrokerFilterMgr;
    private DataGridFilterManager<MemoryNodeOomRow>? _seMemoryNodeOomFilterMgr;
    private DataGridFilterManager<SignificantWaitRow>? _seSignificantWaitsFilterMgr;
    private DataGridFilterManager<CpuTasksRow>? _seCpuTasksFilterMgr;
    private DataGridFilterManager<SystemHealthEntryRow>? _seEntriesFilterMgr;
    private DataGridFilterManager<IoIssuesRow>? _seIoIssuesFilterMgr;
    private DataGridFilterManager<DefaultTraceEventRow>? _seDefaultTraceFilterMgr;
    /* Configuration Changes tab: one filter manager per sub-tab grid. */
    private DataGridFilterManager<ServerConfigChangeRow>? _serverConfigChangesFilterMgr;
    private DataGridFilterManager<DatabaseConfigChangeRow>? _databaseConfigChangesFilterMgr;
    private DataGridFilterManager<TraceFlagChangeRow>? _traceFlagChangesFilterMgr;
    /* #7181: owns the Get Actual Plan token so closing the tab stops a re-run that has no command timeout. */
    private readonly ActualPlanRunScope _actualPlanRun = new();
    private bool _actualPlanRequestOpen;

    /// <summary>
    /// This server's clock: its time zone where one was collected, else the fixed offset the connect probe read (#4766). Re-read
    /// on every refresh by <see cref="RefreshServerClockAsync"/>.
    /// </summary>
    public ServerClock ServerClock => _serverClock;
    private volatile ServerClock _serverClock;

    /// <summary>This server's UTC offset in minutes right now. A chart that spans a daylight-saving change
    /// converts each time through <see cref="ServerClock"/> instead of adding this one value to all of them.</summary>
    public int UtcOffsetMinutes => _serverClock.OffsetMinutesAt(DateTime.UtcNow);

    /// <summary>
    /// The header's status line until the server's first collection has run, so an Overview chart with no rows meanwhile reads as
    /// loading. It does not say the charts are empty, since they may show stored data (#8621). Refresh passes that show stored data
    /// keep it. An error replaces it.
    /// </summary>
    internal const string ConnectingStatusText = "Connecting... waiting for the first collection";

    private bool _awaitingFirstCollection = true;

    /// <summary>The gap after the status text, and the "..." button that shows once a control of the row has moved into its menu.</summary>
    private const double ToolbarRoomBesideStatus = 8 + 48;

    /// <summary>
    /// #13796: gives the status text the width its row has left beside the controls that never move into the "..." menu. The width comes from the
    /// panel around the toolbar: a toolbar whose content is too wide reports its own width, not the room it has.
    /// </summary>
    private void FitStatusText(object sender, SizeChangedEventArgs e) =>
        ConnectionStatusText.MaxWidth = Math.Max(0, ServerToolbarRows.ActualWidth - ToolbarRoomBesideStatus
            - ServerNameText.DesiredSize.Width - RefreshDataButton.DesiredSize.Width - AutoRefreshPanel.DesiredSize.Width);

    /// <summary>The host's word that the first collection for this tab has run (or will not). The header is worded from the refresh at
    /// once, so a collection that fails with auto-refresh off does not leave it saying "Connecting".</summary>
    internal void FirstCollectionFinished()
    {
        _awaitingFirstCollection = false;
        if (ConnectionStatusText.Text == ConnectingStatusText)
            ConnectionStatusText.Text = LastRefreshText();
        if (_statusUnderReadError == ConnectingStatusText)
            _statusUnderReadError = LastRefreshText();
    }

    /// <summary>
    /// The Queries tab's window as two UTC instants, resolved once per refresh pass from <paramref name="nowUtc"/> and handed to the
    /// grid read and the strip load alike, so the strip's window is the grid's window whatever the clock says when each read runs.
    /// </summary>
    internal static (DateTime StartUtc, DateTime EndUtc) QueriesWindowUtc(int hoursBack, DateTime? fromDate, DateTime? toDate, DateTime nowUtc)
        => LocalDataService.GetTimeRange(hoursBack, fromDate, toDate, nowUtc);

    private readonly bool _hasMsdbAccess;
    /* The connection check's AWS RDS flag (the rdsadmin database exists). It stays false when that check failed. */
    private readonly AwsRdsKind _awsRdsKind;
    private readonly bool _isCloudSql;
    /* The connection check's SERVERPROPERTY('EngineEdition'), or 0 when that check failed. RefreshEngineEditionAsync then
       fills it from the newest collected server_properties row, the row Lite's MCP tools read, so a tab opened while the
       server was unreachable still knows what it is. */
    private int _engineEdition;
    private bool _isAzureSqlDatabase => _engineEdition == ServerHardwareScope.AzureSqlDatabaseEngineEdition;
    /* Live probe of the opt-in long-query completion collector's enabled flag (#1496), so the Long
       Queries tab shows an explicit "trace is OFF" empty-state banner when it is disabled — read fresh
       each refresh so toggling it in the schedule editor updates the banner without reopening the tab. */
    private readonly Func<bool> _isLongQueryTraceEnabled;
    /* #8541: the query_store_health collector's schedule on this server (null when the schedules do not hold it), read fresh
       each time the Query Store panel's window comes back empty, so the panel says whether a newer health capture is coming and
       at what cadence. */
    private readonly Func<CollectorSchedule?> _queryStoreHealthSchedule;

    /// <summary>
    /// Raised after each data refresh with alert counts for tab badge display.
    /// </summary>
    public event Action<int, int, DateTime?>? AlertCountsChanged; /* blockingCount, deadlockCount, latestEventTimeUtc */
    public event Action<TimeRangeSpec>? ApplyTimeRangeRequested; /* the range to hold on the other tabs (#5562) */
    public event Func<Task>? ManualRefreshRequested;
    public event Action<ServerConnection>? PersistServerRequested; /* #1319: persist ViewFilterDatabases via ServerManager */

    public ServerTab(ServerConnection server, DuckDbInitializer duckDb, CredentialResolver credentialResolver, int utcOffsetMinutes = 0, bool hasMsdbAccess = true, int sqlEngineEdition = 0, Func<bool>? isLongQueryTraceEnabled = null, AwsRdsKind awsRdsKind = AwsRdsKind.None, Func<CollectorSchedule?>? queryStoreHealthSchedule = null, int sqlMajorVersion = 0, McpCollectorRunTimes? collectorRunTimes = null, bool isCloudSql = false)
    {
        (_activeQueriesReads, _queryStatsReads, _procStatsReads, _queryStoreGridReads) = (new(QueriesChoice), new(QueriesChoice), new(QueriesChoice), new(QueriesChoice));
        (_blockedProcessReads, _deadlockReads) = (new(QueriesChoice), new(QueriesChoice));
        InitializeComponent();
        PerformanceMonitor.Ui.ChartPairLayout.Attach(CurrentWaitsScroll, CurrentWaitsGrid, CurrentWaitsFirstCard, CurrentWaitsSecondCard, CurrentWaitsGrid.RowDefinitions[2]); // #8219: side by side when the tab is too short for both stacked
        DataGridNumberHeaders.Apply(this); // #8223: a number column's header on the same edge as its values
        // #7385: the chart groups scroll below their floor; the wheel over a chart stays that chart's zoom.
        ChartLayout.KeepWheelOnPlot(
            QueryDurationTrendChart, ProcDurationTrendChart, QueryStoreDurationTrendChart, ExecutionCountTrendChart,
            MemoryGrantSizingChart, MemoryGrantActivityChart, FileIoReadChart, FileIoWriteChart,
            FileIoReadThroughputChart, FileIoWriteThroughputChart, TempDbChart, TempDbSizeChart, TempDbFileIoChart,
            LockWaitTrendChart, BlockingTrendChart, DeadlockTrendChart,
            BlockingDurationChart, BlockingTotalDurationChart, DeadlockWaitChart, DeadlockTotalWaitChart,
            CurrentWaitsDurationChart, CurrentWaitsBlockedChart, LatchStatsChart, SpinlockStatsChart,
            BadPagesChart, DumpRequestsChart, AccessViolationsChart, WriteAccessViolationsChart,
            NonYieldingTasksChart, LatchWarningsChart, SickSpinlocksChart, CpuComparisonChart,
            MemoryChart, CpuSchedulerChart, CpuChart);
        QueryTagFilterCombo.ItemsSource = new[] { PerformanceMonitorLite.Helpers.QueryTagGrid.AllChoice };
        QueryTagFilterCombo.SelectedIndex = 0;
        SetupBarCellMaxes();

        _server = server;
        /* #5565: every filtered grid below this tab keeps its column filters across a restart under this server. */
        ColumnFilterScope.SetServer(this, server.Id);
        /* Default to "enabled" when no probe is supplied so the empty-state banner never falsely claims
           the trace is off; MainWindow always wires the live schedule probe. */
        _isLongQueryTraceEnabled = isLongQueryTraceEnabled ?? (() => true);
        /* No schedule when no probe is supplied, which the panel reads as the shipped one (enabled, hourly); MainWindow wires
           the live schedule probe. */
        _queryStoreHealthSchedule = queryStoreHealthSchedule ?? (() => null);
        _collectorRunTimes = collectorRunTimes;
        foreach (var db in _server.ViewFilterDatabases)
            _selectedDatabases.Add(db);
        _dataService = new LocalDataService(duckDb)
        {
            RegisteredAtUtcLookup = id => id == _serverId ? _server.RegisteredAtUtc : null,
            EngineGatedLookup = (id, collector) =>
                id == _serverId && Mcp.McpEngineCapability.IsEngineGated(_engineEdition, _awsRdsKind, _sqlMajorVersion, collector),
            LiveEngineEditionLookup = id => id == _serverId ? _engineEdition : CollectorEngineCapability.UnknownEngineEdition,
        };
        _configAuditAnalysis = new AnalysisService(duckDb);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        _credentialResolver = credentialResolver;
        _serverClock = ServerClock.FixedOffset(utcOffsetMinutes);
        _hasMsdbAccess = hasMsdbAccess;
        _awsRdsKind = awsRdsKind;
        _isCloudSql = isCloudSql;
        _engineEdition = sqlEngineEdition;
        /* #9099: the major the connection check read. The stored server_properties row cannot be the only source: on a server below SQL Server 2016 that
           collector never runs, so the stored version would stay unknown (assumed newest) for good. */
        _sqlMajorVersion = sqlMajorVersion;
        ServerTimeHelper.ActiveServerClock = _serverClock;

        ShowServerName(server);
        ShowMasterFiguresNote();
        ConnectionStatusText.Text = ConnectingStatusText;

        /* Apply default time range from settings */
        /* #5562: the shared picker. The zone is read lazily (display mode, this tab's own server clock), so a mode switch
           or a refreshed clock needs only RangePicker.Refresh(). The saved default is default_time_range, else
           default_time_range_hours through FromLegacyHours; Value does not raise RangeChanged, so this restore neither
           persists nor refreshes. */
        RangePicker.ZoneProvider = GetPickerZone;
        RangePicker.Value = App.DefaultTimeRange;
        RangePicker.DataStartUtc = LiteTimeRange.DataStartFor(null, DateTime.UtcNow);

        /* #3479: restore the auto-refresh toggle and interval the same way the time range is restored
           above — from the App-level setting, before _refreshTimer exists. Setting these fires their
           Changed handlers, which no-op on the _refreshTimer null guard, so the restore cannot
           save-echo the values it just loaded or poke a timer that is not built yet; the switch's
           default arm keeps the XAML defaults (checked, one minute) as the fresh-install fallback. */
        AutoRefreshIntervalCombo.SelectedIndex = AutoRefreshIndexForSeconds(App.AutoRefreshIntervalSeconds);
        AutoRefreshCheckBox.IsChecked = App.AutoRefreshEnabled;

        _refreshTimer = new DispatcherTimer();
        /* #5371: a tick is a poll. When a tab-switch read or an earlier refresh is still running (or waiting to
           replay) the data is being refreshed right now, so the tick starts nothing and queues nothing. */
        _refreshTimer.Tick += async (s, e) =>
        {
            await RefreshAllDataOnTimerAsync();
        };
        /* The interval comes off the just-restored combo through the same call a live selection change
           makes, so the constructor and AutoRefreshInterval_Changed cannot disagree about what an index
           means. Start was unconditional when the box could only ever construct checked; now that it can
           restore unchecked, an ungated Start would mean "unchecked, but refreshing anyway" until the
           first toggle. */
        UpdateAutoRefreshInterval();
        if (AutoRefreshCheckBox.IsChecked == true)
        {
            _refreshTimer.Start();
        }

        /* #8367: a DispatcherTimer is rooted by its dispatcher, so a tab whose window has closed would otherwise keep polling on
           that thread for the life of the process. Unloaded cannot tell that apart from a tab switch (a TabControl unloads the
           tab it switches away from, and the tab stays in its window), so the window's own Closed event is what stops it. */
        Loaded += HookHostWindowClosed;

        /* When this tab isn't selected the timer skips its data refresh (see RefreshAllDataAsync);
           refresh once when it becomes visible again so it isn't showing stale data on return. */
        IsVisibleChanged += (s, e) =>
        {
            if (IsVisible && _refreshPendingWhileHidden)
            {
                _refreshPendingWhileHidden = false;
                /* #9366: coming back to this server tab is the pick its pending read answers. */
                _ = RefreshAllDataAsync(LoadStarter.TabPick);
            }
        };

        /* Show warning on Running Jobs tab if login lacks msdb access, except where the collector cannot run at all */
        RunningJobsMsdbWarning.Visibility = RunningJobsMsdbWarningVisibility(_hasMsdbAccess, _isAzureSqlDatabase, _awsRdsKind);

        /* Sync time display mode picker */
        var modeTag = ServerTimeHelper.CurrentDisplayMode.ToString();
        for (int i = 0; i < TimeDisplayModeBox.Items.Count; i++)
        {
            if (TimeDisplayModeBox.Items[i] is ComboBoxItem item && item.Tag?.ToString() == modeTag)
            {
                TimeDisplayModeBox.SelectedIndex = i;
                break;
            }
        }

        /* Initialize column filter managers */
        InitializeFilterManagers();

        /* Fix DataGrid copy — StackPanel headers copy as type name without this */
        foreach (var grid in new DataGrid[] { QuerySnapshotsGrid, QueryStatsGrid, ProcedureStatsGrid,
            QueryStoreGrid, QueryStoreRegressionsGrid, ResourceSemaphorePressureGrid, ResourceSemaphoreGrid,
            PlanCorrectionGrid, BlockedProcessReportGrid, DeadlockGrid, RunningJobsGrid,
            ServerConfigGrid, DatabaseConfigGrid, DatabaseScopedConfigGrid, AutomaticTuningGrid, TraceFlagsGrid, ConfigAuditGrid,
            CollectionHealthGrid, CollectionLogGrid, SweepPressureStatsGrid, HeaviestCollectorsGrid, AlertingReadsGrid, LatchStatsGrid, SpinlockStatsGrid,
            SchedulerIssuesGrid, SevereErrorsGrid, MemoryConditionsGrid,
            MemoryBrokerGrid, MemoryNodeOomGrid, SignificantWaitsGrid, CpuTasksGrid, IoIssuesGrid, SystemHealthEntriesGrid,
            DefaultTraceGrid, ServerConfigChangesGrid, DatabaseConfigChangesGrid, TraceFlagChangesGrid })
        {
            grid.CopyingRowClipboardContent += DataGridClipboardBehavior.FixHeaderCopy;
        }

        /* Apply theme immediately so charts don't flash white before data loads */
        ApplyTheme(WaitStatsChart);
        _chartHelper.RefreshLoadingChart(WaitStatsChart, "Wait Stats", ""); // #8086, #8647: not the default -10 to 10 axes before the first read, and not "No data" before a read found none
        ApplyTheme(QueryDurationTrendChart);
        ApplyTheme(ProcDurationTrendChart);
        ApplyTheme(QueryStoreDurationTrendChart);
        ApplyTheme(ExecutionCountTrendChart);
        ApplyTheme(CpuChart);
        ApplyTheme(MemoryChart);
        ApplyTheme(MemoryClerksChart);
        ApplyTheme(MemoryGrantSizingChart);
        ApplyTheme(MemoryGrantActivityChart);
        ApplyTheme(MemoryPressureEventsChart);
        ApplyTheme(FileIoReadChart);
        ApplyTheme(FileIoWriteChart);
        ApplyTheme(FileIoReadThroughputChart);
        ApplyTheme(FileIoWriteThroughputChart);
        ApplyTheme(TempDbChart);
        ApplyTheme(TempDbFileIoChart);
        ApplyTheme(LockWaitTrendChart);
        ApplyTheme(BlockingTrendChart);
        ApplyTheme(DeadlockTrendChart);
        ApplyTheme(CurrentWaitsDurationChart);
        ApplyTheme(CurrentWaitsBlockedChart);
        ApplyTheme(PerfmonChart);
        ApplyTheme(CollectorDurationChart);
        ApplyTheme(QueryHeatmapChart);

        /* Chart hover tooltips */
        CorrelatedLanes.Initialize(_dataService, _serverId, GetPickerZone);
        /* #4766: the six slicers word their time axis and range caption in the tab's display zone. */
        foreach (var slicer in new[] { ActiveQueriesSlicer, QueryStatsSlicer, ProcStatsSlicer, QueryStoreSlicer, BlockingSlicer, DeadlockSlicer })
            slicer.DisplayZone = GetPickerZone;
        CorrelatedLanes.ShowActiveQueriesRequested += OnActiveQueriesDrillDown;
        _waitStatsHover = new ChartHoverHelper(WaitStatsChart, "ms/sec", displayZone: GetPickerZone);
        _perfmonHover = new ChartHoverHelper(PerfmonChart, "", displayZone: GetPickerZone);
        _cpuHover = new ChartHoverHelper(CpuChart, "%", displayZone: GetPickerZone);
        _memoryHover = new ChartHoverHelper(MemoryChart, "GB", displayZone: GetPickerZone);
        _tempDbHover = new ChartHoverHelper(TempDbChart, "MB", displayZone: GetPickerZone);
        _tempDbSizeHover = new ChartHoverHelper(TempDbSizeChart, "MB", displayZone: GetPickerZone);
        _tempDbFileIoHover = new ChartHoverHelper(TempDbFileIoChart, "ms", displayZone: GetPickerZone);
        _fileIoReadHover = new ChartHoverHelper(FileIoReadChart, "ms", displayZone: GetPickerZone);
        _fileIoWriteHover = new ChartHoverHelper(FileIoWriteChart, "ms", displayZone: GetPickerZone);
        _fileIoReadThroughputHover = new ChartHoverHelper(FileIoReadThroughputChart, "MB/s", displayZone: GetPickerZone);
        _fileIoWriteThroughputHover = new ChartHoverHelper(FileIoWriteThroughputChart, "MB/s", displayZone: GetPickerZone);
        _collectorDurationHover = new ChartHoverHelper(CollectorDurationChart, "ms", displayZone: GetPickerZone);
        _queryDurationTrendHover = new ChartHoverHelper(QueryDurationTrendChart, "ms/sec", displayZone: GetPickerZone);
        _procDurationTrendHover = new ChartHoverHelper(ProcDurationTrendChart, "ms/sec", displayZone: GetPickerZone);
        _queryStoreDurationTrendHover = new ChartHoverHelper(QueryStoreDurationTrendChart, "ms/sec", displayZone: GetPickerZone);
        _executionCountTrendHover = new ChartHoverHelper(ExecutionCountTrendChart, "/sec", displayZone: GetPickerZone);
        _lockWaitTrendHover = new ChartHoverHelper(LockWaitTrendChart, "ms/sec", displayZone: GetPickerZone);
        _blockingTrendHover = new ChartHoverHelper(BlockingTrendChart, PerformanceMonitor.Ui.BlockingTrendLabels.ReportsUnit, displayZone: GetPickerZone);
        _deadlockTrendHover = new ChartHoverHelper(DeadlockTrendChart, "deadlocks", displayZone: GetPickerZone);
        _memoryClerksHover = new ChartHoverHelper(MemoryClerksChart, "MB", displayZone: GetPickerZone);
        _memoryGrantSizingHover = new ChartHoverHelper(MemoryGrantSizingChart, "MB", displayZone: GetPickerZone);
        _memoryGrantActivityHover = new ChartHoverHelper(MemoryGrantActivityChart, "", displayZone: GetPickerZone);
        _memoryPressureEventsHover = new ChartHoverHelper(MemoryPressureEventsChart, "events", displayZone: GetPickerZone);
        _currentWaitsDurationHover = new ChartHoverHelper(CurrentWaitsDurationChart, "ms", displayZone: GetPickerZone);
        _currentWaitsBlockedHover = new ChartHoverHelper(CurrentWaitsBlockedChart, "sessions", displayZone: GetPickerZone);

        /* Latch/spinlock charts: theme + hover up front (own partial, mirrors Darling's tab file) */
        InitializeLatchSpinlockCharts();

        /* CPU Scheduler / Plan Cache / Session Stats charts: theme + hover up front (own partials,
           mirror Darling's tab files) so they don't flash white before the tabs' first load. */
        InitializeCpuSchedulerChart();
        InitializePlanCacheChart();
        InitializeSessionStatsChart();

        /* System Events Corruption/Contention counter charts: theme + hover up front (own partial,
           mirrors Darling's SystemHealthCharts). */
        InitializeSystemHealthCharts();

        /* Blocking Stats severity charts: theme + hover up front (own partial, mirrors Darling's
           Blocking Stats sub-tab) so the four charts don't flash white before the sub-tab's first load. */
        InitializeBlockingStatsCharts();

        /* Query heatmap hover popup */
        _heatmapPopupText = new TextBlock
        {
            Foreground = new SolidColorBrush(System.Windows.Media.Color.FromRgb(0xE0, 0xE0, 0xE0)),
            FontSize = 13,
            MaxWidth = 450,
            TextTrimming = TextTrimming.CharacterEllipsis
        };
        _heatmapPopup = new System.Windows.Controls.Primitives.Popup
        {
            PlacementTarget = QueryHeatmapChart,
            Placement = System.Windows.Controls.Primitives.PlacementMode.Relative,
            IsHitTestVisible = false,
            AllowsTransparency = true,
            Child = new Border
            {
                Background = new SolidColorBrush(System.Windows.Media.Color.FromRgb(0x33, 0x33, 0x33)),
                BorderBrush = new SolidColorBrush(System.Windows.Media.Color.FromRgb(0x55, 0x55, 0x55)),
                BorderThickness = new Thickness(1),
                CornerRadius = new CornerRadius(3),
                Padding = new Thickness(8, 4, 8, 4),
                Child = _heatmapPopupText
            }
        };
        /* Heatmap mouse events wired up in XAML */
        var heatmapMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(QueryHeatmapChart, "Query_Heatmap", revertAction: RevertChartAxes, displayZone: GetPickerZone,
            exportRows: () => _lastHeatmapResult is { } shown ? ChartExportRows.OfHeatmap(shown.TimeBuckets, shown.BucketLabels, shown.Intensities) : []);
        var heatmapDrillDown = new MenuItem { Header = "Show _Active Queries at This Time" };
        heatmapMenu.Items.Insert(0, heatmapDrillDown);
        heatmapMenu.Items.Insert(1, new Separator());
        heatmapMenu.Opened += (s, _) =>
        {
            if (_lastHeatmapResult == null || _heatmapPlottable == null || _lastHeatmapResult.TimeBuckets.Length == 0)
            {
                heatmapDrillDown.IsEnabled = false;
                return;
            }
            var mpos = System.Windows.Input.Mouse.GetPosition(QueryHeatmapChart);
            var mdpi = VisualTreeHelper.GetDpi(QueryHeatmapChart);
            var mpixel = new ScottPlot.Pixel((float)(mpos.X * mdpi.DpiScaleX), (float)(mpos.Y * mdpi.DpiScaleY));
            var mcoords = QueryHeatmapChart.Plot.GetCoordinates(mpixel);
            var (mCol, _) = _heatmapPlottable.GetIndexes(mcoords);
            if (mCol >= 0 && mCol < _lastHeatmapResult.TimeBuckets.Length)
            {
                heatmapDrillDown.Tag = _lastHeatmapResult.TimeBuckets[mCol];
                heatmapDrillDown.IsEnabled = true;
            }
            else
            {
                heatmapDrillDown.IsEnabled = false;
            }
        };
        heatmapDrillDown.Click += (s, _) =>
        {
            if (heatmapDrillDown.Tag is DateTime bucketTime)
                OnHeatmapDrillDown(bucketTime);
        };

        /* Chart context menus (right-click save/export) */
        var waitStatsMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(WaitStatsChart, "Wait_Stats", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddWaitDrillDownMenuItem(WaitStatsChart, waitStatsMenu);
        var queryDurationTrendMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(QueryDurationTrendChart, "Query_Duration_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(QueryDurationTrendChart, queryDurationTrendMenu, _queryDurationTrendHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var procDurationTrendMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(ProcDurationTrendChart, "Procedure_Duration_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(ProcDurationTrendChart, procDurationTrendMenu, _procDurationTrendHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var queryStoreDurationTrendMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(QueryStoreDurationTrendChart, "QueryStore_Duration_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(QueryStoreDurationTrendChart, queryStoreDurationTrendMenu, _queryStoreDurationTrendHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var executionCountTrendMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(ExecutionCountTrendChart, "Execution_Count_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(ExecutionCountTrendChart, executionCountTrendMenu, _executionCountTrendHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var cpuMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(CpuChart, "CPU_Usage", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(CpuChart, cpuMenu, _cpuHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var memoryMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(MemoryChart, "Memory_Usage", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(MemoryChart, memoryMenu, _memoryHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var memoryClerksMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(MemoryClerksChart, "Memory_Clerks", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(MemoryClerksChart, memoryClerksMenu, _memoryClerksHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var memoryGrantSizingMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(MemoryGrantSizingChart, "Memory_Grant_Sizing", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(MemoryGrantSizingChart, memoryGrantSizingMenu, _memoryGrantSizingHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var memoryGrantActivityMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(MemoryGrantActivityChart, "Memory_Grant_Activity", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(MemoryGrantActivityChart, memoryGrantActivityMenu, _memoryGrantActivityHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var memoryPressureEventsMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(MemoryPressureEventsChart, "Memory_Pressure_Events", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(MemoryPressureEventsChart, memoryPressureEventsMenu, _memoryPressureEventsHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var fileIoReadMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(FileIoReadChart, "File_IO_Read_Latency", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(FileIoReadChart, fileIoReadMenu, _fileIoReadHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var fileIoWriteMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(FileIoWriteChart, "File_IO_Write_Latency", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(FileIoWriteChart, fileIoWriteMenu, _fileIoWriteHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var fileIoReadThroughputMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(FileIoReadThroughputChart, "File_IO_Read_Throughput", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(FileIoReadThroughputChart, fileIoReadThroughputMenu, _fileIoReadThroughputHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var fileIoWriteThroughputMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(FileIoWriteThroughputChart, "File_IO_Write_Throughput", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(FileIoWriteThroughputChart, fileIoWriteThroughputMenu, _fileIoWriteThroughputHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var tempDbMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(TempDbChart, "TempDB_Stats", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(TempDbChart, tempDbMenu, _tempDbHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var tempDbSizeMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(TempDbSizeChart, "TempDB_Allocated_Size", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(TempDbSizeChart, tempDbSizeMenu, _tempDbSizeHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var tempDbFileIoMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(TempDbFileIoChart, "TempDB_File_IO", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(TempDbFileIoChart, tempDbFileIoMenu, _tempDbFileIoHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var lockWaitMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(LockWaitTrendChart, "Lock_Wait_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(LockWaitTrendChart, lockWaitMenu, _lockWaitTrendHover, "Show _Blocking at This Time", OnBlockingDrillDown);
        var blockingMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(BlockingTrendChart, "Blocking_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(BlockingTrendChart, blockingMenu, _blockingTrendHover, "Show _Blocking at This Time", OnBlockingDrillDown);
        var deadlockMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(DeadlockTrendChart, "Deadlock_Trends", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(DeadlockTrendChart, deadlockMenu, _deadlockTrendHover, "Show Deadloc_ks at This Time", OnDeadlockDrillDown);
        var currentWaitsDurationMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(CurrentWaitsDurationChart, "Current_Waits_Duration", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(CurrentWaitsDurationChart, currentWaitsDurationMenu, _currentWaitsDurationHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var currentWaitsBlockedMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(CurrentWaitsBlockedChart, "Current_Waits_Blocked", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(CurrentWaitsBlockedChart, currentWaitsBlockedMenu, _currentWaitsBlockedHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        var perfmonMenu = Helpers.ContextMenuHelper.SetupChartContextMenu(PerfmonChart, "Perfmon_Counters", revertAction: RevertChartAxes, displayZone: GetPickerZone);
        AddChartDrillDownMenuItem(PerfmonChart, perfmonMenu, _perfmonHover, "Show _Active Queries at This Time", OnActiveQueriesDrillDown);
        Helpers.ContextMenuHelper.SetupChartContextMenu(CollectorDurationChart, "Collector_Duration", revertAction: RevertChartAxes, displayZone: GetPickerZone);

        /* Subscribe for the life of the tab. Do NOT unsubscribe on Unloaded — a TabControl fires
           Unloaded when you switch to another tab, which would permanently detach this handler so
           the charts stop following theme changes after the first tab switch. Unsubscribed in
           DisposeChartHelpers (called from MainWindow.CloseServerTab) when the tab is closed. */
        ThemeManager.ThemeChanged += OnThemeChanged;

        ActiveQueriesSlicer.RangeChanged += OnActiveQueriesSlicerChanged;
        QueryStatsSlicer.RangeChanged += OnQueryStatsSlicerChanged;
        ProcStatsSlicer.RangeChanged += OnProcStatsSlicerChanged;
        QueryStoreSlicer.RangeChanged += OnQueryStoreSlicerChanged;
        BlockingSlicer.RangeChanged += OnBlockingSlicerChanged;
        DeadlockSlicer.RangeChanged += OnDeadlockSlicerChanged;

        /* Initial load is triggered by MainWindow.ConnectToServer calling RefreshData()
           after collectors finish - no Loaded handler needed */

        KeyDown += ServerTab_KeyDown;
        Focusable = true;
    }

    private async void ServerTab_KeyDown(object sender, System.Windows.Input.KeyEventArgs e)
    {
        if (e.Key == System.Windows.Input.Key.V &&
            System.Windows.Input.Keyboard.Modifiers == System.Windows.Input.ModifierKeys.Control &&
            e.OriginalSource is not System.Windows.Controls.TextBox &&
            PlanViewerTabItem.IsSelected)
        {
            // Claim the paste gesture during event routing, before the async read yields on the retry path
            // (#2837): setting e.Handled after the await would leave the key event unsuppressed.
            e.Handled = true;
            // Re-entrancy guard (#2870): the async retry window yields the UI thread, so a HELD Ctrl+V
            // (OS key-repeat) could otherwise put several reads in flight at once and open several tabs.
            // Drop repeats while a paste runs; the key stays claimed above so it can't fall through.
            if (_pasteInProgress) return;
            _pasteInProgress = true;
            try
            {
                var (ok, xml) = await ClipboardText.TryReadAsync();
                if (ok && !string.IsNullOrWhiteSpace(xml) && !CallerPlanXmlPrompt.Refuse(xml))
                {
                    // Await so the guard spans the off-thread parse, not just the clipboard read (#2870).
                    await OpenPlanTab(xml, "Pasted Plan");
                    PlanViewerTabItem.IsSelected = true;
                }
            }
            finally { _pasteInProgress = false; }
        }
    }

    /// <summary>
    /// Returns true when the held range carries its own instants (#5562): a sub-hour span, a calendar period, a typed or
    /// picked range, 'since'. False for a rolling range of whole hours, which is read as "the last N hours".
    /// </summary>
    private bool IsCustomRange => LiteTimeRange.HasExplicitInstants(CurrentRange());

    /// <summary>#13667: the line under the toolbar on the tabs that show figures of the <c>master</c> database, such as the lock waits on Blocking.</summary>
    private void ShowMasterFiguresNote()
    {
        var tab = MainTabControl.SelectedItem;
        /* The first selection is raised while the constructor still builds the tab, before it has its server. */
        MasterFiguresNote.Visibility = _server is not null && AzureMasterFigures.AppliesTo(_engineEdition, _server.DatabaseName)
            && (tab == OverviewTab || tab == WaitStatsTab || tab == CpuTab || tab == MemoryTab || tab == TempDbTab || tab == PerfmonTab
                || tab == DailySummaryTab || tab == LatchesTab || tab == BlockingTab)
                ? Visibility.Visible
                : Visibility.Collapsed;
    }

    /// <summary>On a main tab or sub-tab switch, refreshes only the visible sub-tab. First load and manual refresh load them all.</summary>
    private async void MainTabControl_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (e.Source == MainTabControl) ShowMasterFiguresNote();
        if (!IsLoaded || _dataService == null) return;
        /* #5371: no bail on a refresh in flight any more. A switch that arrives during one is remembered (latest
           wins) and loaded when it ends, and the timer's refresh that follows a pending switch read joins it
           instead of starting a second read. Programmatic selection changes are still skipped below by
           _suppressActiveQueriesAutoRefresh, the only flag that was ever meant to silence this handler. */
        if (e.Source != MainTabControl && e.Source != QueriesSubTabControl
            && e.Source != CpuSubTabControl && e.Source != MemorySubTabControl && e.Source != BlockingSubTabControl
            && e.Source != SystemEventsSubTabControl && e.Source != ConfigChangesSubTabControl) return;

        /* #9366: the selection just changed, so this is the pick the first-load line times from. Before the drill-down return
           below, whose own load goes through the same first-load line. */
        StampFirstLoadPick();

        UpdateCompareDropdownState();

        /* #8647: the tab just picked says "Loading..." where its empty-state sentence goes until its first read returns. Before the
           request below, so the first frame the tab paints already has it, and before the drill-down return, which loads its own tab. */
        ShowFirstPaintLoading((e.Source as TabControl)?.SelectedItem as TabItem);

        // A drill-down navigates here programmatically and loads its own filtered snapshot;
        // skip the auto-refresh so it doesn't clobber that data via an async race. The flag is
        // set/cleared around the tab switch in SelectActiveQueriesForDrillDown().
        if (_suppressActiveQueriesAutoRefresh) return;

        BeginPickedComparison(); // #13800: the choice can have changed on another tab

        var navContext = MainTabControl.SelectedIndex == QueriesTabIndex
            ? $"TabNav-Queries.sub{QueriesSubTabControl.SelectedIndex}"
            : $"TabNav-tab{MainTabControl.SelectedIndex}";
        using var _navTimer = Helpers.MethodProfiler.StartTiming(navContext);
        await RefreshVisibleTabOnlyAsync();
    }

    /// <summary>The window's collector service, which reads each database of an Azure SQL Database server for the live snapshot (#13661).</summary>
    internal Func<RemoteCollectorService?>? CollectorService { get; set; }

    private static readonly TimeSpan LiveSnapshotLimit = TimeSpan.FromSeconds(30);

    private LiveSnapshotLine? _liveSnapshotLine;

    /// <summary>#13614: the line beside the Live Snapshot button.</summary>
    private LiveSnapshotLine LiveLine => _liveSnapshotLine ??= new LiveSnapshotLine(_activeQueriesReads);

    private async void LiveSnapshot_Click(object sender, RoutedEventArgs e)
    {
        LiveSnapshotButton.IsEnabled = false;
        LiveLine.Start(RangePicker.Value);
        LiveSnapshotIndicator.Text = LiveLine.Text;

        try
        {
            string? notRead = null;
            var live = await StripReadAsync("LiveSnapshot", null, async () =>
            {
                (var rows, notRead) = await ReadLiveSnapshotAsync();
                return rows;
            });
            /* #13614: a time range picked after the click is the newer choice, so the live rows do not draw over it. */
            if (!LiveLine.IsStillWanted(RangePicker.Value))
            {
                LiveLine.EndWithoutRows(LiveSnapshotLine.RangeChanged);
                return;
            }

            /* The snapshot holds every session, so the databases and the monitor switch are the ones chosen now, not those at the click. */
            var results = LiveSnapshotRowsFor(live, ActiveQueriesIncludeMonitor, SelectedDatabaseFilter);

            /* #13019: the live rows own the grid, so an older read that ends later draws nothing over them. */
            _activeQueriesReads.DrawWithoutStrip();
            /* #13796: the live rows answer for themselves, so the sentence of an emptied strip does not stand over them. First, because it puts
               back the text the grid had before the failure, which can be a note of an earlier range. */
            EndQueriesFailure(ActiveQueriesSubTabIndex, results.Count);
            /* Live rows come from the server itself, so a collector note from the last range read does not apply. */
            PerformanceMonitor.Ui.EmptyState.SetText(QuerySnapshotsGrid, "No active queries in this window.");
            _querySnapshotsFilterMgr!.UpdateData(results);
            /* #4953: the grid now holds the live rows, not the range the "Showing since" banner described, so the banner
               comes down (collapsed, text cleared) through the same step that hides it for a window nothing cuts short.
               The next range read raises it again through RefreshWindowTruncatedBannerAsync. A failed live read never
               reaches this line: the range rows stay in the grid, and so does the banner that describes them. */
            SetWindowTruncatedBanner(ActiveQueriesWindowTruncatedBanner, truncated: false, DateTime.UtcNow, GetPickerZone());
            /* #4766: the refresh instant is UTC now, worded in the tab's own display zone; the machine clock is
               neither the server's nor the mode's. */
            LiveLine.LiveRows($"LIVE at {DisplayZone.Format(DateTime.UtcNow, GetPickerZone(), "HH:mm:ss")} ({results.Count} queries)" + (notRead is null ? "" : ". " + notRead));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            LiveLine.EndWithoutRows($"Error: {DuckDbMemoryLimitSetting.Describe(ex)}");
            AppLogger.Error("ServerTab", $"Live snapshot failed: {ex.Message}", ex);
        }
        finally
        {
            LiveSnapshotIndicator.Text = LiveLine.Text;
            LiveSnapshotButton.IsEnabled = true;
        }
    }

    /// <summary>
    /// Every session the server runs now, and what to say about databases that were not read. On Azure SQL Database each database is asked,
    /// since the statement sees only the connected one (#13661). Everywhere else one statement sees the whole server.
    /// </summary>
    private async Task<(List<QuerySnapshotRow> Rows, string? NotRead)> ReadLiveSnapshotAsync()
    {
        var takenAt = DateTime.UtcNow;
        if (_isAzureSqlDatabase && CollectorService?.Invoke() is { } collector)
        {
            var answer = await Task.Run(() => collector.ReadLiveSnapshotPerDatabaseAsync(
                _server, LiveSnapshotLimit,
                (perDatabase, name) => ReadLiveSnapshotRowsAsync(perDatabase, takenAt, name),
                System.Threading.CancellationToken.None));
            var rows = answer.Rows.OrderByDescending(r => r.CpuTimeMs).ToList();
            AzureLiveRead.LimitPlans(
                rows,
                r => r.QueryPlan?.Length ?? 0,
                r =>
                {
                    r.QueryPlan = null;
                    r.HasQueryPlan = false;
                },
                QuerySnapshotsCollector.MaxPlanCharsPerPass);
            return (rows, answer.Note);
        }

        var builder = new SqlConnectionStringBuilder(_credentialResolver.GetConnectionString(_server))
        {
            ConnectTimeout = 15
        };

        // Live query plans require VIEW SERVER PERFORMANCE STATE on Azure SQL DB,
        // which DB-scoped logins don't have — skip them there. See #857.
        var query = RemoteCollectorService.BuildQuerySnapshotsQuery(supportsLiveQueryPlan: !_isAzureSqlDatabase, isAzureSqlDatabase: _isAzureSqlDatabase);

        await using var connection = new SqlConnection(builder.ConnectionString);
        await connection.OpenAsync();

        using var command = new SqlCommand(query, connection);
        command.CommandTimeout = 30;

        using var reader = await command.ExecuteReaderAsync();
        return (await ReadLiveSnapshotRowsAsync(reader, DateTime.UtcNow), null);
    }

    /// <summary>
    /// The whole live snapshot read, on a thread-pool thread (#5554). The statement text and both plans are judged here (#4348)
    /// in one session with one shared budget, and the judge can spend that whole budget, so the loop never runs on the dispatcher.
    /// </summary>
    internal static Task<List<QuerySnapshotRow>> ReadLiveSnapshotRowsAsync(DbDataReader reader, DateTime snapshotTime, string? connectedDatabase = null)
        => Task.Run(async () =>
        {
            var results = new List<QuerySnapshotRow>();
            var scrub = new SensitiveStatements.Session();
            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                var row = ReadLiveSnapshotRow(reader, snapshotTime, scrub);
                /* #13661: the server's own spelling of the name comes first, as in the collector's read. */
                if (string.IsNullOrEmpty(row.DatabaseName) && connectedDatabase is not null)
                {
                    row.DatabaseName = connectedDatabase;
                }

                results.Add(row);
            }

            return results;
        });

    /// <summary>
    /// The live rows to show. <paramref name="includeMonitor"/> false (#7573) leaves out the monitor's own sessions, by the program-name
    /// prefix rule of the stored read, and <paramref name="databaseNames"/> keeps the picked databases only, as that read does (#13507).
    /// </summary>
    internal static List<QuerySnapshotRow> LiveSnapshotRowsFor(List<QuerySnapshotRow> rows, bool includeMonitor, IReadOnlyList<string>? databaseNames) =>
        rows.Where(row => (includeMonitor || !PerformanceMonitor.Common.MonitorApplicationNames.MatchesSqlProgramNamePattern(row.ProgramName))
            && (databaseNames is not { Count: > 0 } || databaseNames.Contains(row.DatabaseName))).ToList();

    /// <summary>
    /// One row of the live snapshot query, read into the grid's row. It trims the wait type as the collector does
    /// (<see cref="PerformanceMonitor.Collectors.WaitTypeName"/>), so a live row shows the name a stored row carries.
    /// <c>WaitNameTrimTests</c> drives it with the spaced name the server returns.
    /// </summary>
    internal static QuerySnapshotRow ReadLiveSnapshotRow(DbDataReader reader, DateTime snapshotTime, SensitiveStatements.Session? scrub = null)
    {
        /* #4348: the statement text and both plans are judged where they enter the row, as the collector's read does
           for a stored row (QuerySnapshotsCollector.ReadAsync). A named statement reads as the marker in the grid, in
           every copy and CSV of it, and in a plan saved from it. */
        scrub ??= new SensitiveStatements.Session();
        var liveQueryPlan = reader.IsDBNull(4) ? null : scrub.Xml(reader.GetString(4));
        var liveActualPlan = reader.IsDBNull(5) ? null : scrub.Xml(reader.GetValue(5)?.ToString());
        return new QuerySnapshotRow
        {
            SessionId = Convert.ToInt32(reader.GetValue(0)),
            DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
            ElapsedTimeFormatted = reader.IsDBNull(2) ? "" : PerformanceMonitor.Common.ElapsedTimeText.WithoutZeroDays(reader.GetString(2)),
            QueryText = reader.IsDBNull(3) ? "" : scrub.Text(reader.GetString(3)) ?? "",
            QueryPlan = liveQueryPlan,
            LiveQueryPlan = liveActualPlan,
            /* #4239: this row is never written to the store (CollectionTime is "now", not a
               capture the collector persisted), so a fetch-by-key from the grid's plan buttons
               would never find it. The payload rides in-row here, same as before #4239, so the
               flags are derived from it directly instead of from a store read. */
            HasQueryPlan = !string.IsNullOrEmpty(liveQueryPlan),
            HasLiveQueryPlan = !string.IsNullOrEmpty(liveActualPlan),
            Status = reader.IsDBNull(6) ? "" : reader.GetString(6),
            BlockingSessionId = reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7)),
            WaitType = reader.IsDBNull(8) ? "" : PerformanceMonitor.Collectors.WaitTypeName.Trim(reader.GetString(8)),
            WaitTimeMs = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
            WaitResource = reader.IsDBNull(10) ? "" : reader.GetString(10),
            CpuTimeMs = reader.IsDBNull(11) ? 0 : Convert.ToInt64(reader.GetValue(11)),
            TotalElapsedTimeMs = reader.IsDBNull(12) ? 0 : Convert.ToInt64(reader.GetValue(12)),
            Reads = reader.IsDBNull(13) ? 0 : Convert.ToInt64(reader.GetValue(13)),
            Writes = reader.IsDBNull(14) ? 0 : Convert.ToInt64(reader.GetValue(14)),
            LogicalReads = reader.IsDBNull(15) ? 0 : Convert.ToInt64(reader.GetValue(15)),
            GrantedQueryMemoryGb = reader.IsDBNull(16) ? 0 : Convert.ToDouble(reader.GetValue(16)),
            TransactionIsolationLevel = reader.IsDBNull(17) ? "" : reader.GetString(17),
            Dop = reader.IsDBNull(18) ? 0 : Convert.ToInt32(reader.GetValue(18)),
            ParallelWorkerCount = reader.IsDBNull(19) ? 0 : Convert.ToInt32(reader.GetValue(19)),
            LoginName = reader.IsDBNull(20) ? "" : reader.GetString(20),
            HostName = reader.IsDBNull(21) ? "" : reader.GetString(21),
            ProgramName = reader.IsDBNull(22) ? "" : reader.GetString(22),
            OpenTransactionCount = reader.IsDBNull(23) ? 0 : Convert.ToInt32(reader.GetValue(23)),
            PercentComplete = reader.IsDBNull(24) ? 0m : Convert.ToDecimal(reader.GetValue(24)),
            CollectionTime = snapshotTime
        };
    }

    private void OpenLogFile_Click(object sender, RoutedEventArgs e)
    {
        var logDir = System.IO.Path.Combine(App.DataDirectory, "logs");
        var logFile = System.IO.Path.Combine(logDir, $"lite_{DateTime.Now:yyyyMMdd}.log");

        if (File.Exists(logFile))
        {
            Process.Start(new ProcessStartInfo(logFile) { UseShellExecute = true });
        }
        else if (Directory.Exists(logDir))
        {
            Process.Start(new ProcessStartInfo(logDir) { UseShellExecute = true });
        }
    }

    /* #8367: Loaded fires again on every switch back to this tab, so the window is hooked once; a tab that moves to another
       window lets go of the first. */
    private void HookHostWindowClosed(object sender, RoutedEventArgs e)
    {
        var window = Window.GetWindow(this);
        if (window is null || ReferenceEquals(window, _hostWindow)) return;
        if (_hostWindow is not null) _hostWindow.Closed -= HostWindow_Closed;
        _hostWindow = window;
        window.Closed += HostWindow_Closed;
    }

    private void HostWindow_Closed(object? sender, EventArgs e) => StopRefresh();

    /// <summary>
    /// Stops the refresh timer when the tab is removed, or when its window closes.
    /// </summary>
    public void StopRefresh()
    {
        /* #8367: let go of the window too, or a tab closed on its own stays reachable from the window's Closed list, and with it
           every chart and grid it holds, until the window closes. Unhooking inside HostWindow_Closed is safe: the invocation
           list is a snapshot. */
        if (_hostWindow is not null)
        {
            _hostWindow.Closed -= HostWindow_Closed;
            _hostWindow = null;
        }

        _refreshTimer.Stop();
        /* #7181: a Get Actual Plan re-run runs with no command timeout; closing the tab (or removing the
           server) is the last chance to stop it on the monitored server. */
        _actualPlanRun.CancelForClose();
    }

    public void DisposeChartHelpers()
    {
        ThemeManager.ThemeChanged -= OnThemeChanged;
        _barCellMaxesWatch?.Release();
        /* Closing the server tab with plan tabs still open would leak each PlanViewerControl via the
           static ThemeChanged event — clean them up here too (ClosePlanTab_Click only handles the
           per-tab close-button path). */
        foreach (var item in PlanTabControl.Items)
            if (item is TabItem { Content: PlanViewerControl pv }) pv.Cleanup();
        _waitStatsHover?.Dispose();
        _perfmonHover?.Dispose();
        _cpuHover?.Dispose();
        _memoryHover?.Dispose();
        _tempDbHover?.Dispose();
        _tempDbSizeHover?.Dispose();
        _tempDbFileIoHover?.Dispose();
        _fileIoReadHover?.Dispose();
        _fileIoWriteHover?.Dispose();
        _fileIoReadThroughputHover?.Dispose();
        _fileIoWriteThroughputHover?.Dispose();
        _collectorDurationHover?.Dispose();
        _queryDurationTrendHover?.Dispose();
        _procDurationTrendHover?.Dispose();
        _queryStoreDurationTrendHover?.Dispose();
        _executionCountTrendHover?.Dispose();
        _lockWaitTrendHover?.Dispose();
        _blockingTrendHover?.Dispose();
        _deadlockTrendHover?.Dispose();
        _memoryClerksHover?.Dispose();
        _memoryGrantSizingHover?.Dispose();
        _memoryGrantActivityHover?.Dispose();
        _memoryPressureEventsHover?.Dispose();
        _currentWaitsDurationHover?.Dispose();
        _currentWaitsBlockedHover?.Dispose();
        DisposeLatchSpinlockHelpers();
        DisposeCpuSchedulerHelpers();
        DisposePlanCacheHelpers();
        DisposeSessionStatsHelpers();
        DisposeSystemHealthChartHelpers();
        DisposeBlockingStatsHelpers();
    }
}
