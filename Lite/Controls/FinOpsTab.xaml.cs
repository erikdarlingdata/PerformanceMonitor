/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using System.Windows.Media;
using Microsoft.Win32;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitorLite.Controls;

public partial class FinOpsTab : UserControl
{
    /// <summary>The Utilization and Optimization pages scroll as one: a wheel over a grid that is at its end moves the page (<see cref="PageScroll.ForwardWheel"/>).</summary>
    private void PageScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    private LocalDataService? _dataService;
    private ServerManager? _serverManager;
    private Func<int, ServerClock?> _openTabClock = _ => null;
    private CredentialResolver? _credentialResolver;
    private List<ServerPropertyRow>? _serverInventoryCache;
    private DateTime _serverInventoryCacheTime;

    /* The servers the newest whole inventory load was started for, without the ones removed since. Null until start-up has started one. */
    private HashSet<FinOpsServerInventory.ListedConnection>? _inventoryConnections;

    /* True until the tab's first show after start-up has re-read the Server Inventory's collected overlay (see
       OnShownOrHidden). */
    private bool _inventoryFirstShowPending = true;

    /* When the last read of that overlay began (UTC), by a whole inventory load or by a re-read. The re-read is gated on the
       start, as the per-server reload is, so a read still running is never taken for a stale one. */
    private DateTime? _inventoryOverlayReadStartedUtc;

    /// <summary>True while the Server Inventory rows of the last load are under five minutes old.</summary>
    private bool ServerInventoryCacheIsFresh =>
        _serverInventoryCache != null && (DateTime.Now - _serverInventoryCacheTime).TotalMinutes < 5;

    /// <summary>The re-read of the Server Inventory's collected overlay the tab's last show or collection notice started, or a
    /// completed task when neither has started one. A new one does not start while it runs. A test awaits it.</summary>
    internal System.Threading.Tasks.Task ServerInventoryReload { get; private set; } = System.Threading.Tasks.Task.CompletedTask;

    private readonly Dictionary<DataGrid, IDataGridFilterManager> _filterManagers = new();

    /* #2306: suppresses ServerSelector_SelectionChanged while RefreshServerList reselects the SAME
       logical server through a new instance — without it, any Manage Servers edit would clear filters
       for a server switch that never happened. Darling's FinOps tab carries the same flag. */
    private bool _populatingServers;

    /* When every page last began to owe its loads (UTC). The page on screen read then, and another page reads when it is opened, so none
       holds an answer older than this without owing. Showing the tab later asks every page again, unless this is recent (FinOpsShowReloadPolicy). */
    private DateTime? _lastPerServerLoadUtc;

    /* True until the tab's first show after start-up has run its reload: that one never skips on the age of the start-up load. */
    private bool _firstShowPending = true;

    private DataGridFilterManager<DatabaseResourceUsageRow>? _dbResourcesFilterMgr;
    private DataGridFilterManager<StorageGrowthRow>? _storageGrowthFilterMgr;
    private DataGridFilterManager<DatabaseSizeRow>? _dbSizesFilterMgr;
    private DataGridFilterManager<PvsStatsRow>? _pvsStatsFilterMgr;
    private DataGridFilterManager<IndexCleanupSummaryRow>? _indexSummaryFilterMgr;
    private DataGridFilterManager<IndexCleanupResultRow>? _indexDetailFilterMgr;
    private DataGridFilterManager<ApplicationConnectionRow>? _appConnectionsFilterMgr;
    private DataGridFilterManager<ServerPropertyRow>? _serverInventoryFilterMgr;
    private DataGridFilterManager<HighImpactQueryRow>? _highImpactFilterMgr;
    private DataGridFilterManager<IdleDatabaseRow>? _idleDbsFilterMgr;
    private DataGridFilterManager<TempdbSummaryRow>? _tempdbFilterMgr;
    private DataGridFilterManager<WaitCategorySummaryRow>? _waitCategoryFilterMgr;
    private DataGridFilterManager<ExpensiveQueryRow>? _expensiveQueriesFilterMgr;
    private DataGridFilterManager<MemoryGrantEfficiencyRow>? _memoryGrantFilterMgr;
    private DataGridFilterManager<IndexLockingRow>? _indexLockingFilterMgr;
    private DataGridFilterManager<RecommendationRow>? _recommendationsFilterMgr;

    /* #2933: a server switch or a Refresh while a grid still loads leaves two reads in flight for it, and the older one can land last.
       Each loader claims a generation for its own grid and drops its paint when a newer load of that grid has begun. */
    private readonly ScopedLoadGenerations _loads = new();

    /* Every load of this page runs through here, so its reads give back their store read locks when a newer load of the same panel begins
       (#9058) and when the page is left (#13891). */
    private readonly ShownPageReads _pageReads;

    /// <summary>Whether this page is on screen. A test sets it for a page that is in no window.</summary>
    internal Func<bool> IsShown { get; set; }

    /// <summary>The Server Inventory grid's filters, for the tests that drive a column filter the way the funnel does.</summary>
    internal DataGridFilterManager<ServerPropertyRow>? ServerInventoryFilters => _serverInventoryFilterMgr;

    /// <summary>#8474: the Hardware Note column shows only while a bound row carries a note, so a column blank on every
    /// server takes no width. It reads the unfiltered rows and stays while a filter is set on it, so the funnel that clears
    /// that filter does not vanish with the column.</summary>
    private void ShowHardwareNoteColumnWhenAnyRowHasANote()
    {
        var rows = _serverInventoryFilterMgr?.UnfilteredRows ?? ServerInventoryDataGrid.Items.OfType<ServerPropertyRow>().ToList();
        var any = rows.Any(r => !string.IsNullOrEmpty(r.HardwareUnavailableReason))
            || (_serverInventoryFilterMgr?.HasActiveFilterOn(nameof(ServerPropertyRow.HardwareUnavailableReason)) ?? false);
        HardwareNoteColumn.Visibility = any ? Visibility.Visible : Visibility.Collapsed;
    }

    public FinOpsTab()
    {
        IsShown = () => IsVisible;
        _pageReads = new ShownPageReads(load => IsShown() && IsOnOpenPage(load));
        InitializeComponent();
        /* WPF opens the first page only at the first layout, which is after the first show has asked for its loads. */
        FinOpsSubTabControl.SelectedIndex = 0;
        /* The analysis' own empty message covers both grids, so the detail grid adds none of its own. */
        PerformanceMonitor.Ui.EmptyState.SetText(IndexAnalysisDetailGrid, "");
        /* #12805: this grid has no time window, and the panel's own sentence is the one empty message. */
        PerformanceMonitor.Ui.EmptyState.SetText(RecommendationsDataGrid, "");
        BindStorageCount(_storageLevel);
        ((System.Collections.Specialized.INotifyCollectionChanged)ServerInventoryDataGrid.Items).CollectionChanged += (_, _) => ShowHardwareNoteColumnWhenAnyRowHasANote();
        ShowHardwareNoteColumnWhenAnyRowHasANote();
        DataGridNumberHeaders.Apply(this); // #8223: a number column's header on the same edge as its values
        /* #5562: every list opened on the last 24 hours (1d); the heatmap on 30 days (1mo). */
        /* R5: the lists and the heatmap read "hours back from now", so each picker is rolling only (the heatmap in whole days). */
        LiteTimeRange.ConfigureFinOpsPicker(ResourceUsageTimeRangePicker, RollingUnitRule.Hour);
        LiteTimeRange.ConfigureFinOpsPicker(WaitStatsTimeRangePicker, RollingUnitRule.Hour);
        LiteTimeRange.ConfigureFinOpsPicker(ExpensiveQueriesTimeRangePicker, RollingUnitRule.Hour);
        LiteTimeRange.ConfigureFinOpsPicker(HighImpactTimeRangePicker, RollingUnitRule.Hour);
        LiteTimeRange.ConfigureFinOpsPicker(ObjectHeatmapWindowPicker, RollingUnitRule.Day);
        var day = TimeRangePresets.FromLegacyHours(24)!;
        ResourceUsageTimeRangePicker.Value = day;
        WaitStatsTimeRangePicker.Value = day;
        ExpensiveQueriesTimeRangePicker.Value = day;
        HighImpactTimeRangePicker.Value = day;
        ObjectHeatmapWindowPicker.Value = TimeRangePresets.FromLegacyHours(720)!;
        InitializeFilterManagers();
        IsVisibleChanged += (_, _) => OnShownOrHidden();
        Loaded += (_, _) =>
        {
            ServerTimeHelper.DisplayModeChanged -= OnDisplayModeChanged;
            ServerTimeHelper.DisplayModeChanged += OnDisplayModeChanged;
            if (_timesShownIn != ServerTimeHelper.CurrentDisplayMode) RedrawTimes(); // it can change while the tab is not shown
            ThemeManager.ThemeChanged -= OnThemeChanged;
            ThemeManager.ThemeChanged += OnThemeChanged;
            OnThemeChanged(ThemeManager.CurrentTheme); // the theme can change while the tab is not shown
        };
        Unloaded += (_, _) =>
        {
            ServerTimeHelper.DisplayModeChanged -= OnDisplayModeChanged;
            ThemeManager.ThemeChanged -= OnThemeChanged;
        };
    }

    /// <summary>#13798: the version store chart takes the colours of the theme in force. Its data, limits and ticks stay.</summary>
    private void OnThemeChanged(string _)
    {
        ChartStyle.Restyle(PvsTrendChart);
        PvsTrendChart.Refresh();
    }

    /// <summary>
    /// Initializes the control with required dependencies.
    /// </summary>
    /// <param name="openTabClock">#4766: the clock of the open server tab for a server id, or null when it has no tab open.
    /// The version store chart's axis uses it after the collected clock (<see cref="LoadPvsStatsAsync"/>).</param>
    public void Initialize(LocalDataService dataService, ServerManager serverManager, Func<int, ServerClock?> openTabClock)
    {
        _dataService = dataService;
        _serverManager = serverManager;
        _openTabClock = openTabClock;
        _credentialResolver = serverManager.CredentialResolver;

        /* #9233: the per-server load (High Impact is its heaviest read) runs only while the tab is shown. At window start the store holds
           nothing newer than the last run of Lite, and the first show runs the load whole (FinOpsShowReloadPolicy). Start-up loads the
           fleet inventory, which leaving the page does not stop. */
        PopulateServerSelector();
        _ = LoadServerInventoryAsync();
    }

    /// <summary>
    /// Refreshes the server dropdown from the current server list.
    /// Called when servers are added, removed or edited, a favorite included. The Server Inventory follows the list too.
    /// </summary>
    public void RefreshServerList()
    {
        if (_serverManager == null) return;

        var previousSelection = ServerSelector.SelectedItem as ServerConnection;
        var servers = _serverManager.GetAllServers();
        FollowServerListInInventory(servers);

        if (previousSelection != null
            && servers.FirstOrDefault(s => s.Id == previousSelection.Id) is { } match)
        {
            /* #2306 review catch (Darling's _populatingServers, ported): the same logical server
               reselected through a NEW instance (ServerManager replaces edited entries, and
               ComboBox compares by reference) still raises SelectionChanged. Without the guard, a
               tag or favorite edit in Manage Servers would wipe active column filters for a server
               switch that never happened. Nothing changed for this tab, so the handler — clear,
               drill reset, reload — is suppressed entirely. */
            _populatingServers = true;
            try
            {
                ServerSelector.ItemsSource = servers;
                ServerSelector.SelectedItem = match;
            }
            finally
            {
                _populatingServers = false;
            }

            return;
        }

        /* The previous selection is gone (or never existed): the selection genuinely moves, so the
           assignments below fire the handler on purpose — a real switch clears filters and reloads. */
        ServerSelector.ItemsSource = servers;
        if (servers.Count > 0)
            ServerSelector.SelectedIndex = 0;
    }

    /// <summary>
    /// #13996: the Server Inventory's rows take a removal, a new name and a new cost from the list at once. The whole load, which connects
    /// to every server, runs only for a server or a connection that the newest load did not have. A closed page owes it.
    /// </summary>
    private void FollowServerListInInventory(List<ServerConnection> servers)
    {
        var rows = _serverInventoryCache;
        if (rows != null && (FinOpsServerInventory.FollowServerList(rows, servers) || servers.Count == 0))
        {
            BindServerInventory(rows, servers.Count == 0 ? FinOpsServerInventory.EmptyText(0, 0) : ReadPart.LoadingText);
        }

        if (_inventoryConnections is not { } loaded) return;
        var connections = InventoryConnectionsOf(servers);
        var removed = loaded.RemoveWhere(connection => !connections.Contains(connection)) > 0;

        /* With no row left, the sentence in the empty grid counts the servers that could not be reached, and only a load knows them. */
        if (connections.Count > loaded.Count || (removed && servers.Count > 0 && rows is { Count: 0 }))
        {
            _ = RefreshServerInventoryAsync();
        }
    }

    /// <summary>The servers with their connections. A host that this user has not confirmed is refused, so confirming it is a change too.</summary>
    private HashSet<FinOpsServerInventory.ListedConnection> InventoryConnectionsOf(List<ServerConnection> servers) =>
        FinOpsServerInventory.ConnectionsOf(servers, server => _serverManager!.HostChangeIfSaved(server) is null);

    /// <summary>Shows <paramref name="rows"/>, or <paramref name="emptyText"/> when there are none. The grid gets a list of its own, because
    /// it does not see a change inside the list it holds.</summary>
    private void BindServerInventory(List<ServerPropertyRow> rows, string emptyText)
    {
        _serverInventoryFilterMgr!.UpdateData(rows.ToList());
        if (rows.Count == 0) NoServerInventoryMessage.Text = emptyText;
        NoServerInventoryMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        ShowServerInventoryCount();
    }

    /// <summary>True while the newest whole load of the Server Inventory runs (#14010).</summary>
    private bool _serverInventoryLoads;

    /// <summary>The count line over the rows on screen, which says so while a load is about to replace them.</summary>
    private void ShowServerInventoryCount()
    {
        var count = _serverInventoryFilterMgr?.UnfilteredRows?.Count ?? 0;
        ServerInventoryCountIndicator.Text = count > 0 ? CountText.WithRefreshing(CountText.Plural(count, "server"), _serverInventoryLoads) : "";
    }

    /// <summary>The load <paramref name="gen"/> ended, however it did. One that a newer load replaced leaves the count line to that one.</summary>
    private void EndServerInventoryLoad(int gen)
    {
        if (_loads.Superseded(nameof(LoadServerInventoryAsync), gen)) return;
        _serverInventoryLoads = false;
        ShowServerInventoryCount();
    }

    private void PopulateServerSelector()
    {
        if (_serverManager == null) return;

        var servers = _serverManager.GetAllServers();
        ServerSelector.ItemsSource = servers;
        if (servers.Count > 0)
            ServerSelector.SelectedIndex = 0;
    }

    /// <summary>
    /// #5312: the selected server's saved database filter (<see cref="ServerConnection.ViewFilterDatabases"/>) as a reader
    /// argument, null for every database. Read from the manager's current entry because the selector's instance can be older.
    /// Call on the UI thread, before the read goes to the pool.
    /// </summary>
    private IReadOnlyList<string>? SelectedDatabaseFilter()
    {
        var shown = ServerSelector.SelectedItem as ServerConnection;
        var current = shown == null ? null : _serverManager?.GetServerById(shown.Id) ?? shown;
        return DatabaseFilterOf(current);
    }

    /// <summary>The filter of <paramref name="server"/> as a reader argument: null when it has none.</summary>
    internal static IReadOnlyList<string>? DatabaseFilterOf(ServerConnection? server) =>
        server == null || server.ViewFilterDatabases.Count == 0 ? null : server.ViewFilterDatabases.ToList();

    /// <summary>
    /// The two Index Analysis grids show only while a run has rows, so the one empty-state message over them
    /// (Grid.RowSpan 2) is the whole state (#8621). The horizontal scroll bar follows the same rule.
    /// </summary>
    private void IndexAnalysisGridsHoldRows(bool hasRows)
    {
        var scroll = hasRows ? ScrollBarVisibility.Auto : ScrollBarVisibility.Hidden;
        var visibility = hasRows ? Visibility.Visible : Visibility.Collapsed;
        IndexAnalysisSummaryGrid.HorizontalScrollBarVisibility = scroll;
        IndexAnalysisDetailGrid.HorizontalScrollBarVisibility = scroll;
        IndexAnalysisSummaryGrid.Visibility = visibility;
        IndexAnalysisDetailGrid.Visibility = visibility;
    }

    /// <summary>
    /// Lists the server's databases in the Index Analysis picker (<see cref="LocalDataService.GetIndexAnalysisDatabaseListAsync"/>),
    /// keeping any typed name. A list from a size snapshot says when it was collected, since a database dropped since may be in it.
    /// The box stays free text when the store knows no databases.
    /// </summary>
    private async System.Threading.Tasks.Task PopulateIndexAnalysisDatabasesAsync(int serverId)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(PopulateIndexAnalysisDatabasesAsync));
        try
        {
            var databases = await Task.Run(() => _dataService.GetIndexAnalysisDatabaseListAsync(serverId));
            if (_loads.Superseded(nameof(PopulateIndexAnalysisDatabasesAsync), gen)) return;
            /* #8645: the note names the snapshot's time on the PICKED server's clock, never the last-opened tab's. A current list
               carries no time, so it reads no clock. */
            string? note = null;
            if (databases.AsOfUtc is not null)
            {
                var zone = await SelectedServerDayZoneAsync(serverId);
                if (_loads.Superseded(nameof(PopulateIndexAnalysisDatabasesAsync), gen)) return;
                note = IndexAnalysisListNote(databases.AsOfUtc, zone);
            }

            var typed = IndexAnalysisDatabaseInput.Text;
            IndexAnalysisDatabaseInput.ItemsSource = databases.Names;
            IndexAnalysisDatabaseInput.Text = typed;
            IndexAnalysisDatabaseInput.ToolTip = note;
            if (note is null)
            {
                IndexAnalysisDatabaseInput.ClearValue(ItemsControl.ItemContainerStyleProperty);
            }
            else
            {
                var entryStyle = new Style(typeof(ComboBoxItem), TryFindResource(typeof(ComboBoxItem)) as Style);
                entryStyle.Setters.Add(new Setter(ToolTipProperty, note));
                IndexAnalysisDatabaseInput.ItemContainerStyle = entryStyle;
            }
            MarkShown(IndexAnalysisDatabaseInput, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to list databases for index analysis: {ex.Message}", ex);
            ShowFailedRead(nameof(PopulateIndexAnalysisDatabasesAsync), gen, serverId, IndexAnalysisDatabaseInput);
        }
    }

    /// <summary>What the Index Analysis picker says about a list taken from a size snapshot: when it was collected, in the selected
    /// time display on <paramref name="zone"/>, and that a database dropped since may be in it. Null for the current list.
    /// #8645: <paramref name="zone"/> is the picked server's zone (<see cref="SelectedServerDayZoneAsync"/>), not the last-opened
    /// server tab's.</summary>
    internal static string? IndexAnalysisListNote(DateTime? asOfUtc, TimeZoneInfo zone)
    {
        if (asOfUtc is not { } asOf) return null;
        var when = ServerTimeHelper.FormatInstant(asOf, zone, "yyyy-MM-dd HH:mm");
        return $"Databases as of {when}, from the latest size snapshot. There is no recent database list, so a database dropped since may be listed";
    }

    private int GetSelectedServerId()
    {
        if (ServerSelector.SelectedItem is ServerConnection server)
            return RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        return 0;
    }

    // ── Plan navigation for the query-identifying FinOps grids ──
    // Lazy: executeActual reads the current selected-server connection string, and Window.GetWindow(this)
    // is only valid once the control is in the visual tree.
    private PlanNavigationController? _planActions;
    private PlanNavigationController PlanActions => _planActions ??= new PlanNavigationController(
        Window.GetWindow(this)!,
        async (xml, label, qt) =>
        {
            /* #5457: the owner and the selected server are read here, on the UI thread, and the metadata read runs
               off it, so a held store lock cannot freeze the window. */
            var owner = Window.GetWindow(this)!;
            var dataService = _dataService;
            var serverId = GetSelectedServerId();
            var metadata = dataService != null
                ? await Task.Run(() => dataService.GetServerMetadataForPlanAnalysisAsync(serverId))
                : null;
            await Windows.PlanViewerWindow.ShowPlanAsync(owner, xml, label, qt, metadata);
        },
        /* #4348: the re-run's plan comes from the monitored server, not the collected rows, so it is judged here. */
            async (db, qt, est, iso, ct) => await LivePlanDisplay.FilterAsync(await ActualPlanExecutor.ExecuteForActualPlanAsync(
            GetSelectedConnectionString() ?? "", db, qt, est, iso, isAzureSqlDb: false, timeoutSeconds: 0, ct,
            productName: "SQL Server Performance Monitor Lite")),
        /* #5639: every Get Actual Plan click passes its own server (ActualPlanRunTarget); this name is only the
           fallback for a click that did not. */
        "",
        describeError: ex => DuckDbMemoryLimitSetting.Describe(ex));

    private string? GetSelectedConnectionString()
        => ServerSelector.SelectedItem is ServerConnection s && _credentialResolver != null
            ? _credentialResolver.GetConnectionString(s)
            : null;

    /// <summary>
    /// Reads the stored plan for a High Impact row. The server is captured at click time so a server switch cannot
    /// change the read. An empty or all-zero hash looks up no plan (#5639). The live read uses the row's database (#13640).
    /// </summary>
    private async System.Threading.Tasks.Task<string?> FetchFinOpsHighImpactPlanAsync(HighImpactQueryRow row, int serverId, ServerConnection? server)
    {
        var queryHash = row.QueryHash;
        if (!QueryModificationDetector.IsUsableQueryHash(queryHash)) return null;
        /* #13825: a failed stored read is thrown when the live server gives no plan either. */
        return await HistoryRowPlan.StoredThenLiveAsync(
            async () => serverId != 0 && _dataService is { } store
                ? await Task.Run(() => store.GetCachedQueryPlanAsync(serverId, queryHash))
                : null,
            async () =>
            {
                if (server == null || _credentialResolver is not { } resolver) return null;
                var dataService = _dataService;
                var edition = dataService == null
                    ? CollectorEngineCapability.UnknownEngineEdition
                    : await Task.Run(() => Mcp.McpEngineCapability.EngineEditionAsync(dataService, serverId));
                var connStr = resolver.GetLivePlanConnectionString(server, edition, row.DatabaseName);
                return await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryPlanOnDemandAsync(connStr, queryHash));
            });
    }

    private async void FinOpsViewPlan_Click(object sender, RoutedEventArgs e)
    {
        if (GetFinOpsRow(sender) is HighImpactQueryRow row)
            await PlanActions.ViewPlanAsync(
                () => FetchFinOpsHighImpactPlanAsync(row, GetSelectedServerId(), ServerSelector.SelectedItem as ServerConnection),
                $"Est Plan - {row.QueryHash}", row.FullQueryText);
    }

    private async void FinOpsGetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        var row = GetFinOpsRow(sender);
        if (row is not (HighImpactQueryRow or ExpensiveQueryRow)) return;

        /* #5639: the server and its connection string are captured HERE, before any await. The stored-plan read
           before the prompt can take a while, and the operator can switch servers meanwhile; the prompt, the plan
           read and the run all use this click's server, and the run stops if the selection moved off it. */
        if (ServerSelector.SelectedItem is not ServerConnection server) return;
        var serverId = GetSelectedServerId();
        var connStr = GetSelectedConnectionString();
        if (string.IsNullOrEmpty(connStr)) return;
        var target = new PlanNavigationController.ActualPlanRunTarget(
            server.ServerName,
            () => ServerSelector.SelectedItem is ServerConnection && GetSelectedServerId() == serverId,
            async (db, qt, est, iso, ct) => await LivePlanDisplay.FilterAsync(await ActualPlanExecutor.ExecuteForActualPlanAsync(
                connStr, db, qt, est, iso, isAzureSqlDb: false, timeoutSeconds: 0, ct,
                productName: "SQL Server Performance Monitor Lite")));

        switch (row)
        {
            case HighImpactQueryRow hi:
                /* #5639: the stored plan feeds the data-modification check, read before the prompt (read-only); a
                   failed lookup is the same as no plan. The row's database (the one picked when the hash appears in
                   several) is the database the prompt names and the run uses. Since #7695 that is the database with the most CPU for the hash, and the
                   prompt says when the figures also cover other databases. */
                await PlanActions.GetActualPlanAsync(hi.FullQueryText, hi.DatabaseName, $"Actual Plan - {hi.QueryHash}",
                    fetchPlanXml: () => FetchFinOpsHighImpactPlanAsync(hi, serverId, server),
                    target: target, databaseCount: hi.DatabaseCount);
                break;
            case ExpensiveQueryRow ex:
                /* #5639: these rows carry no query hash, so there is no plan to look up; the check treats the
                   query as modifying and the prompt says so. */
                await PlanActions.GetActualPlanAsync(ex.FullQueryText, ex.DatabaseName, "Actual Plan - Expensive Query",
                    fetchPlanXml: null, target: target);
                break;
        }
    }

    private static object? GetFinOpsRow(object sender)
    {
        if (sender is MenuItem menuItem && menuItem.Parent is ContextMenu contextMenu)
        {
            if (contextMenu.PlacementTarget is DataGridRow row) return row.DataContext;
            if (contextMenu.PlacementTarget is DataGrid grid) return grid.CurrentCell.Item ?? grid.SelectedItem;
        }
        return null;
    }

    /// <summary>The picked server's monthly cost, from the manager's entry, which an edit of the server replaces. For the UI thread.</summary>
    private decimal SelectedServerMonthlyCost =>
        ServerSelector.SelectedItem is ServerConnection shown ? (_serverManager?.GetServerById(shown.Id) ?? shown).MonthlyCostUsd : 0m;

    #region Data Loading

    /// <summary>
    /// Runs one load in a <see cref="ReadScope"/> that ends when its page is left, or when <paramref name="load"/> starts again.
    /// A load whose page is not open is owed. Opening the page runs an owed or stopped one with <paramref name="again"/> (#13891, #13973).
    /// </summary>
    private System.Threading.Tasks.Task ReadShownAsync(
        string load, Func<System.Threading.CancellationToken, System.Threading.Tasks.Task> run, Func<System.Threading.Tasks.Task> again) =>
        _pageReads.ReadAsync(load, async token =>
        {
            ReadScope.Enter(token);
            await run(token);
        }, again);

    /// <summary><see cref="ReadShownAsync"/> for a load of the picked server. A later run reads the server that is picked then.</summary>
    private System.Threading.Tasks.Task LoadShownAsync(string load, Func<int, System.Threading.CancellationToken, System.Threading.Tasks.Task> run)
    {
        var serverId = GetSelectedServerId();
        return serverId == 0 || _dataService == null
            ? System.Threading.Tasks.Task.CompletedTask
            : ReadShownAsync(load, token => run(serverId, token), () => LoadShownAsync(load, run));
    }

    private System.Threading.Tasks.Task LoadShownAsync(string load, Func<int, System.Threading.Tasks.Task> run) =>
        LoadShownAsync(load, (serverId, _) => run(serverId));

    /// <summary>Asks every page for its loads. The page on screen reads now, each other page when it is opened (#13973).</summary>
    private async System.Threading.Tasks.Task LoadPerServerDataAsync()
    {
        using var _profiler = Helpers.MethodProfiler.StartTiming("FinOps-PerServerData");
        var serverId = GetSelectedServerId();
        if (serverId == 0 || _dataService == null) return;
        _lastPerServerLoadUtc = DateTime.UtcNow;
        _loadedFilter = DatabaseFilterSelection.Key(SelectedDatabaseFilter());

        await System.Threading.Tasks.Task.WhenAll(
            LoadShownAsync(nameof(LoadRecommendationsAsync), LoadRecommendationsAsync),
            LoadShownAsync(nameof(LoadUtilizationAsync), LoadUtilizationAsync),
            LoadShownAsync(nameof(LoadDatabaseResourcesAsync), LoadDatabaseResourcesAsync),
            LoadShownAsync(nameof(LoadApplicationConnectionsAsync), LoadApplicationConnectionsAsync),
            LoadShownAsync(nameof(LoadDatabaseSizesAsync), LoadDatabaseSizesAsync),
            LoadShownAsync(nameof(LoadPvsStatsAsync), LoadPvsStatsAsync),
            LoadShownAsync(nameof(LoadStorageGrowthAsync), LoadStorageGrowthAsync),
            LoadShownLockingAsync(),
            LoadShownAsync(nameof(LoadIdleDatabasesAsync), LoadIdleDatabasesAsync),
            LoadShownAsync(nameof(LoadTempdbSummaryAsync), LoadTempdbSummaryAsync),
            LoadShownAsync(nameof(LoadWaitCategorySummaryAsync), LoadWaitCategorySummaryAsync),
            LoadShownAsync(nameof(LoadExpensiveQueriesAsync), LoadExpensiveQueriesAsync),
            LoadShownAsync(nameof(LoadMemoryGrantEfficiencyAsync), LoadMemoryGrantEfficiencyAsync),
            LoadShownAsync(nameof(LoadHighImpactQueriesAsync), LoadHighImpactQueriesAsync),
            LoadShownAsync(nameof(PopulateIndexAnalysisDatabasesAsync), PopulateIndexAnalysisDatabasesAsync)
        );
    }

    private async System.Threading.Tasks.Task LoadRecommendationsAsync(int serverId)
    {
        if (_dataService == null || _credentialResolver == null) return;

        /* #13502: claimed before the credentials are resolved. A refused server is still the newest choice, so the rows of the
           server before it must not arrive under it. */
        var gen = _loads.Claim(nameof(LoadRecommendationsAsync));
        try
        {
            var selectedServer = ServerSelector.SelectedItem as Models.ServerConnection;
            var connectionString = selectedServer == null ? null : _credentialResolver.GetConnectionString(selectedServer);
            if (string.IsNullOrEmpty(connectionString))
            {
                /* The load this one replaced no longer writes the caption. */
                if (RecommendationsCountIndicator.Text == RecommendationsLoadingText)
                {
                    RecommendationsCountIndicator.Text = RecommendationsFailedText;
                }

                _pageReads.Owe(nameof(LoadRecommendationsAsync));
                return;
            }

            /* #8115: while the read runs the sub-tab says so; empty headers under the caption are otherwise the same picture as no findings. */
            RecommendationsCountIndicator.Text = RecommendationsLoadingText;
            var monthlyCost = SelectedServerMonthlyCost;
            RecommendationsNoCostNote.Visibility = monthlyCost > 0 ? Visibility.Collapsed : Visibility.Visible;
            RecommendationsNoDataMessage.Visibility = Visibility.Collapsed;

            /* The utility credential is resolved inside the guarded read: it can refuse (a host that is no longer the one confirmed for the
               server), and a refusal after the loading text is painted must end the same way a failed read does. */
            (System.Collections.Generic.List<PerformanceMonitorLite.Services.RecommendationRow> Rows, string? SkippedNote, FinOpsCheckFailures Failures)? read = null;
            Exception? failure = null;
            try
            {
                var utilityConnectionString = _credentialResolver.GetUtilityConnectionString(selectedServer!);
                read = await Task.Run(() => _dataService.GetRecommendationsWithNoteAsync(serverId, connectionString, utilityConnectionString, monthlyCost));
            }
            catch (Exception ex)
            {
                failure = ex;
            }
            if (_loads.Superseded(nameof(LoadRecommendationsAsync), gen)) return;
            if (failure is not null)
            {
                /* A failed read must not keep saying it is loading; the outer catch logs it. */
                RecommendationsCountIndicator.Text = RecommendationsFailedText;
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
            }
            var (data, skippedNote, failures) = read!.Value;
            var note = failures.NoteWith(skippedNote);
            _recommendationsFilterMgr!.UpdateData(data);
            /* #5558: databases this server holds only as an Availability Group secondary copy are left to the primary's findings. */
            RecommendationsSecondaryNoteText.Text = note ?? "";
            RecommendationsSecondaryNoteText.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
            RecommendationsNoDataMessage.Visibility = data.Count == 0 && failures.Names.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            RecommendationsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "recommendation") + ", High severity first." : "";
            MarkShown(RecommendationsDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load recommendations: {ex.Message}", ex);
            /* A superseded load's failure must not overwrite the newest load's caption. */
            if (_loads.Superseded(nameof(LoadRecommendationsAsync), gen)) return;
            /* Whatever ended the load, the caption must not keep saying it is loading: the grid under it already shows the last rows it was given. */
            if (RecommendationsCountIndicator.Text == RecommendationsLoadingText)
            {
                RecommendationsCountIndicator.Text = RecommendationsFailedText;
            }
            ShowFailedRead(nameof(LoadRecommendationsAsync), gen, serverId, RecommendationsDataGrid);
        }
    }

    /// <summary>What the Cost Savings caption says while its read runs, and when the read ends without rows to paint.</summary>
    internal const string RecommendationsLoadingText = "Loading recommendations…";
    internal const string RecommendationsFailedText = "Recommendations could not be read";

    private async System.Threading.Tasks.Task LoadUtilizationAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadUtilizationAsync));
        var sizeChartFilter = BeginFilteredRead(serverId, DbSizeChart);
        if (ReadParts[SummaryContent].Loading(serverId))
        {
            ProvisioningStatusBorder.Visibility = Visibility.Collapsed;
        }

        try
        {
            var data = await Task.Run(() => _dataService.GetUtilizationEfficiencyAsync(serverId, cancellationToken));
            if (_loads.Superseded(nameof(LoadUtilizationAsync), gen)) return;

            List<DatabaseSizeRow> dbSizes = [];
            if (data != null)
            {
                data.MonthlyCost = SelectedServerMonthlyCost;

                // Compute free space % for health score from database sizes
                /* #5312: deliberately NOT filtered. This read feeds the server's free-space health score, which is a
                   server-wide figure, so the saved database filter must not move it. The Database Sizes grid and the
                   size chart below take the filter. */
                dbSizes = await Task.Run(() => _dataService.GetDatabaseSizeLatestAsync(serverId));
                if (_loads.Superseded(nameof(LoadUtilizationAsync), gen)) return;
                var totalStorageMb = DatabaseSizeRow.AllocatedTotalMb(dbSizes);
                var totalFreeMb = DatabaseSizeRow.FreeTotalMb(dbSizes);
                data.FreeSpacePct = FinOpsHealthCalculator.FreeSpacePct(totalStorageMb, totalFreeMb);
            }

            /* Read into locals and paint the summary and all four together at the end, rather than assigning each ItemsSource
               straight from its own await. An assignment that IS the await statement paints the moment that
               read completes, so a check placed after the fourth one guarded nothing: three of the four could
               already have landed for a load a server switch had superseded. Painting together also removes
               the duplicated null-clearing branch — no data means four nulls, which is what the locals already hold. */
            System.Collections.IEnumerable? topTotal = null;
            System.Collections.IEnumerable? topAvg = null;
            List<DatabaseSizeSummaryRow>? dbSizeSummary = null;
            System.Collections.IEnumerable? provisioningTrend = null;

            if (data != null)
            {
                var (byTotal, byAvg) = await Task.Run(() => _dataService.GetTopResourceConsumersAsync(serverId, cancellationToken: cancellationToken));
                topTotal = byTotal;
                topAvg = byAvg;
                if (_loads.Superseded(nameof(LoadUtilizationAsync), gen)) return;

                dbSizeSummary = await Task.Run(() => _dataService.GetDatabaseSizeSummaryAsync(serverId, 10, sizeChartFilter));
                if (_loads.Superseded(nameof(LoadUtilizationAsync), gen)) return;

                var dayZone = await SelectedServerDayZoneAsync(serverId);
                if (_loads.Superseded(nameof(LoadUtilizationAsync), gen)) return;
                provisioningTrend = await Task.Run(() => _dataService.GetProvisioningTrendAsync(serverId, dayZone, cancellationToken));
                if (_loads.Superseded(nameof(LoadUtilizationAsync), gen)) return;
            }

            UpdateUtilizationSummary(data);
            NoUtilizationMessage.Visibility = data == null ? Visibility.Visible : Visibility.Collapsed;
            SummaryContent.Visibility = data == null ? Visibility.Collapsed : Visibility.Visible;
            TopTotalGrid.ItemsSource = topTotal;
            TopAvgGrid.ItemsSource = topAvg;
            DbSizeChart.ItemsSource = dbSizeSummary;
            /* A server with no CPU sample in the window is stale or not collecting: its latest sizes can be days old, so the chart is
               hidden rather than shown as if they were current. */
            DbSizeChartGroup.Visibility = data is { ShowsDatabaseSizeChart: true } ? Visibility.Visible : Visibility.Collapsed;
            /* The caption names only the databases that have a bar, so it is built from the list the chart is painted from. */
            var chartCaption = dbSizeSummary is null ? null : DatabaseSizeRow.ChartCaption(dbSizes, dbSizeSummary.Select(b => b.DatabaseName));
            DbSizeChartCaption.Text = chartCaption ?? "";
            DbSizeChartCaption.Visibility = chartCaption is null ? Visibility.Collapsed : Visibility.Visible;
            ProvisioningTrendGrid.ItemsSource = provisioningTrend;
            MarkShown(SummaryContent, serverId, gen);
            MarkShown(DbSizeChart, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load utilization: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadUtilizationAsync), gen, serverId, SummaryContent, DbSizeChart);
        }
    }

    private void UpdateUtilizationSummary(UtilizationEfficiencyRow? data)
    {
        if (data == null)
        {
            ProvisioningStatusBorder.Visibility = Visibility.Visible;
            ProvisioningTrendCard.Visibility = Visibility.Collapsed;
            ProvisioningStatusText.Text = "No Data";
            ProvisioningStatusBorder.Background = new SolidColorBrush(Colors.Gray);
            AvgCpuText.Text = P95CpuText.Text = MaxCpuText.Text = CpuSamplesText.Text = "-";
            CpuCountText.Text = "-";
            CpuCountUnitText.Text = ServerHardwareScope.CpuCountUnit(null);
            WorkerThreadsText.Text = "-";
            WorkerThreadsUnitText.Text = " workers, ";
            AvgCpuBar.Width = P95CpuBar.Width = MaxCpuBar.Width = 0;
            MemoryUtilBar.Width = MemoryRatioBar.Width = 0;
            MemoryUtilText.Text = MemoryRatioText.Text = "-";
            MemoryUtilText.ToolTip = MemoryUtilBar.ToolTip = null;
            PhysicalMemoryText.Text = TargetMemoryText.Text = TotalMemoryText.Text = BufferPoolText.Text = "-";
            ClassificationExplanation.Text = "";
            UtilizationContent.Visibility = Visibility.Collapsed;
            HealthScoreBorder.Visibility = Visibility.Collapsed;
            ComputeCostCard.Visibility = Visibility.Collapsed;
            TotalCostCard.Visibility = Visibility.Collapsed;
            return;
        }

        UtilizationContent.Visibility = Visibility.Visible;
        ProvisioningStatusBorder.Visibility = Visibility.Visible;
        ProvisioningTrendCard.Visibility = Visibility.Visible;

        /* An empty status is "no verdict" (no CPU sample in the window), not a blank label. */
        ProvisioningStatusText.Text = ProvisioningVerdict.StatusLabel(data.ProvisioningStatus, data.CpuSamples);
        switch (data.ProvisioningStatus)
        {
            case "RIGHT_SIZED":
                ProvisioningStatusBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#27AE60"));
                break;
            case "OVER_PROVISIONED":
                ProvisioningStatusBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#F39C12"));
                break;
            case "UNDER_PROVISIONED":
                ProvisioningStatusBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#E74C3C"));
                break;
            default:
                ProvisioningStatusBorder.Background = new SolidColorBrush(Colors.Gray);
                break;
        }

        /* CPU text + bars */
        /* A window with no CPU sample shows dashes and empty bars: the 0s the read returns came from nothing. */
        AvgCpuText.Text = data.AvgCpuText;
        P95CpuText.Text = data.P95CpuText;
        MaxCpuText.Text = data.MaxCpuText;
        CpuSamplesText.Text = data.CpuSamples.ToString("N0");
        /* On an Azure SQL Database the count is its vCores, named as vCores, and n/a where its service objective names none: the
           scheduler count it can see is never shown as the CPU it is given. */
        CpuCountText.Text = ServerHardwareScope.CpuCountText(data.EngineEdition, data.CpuCount);
        CpuCountUnitText.Text = ServerHardwareScope.CpuCountUnit(data.EngineEdition);
        /* The in-use count is n/a where it was not collected (NULL on an Azure SQL Database), never 0; the maximum shows as stored. */
        WorkerThreadsText.Text = ServerHardwareScope.WorkerThreadsPart(data.CurrentWorkersCount, data.MaxWorkersCount);
        WorkerThreadsUnitText.Text = ServerHardwareScope.WorkerThreadsUnit(data.MaxWorkersCount);

        SetBar(AvgCpuBar, AvgCpuFilled, AvgCpuEmpty, data.HasCpuSample ? (double)data.AvgCpuPct : 0);
        SetBar(P95CpuBar, P95CpuFilled, P95CpuEmpty, data.HasCpuSample ? (double)data.P95CpuPct : 0);
        SetBar(MaxCpuBar, MaxCpuFilled, MaxCpuEmpty, data.HasCpuSample ? data.MaxCpuPct : 0);

        /* Stolen Memory % = (Total Server Memory - Buffer Pool) / Total Server Memory */
        var stolen = new StolenMemory(data.TotalMemoryMb, data.TargetMemoryMb, data.BufferPoolMb);
        var stolenPct = (double)stolen.Percent;
        MemoryUtilText.Text = $"{stolenPct:N1}%"; /* one decimal, as the tooltip and the web tile say it (#7562) */
        SetBar(MemoryUtilBar, MemUtilFilled, MemUtilEmpty, stolenPct, flagHigh: !data.MemoryIsStale && ProvisioningVerdict.StolenMemoryIsHigh(stolen, data.EngineEdition));
        /* A figure that reads amber or red says why (#6139); otherwise there is nothing to say. */
        var stolenNote = data.MemoryIsStale ? "" : ProvisioningVerdict.StolenMemoryNote(stolen, data.EngineEdition, System.Globalization.CultureInfo.CurrentCulture);
        MemoryUtilText.ToolTip = MemoryUtilBar.ToolTip = stolenNote.Length == 0 ? null : stolenNote;

        /* Buffer Pool % = Buffer Pool / Physical Memory */
        var bpPct = data.PhysicalMemoryMb > 0
            ? (double)data.BufferPoolMb / data.PhysicalMemoryMb * 100.0
            : 0;

        /* Physical memory and the buffer pool's share of it come from memory_stats, which on an Azure SQL Database is the
           database's own (its memory limit, from committed_target_kb), not the host's RAM. So both are shown on every
           edition, and only the caption and the verdict's wording change there. */
        var azureSqlDb = ServerHardwareScope.HardwareIsTheHosts(data.EngineEdition);
        MemoryRatioText.Text = $"{bpPct:N1}%";
        SetBar(MemoryRatioBar, MemRatioFilled, MemRatioEmpty, bpPct);

        PhysicalMemoryCaption.Text = ServerHardwareScope.PhysicalMemoryCaption(data.EngineEdition);
        PhysicalMemoryText.Text = $"{data.PhysicalMemoryMb:N0} MB";
        TargetMemoryText.Text = $"{data.TargetMemoryMb:N0} MB";
        TotalMemoryText.Text = $"{data.TotalMemoryMb:N0} MB";
        BufferPoolText.Text = $"{data.BufferPoolMb:N0} MB";

        /* Contextual explanation — one sentence describing WHY this classification. #7906: a window with no grant sample reads null for
           the four grant figures; the verdict was judged with them as 0 (no grant pressure), and its sentence reads the same 0. */
        var reason = data.ProvisioningStatus switch
        {
            "RIGHT_SIZED" => ServerHardwareScope.RightSizedExplanation(data.AvgCpuPct, data.P95CpuPct, data.MaxCpuPct, data.GrantUtilizationPct ?? 0m, bpPct, azureSqlDb),
            "OVER_PROVISIONED" => ServerHardwareScope.OverProvisionedExplanation(data.AvgCpuPct, data.MaxCpuPct, bpPct, azureSqlDb),
            /* The reason comes from the same place as the verdict. This branch used to read
               "P95CpuPct > 85 ? CPU : memory ratio is {x} (threshold: 0.95)", so a server flagged for grant
               pressure or worker saturation would have been explained as a memory ratio that no longer
               decides anything, citing a threshold the code does not check (#2246). */
            "UNDER_PROVISIONED" => ProvisioningVerdict.UnderProvisionedReason(
                data.P95CpuPct, data.MaxGrantWaiters ?? 0L, data.GrantTimeouts ?? 0L, data.ForcedGrants ?? 0L,
                data.MemoryIsStale ? 0 : data.MaxWorkersCount, data.MemoryIsStale ? null : data.CurrentWorkersCount,
                data.MemoryIsStale ? null : stolen, data.EngineEdition),
            ProvisioningVerdict.NotEnoughData => ProvisioningVerdict.NotEnoughDataExplanation(data.CpuSamples),
            ProvisioningVerdict.NotApplicable => ProvisioningVerdict.NotApplicableExplanation,
            ProvisioningVerdict.NotJudgedSecondary => ProvisioningVerdict.NotJudgedSecondaryExplanation,
            ProvisioningVerdict.NotJudgedRoleChanged => ProvisioningVerdict.NotJudgedRoleChanged24HoursExplanation,
            _ => ""
        };
        ClassificationExplanation.Text = ProvisioningVerdict.WithStaleMemoryNote(reason, data.MemoryIsStale ? data.MemoryCollectedUtc : null);

        /* Cost summary cards — show if monthly cost is configured */
        if (data.MonthlyCost > 0)
        {
            AnnualComputeCostText.Text = $"${data.MonthlyCost:N0}/mo";
            AnnualTotalCostText.Text = $"${data.AnnualCost:N0}/yr";
            ComputeCostCard.Visibility = Visibility.Visible;
            TotalCostCard.Visibility = Visibility.Visible;
        }
        else
        {
            ComputeCostCard.Visibility = Visibility.Collapsed;
            TotalCostCard.Visibility = Visibility.Collapsed;
        }
        StorageCostCard.Visibility = Visibility.Collapsed;

        /* Health score: CPU, memory and storage on every edition. The memory term reads memory_stats, which on an Azure SQL
           Database is the database's own. */
        data.HealthScore = data.ComputeHealthScore();
        /* A window with no CPU or no memory sample has no score: the other terms alone could read a full 100.
           It shows a dash on a gray badge, and the tooltip says why. */
        HealthScoreBorder.ToolTip = data.HealthScoreNote;
        HealthScoreText.Text = data.HealthScoreText;
        HealthScoreBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString(data.HealthScoreColor));
        HealthScoreBorder.Visibility = Visibility.Visible;
    }

    private static void SetBar(Border bar, ColumnDefinition filled, ColumnDefinition empty, double pct, bool flagHigh = true)
    {
        var clamped = Math.Max(0, Math.Min(100, pct));

        /* Color thresholds: green < 60, orange 60-85, red > 85; all green when a high figure is not a problem */
        var color = clamped switch
        {
            > 85 when flagHigh => "#E74C3C",
            > 60 when flagHigh => "#F39C12",
            _ => "#27AE60"
        };
        bar.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString(color));

        /* Use star-width proportions — the layout engine handles sizing natively */
        /* #13510: a load with no data sets the bar's own width to 0, so the bar takes its column's width again here. */
        bar.Width = double.NaN;
        filled.Width = new GridLength(Math.Max(clamped, 0.1), GridUnitType.Star);
        empty.Width = new GridLength(Math.Max(100 - clamped, 0.1), GridUnitType.Star);
    }

    private async void ResourceUsageTimeRange_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded || _dataService == null) return;
        await LoadShownAsync(nameof(LoadDatabaseResourcesAsync), LoadDatabaseResourcesAsync);
    }

    private async System.Threading.Tasks.Task LoadDatabaseResourcesAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadDatabaseResourcesAsync));
        ReadParts[DatabaseResourcesDataGrid].Loading(serverId);

        try
        {
            ReadParts[DatabaseResourcesDataGrid].Reading(ResourceUsageTimeRangePicker.Value);
            var hoursBack = LiteTimeRange.HoursBackOf(ResourceUsageTimeRangePicker, 24);
            var data = await Task.Run(() => _dataService.GetDatabaseResourceUsageAsync(serverId, hoursBack, cancellationToken));
            if (_loads.Superseded(nameof(LoadDatabaseResourcesAsync), gen)) return;
            _dbResourcesFilterMgr!.UpdateData(data);
            NoDatabaseResourcesMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            DbResourcesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "database") : "";
            MarkShown(DatabaseResourcesDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load database resources: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadDatabaseResourcesAsync), gen, serverId, DatabaseResourcesDataGrid);
        }
    }

    /// <summary>
    /// The zone the selected server's days are counted in for the 7-Day Provisioning Trend, Memory Grant Efficiency and the
    /// Object Growth heatmap: the time display on that server's clock (collected, else open tab's, else the machine's).
    /// The open tab is asked on the UI thread because tabs are UI objects.
    /// </summary>
    private async System.Threading.Tasks.Task<TimeZoneInfo> SelectedServerDayZoneAsync(int serverId)
    {
        var openTab = _openTabClock.Invoke(serverId);
        var dataService = _dataService!;
        var collected = await Task.Run(() => dataService.GetServerClockAsync(serverId));
        return ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, ServerTimeHelper.ClockForServer(collected, openTab));
    }

    private async System.Threading.Tasks.Task LoadApplicationConnectionsAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadApplicationConnectionsAsync));
        ReadParts[ApplicationConnectionsDataGrid].Loading(serverId);

        try
        {
            /* #4766: the rows read their times on the SELECTED server's clock (that server's own collected clock, else
               its open tab's, else the machine's), as the PVS trend does, never the active tab's: this tab lists any
               server, whichever tab is open. The open tab is asked here, on the UI thread, because the tabs are UI
               objects. Both the column text and the sort values read the stamped clock. */
            var openTab = _openTabClock.Invoke(serverId);
            var dataService = _dataService;
            var (data, collected) = await Task.Run(async () =>
                (await dataService.GetApplicationConnectionsAsync(serverId, cancellationToken),
                 await dataService.GetServerClockAsync(serverId)));
            if (_loads.Superseded(nameof(LoadApplicationConnectionsAsync), gen)) return;
            var clock = ServerTimeHelper.ClockForServer(collected, openTab);
            foreach (var row in data) row.Clock = clock;
            _appConnectionsFilterMgr!.UpdateData(data);
            NoAppConnectionsMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            AppConnectionsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "application") : "";
            MarkShown(ApplicationConnectionsDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load application connections: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadApplicationConnectionsAsync), gen, serverId, ApplicationConnectionsDataGrid);
        }
    }

    /// <summary>
    /// Leaving the tab stops its loads, and showing it is the one place that decides what loads again (#13891): every page's loads
    /// when that is due (<see cref="FinOpsShowReloadPolicy"/>), then each load the open page owes: a stopped or failed one, and a size
    /// grid that found no rows.
    /// </summary>
    private void OnShownOrHidden()
    {
        if (!IsShown())
        {
            /* A move to another parent hides the page for a moment, so it looks again once the move is over. */
            Dispatcher.InvokeAsync(StopHiddenReads);
            return;
        }

        if (_dataService == null) return;

        /* The first show always loads: the store may hold nothing newer than the last run of Lite. Filters stay, since no server switch
           happened. */
        if (GetSelectedServerId() != 0)
        {
            var firstShow = _firstShowPending;
            _firstShowPending = false;
            if (FinOpsShowReloadPolicy.ShouldReloadOnShow(_lastPerServerLoadUtc, DateTime.UtcNow, firstShow || FilterChangedSinceLoad))
            {
                _ = LoadPerServerDataAsync();
            }
        }

        _pageReads.RunOwed();

        /* The Server Inventory lists every server, so it does not wait for a selected one. Start-up reads its collected overlay before any
           collection, so the first show reads that again whatever its age. The live read of every server stays with start-up, Refresh and a
           changed server list. */
        var firstInventoryShow = _inventoryFirstShowPending;
        _inventoryFirstShowPending = false;
        ReReadServerInventoryOverlay(firstInventoryShow);
    }

    /// <summary>Another page is opened: the reads of the page that was left stop and are owed, so they hold no archive place the open page
    /// waits for, and the open page runs what it owes (#13973).</summary>
    private void FinOpsSubTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* The event also bubbles up from the boxes and grids of the pages. */
        if (!ReferenceEquals(e.OriginalSource, FinOpsSubTabControl) || !IsShown()) return;
        StopHiddenReads();
        _pageReads.RunOwed();
    }

    /// <summary>True when <paramref name="load"/> paints the page that is open, and for a load with no page in <see cref="LoadPanels"/>.
    /// The Server Inventory's two loads are named here because they are not in that list.</summary>
    private bool IsOnOpenPage(string load) =>
        load is nameof(ReReadServerInventoryOverlayAsync) or nameof(LoadServerInventoryAsync) ? IsOnOpenPage(ServerInventoryDataGrid)
        : !LoadPanels.TryGetValue(load, out var panel) || IsOnOpenPage(panel);

    /// <summary>True for a panel of the page that is open in the tab, also while the whole tab is hidden.</summary>
    private bool IsOnOpenPage(FrameworkElement panel)
    {
        var page = panel;
        while (page is not (null or TabItem))
        {
            page = page.Parent as FrameworkElement;
        }

        return ReferenceEquals(page, FinOpsSubTabControl.SelectedItem);
    }

    /// <summary>Stops the reads that are not on screen: all of them when the tab is hidden, else those of the pages that are not open.</summary>
    private void StopHiddenReads()
    {
        if (!_pageReads.StopIfHidden()) return;

        /* A read that ended just before the stop still has to bind: it finds a newer claim and draws nothing. An index analysis goes on. */
        bool IsHidden(FrameworkElement panel) => !IsShown() || !IsOnOpenPage(panel);
        foreach (var (load, panel) in LoadPanels)
        {
            if (load != nameof(RunIndexAnalysis_Click) && IsHidden(panel)) _loads.Claim(load);
        }

        foreach (var (panel, part) in ReadParts)
        {
            if (IsHidden(panel)) part.Stopped();
        }

        if (RecommendationsCountIndicator.Text == RecommendationsLoadingText && IsHidden(RecommendationsDataGrid))
        {
            RecommendationsCountIndicator.Text = "";
        }
    }

    /// <summary>
    /// The Overview refresh saw a collection for <paramref name="serverId"/> finish at <paramref name="lastCollectionUtc"/>.
    /// A visible tab on that server reloads (<see cref="FinOpsShowReloadPolicy.ShouldReloadAfterCollection"/>), since its
    /// load may have read the window before the collection and nothing else re-runs it.
    /// </summary>
    public void NoteCollection(int serverId, DateTime? lastCollectionUtc)
    {
        if (!IsShown() || _dataService == null || lastCollectionUtc is not DateTime collected) return;
        if (serverId == 0 || GetSelectedServerId() != serverId) return;

        if (FinOpsShowReloadPolicy.ShouldReloadAfterCollection(_lastPerServerLoadUtc, collected, DateTime.UtcNow))
        {
            _ = LoadPerServerDataAsync();

            /* A tab left open since before the first collection: the Server Inventory's overlay follows the collection too. */
            ReReadServerInventoryOverlay(firstShow: false);
        }
    }

    /// <summary>The Database Sizes grid's own empty sentence, which <see cref="ServerTab.EmptyPanelText(string, bool, string, int, AwsRdsKind, int, string, int)"/> falls back to.</summary>
    internal const string NoDbSizesOwnText = "No database size data collected yet";

    private async System.Threading.Tasks.Task LoadDatabaseSizesAsync(int serverId)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadDatabaseSizesAsync));

        try
        {
            var sizesFilter = BeginFilteredRead(serverId, DatabaseSizesDataGrid);
            var sizesServerName = (ServerSelector.SelectedItem as ServerConnection)?.DisplayName ?? "";
            var (sizesMajorVersion, sizesAwsRdsKind) = _serverManager is null
                ? (0, AwsRdsKind.None)
                : (PerformanceMonitorLite.Mcp.McpEngineCapability.SqlMajorVersionOf(_serverManager, serverId),
                   PerformanceMonitorLite.Mcp.McpEngineCapability.AwsRdsKindOf(_serverManager, serverId));
            /* Compute proportional cost shares. The share is of the whole server's allocated size, so a database filter narrows the
               rows without shrinking the total (#7174). */
            var monthlyCost = SelectedServerMonthlyCost;
            var data = await Task.Run(() => _dataService.GetDatabaseSizeLatestWithCostShareAsync(serverId, sizesFilter, monthlyCost));
            if (_loads.Superseded(nameof(LoadDatabaseSizesAsync), gen)) return;

            _dbSizesFilterMgr!.UpdateData(data);
            /* Before the first collection there is nothing to read, and no other rule reads this grid again soon. */
            if (data.Count == 0) _pageReads.Owe(nameof(LoadDatabaseSizesAsync));

            /* #9099: a SQL Server older than the supported floor does not run database_size_stats, and the grid says so instead of "not collected yet".
               The version is the connection check's, since that collector's own server_properties read does not run there either. */
            NoDbSizesMessage.Text = ServerTab.EmptyPanelText(
                sizesServerName, isAzureSqlDatabase: false, "database_size_stats", data.Count, sizesAwsRdsKind, sizesMajorVersion, NoDbSizesOwnText);
            NoDbSizesMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            /* The Note column holds words only for a row that has a note, so a server with none gets no empty column. */
            DatabaseSizesNoteColumn.Visibility = data.Any(r => r.Note != null) ? Visibility.Visible : Visibility.Collapsed;
            DbSizeCountIndicator.Text = DatabaseSizeRow.Caption(data, "");
            MarkShown(DatabaseSizesDataGrid, serverId, gen);

            /* #2640: on Azure SQL DB this grid can only ever show ONE database, and saying so is the whole
               fix. The collector reads sys.database_files on the connected database — deliberately, because
               the enumeration it replaced went to master, which is the one database an Azure login reaching
               the server through a DATABASE-level firewall rule cannot open (#1631). So two rows named for
               whichever database the connection points at is CORRECT, and it reads exactly like a collector
               that only found master. A reporter connected to master saw "master data_0 / master log" and
               filed it as a bug, which is the reasonable reading of a grid headed "All Servers" that shows
               one database's files and explains nothing.

               The engine fact is read from the stored server properties, the same source and the same
               EngineEdition == 5 test the index-analysis path above already uses. */
            var scopeNote = string.Empty;

            if (data.Count > 0 && _dataService != null)
            {
                /* #5457: off the UI thread, so a held store lock cannot freeze the window. */
                var dataService = _dataService;
                var properties = await Task.Run(() => dataService.GetLatestServerPropertiesAsync(serverId));
                if (_loads.Superseded(nameof(LoadDatabaseSizesAsync), gen)) return;

                if (properties?.EngineEdition == 5)
                {
                    var only = data.Select(d => d.DatabaseName).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

                    scopeNote = only.Count == 1
                        ? $". Azure SQL Database: only '{only[0]}' is visible on this connection. Add a server entry per database to see more."
                        : ". Azure SQL Database: this grid covers only the databases you registered.";
                }
            }

            /* A grid that holds a row for another database says so here and drops the scope note: see Caption. */
            DbSizeCountIndicator.Text = DatabaseSizeRow.Caption(data, scopeNote);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load database sizes: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadDatabaseSizesAsync), gen, serverId, DatabaseSizesDataGrid);
        }
    }

    private async System.Threading.Tasks.Task LoadPvsStatsAsync(int serverId)
    {
        if (_dataService == null || _serverManager == null) return;
        var gen = _loads.Claim(nameof(LoadPvsStatsAsync));

        try
        {
            var pvsFilter = BeginFilteredRead(serverId, PvsStatsDataGrid, PvsTrendChart);
            var serverManager = _serverManager!;
            var (data, secondaryNote) = await Task.Run(() => _dataService.GetPvsStatsLatestWithNoteAsync(serverId, serverManager, pvsFilter));
            if (_loads.Superseded(nameof(LoadPvsStatsAsync), gen)) return;

            /* #7706: a secondary copy has no PVS row; the same sentence get_pvs_stats carries as secondary_replica_note. */
            PvsSecondaryNoteText.Text = secondaryNote ?? "";
            PvsSecondaryNoteText.Visibility = secondaryNote is null ? Visibility.Collapsed : Visibility.Visible;

            _pvsStatsFilterMgr!.UpdateData(data);

            NoPvsStatsMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            /* The grid has nothing to show under the message, so it does not hold a tall empty frame the page would scroll to. */
            PvsStatsDataGrid.Visibility = data.Count == 0 ? Visibility.Collapsed : Visibility.Visible;
            PvsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "database") : "";
            MarkShown(PvsStatsDataGrid, serverId, gen);

            /* #1984 stage 2: the trend beside the grid — "when did it start growing" on the same
               time axis family as Storage Growth. Top-5 databases by current PVS size, 7 days.

               #4766: the trend plots each sample's UTC instant and words its axis in the SELECTED server's
               display zone (that server's own collected clock, else its open tab's, else the machine's), never
               the active server's: this tab lists any server, whichever tab is open. The clock is read once per
               load and the zone function reads the display mode on every render, so a mode switch relabels
               the axis on the next render and no point moves. The open tab is asked here, on the UI thread,
               because the tabs are UI objects. */
            var openTab = _openTabClock.Invoke(serverId);
            var dataService = _dataService;
            var (trend, collected) = await Task.Run(async () =>
                (await dataService.GetPvsTrendAsync(serverId, DateTime.UtcNow.AddDays(-7), pvsFilter),
                 await dataService.GetServerClockAsync(serverId)));
            if (_loads.Superseded(nameof(LoadPvsStatsAsync), gen)) return;

            var clock = ServerTimeHelper.ClockForServer(collected, openTab);
            RenderPvsTrendChart(trend, () => ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, clock));
            MarkShown(PvsTrendChart, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load PVS stats: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadPvsStatsAsync), gen, serverId, PvsStatsDataGrid, PvsTrendChart);
        }
    }

    /// <summary>
    /// One line per database, legend labels carrying each database's latest %-of-database (#1984). Hidden when there are
    /// no points. Twin of the Darling viewer's RenderPvsTrendChart. X is each sample's UTC instant and
    /// <paramref name="displayZone"/> words the ticks, read on every render pass (#4766).
    /// </summary>
    private readonly ChartRenderHelper _chartHelper = new();

    private void RenderPvsTrendChart(System.Collections.Generic.List<PvsTrendPoint> trend, Func<TimeZoneInfo> displayZone)
    {
        if (trend.Count == 0)
        {
            PvsTrendCard.Visibility = Visibility.Collapsed; // #8144: the card goes with its chart
            return;
        }

        PvsTrendCard.Visibility = Visibility.Visible;
        _chartHelper.ClearChart(PvsTrendChart); // #8086: a reset also removes the last refresh's legend panel
        ChartStyle.ApplyThemeToChart(PvsTrendChart);

        var seriesIndex = 0;
        /* #3653: an unmeasured point (null size) is not plotted — not as 0, not interpolated across. A series
           with no measured point at all draws nothing rather than a line at zero. */
        foreach (var series in trend.Where(t => t.PvsSizeMb.HasValue).GroupBy(t => t.DatabaseName).OrderByDescending(g => g.Max(t => t.PvsSizeMb!.Value)))
        {
            var points = series.OrderBy(t => t.CollectionTime).ToList();
            var times = points.Select(t => t.CollectionTime.ToOADate()).ToArray();
            var values = points.Select(t => t.PvsSizeMb!.Value).ToArray();

            var line = PvsTrendChart.Plot.Add.TimeSeries(times, values);
            line.Color = ScottPlot.Color.FromHex(ChartPalette.CyclingColor(seriesIndex++));
            ChartStyle.StyleScatter(line);
            var latestPct = points[^1].PctOfDatabase;
            line.LegendText = latestPct is double pct
                ? $"{series.Key} ({pct:0.0}% of DB)"
                : series.Key;
        }

        PvsTrendChart.Plot.Axes.DateTimeTicksBottomUtc(displayZone);
        ChartStyle.ReapplyAxisColors(PvsTrendChart); // #13798: the time axis is a new one, in the library's colours
        PvsTrendChart.Plot.Axes.AutoScale();
        PvsTrendChart.Plot.YLabel("MB");
        _chartHelper.ShowChartLegend(PvsTrendChart); // #8086: beside or under the plot, never over it
        PvsTrendChart.Refresh();
        ServerTab.MarkAllZero(PvsTrendChart); // #8144: "0 throughout" in the card header
    }

    /// <summary>
    /// Starts a re-read of the Server Inventory's collected overlay onto the loaded rows, unless one is running or the last
    /// began too recently (<see cref="FinOpsShowReloadPolicy.ShouldReloadOnShow"/>). With no rows loaded, the load in flight binds its own.
    /// </summary>
    private void ReReadServerInventoryOverlay(bool firstShow)
    {
        if (!ServerInventoryReload.IsCompleted) return;
        if (!FinOpsShowReloadPolicy.ShouldReloadOnShow(_inventoryOverlayReadStartedUtc, DateTime.UtcNow, firstShow)) return;
        _ = StartServerInventoryReload();
    }

    private System.Threading.Tasks.Task StartServerInventoryReload() =>
        ServerInventoryReload = ReadShownAsync(nameof(ReReadServerInventoryOverlayAsync), _ => ReReadServerInventoryOverlayAsync(), StartServerInventoryReload);

    /// <summary>One store read (the fleet overlay) laid onto the cached rows. Each row raises a change for the cells that moved,
    /// so the grid keeps its rows, selection and scroll position. A failed read is logged by
    /// <see cref="FinOpsServerInventory.TryReadCollectedMetricsAsync"/> and keeps the row values. Rows a whole load replaced
    /// while the read ran are left to that load.</summary>
    private async System.Threading.Tasks.Task ReReadServerInventoryOverlayAsync()
    {
        var rows = _serverInventoryCache;
        var dataService = _dataService;
        if (rows == null || dataService == null) return;

        _inventoryOverlayReadStartedUtc = DateTime.UtcNow;
        var (overlay, readFailed) = await FinOpsServerInventory.TryReadCollectedMetricsAsync(async () => await Task.Run(() => dataService.GetServerMetricsAsync()));
        if (ReadScope.IsCancelled || !ReferenceEquals(rows, _serverInventoryCache)) return;

        FinOpsServerInventory.ReapplyCollectedMetrics(rows, overlay, readFailed);
    }

    private TimeDisplayMode _timesShownIn = ServerTimeHelper.CurrentDisplayMode;

    /// <summary>The time display changed: the Server Inventory's Last Updated cells are computed text, so each loaded row raises
    /// a change for it and the cells and the column's filter read the new mode together. The grid keeps its rows and selection.
    /// Storage Growth's databases and the drilled database's objects are read again for the times and days they name.</summary>
    private void OnDisplayModeChanged(object? sender, EventArgs e)
    {
        if (Dispatcher.CheckAccess())
        {
            RedrawTimes();
        }
        else
        {
            Dispatcher.BeginInvoke(new Action(RedrawTimes));
        }
    }

    private void RedrawTimes()
    {
        _timesShownIn = ServerTimeHelper.CurrentDisplayMode;
        if (_storageGrowthNamesATime) _ = LoadShownAsync(nameof(LoadStorageGrowthAsync), LoadStorageGrowthAsync);
        if (_storageLevel != StorageDrillLevel.Parent) _ = LoadShownObjectsAsync();

        if (_serverInventoryCache is not { } rows) return;
        foreach (var row in rows)
        {
            row.NotifyTimeDisplayChanged();
        }
    }

    private async System.Threading.Tasks.Task LoadServerInventoryAsync(bool forceRefresh = false)
    {
        using var _profiler = Helpers.MethodProfiler.StartTiming("FinOps-ServerInventory");
        if (_dataService == null || _serverManager == null || _credentialResolver == null) return;

        // Use cache if available and less than 5 minutes old
        if (!forceRefresh && _serverInventoryCache != null && ServerInventoryCacheIsFresh)
        {
            _serverInventoryFilterMgr!.UpdateData(_serverInventoryCache);
            NoServerInventoryMessage.Visibility = _serverInventoryCache.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            ShowServerInventoryCount();
            return;
        }

        /* Claimed after the cached repaint: a repaint reads nothing, so it must not supersede a load in flight. */
        var gen = _loads.Claim(nameof(LoadServerInventoryAsync));
        _inventoryOverlayReadStartedUtc = DateTime.UtcNow;
        if (!InventoryShowsRows) ShowServerInventoryMessage(ReadPart.LoadingText);
        _serverInventoryLoads = true;
        ShowServerInventoryCount();

        try
        {
            /* Copies: an edit during the load changes the manager's own object, and the old host's answer would get the new host's name. */
            var servers = _serverManager.GetAllServers().Select(server => server.CopyForEdit()).ToList();
            _inventoryConnections = InventoryConnectionsOf(servers);

            /* #4227: ONE fleet round trip for every server's DuckDB-collected metrics, not one per server
               inside the fan-out - that fan-out still runs per server for the LIVE query, which is a real
               network call to each monitored server and stays that way; only the DuckDB overlay used to
               also run once per server against the SAME local file. The overlay is optional: a failed read
               or merge is logged and leaves it blank while every live row still comes back
               (FinOpsServerInventory). Rows are built from the list above, so a server removed from the
               monitor never shows up even while its collected rows wait out retention. */
            /* A server that cannot be reached keeps its place from the newest server_properties row the store holds for it, marked
               last known with that row's collection time. One with no collected row either is left out, and the empty sentence says so. */
            /* #4766: each row reads its Last Updated on its OWN server's clock (that server's collected clock, else its open tab's,
               else the machine's), as the Application Connections rows do: this grid lists every server, whichever tab is open.
               The open tabs are asked here, on the UI thread, because the tabs are UI objects. */
            var openTabClocks = new Dictionary<int, ServerClock?>();
            foreach (var server in servers)
            {
                var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
                openTabClocks[id] = _openTabClock.Invoke(id);
            }

            /* #14023: every row's clock comes from one read, so the page waits for the store lock once for all of them. */
            var collectedClocks = new Lazy<Task<Dictionary<int, ServerClock>>>(() => Task.Run(() => _dataService!.GetServerClocksAsync(
                servers.Select(server => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server))).ToList())));

            var build = await FinOpsServerInventory.BuildAsync(
                servers,
                server => LocalDataService.GetServerPropertiesLiveAsync(_credentialResolver.GetConnectionString(server), ReadScope.Current),
                server => Task.Run(() => _dataService!.GetLatestServerPropertiesAsync(
                    RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server)))),
                async () => await Task.Run(() => _dataService!.GetServerMetricsAsync()),
                async server =>
                {
                    var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
                    var collected = (await collectedClocks.Value).GetValueOrDefault(id);
                    return ServerTimeHelper.ClockForServer(collected, openTabClocks.GetValueOrDefault(id));
                },
                /* #9769: a server left out for want of a collected row is logged with the sidebar's connection state for it. */
                readStatus: server => _serverManager.GetConnectionStatus(server.Id));
            if (_loads.Superseded(nameof(LoadServerInventoryAsync), gen)) return;
            if (ReadScope.IsCancelled) return;
            var data = build.Rows;

            /* The Health column comes with the collected overlay (FinOpsServerInventory.ApplyCollectedMetrics): the same score the Utilization
               tab shows for the server, from its p95 CPU, buffer pool and free space. A server with no CPU sample has none (the cell says Not collected). */

            /* #13996: the list can change while the servers answer. A closed page then owes the next load, and this one still binds. */
            var listed = _serverManager.GetAllServers();
            FinOpsServerInventory.FollowServerList(data, listed);

            _serverInventoryCache = data;
            _serverInventoryCacheTime = DateTime.Now;
            /* With no row left, every server that is still listed is one this load could not read. */
            BindServerInventory(data, FinOpsServerInventory.EmptyText(listed.Count, listed.Count(server => build.UnreadableIds.Contains(server.Id))));
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load server inventory: {ex.Message}", ex);
            if (_loads.Superseded(nameof(LoadServerInventoryAsync), gen)) return;
            if (!InventoryShowsRows) ShowServerInventoryMessage(FinOpsServerInventoryText.ReadFailed);
            _pageReads.Owe(nameof(LoadServerInventoryAsync));
        }
        finally
        {
            EndServerInventoryLoad(gen);
        }
    }

    /* The database level's count line names a time, so a change of the time display reads it again. */
    private bool _storageGrowthNamesATime;

    /// <summary>True while the grid holds rows.</summary>
    private bool InventoryShowsRows => _serverInventoryFilterMgr?.UnfilteredRows is { Count: > 0 };

    private void ShowServerInventoryMessage(string text)
    {
        NoServerInventoryMessage.Text = text;
        NoServerInventoryMessage.Visibility = Visibility.Visible;
    }

    private async System.Threading.Tasks.Task LoadStorageGrowthAsync(int serverId)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadStorageGrowthAsync));

        try
        {
            var storageGrowthFilter = BeginFilteredRead(serverId, StorageGrowthDataGrid);   // #5312: UI thread, before the read goes to the pool
            var data = await Task.Run(() => _dataService.GetStorageGrowthAsync(serverId, storageGrowthFilter));
            string? oldSnapshot = null;
            if (data.Count > 0 && data[0].OldSnapshotUtc is DateTime oldSnapshotUtc)
            {
                oldSnapshot = ServerTimeHelper.FormatInstant(oldSnapshotUtc, await SelectedServerDayZoneAsync(serverId), "yyyy-MM-dd HH:mm");
            }

            if (_loads.Superseded(nameof(LoadStorageGrowthAsync), gen)) return;
            _storageGrowthNamesATime = oldSnapshot is not null;
            _storageGrowthFilterMgr!.UpdateData(data);
            if (data.Count == 0) _pageReads.Owe(nameof(LoadStorageGrowthAsync));
            NoStorageGrowthMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            StorageCount(StorageDrillLevel.Parent).Text = SizeSnapshotAge.CountLine(data.Count, oldSnapshot);

            /* The Note column holds words only for a database whose size leaves its log out, so a server with none gets
               no empty column. */
            StorageGrowthNoteColumn.Visibility = data.Any(r => r.Note != null) ? Visibility.Visible : Visibility.Collapsed;
            MarkShown(StorageGrowthDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load storage growth: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadStorageGrowthAsync), gen, serverId, StorageGrowthDataGrid);
        }
    }

    // Object/Index stats (#1103): the Storage Growth -> object -> index drill (FinOpsTab.ObjectHeatmap.cs, #1138) shows this data.
    // GetObjectSizeGrowthAsync and GetIndexUsageAsync stay on LocalDataService for MCP.

    // LoadIndexLockingAsync (the #1138 color-scaled grid + DB selector + index drill) lives in
    // FinOpsTab.Locking.cs.

    private async void RefreshIndexLocking_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownLockingAsync();
    }

    private async System.Threading.Tasks.Task LoadIdleDatabasesAsync(int serverId)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadIdleDatabasesAsync));
        ReadParts[IdleDatabasesDataGrid].Loading(serverId);

        try
        {
            // The same 7-day coverage rule the recommendation row uses: a database is idle only when each of the last 7 UTC days was
            // watched, else the grid says why it is empty instead of "No idle databases detected".
            var (covered, data) = await Task.Run(async () =>
            {
                var hasCoverage = await _dataService.HasQueryStatsCoverageAsync(serverId);
                return (hasCoverage, hasCoverage ? await _dataService.GetIdleDatabasesAsync(serverId) : new List<IdleDatabaseRow>());
            });
            if (_loads.Superseded(nameof(LoadIdleDatabasesAsync), gen)) return;
            _idleDbsFilterMgr!.UpdateData(data);
            IdleDatabasesNoDataMessage.Text = LocalDataService.IdleDatabasesEmptyText(covered);
            IdleDatabasesNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            IdleDatabasesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "idle database") : "";
            MarkShown(IdleDatabasesDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load idle databases: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadIdleDatabasesAsync), gen, serverId, IdleDatabasesDataGrid);
        }
    }

    private async System.Threading.Tasks.Task LoadTempdbSummaryAsync(int serverId)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadTempdbSummaryAsync));
        ReadParts[TempdbPressureDataGrid].Loading(serverId);

        try
        {
            var data = await Task.Run(() => _dataService.GetTempdbSummaryAsync(serverId));
            if (_loads.Superseded(nameof(LoadTempdbSummaryAsync), gen)) return;
            _tempdbFilterMgr!.UpdateData(data);
            TempdbPressureNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            MarkShown(TempdbPressureDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load tempdb summary: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadTempdbSummaryAsync), gen, serverId, TempdbPressureDataGrid);
        }
    }

    internal const string HighImpactNoneFound = "No high-impact queries found for this time range.";

    internal const string ExpensiveQueriesNoneFound = "No expensive queries found";
    internal const string WaitCategoriesNoneFound = "No wait stats data available";

    /// <summary>An empty panel's text: the watched-range sentence when the collector did not watch the whole range, else <paramref name="usual"/> (#12948, #13021).</summary>
    internal static async System.Threading.Tasks.Task<string> EmptyRangeTextAsync(LocalDataService dataService, int serverId, string collectorName, string usual, int hoursBack, TimeZoneInfo zone)
    {
        var end = DateTime.UtcNow;
        var verdict = await Task.Run(() => dataService.JudgeWatchedRangeAsync(serverId, collectorName, end.AddHours(-hoursBack), end,
            t => ServerTimeHelper.FormatInstant(t, zone, "yyyy-MM-dd HH:mm")));
        return verdict.Sentence ?? usual;
    }

    private async System.Threading.Tasks.Task LoadHighImpactQueriesAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadHighImpactQueriesAsync));
        ReadParts[HighImpactDataGrid].Loading(serverId);

        try
        {
            ReadParts[HighImpactDataGrid].Reading(HighImpactTimeRangePicker.Value);
            var hoursBack = LiteTimeRange.HoursBackOf(HighImpactTimeRangePicker, 24);
            var data = await Task.Run(() => _dataService.GetHighImpactQueriesAsync(serverId, hoursBack, cancellationToken));
            var emptyText = data.Count == 0
                ? await EmptyRangeTextAsync(_dataService, serverId, "query_stats", HighImpactNoneFound, hoursBack, await SelectedServerDayZoneAsync(serverId))
                : HighImpactNoneFound;
            if (_loads.Superseded(nameof(LoadHighImpactQueriesAsync), gen)) return;
            HighImpactNoDataMessage.Text = emptyText;
            _highImpactFilterMgr!.UpdateData(data);
            HighImpactNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            HighImpactCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "high-impact query", "high-impact queries") : "";
            MarkShown(HighImpactDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load high-impact queries: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadHighImpactQueriesAsync), gen, serverId, HighImpactDataGrid);
        }
    }

    private async System.Threading.Tasks.Task LoadWaitCategorySummaryAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadWaitCategorySummaryAsync));
        ReadParts[WaitCategorySummaryDataGrid].Loading(serverId);

        try
        {
            ReadParts[WaitCategorySummaryDataGrid].Reading(WaitStatsTimeRangePicker.Value);
            var hoursBack = LiteTimeRange.HoursBackOf(WaitStatsTimeRangePicker, 24);
            var data = await Task.Run(() => _dataService.GetWaitCategorySummaryAsync(serverId, hoursBack, cancellationToken));
            var emptyText = data.Count == 0
                ? await EmptyRangeTextAsync(_dataService, serverId, "wait_stats", WaitCategoriesNoneFound, hoursBack, await SelectedServerDayZoneAsync(serverId))
                : WaitCategoriesNoneFound;
            if (_loads.Superseded(nameof(LoadWaitCategorySummaryAsync), gen)) return;
            WaitCategorySummaryNoDataMessage.Text = emptyText;

            // Compute proportional cost shares — scaled to time window
            var monthlyCost = SelectedServerMonthlyCost;
            if (monthlyCost > 0 && data.Count > 0)
            {
                var windowBudget = monthlyCost * (hoursBack / 730.0m);
                var totalWait = data.Sum(w => w.TotalWaitTimeMs);
                if (totalWait > 0)
                {
                    foreach (var w in data)
                        w.MonthlyCostShare = (w.TotalWaitTimeMs / (decimal)totalWait) * windowBudget;
                }
            }

            _waitCategoryFilterMgr!.UpdateData(data);
            WaitCategorySummaryNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            MarkShown(WaitCategorySummaryDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load wait category summary: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadWaitCategorySummaryAsync), gen, serverId, WaitCategorySummaryDataGrid);
        }
    }

    private async System.Threading.Tasks.Task LoadExpensiveQueriesAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadExpensiveQueriesAsync));
        ReadParts[ExpensiveQueriesDataGrid].Loading(serverId);

        try
        {
            ReadParts[ExpensiveQueriesDataGrid].Reading(ExpensiveQueriesTimeRangePicker.Value);
            var hoursBack = LiteTimeRange.HoursBackOf(ExpensiveQueriesTimeRangePicker, 24);
            var data = await Task.Run(() => _dataService.GetExpensiveQueriesAsync(serverId, hoursBack, cancellationToken: cancellationToken));
            var emptyText = data.Count == 0
                ? await EmptyRangeTextAsync(_dataService, serverId, "query_stats", ExpensiveQueriesNoneFound, hoursBack, await SelectedServerDayZoneAsync(serverId))
                : ExpensiveQueriesNoneFound;
            if (_loads.Superseded(nameof(LoadExpensiveQueriesAsync), gen)) return;
            PerformanceMonitor.Ui.EmptyState.SetMessage(ExpensiveQueriesNoDataMessage, emptyText);

            // Compute proportional cost shares — scaled to time window
            ExpensiveQueryRow.SetCostShares(data, SelectedServerMonthlyCost, hoursBack, DateTime.UtcNow);

            _expensiveQueriesFilterMgr!.UpdateData(data);
            ExpensiveQueriesNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            ExpensiveQueriesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "query", "queries") : "";
            MarkShown(ExpensiveQueriesDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load expensive queries: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadExpensiveQueriesAsync), gen, serverId, ExpensiveQueriesDataGrid);
        }
    }

    private async System.Threading.Tasks.Task LoadMemoryGrantEfficiencyAsync(int serverId, System.Threading.CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;
        var gen = _loads.Claim(nameof(LoadMemoryGrantEfficiencyAsync));
        ReadParts[MemoryGrantEfficiencyDataGrid].Loading(serverId);

        try
        {
            var dayZone = await SelectedServerDayZoneAsync(serverId);
            if (_loads.Superseded(nameof(LoadMemoryGrantEfficiencyAsync), gen)) return;
            var data = await Task.Run(() => _dataService.GetMemoryGrantEfficiencyAsync(serverId, dayZone: dayZone, cancellationToken: cancellationToken));
            if (_loads.Superseded(nameof(LoadMemoryGrantEfficiencyAsync), gen)) return;
            _memoryGrantFilterMgr!.UpdateData(data);
            MemoryGrantEfficiencyNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            MarkShown(MemoryGrantEfficiencyDataGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* A newer load or leaving the page stopped this read (#9058, #13891). It paints nothing, and a stop is not an error to log. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load memory grant efficiency: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadMemoryGrantEfficiencyAsync), gen, serverId, MemoryGrantEfficiencyDataGrid);
        }
    }

    #endregion

    #region Event Handlers

    private async void ServerSelector_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* #5565: the tab's grids keep their column filters per server, so the scope follows the selector - also while
           the list repopulates, when the early return below skips the rest. */
        ColumnFilterScope.SetServer(this, (ServerSelector.SelectedItem as ServerConnection)?.Id);

        if (_populatingServers) return; // same-server list repopulation, not a switch — see RefreshServerList

        _chartHelper.ForgetUserViews(); // #10090: another server's data is not the view the user zoomed
        ResetStorageDrill(); // a new server invalidates any open object/index drill

        /* #2306: column filters belong to the previous server too — same mechanism as Darling's FinOps
           tab: a filter set against server A silently zeroes server B's grid while the count indicators
           (computed from the unfiltered list) stay full, and Refresh cannot clear it. Cleared via the
           map every FinOps manager registers into, so a new grid inherits this without a second edit. */
        foreach (var manager in _filterManagers.Values)
        {
            manager.ClearFilters();
        }

        /* #5639: empty the per-server parts BEFORE the reload starts. Until the reload paints, the grids would keep
           server A's rows under server B's selection, and a "Get Actual Plan" click in that window would pair the
           selected server B with A's row. */
        ClearPerServerGrids();

        /* #9233: a selection that moves while the tab is hidden (the first one at start-up, a server list that changed) loads nothing. The
           next show runs the whole load, as the first show always does. */
        if (!FinOpsShowReloadPolicy.ShouldLoadOnSelectionChange(IsShown()))
        {
            _firstShowPending = true;
            return;
        }

        await LoadPerServerDataAsync();
    }

    private Dictionary<string, FrameworkElement>? _loadPanelsField;

    /// <summary>Every load that paints a part of the selected server, with a panel it paints, which names its page. The Server Inventory lists
    /// the whole fleet, so its loads are not here: a server pick must not clear them.</summary>
    private Dictionary<string, FrameworkElement> LoadPanels => _loadPanelsField ??= new(StringComparer.Ordinal)
    {
        [nameof(PopulateIndexAnalysisDatabasesAsync)] = IndexAnalysisDatabaseInput,
        [nameof(RunIndexAnalysis_Click)] = IndexAnalysisDetailGrid,
        [nameof(LoadRecommendationsAsync)] = RecommendationsDataGrid,
        [nameof(LoadUtilizationAsync)] = SummaryContent,
        [nameof(LoadDatabaseResourcesAsync)] = DatabaseResourcesDataGrid,
        [nameof(LoadApplicationConnectionsAsync)] = ApplicationConnectionsDataGrid,
        [nameof(LoadDatabaseSizesAsync)] = DatabaseSizesDataGrid,
        [nameof(LoadPvsStatsAsync)] = PvsStatsDataGrid,
        [nameof(LoadStorageGrowthAsync)] = StorageGrowthDataGrid,
        [nameof(LoadObjectGrowthAsync)] = ObjectGrowthDetailGrid,
        [nameof(LoadObjectIndexDetailAsync)] = ObjectIndexDetailGrid,
        [nameof(LoadIndexLockingAsync)] = IndexLockingDataGrid,
        [nameof(PopulateLockingDbSelectorAsync)] = LockingDbSelector,
        [nameof(LoadIndexLockingGridAsync)] = IndexLockingDataGrid,
        [nameof(LoadIdleDatabasesAsync)] = IdleDatabasesDataGrid,
        [nameof(LoadTempdbSummaryAsync)] = TempdbPressureDataGrid,
        [nameof(LoadHighImpactQueriesAsync)] = HighImpactDataGrid,
        [nameof(LoadWaitCategorySummaryAsync)] = WaitCategorySummaryDataGrid,
        [nameof(LoadExpensiveQueriesAsync)] = ExpensiveQueriesDataGrid,
        [nameof(LoadMemoryGrantEfficiencyAsync)] = MemoryGrantEfficiencyDataGrid,
    };

    /// <summary>
    /// Empties every part that shows the selected server (#13689). The reads still running for the server before are
    /// superseded, also when the tab is hidden and no new load starts. The fleet-wide server inventory stays.
    /// </summary>
    private void ClearPerServerGrids()
    {
        foreach (var load in LoadPanels.Keys)
        {
            _loads.Claim(load);
        }

        CancelIndexAnalysis();

        foreach (var part in ReadParts.Values)
        {
            part.Clear();
        }

        /* The part keeps a typed name for a refresh of the same server. Run Analysis would send it to the new one. */
        IndexAnalysisDatabaseInput.Text = "";

        /* Emptying a grid's rows puts "No data" over it, and nothing has been read for the new server yet. */
        foreach (var grid in _filterManagers.Keys)
        {
            if (grid != ServerInventoryDataGrid)
            {
                PerformanceMonitor.Ui.EmptyState.Show(grid, false);
            }
        }

        ProvisioningStatusBorder.Visibility = Visibility.Collapsed;
        PerformanceMonitor.Ui.EmptyState.SetMessage(ExpensiveQueriesNoDataMessage, ExpensiveQueriesNoneFound);
        DatabaseSizesNoteColumn.Visibility = StorageGrowthNoteColumn.Visibility = Visibility.Collapsed;
        RecommendationsCountIndicator.Text = "";
        RecommendationsNoCostNote.Visibility = Visibility.Collapsed;
        ShowLockingView(LockingLevel.Parent);

        /* The Index Analysis reload is the user's click, so the panel says that none has run. */
        IndexAnalysisStatusText.Text = "";
        IndexAnalysisNotInstalledMessage.Visibility = Visibility.Collapsed;
        IndexAnalysisNoDataMessage.Visibility = Visibility.Visible;
        RunIndexAnalysisButton.IsEnabled = true;
    }

    private async void RefreshRecommendations_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadRecommendationsAsync), LoadRecommendationsAsync);
    }

    private async void RefreshUtilization_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadUtilizationAsync), LoadUtilizationAsync);
    }

    private async void RefreshDatabaseResources_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadDatabaseResourcesAsync), LoadDatabaseResourcesAsync);
    }

    private async void RefreshApplicationConnections_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadApplicationConnectionsAsync), LoadApplicationConnectionsAsync);
    }

    private async void RefreshDatabaseSizes_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadDatabaseSizesAsync), LoadDatabaseSizesAsync);
    }

    private async void RefreshPvsStats_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadPvsStatsAsync), LoadPvsStatsAsync);
    }

    private async void RefreshServerInventory_Click(object sender, RoutedEventArgs e) => await RefreshServerInventoryAsync();

    private System.Threading.Tasks.Task RefreshServerInventoryAsync() =>
        ReadShownAsync(nameof(LoadServerInventoryAsync), _ => LoadServerInventoryAsync(forceRefresh: true), RefreshServerInventoryAsync);

    private async void RefreshStorageGrowth_Click(object sender, RoutedEventArgs e)
    {
        // Refresh the view the user is actually looking at (#1138 drill), not just the parent grid.
        switch (_storageLevel)
        {
            case StorageDrillLevel.Objects when !string.IsNullOrEmpty(_objDrillDb):
                await LoadShownObjectsAsync();
                break;
            case StorageDrillLevel.Indexes when !string.IsNullOrEmpty(_objDrillTable):
                await LoadShownIndexesAsync();
                break;
            default:
                await LoadShownAsync(nameof(LoadStorageGrowthAsync), LoadStorageGrowthAsync);
                break;
        }
    }

    private async void WaitStatsTimeRange_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded || _dataService == null) return;
        await LoadShownAsync(nameof(LoadWaitCategorySummaryAsync), LoadWaitCategorySummaryAsync);
    }

    private async void ExpensiveQueriesTimeRange_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded || _dataService == null) return;
        await LoadShownAsync(nameof(LoadExpensiveQueriesAsync), LoadExpensiveQueriesAsync);
    }

    private async void RefreshHighImpact_Click(object sender, RoutedEventArgs e)
    {
        await LoadShownAsync(nameof(LoadHighImpactQueriesAsync), LoadHighImpactQueriesAsync);
    }

    private async void HighImpactTimeRange_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded || _dataService == null) return;
        await LoadShownAsync(nameof(LoadHighImpactQueriesAsync), LoadHighImpactQueriesAsync);
    }

    private async void OptimizationRefresh_Click(object sender, RoutedEventArgs e)
    {
        using var _profiler = Helpers.MethodProfiler.StartTiming("FinOps-OptimizationRefresh");
        await System.Threading.Tasks.Task.WhenAll(
            LoadShownAsync(nameof(LoadIdleDatabasesAsync), LoadIdleDatabasesAsync),
            LoadShownAsync(nameof(LoadTempdbSummaryAsync), LoadTempdbSummaryAsync),
            LoadShownAsync(nameof(LoadWaitCategorySummaryAsync), LoadWaitCategorySummaryAsync),
            LoadShownAsync(nameof(LoadExpensiveQueriesAsync), LoadExpensiveQueriesAsync),
            LoadShownAsync(nameof(LoadMemoryGrantEfficiencyAsync), LoadMemoryGrantEfficiencyAsync)
        );
    }

    /* The two calls of an analysis run that reach the monitored server. A test holds them. */
    internal Func<string, System.Threading.CancellationToken, System.Threading.Tasks.Task<bool>> SpIndexCleanupExists { get; set; } =
        LocalDataService.CheckSpIndexCleanupExistsAsync;
    internal Func<string, string?, bool, System.Threading.CancellationToken, System.Threading.Tasks.Task<(List<IndexCleanupResultRow>, List<IndexCleanupSummaryRow>)>> IndexAnalysisRun { get; set; } =
        LocalDataService.RunIndexAnalysisAsync;

    /* The running analysis. Its own run disposes it. */
    private System.Threading.CancellationTokenSource? _indexAnalysisCancel;

    /// <summary>Stops the analysis that runs on the monitored server, if one does (#13689). The stopped run writes nothing.</summary>
    internal void CancelIndexAnalysis()
    {
        /* Off the UI thread: SqlClient sends the cancel to the server from the token's callback. */
        _ = _indexAnalysisCancel?.CancelAsync();
        _indexAnalysisCancel = null;
    }

    private async void RunIndexAnalysis_Click(object sender, RoutedEventArgs e)
    {
        using var _profiler = Helpers.MethodProfiler.StartTiming("FinOps-IndexAnalysis");
        if (_serverManager == null || _credentialResolver == null) return;

        var server = ServerSelector.SelectedItem as ServerConnection;
        if (server == null) return;

        var gen = _loads.Claim(nameof(RunIndexAnalysis_Click));
        var serverId = GetSelectedServerId();

        CancelIndexAnalysis();
        var cancel = new System.Threading.CancellationTokenSource();
        _indexAnalysisCancel = cancel;
        var token = cancel.Token;

        try
        {
            var databaseNameEarly = IndexAnalysisDatabaseInput.Text?.Trim();
            var allDatabasesEarly = IndexAnalysisAllDatabases.IsChecked == true;

            /* #2407: Azure SQL Database has no cross-database execution, so the Utility DB idea — install
               sp_IndexCleanup once and point it at any database on the server — cannot work there. The proc
               runs INSIDE whichever database the connection opened, and @database_name asks it to read
               another one, which Azure refuses. Reported as "set Utility DB to db1, analysing db1 works,
               analysing db2 says no valid database" — the proc's own message, which reads like the database
               is missing rather than unreachable.

               So on Azure the connection targets the database being ANALYSED, not the utility database: the
               proc has to be installed in each database anyway (which is what the reporter found by
               experiment), and pointing at the target is the only shape that can work. */
            /* #5457: the read runs off the UI thread. */
            var propertiesDataService = _dataService;
            var properties = propertiesDataService == null
                ? null
                : await Task.Run(() => propertiesDataService.GetLatestServerPropertiesAsync(serverId));
            if (_loads.Superseded(nameof(RunIndexAnalysis_Click), gen)) return;
            var isAzureSqlDb = properties?.EngineEdition == 5;

            if (isAzureSqlDb && allDatabasesEarly)
            {
                /* Enumerating every database from one connection is the same cross-database read, so All
                   Databases cannot work on Azure either — and failing per-database would half-fill the grid
                   with whichever database the connection happened to open. */
                IndexAnalysisStatusText.Text =
                    "Azure SQL Database cannot analyse across databases. Clear \u201CAll Databases\u201D and name one, "
                    + "with sp_IndexCleanup installed in it.";
                return;
            }

            var utilityConnectionString = isAzureSqlDb && !string.IsNullOrWhiteSpace(databaseNameEarly)
                ? _credentialResolver.GetConnectionStringForDatabase(server, databaseNameEarly!)
                : _credentialResolver.GetUtilityConnectionString(server);

            var exists = await SpIndexCleanupExists(utilityConnectionString, token);
            if (_loads.Superseded(nameof(RunIndexAnalysis_Click), gen)) return;
            if (!exists)
            {
                /* On Azure the proc must live in the target database, so name it — "not installed" against a
                   server with 50 databases is not actionable without saying which one was checked. */
                if (isAzureSqlDb && !string.IsNullOrWhiteSpace(databaseNameEarly))
                {
                    IndexAnalysisStatusText.Text =
                        $"sp_IndexCleanup is not installed in [{databaseNameEarly}]. Azure SQL Database cannot run it "
                        + "from another database, so it must be installed in each database you analyse.";
                }

                IndexAnalysisNotInstalledMessage.Visibility = Visibility.Visible;
                IndexAnalysisNoDataMessage.Visibility = Visibility.Collapsed;
                _indexSummaryFilterMgr!.UpdateData(new List<IndexCleanupSummaryRow>());
                _indexDetailFilterMgr!.UpdateData(new List<IndexCleanupResultRow>());
                IndexAnalysisGridsHoldRows(false);
                return;
            }

            IndexAnalysisNotInstalledMessage.Visibility = Visibility.Collapsed;

            RunIndexAnalysisButton.IsEnabled = false;
            IndexAnalysisStatusText.Text = "Running analysis...";

            var databaseName = databaseNameEarly;
            var getAllDatabases = allDatabasesEarly;

            var (details, summaries) = await IndexAnalysisRun(
                utilityConnectionString,
                string.IsNullOrWhiteSpace(databaseName) ? null : databaseName,
                getAllDatabases,
                token);
            if (_loads.Superseded(nameof(RunIndexAnalysis_Click), gen)) return;

            /* #13735: the procedure judges an index by this replica's counters. */
            var secondaryNote = propertiesDataService == null
                ? null
                : await Task.Run(() => propertiesDataService.ReviewUnusedOnSecondaryAsync(serverId, details));
            if (_loads.Superseded(nameof(RunIndexAnalysis_Click), gen)) return;

            _indexSummaryFilterMgr!.UpdateData(summaries);
            _indexDetailFilterMgr!.UpdateData(details);
            IndexAnalysisGridsHoldRows(details.Count > 0 || summaries.Count > 0);
            IndexAnalysisNoDataMessage.Visibility = details.Count == 0 && summaries.Count == 0
                ? Visibility.Visible : Visibility.Collapsed;
            IndexAnalysisStatusText.Text = details.Count > 0
                ? CountText.Plural(details.Count, "index", "indexes") + " found" + (secondaryNote is null ? "" : ". " + secondaryNote)
                : "Analysis complete: no index issues found";
            MarkShown(IndexAnalysisDetailGrid, serverId, gen);
        }
        catch (Exception ex)
        {
            /* SqlClient reports a cancel as a SqlException or an OperationCanceledException, so the token says which it was. */
            if (token.IsCancellationRequested) return;
            AppLogger.Error("FinOps", $"Failed to run index analysis: {ex.Message}", ex);
            if (_loads.Superseded(nameof(RunIndexAnalysis_Click), gen)) return;
            IndexAnalysisStatusText.Text = $"Error: {DuckDbMemoryLimitSetting.Describe(ex)}";
            ShowFailedRead(nameof(RunIndexAnalysis_Click), gen, serverId, IndexAnalysisDetailGrid);
        }
        finally
        {
            if (_indexAnalysisCancel == cancel) _indexAnalysisCancel = null;
            cancel.Dispose();
            ReleaseRunIndexAnalysisButton(gen);
        }
    }

    /* A superseded run leaves the button to the newer one, or to the server switch that enabled it. */
    private void ReleaseRunIndexAnalysisButton(int gen)
    {
        if (_loads.Superseded(nameof(RunIndexAnalysis_Click), gen)) return;
        RunIndexAnalysisButton.IsEnabled = true;
    }

    #endregion

    #region Context Menu Handlers

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    /* #2645: all four mark items, one handler — the mark rides on the menu item's Tag. */
    private void MarkRow_Click(object sender, RoutedEventArgs e) => DataGridRowMarks.OnMarkMenuItemClicked(sender);

    /* Rows are recycled as the grid scrolls, so the paint has to happen as each one is realised rather
       than once after marking. DataGridRowMarks.Apply clears an unmarked row explicitly for the same
       reason: a recycled container still carries the previous row's brush. */
    private void MarkedGrid_LoadingRow(object sender, DataGridRowEventArgs e) => DataGridRowMarks.Apply(e.Row);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e)
    {
        // FinOps shares one handler across several grids, so the file-name prefix is chosen
        // from the originating grid's name (resolved the same way the shared exporter does).
        var grid = sender is MenuItem menuItem ? FindParentDataGrid(menuItem) : null;
        var prefix = grid?.Name switch
        {
            nameof(DatabaseSizesDataGrid) => "database_sizes",
            nameof(PvsStatsDataGrid) => "pvs_stats",
            nameof(ServerInventoryDataGrid) => "server_inventory",
            nameof(DatabaseResourcesDataGrid) => "database_resources",
            nameof(ApplicationConnectionsDataGrid) => "application_connections",
            _ => "finops_export"
        };
        DataGridExport.ExportToCsv(sender, prefix, App.CsvSeparator);
    }

    #endregion

    #region Column Filtering

    private void InitializeFilterManagers()
    {
        _dbResourcesFilterMgr = new DataGridFilterManager<DatabaseResourceUsageRow>(DatabaseResourcesDataGrid);
        _storageGrowthFilterMgr = new DataGridFilterManager<StorageGrowthRow>(StorageGrowthDataGrid);
        _dbSizesFilterMgr = new DataGridFilterManager<DatabaseSizeRow>(DatabaseSizesDataGrid);
        _pvsStatsFilterMgr = new DataGridFilterManager<PvsStatsRow>(PvsStatsDataGrid);
        _indexSummaryFilterMgr = new DataGridFilterManager<IndexCleanupSummaryRow>(IndexAnalysisSummaryGrid);
        _indexDetailFilterMgr = new DataGridFilterManager<IndexCleanupResultRow>(IndexAnalysisDetailGrid);
        _appConnectionsFilterMgr = new DataGridFilterManager<ApplicationConnectionRow>(ApplicationConnectionsDataGrid);
        _serverInventoryFilterMgr = new DataGridFilterManager<ServerPropertyRow>(ServerInventoryDataGrid);
        _highImpactFilterMgr = new DataGridFilterManager<HighImpactQueryRow>(HighImpactDataGrid);
        _idleDbsFilterMgr = new DataGridFilterManager<IdleDatabaseRow>(IdleDatabasesDataGrid);
        _tempdbFilterMgr = new DataGridFilterManager<TempdbSummaryRow>(TempdbPressureDataGrid);
        _waitCategoryFilterMgr = new DataGridFilterManager<WaitCategorySummaryRow>(WaitCategorySummaryDataGrid);
        _expensiveQueriesFilterMgr = new DataGridFilterManager<ExpensiveQueryRow>(ExpensiveQueriesDataGrid);
        _memoryGrantFilterMgr = new DataGridFilterManager<MemoryGrantEfficiencyRow>(MemoryGrantEfficiencyDataGrid);
        _indexLockingFilterMgr = new DataGridFilterManager<IndexLockingRow>(IndexLockingDataGrid);
        _recommendationsFilterMgr = new DataGridFilterManager<RecommendationRow>(RecommendationsDataGrid);

        _filterManagers[DatabaseResourcesDataGrid] = _dbResourcesFilterMgr;
        _filterManagers[StorageGrowthDataGrid] = _storageGrowthFilterMgr;
        _filterManagers[DatabaseSizesDataGrid] = _dbSizesFilterMgr;
        _filterManagers[PvsStatsDataGrid] = _pvsStatsFilterMgr;
        _filterManagers[IndexAnalysisSummaryGrid] = _indexSummaryFilterMgr;
        _filterManagers[IndexAnalysisDetailGrid] = _indexDetailFilterMgr;
        _filterManagers[ApplicationConnectionsDataGrid] = _appConnectionsFilterMgr;
        _filterManagers[ServerInventoryDataGrid] = _serverInventoryFilterMgr;
        _filterManagers[HighImpactDataGrid] = _highImpactFilterMgr;
        _filterManagers[IdleDatabasesDataGrid] = _idleDbsFilterMgr;
        _filterManagers[TempdbPressureDataGrid] = _tempdbFilterMgr;
        _filterManagers[WaitCategorySummaryDataGrid] = _waitCategoryFilterMgr;
        _filterManagers[ExpensiveQueriesDataGrid] = _expensiveQueriesFilterMgr;
        _filterManagers[MemoryGrantEfficiencyDataGrid] = _memoryGrantFilterMgr;
        _filterManagers[IndexLockingDataGrid] = _indexLockingFilterMgr;
        _filterManagers[RecommendationsDataGrid] = _recommendationsFilterMgr;
    }

    /* Host/apply plumbing lives in the shared Ui controller. Lazy (a field initializer can't reference the
       instance field _filterManagers); the XAML-wired FilterButton_Click forwards to it. */
    private ColumnFilterPopupController? _filterPopupControllerField;
    private ColumnFilterPopupController FilterPopupController => _filterPopupControllerField ??= new ColumnFilterPopupController(_filterManagers);

    private void FilterButton_Click(object sender, RoutedEventArgs e) => FilterPopupController.HandleFilterButtonClick(sender);

    #endregion
}
