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
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The FinOps top-level aggregate surface (a <c>MainTabs</c> tab) with its own server selector, independent of the sidebar.
/// The per-server sub-tabs scope to the selected <see cref="DarlingServer"/> (which carries <c>MonthlyCostUsd</c>) and
/// Server Inventory stays cross-server. This partial owns the shell: the data service, the server selector, the
/// overlap-guarded active-sub-tab refresh, the filter popup plumbing and the copy/export handlers.
/// </summary>
public partial class FinOpsTab : UserControl
{
    /// <summary>The Utilization and Optimization pages scroll as one: a wheel over a grid that is at its end moves the page (<see cref="PageScroll.ForwardWheel"/>).</summary>
    private void FinOpsPageScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>Set once via <see cref="Initialize"/>; every load runs after that, so the loaders read it non-null.</summary>
    private ViewerDataService _dataService = null!;

    /// <summary>Suppresses the server selector's SelectionChanged during <see cref="SetServers"/> population.</summary>
    private bool _populatingServers;

    private bool _refreshInFlight;
    private bool _refreshRequested;
    private int _refreshedSubTab;

    /// <summary>Counts the loads the refresh loop began, so the shell can tell that one began while it read the server list.</summary>
    internal int RefreshesBegun { get; private set; }

    private readonly PickedServerLoads _serverLoads = new();

    /// <summary>The loads that read every server. A switch of the server leaves them running, leaving the page stops them.</summary>
    private readonly PickedServerLoads _fleetLoads = new();

    /// <summary>Raised after a load (or on failure) so the shell can surface progress/errors in its status bar.</summary>
    public event Action<string>? StatusChanged;

    /// <summary>
    /// Raised when a FinOps grid's "View Plan" is clicked (planXml, label, queryText). This aggregate tab has
    /// no per-server plan host, so the shell routes it into the standalone Plan Viewer surface.
    /// </summary>
    public event Action<string, string, string?>? PlanRequested;

    /// <summary>The Server Inventory grid's filters, for the tests that drive a column filter the way the funnel does.</summary>
    internal DataGridFilterManager<ServerPropertyRow>? ServerInventoryFilters => _finopsServerInventoryFilterMgr;

    /// <summary>#8474: the Hardware Note column shows only while a bound inventory row carries a note (hardware read denied).
    /// It reads the unfiltered rows and keeps the column while a filter is set on it, so a filter on the column itself
    /// (IsEmpty hides every noted row) cannot collapse the funnel that clears it. Before the first load it reads the grid's items.</summary>
    private void ShowHardwareNoteColumnWhenAnyRowHasANote()
    {
        var rows = _finopsServerInventoryFilterMgr?.UnfilteredRows ?? FinOpsServerInventoryDataGrid.Items.OfType<ServerPropertyRow>().ToList();
        var any = rows.Any(r => !string.IsNullOrEmpty(r.HardwareUnavailableReason))
            || (_finopsServerInventoryFilterMgr?.HasActiveFilterOn(nameof(ServerPropertyRow.HardwareUnavailableReason)) ?? false);
        FinOpsHardwareNoteColumn.Visibility = any ? Visibility.Visible : Visibility.Collapsed;
    }

    public FinOpsTab()
    {
        InitializeComponent();
        BindFinOpsStorageCount(_finopsStorageLevel);
        ((System.Collections.Specialized.INotifyCollectionChanged)FinOpsServerInventoryDataGrid.Items).CollectionChanged += (_, _) => ShowHardwareNoteColumnWhenAnyRowHasANote();
        ShowHardwareNoteColumnWhenAnyRowHasANote();
        DataGridNumberHeaders.Apply(this); // #8223: a number column's header on the same edge as its values
        ViewerChartCards.Attach(this); // #8151: "0 throughout" in a card whose chart plots only zeros

        /* #5562: the shared time range pickers. The old combos opened on 24 hours (the heatmap on 30 days); the pickers
           open on the same, drawn in the display zone in force. Every FinOps read takes "hours back from now" (the heatmap
           days), so the pickers are rolling-only in whole hours (days): no calendar period, no custom end, no span under
           one unit (R5). A picker must never offer a range its read cannot honor. */
        foreach (var picker in new[] { FinOpsResourceUsageTimeRangeCombo, FinOpsWaitStatsTimeRangeCombo,
                     FinOpsExpensiveQueriesTimeRangeCombo, FinOpsHighImpactTimeRangeCombo })
        {
            picker.ZoneProvider = ViewerTimeHelper.CurrentDisplayZone;
            picker.RollingUnit = RollingUnitRule.Hour;
            picker.Value = TimeRangePresets.Find("1d")!;
        }

        FinOpsObjectHeatmapWindowCombo.ZoneProvider = ViewerTimeHelper.CurrentDisplayZone;
        FinOpsObjectHeatmapWindowCombo.RollingUnit = RollingUnitRule.Day;
        FinOpsObjectHeatmapWindowCombo.Value = TimeRangePresets.Find("1mo")!;

        /* Register the FinOps grids' column-filter managers into _filterManagers (defined below), after
           InitializeComponent so the named grids exist. Body lives in FinOpsTab.Loaders.cs. */
        InitializeFinOpsTab();

        /* Headers show in full with their unit: each column is at least as wide as its own header (the fixed widths cut "Current Size M"). */
        Loaded += (_, _) => DataGridHeaderFit.Apply(this);
        Loaded += (_, _) =>
        {
            ThemeManager.ThemeChanged -= OnThemeChanged;
            ThemeManager.ThemeChanged += OnThemeChanged;
            OnThemeChanged(ThemeManager.CurrentTheme); // the theme can change while the tab is not shown
        };
        Unloaded += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
        /* A rebuild of the layout hides the tab for a moment, so the check waits until that has ended. */
        IsVisibleChanged += (_, _) => _ = Dispatcher.InvokeAsync(OnShownOrHidden);
    }

    /// <summary>#13891: the page is on screen again and hiding it stopped a load. A selection of the tab does not raise this, since the shell loads the
    /// tab then. A window that comes back from the tray does.</summary>
    internal event Action? StoppedLoadDue;

    /* The page was left and no selection has asked for a load since. */
    private bool _left;
    private bool _stoppedLoad;

    /// <summary>The page went to the tray between its trigger and its load. The load is then due on the return, and none starts now.</summary>
    internal bool OweWhileLeft() => _left && (_stoppedLoad = true);

    private void OnShownOrHidden()
    {
        _left = !IsVisible;
        if (_left)
        {
            _stoppedLoad |= _refreshInFlight | _serverLoads.Leave() | _fleetLoads.Leave();
            LeaveTheRefreshToTheShell();
        }
        else if (_stoppedLoad)
        {
            _stoppedLoad = false;
            StoppedLoadDue?.Invoke();
        }
    }

    /// <summary>#13798: the version store chart takes the colours of the theme in force. Its data, limits and ticks stay.</summary>
    private void OnThemeChanged(string _)
    {
        ChartStyle.Restyle(FinOpsPvsTrendChart);
        FinOpsPvsTrendChart.Refresh();
    }

    /// <summary>The selector's currently-selected server. Entry points guard on a valid selection before any loader runs, so the loaders read this non-null.</summary>
    private DarlingServer _server => (DarlingServer)ServerSelector.SelectedItem!;

    /// <summary>Wires the data service. Call once, before the tab is first shown. The store has no default, because a shell that left it out would show every database's figures.</summary>
    public void Initialize(ViewerDataService dataService, ViewerServerStore? serverStore)
    {
        _dataService = dataService;
        _serverStore = serverStore;
    }

    /// <summary>The shell's server store, which holds each server's saved database filter (#5312); null before <see cref="Initialize"/> or in a test.</summary>
    private ViewerServerStore? _serverStore;

    /// <summary>
    /// #5312: the selected server's saved database filter, read from the store the server tab's database picker writes so
    /// the two agree. Null when nothing is chosen. Read per load.
    /// </summary>
    private IReadOnlyList<string>? SelectedDatabaseFilter
    {
        get
        {
            var saved = _serverStore?.GetViewFilterDatabases(_server.ServerName);
            return saved is { Count: > 0 } ? saved.ToList() : null;
        }
    }

    /// <summary>
    /// Populates the server selector from the shell's server list, suppressing SelectionChanged. With
    /// <paramref name="keepSelection"/> the selector keeps its server while it is listed, otherwise it takes
    /// <paramref name="sidebarServerId"/> (<see cref="FinOpsServerChoice.Selection"/>, which never falls to a PostgreSQL
    /// target while a SQL Server target is listed).
    /// </summary>
    /// <returns>True when the selector moved to another server. The caller starts the load: this method starts none.</returns>
    public bool SetServers(IReadOnlyList<DarlingServer> servers, int? sidebarServerId, bool keepSelection = true)
    {
        var previousId = (ServerSelector.SelectedItem as DarlingServer)?.ServerId;

        _populatingServers = true;
        ServerSelector.ItemsSource = servers;
        ServerSelector.SelectedItem = FinOpsServerChoice.Selection(
            servers, keepSelection ? previousId : null, sidebarServerId);
        _populatingServers = false;
        ApplyServerGate();

        /* The selection changed with SelectionChanged suppressed: the previously selected server is gone
           (removed elsewhere), or a load that does not keep the selection moved it. */
        var now = ServerSelector.SelectedItem as DarlingServer;
        var left = previousId is not null && now?.ServerId != previousId;
        if (left)
        {
            LeaveTheRefreshToTheShell();
            ResetForAnotherServer();
        }

        return left && now is not null;
    }

    /// <summary>
    /// What every switch to another server does, whichever control made it (#13510, #13676). The column filters go too (#2306): one set on
    /// server A hides server B's rows while the counts, taken from the unfiltered list, stay full.
    /// </summary>
    private void ResetForAnotherServer()
    {
        _chartHelper.ForgetUserViews();
        ResetFinOpsStorageDrill();
        ShowFinOpsLockingView(FinOpsLockingLevel.Parent);
        foreach (var manager in _filterManagers.Values)
        {
            manager.ClearFilters();
        }

        var anotherIsPicked = ServerSelector.SelectedItem is DarlingServer;
        foreach (var part in ReadParts.Values)
        {
            part.Left(anotherIsPicked);
        }

        FinOpsRecommendationsCountIndicator.Text = anotherIsPicked ? FinOpsRecommendationsCountText.Loading : "";
        _serverLoads.Leave();
    }

    /// <summary>The shell asks for the next load itself, so a running refresh starts no other one.</summary>
    private void LeaveTheRefreshToTheShell()
    {
        _refreshRequested = false;
        _refreshedSubTab = FinOpsSubTabControl.SelectedIndex;
    }

    /// <summary>
    /// Syncs the selector to the shell's sidebar selection without triggering a load (SelectionChanged is suppressed), so
    /// the tab reloads on its next activation or refresh. No-op when the id is not listed or is already selected.
    /// </summary>
    public void SelectServer(int serverId)
    {
        if (ServerSelector.ItemsSource is not IEnumerable<DarlingServer> servers)
        {
            return;
        }

        var match = servers.FirstOrDefault(s => s.ServerId == serverId);
        if (match is null || ReferenceEquals(ServerSelector.SelectedItem, match))
        {
            return;
        }

        var switched = ServerSelector.SelectedItem is DarlingServer;
        _populatingServers = true;
        ServerSelector.SelectedItem = match;
        _populatingServers = false;
        ApplyServerGate();
        if (switched)
        {
            LeaveTheRefreshToTheShell();
            ResetForAnotherServer();
        }
    }

    /// <summary>
    /// A PostgreSQL target answers none of the single-server FinOps panels (they read SQL Server data), so its sub-tabs
    /// collapse and the tab says <see cref="FinOpsServerChoice.PostgresNotCollected"/> once. Server Inventory lists the
    /// whole fleet and stays. Called wherever the selected server or active sub-tab changes.
    /// </summary>
    private void ApplyServerGate()
    {
        var server = ServerSelector.SelectedItem as DarlingServer;
        var line = FinOpsServerChoice.NotCollectedLine(server, crossServer: false);
        var recommendationsLine = FinOpsServerChoice.NotCollectedLine(server, crossServer: false, recommendations: true);
        for (var i = 0; i < FinOpsSubTabControl.Items.Count; i++)
        {
            if (i != FinOpsServerInventorySubTabIndex && FinOpsSubTabControl.Items[i] is TabItem { Content: UIElement content })
            {
                content.Visibility = (i == FinOpsRecommendationsSubTabIndex ? recommendationsLine : line) is null ? Visibility.Visible : Visibility.Collapsed;
            }
        }

        if (FinOpsSubTabControl.SelectedIndex == FinOpsRecommendationsSubTabIndex)
        {
            line = recommendationsLine;
        }

        PerformanceMonitor.Ui.EmptyState.SetMessage(FinOpsNotCollectedText, line ?? "");
        FinOpsNotCollectedText.Visibility = line is not null && !SelectedSubTabIsCrossServer ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>The tab's own server selector drives it; single-clicking a sidebar server syncs it here (and
    /// on Recommendations) via the shell, and it stays independently changeable. A new server resets any open
    /// drill, then reloads the active sub-tab.</summary>
    private async void ServerSelector_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* #5565: the tab's grids keep their column filters per server, so the scope follows the selector - also while
           the list repopulates, when the early return below skips the rest. */
        ColumnFilterScope.SetServer(this, (ServerSelector.SelectedItem as DarlingServer)?.ServerName);

        if (_populatingServers)
        {
            return;
        }

        ApplyServerGate();
        ResetForAnotherServer();
        await RefreshActiveSubTabAsync();
    }

    private async void FinOpsRefresh_Click(object sender, RoutedEventArgs e) => await RefreshActiveSubTabAsync();

    /// <summary>
    /// Loads the active FinOps sub-tab. A sub-tab switch or a request mid-load bounces off the guard and the running loop loads once more.
    /// Every control that switches the server asks for a load itself, so the loop does not watch the server: it would read the new one twice.
    /// A switch of the server or the sub-tab cancels the running load (#13676, #13974), so the next one waits only for the cancel.
    /// </summary>
    public async Task RefreshActiveSubTabAsync()
    {
        if (_dataService is null || ServerSelector.SelectedItem is not DarlingServer)
        {
            return;
        }

        _stoppedLoad = false;
        if (_refreshInFlight)
        {
            _refreshRequested = true;
            return;
        }

        _refreshInFlight = true;
        _refreshRequested = true;
        try
        {
            while (ServerSelector.SelectedItem is DarlingServer
                && (_refreshRequested || FinOpsSubTabControl.SelectedIndex != _refreshedSubTab))
            {
                if ((_serverLoads.Leaving ?? _fleetLoads.Leaving) is { } leaving)
                {
                    /* The pick can change during this wait, so the loop looks again. */
                    await leaving;
                    continue;
                }

                _refreshRequested = false;
                _refreshedSubTab = FinOpsSubTabControl.SelectedIndex;
                RefreshesBegun++;
                await LoadActiveSubTabGuardedAsync();
            }
        }
        finally
        {
            _refreshInFlight = false;
        }
    }

    /// <summary>Runs the active sub-tab's loader (FinOpsTab.Loaders.cs) with the status-bar error surfacing the per-server tab's LoadInnerTabAsync uses.</summary>
    private async Task LoadActiveSubTabGuardedAsync() => await LoadActiveSubTabGuardedAsync(_firstOpen.Take() ?? new ViewerLoadTimer(), logSlowLoad: true);

    /* #8549: the first open's clock (see ViewerFirstOpen): the shell starts it when the tab becomes visible and the tab's first load runs on it. */
    private readonly ViewerFirstOpen _firstOpen = new();

    /// <summary>Where a slow load's line goes; null is the Viewer log's "SlowLoad" source. A test swaps it to read the line.</summary>
    internal Action<string>? SlowLoadSink { get; set; }

    /// <summary>The first open's slow-load threshold. A test lowers it to read a line without waiting three seconds.</summary>
    internal int FirstOpenSlowThresholdMs { get => _firstOpen.SlowThresholdMs; set => _firstOpen.SlowThresholdMs = value; }

    /// <summary>#8549: the shell calls this when it makes the tab visible, so a wait behind another tab's refresh counts in a slow first open's line.</summary>
    internal void BeginFirstOpen()
    {
        _left = _stoppedLoad = false; // the selection that calls this loads the tab
        _firstOpen.Begin();
    }

    /// <summary>#8549: the shell calls this when the fleet lane starts the tab's refresh.</summary>
    internal void FirstOpenRefreshStarted() => _firstOpen.RefreshStarted();

    /// <summary>#8549: times a read the shell makes for this tab before its load (the picker's server list) as a store read of the first open.</summary>
    internal Task<T> TrackFirstOpenRead<T>(string phase, Task<T> read) => _firstOpen.Track(phase, read);

    /// <summary>#8549: the guarded load on a clock the caller may own (a test reads its phases). The sub-tab loads wrote no SlowLoad line at all, so a
    /// slow FinOps open names the read or panel that was slow.</summary>
    internal Task LoadActiveSubTabGuardedAsync(ViewerLoadTimer timer, bool logSlowLoad) =>
        (SelectedSubTabIsCrossServer ? _fleetLoads : _serverLoads).RunAsync(left => LoadActiveSubTabGuardedAsync(timer, logSlowLoad, left));

    /// <param name="timer">The load's clock.</param>
    /// <param name="logSlowLoad">Whether a slow load writes its line.</param>
    /// <param name="left">Cancelled when the server or the page is left. That load ends with no status, no failure and no slow-load line.</param>
    private async Task LoadActiveSubTabGuardedAsync(ViewerLoadTimer timer, bool logSlowLoad, CancellationToken left)
    {
        var server = _server;
        try
        {
            var applied = await LoadFinOpsAsync(timer);
            /* #8549: the page's grids and cards are measured and drawn after the loader's own code, so the clock waits for that pass and the line names it. */
            await timer.SettleLayoutAsync(Dispatcher);
            ReportRefreshed(server, applied && !left.IsCancellationRequested);
        }
        catch (Exception) when (left.IsCancellationRequested || !IsPicked(server))
        {
            /* The driver can report the cancel as a failure of its own. The new server's load owns the panels. */
        }
        catch (Exception ex)
        {
            var failed = timer.FailedRead(ex);
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{server.DisplayName}: FinOps", failed?.Phase, failed?.Ms ?? timer.ElapsedMs, ex));
        }
        finally
        {
            if (left.IsCancellationRequested)
            {
                timer.Finish(ActiveSubTabSurface);
            }
            else if (logSlowLoad)
            {
                timer.FinishAndLog(ActiveSubTabSurface, SlowLoadSink);
            }
        }
    }

    /// <summary>The status line of a load that ended well. A load whose answers were all dropped showed nothing, so it says nothing.</summary>
    private void ReportRefreshed(DarlingServer server, bool applied)
    {
        if (applied && IsPicked(server))
        {
            StatusChanged?.Invoke($"{server.DisplayName}: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
    }

    // ── Copy / export (copied from ViewerServerTab.CopyExport.cs; the FinOps context menus bind to these) ──

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
        DataGridExport.ExportToCsv(sender, _server.DisplayName, ViewerExportSettings.CsvSeparator);

    // ── Column filtering (copied from ViewerServerTab.Filters.cs — the visual-tree-walk variant) ──

    /* Grid -> its filter manager, keyed for the FilterButton_Click visual-tree walk. Populated by
       InitializeFinOpsTab (FinOpsTab.Loaders.cs). */
    private readonly Dictionary<DataGrid, IDataGridFilterManager> _filterManagers = new();

    /* Host/apply plumbing lives in the shared Ui controller. Lazy (a field initializer can't reference the
       instance field _filterManagers); the XAML-wired FilterButton_Click forwards to it. */
    private ColumnFilterPopupController? _filterPopupControllerField;
    private ColumnFilterPopupController FilterPopupController => _filterPopupControllerField ??= new ColumnFilterPopupController(_filterManagers);

    private void FilterButton_Click(object sender, RoutedEventArgs e) => FilterPopupController.HandleFilterButtonClick(sender);
}
