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
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The FinOps top-level aggregate surface for the Darling viewer's shell (a 4th <c>MainTabs</c> tab beside
/// Overview / Recommendations / Alerts). This restores Lite's original cross-server FinOps shape: a top-level
/// tab with its OWN server selector (independent of the sidebar, mirroring the Recommendations tab) rather than
/// the earlier per-server inner tab that duplicated the fleet-wide Server Inventory inside every server's tab.
/// The per-server sub-tabs scope to the selector's selected <see cref="DarlingServer"/> (which carries
/// <c>MonthlyCostUsd</c>, so cost attribution is preserved); Server Inventory stays cross-server and now lives
/// ONCE here. This partial owns the shell — the data service, the server selector, the overlap-guarded
/// active-sub-tab refresh, the column-filter popup plumbing, and the copy/export handlers — mirroring the
/// self-contained <see cref="AlertsHistoryTab"/>. The sub-tab loaders live in <c>FinOpsTab.Loaders.cs</c>,
/// Locking in <c>FinOpsTab.Locking.cs</c>, the Storage Growth drill in <c>FinOpsTab.ObjectHeatmap.cs</c>,
/// Index Analysis in <c>FinOpsTab.IndexAnalysis.cs</c>, and Recommendations in
/// <c>FinOpsTab.Recommendations.cs</c>.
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

    /// <summary>Raised after a load (or on failure) so the shell can surface progress/errors in its status bar.</summary>
    public event Action<string>? StatusChanged;

    /// <summary>
    /// Raised when a FinOps grid's "View Plan" is clicked (planXml, label, queryText). This aggregate tab has
    /// no per-server plan host, so the shell routes it into the standalone Plan Viewer surface.
    /// </summary>
    public event Action<string, string, string?>? PlanRequested;

    /// <summary>The Server Inventory grid's filters, for the tests that drive a column filter the way the funnel does.</summary>
    internal DataGridFilterManager<ServerPropertyRow>? ServerInventoryFilters => _finopsServerInventoryFilterMgr;

    /// <summary>#8474: the Hardware Note column is on screen only while a bound inventory row carries a note (a server whose hardware
    /// read was denied), so a column blank on every server takes no width from the text columns beside it. The rows are re-read on every
    /// reload and filter, because each one binds the grid again. It reads the unfiltered rows, not the grid's filtered items, and keeps the
    /// column while a filter is set on it: a filter on the column itself (IsEmpty hides every noted row) must not collapse the column and
    /// with it the funnel that clears the filter. Before the first load the grid's own items are all there is.</summary>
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
    }

    /// <summary>The selector's currently-selected server. Entry points guard on a valid selection before any loader runs, so the loaders read this non-null.</summary>
    private DarlingServer _server => (DarlingServer)ServerSelector.SelectedItem!;

    /// <summary>Wires the data service. Call once, before the tab is first shown.</summary>
    public void Initialize(ViewerDataService dataService, ViewerServerStore? serverStore = null)
    {
        _dataService = dataService;
        _serverStore = serverStore;
    }

    /// <summary>The shell's server store, which holds each server's saved database filter (#5312); null before <see cref="Initialize"/> or in a test.</summary>
    private ViewerServerStore? _serverStore;

    /// <summary>
    /// #5312: the selected server's saved database filter, read from the same store the server tab's database picker writes, so the two cannot
    /// disagree. Null when nothing is chosen: every read then keeps its unfiltered SQL and rows. Read per load, so a change made in the server
    /// tab shows on the next refresh here.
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
    /// Populates the server selector from the shell's server list (mirrors the Recommendations tab's own
    /// selector). Suppresses SelectionChanged during population. With <paramref name="keepSelection"/>, the
    /// selector keeps its server while that server is in the list; otherwise, or once it is gone, it takes
    /// <paramref name="sidebarServerId"/>, the shell's sidebar server, as the initial load does
    /// (<see cref="FinOpsServerChoice.Selection"/>: the same keep-or-sidebar rule as the other pickers, but it never falls to a PostgreSQL target while a SQL Server target is listed). The shell drives the first load once the
    /// tab becomes visible.
    /// </summary>
    public void SetServers(IReadOnlyList<DarlingServer> servers, int? sidebarServerId, bool keepSelection = true)
    {
        var previousId = (ServerSelector.SelectedItem as DarlingServer)?.ServerId;

        _populatingServers = true;
        ServerSelector.ItemsSource = servers;
        ServerSelector.SelectedItem = FinOpsServerChoice.Selection(
            servers, keepSelection ? previousId : null, sidebarServerId);
        _populatingServers = false;
        ApplyServerGate();

        /* The selection changed with SelectionChanged suppressed: the previously selected server is gone
           (removed elsewhere), or a load that does not keep the selection moved it. Reset the drills and column
           filters exactly as a deliberate server switch does, so the old server's filters cannot zero the new
           server's grids (#2306). */
        if (previousId is not null && servers.Count > 0 && ServerSelector.SelectedItem is DarlingServer now && now.ServerId != previousId)
        {
            ShowFinOpsStorageView(FinOpsStorageDrillLevel.Parent);
            ShowFinOpsLockingView(FinOpsLockingLevel.Parent);
            foreach (var manager in _filterManagers.Values)
            {
                manager.ClearFilters();
            }
        }
    }

    /// <summary>
    /// Syncs the server selector to the shell's sidebar selection WITHOUT triggering a load — it suppresses
    /// SelectionChanged like <see cref="SetServers"/>, so the tab reloads with the synced server on its next
    /// activation / refresh rather than loading FinOps data while it isn't the visible tab. Keeps this tab's
    /// picker in step with the sidebar (the selector remains independently changeable while FinOps is open).
    /// No-op when the id isn't in the list or is already selected.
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

        _populatingServers = true;
        ServerSelector.SelectedItem = match;
        _populatingServers = false;
        ApplyServerGate();
    }

    /// <summary>
    /// A PostgreSQL target answers none of the single-server FinOps panels (they read SQL Server data), so its sub-tabs
    /// collapse and the tab says <see cref="FinOpsServerChoice.PostgresNotCollected"/> once, where the grids would have sat
    /// empty or still holding the previous server's rows. Server Inventory lists the whole fleet and stays. Called wherever
    /// the selected server or the active sub-tab changes; the loaders ask the same helper before they read.
    /// </summary>
    private void ApplyServerGate()
    {
        var line = FinOpsServerChoice.NotCollectedLine(ServerSelector.SelectedItem as DarlingServer, crossServer: false);
        for (var i = 0; i < FinOpsSubTabControl.Items.Count; i++)
        {
            if (i != FinOpsServerInventorySubTabIndex && FinOpsSubTabControl.Items[i] is TabItem { Content: UIElement content })
            {
                content.Visibility = line is null ? Visibility.Visible : Visibility.Collapsed;
            }
        }

        FinOpsNotCollectedText.Text = line ?? "";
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

        _chartHelper.ForgetUserViews(); // #10090: another server's data is not the view the user zoomed
        ApplyServerGate();

        /* A new server invalidates any open Storage Growth / Locking drill (their breadcrumbs + detail views
           belong to the previous server), so reset both to their parent view before reloading. */
        ShowFinOpsStorageView(FinOpsStorageDrillLevel.Parent);
        ShowFinOpsLockingView(FinOpsLockingLevel.Parent);

        /* #2306: column filters belong to the previous server too. A DatabaseName filter set against
           server A silently zeroes server B's grid while the count indicators — computed from the
           unfiltered list — stay full, and Refresh cannot clear it (UpdateData deliberately re-applies
           active filters, which is right for same-server refresh and untouched here). Cleared via the
           map every FinOps manager registers into, so a new grid inherits this without a second edit. */
        foreach (var manager in _filterManagers.Values)
        {
            manager.ClearFilters();
        }

        await RefreshActiveSubTabAsync();
    }

    private async void FinOpsRefresh_Click(object sender, RoutedEventArgs e) => await RefreshActiveSubTabAsync();

    /// <summary>
    /// Loads the ACTIVE FinOps sub-tab, with the overlap guard mirroring the per-server tab's
    /// <c>RefreshActiveInnerTabAsync</c>. The shell calls this on tab activation and on its fleet-refresh timer;
    /// the sub-tab switch handler and the server selector call it too. If the sub-tab (or server) switches
    /// mid-load, the triggering event bounces off the guard and the running loop reloads once more, leaving no
    /// sub-tab stranded.
    /// </summary>
    public async Task RefreshActiveSubTabAsync()
    {
        if (_dataService is null || ServerSelector.SelectedItem is not DarlingServer)
        {
            return;
        }

        if (_refreshInFlight)
        {
            _refreshRequested = true;
            return;
        }

        _refreshInFlight = true;
        try
        {
            do
            {
                _refreshRequested = false;

                int loadedTab;
                do
                {
                    loadedTab = FinOpsSubTabControl.SelectedIndex;
                    await LoadActiveSubTabGuardedAsync();
                }
                while (FinOpsSubTabControl.SelectedIndex != loadedTab);
            }
            while (_refreshRequested);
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
    internal void BeginFirstOpen() => _firstOpen.Begin();

    /// <summary>#8549: the shell calls this when the fleet lane starts the tab's refresh.</summary>
    internal void FirstOpenRefreshStarted() => _firstOpen.RefreshStarted();

    /// <summary>#8549: times a read the shell makes for this tab before its load (the picker's server list) as a store read of the first open.</summary>
    internal Task<T> TrackFirstOpenRead<T>(string phase, Task<T> read) => _firstOpen.Track(phase, read);

    /// <summary>#8549: the guarded load on a clock the caller may own (a test reads its phases). The sub-tab loads wrote no SlowLoad line at all, so a
    /// slow FinOps open names the read or panel that was slow.</summary>
    internal async Task LoadActiveSubTabGuardedAsync(ViewerLoadTimer timer, bool logSlowLoad)
    {
        try
        {
            await LoadFinOpsAsync(timer);
            /* #8549: the page's grids and cards are measured and drawn after the loader's own code, so the clock waits for that pass and the line names it. */
            await timer.SettleLayoutAsync(Dispatcher);
            StatusChanged?.Invoke($"{_server.DisplayName}: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            var failed = timer.FailedRead(ex);
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: FinOps", failed?.Phase, failed?.Ms ?? timer.ElapsedMs, ex));
        }
        finally
        {
            if (logSlowLoad)
            {
                timer.FinishAndLog(ActiveSubTabSurface, SlowLoadSink);
            }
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
