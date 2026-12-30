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
using System.Windows.Threading;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The full Alert History surface, copied from Lite's <c>AlertsHistoryTab</c> and rewired to the Darling Postgres store via
/// <see cref="ViewerDataService"/>: all servers by default with a Server filter and column, Dismiss Selected / Dismiss All,
/// column-filter headers, copy/export, count and last-refreshed indicators, Mute This / Mute Similar and the Manage Mute
/// Rules window. Darling has no parquet archive tier, so Lite's archived-row handling is dropped and every row is live and
/// dismissable. Load and dismiss failures surface on the host's status bar via <see cref="StatusChanged"/>.
/// </summary>
public partial class AlertsHistoryTab : UserControl
{
    /// <summary>
    /// Whether alert dismiss and mute actions are written to the viewer log (<see cref="ViewerAppSettings.LogAlertDismissals"/>).
    /// Seeded by <see cref="MainWindow"/> at startup and after the Settings window saves. A process-wide static because the
    /// viewer loads its app settings per window (the twin of Lite's <c>App.LogAlertDismissals</c>).
    /// </summary>
    public static bool LogDismissals { get; set; } = true;

    private ViewerDataService? _dataService;

    /// <summary>The registered servers' names and addresses by server id, for a name that two servers share (#14110). Set by the shell.</summary>
    internal Func<IReadOnlyDictionary<int, (string Name, string Address)>>? RegisteredServers { get; set; }
    private DataGridFilterManager<ViewerAlertRow>? _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;
    private DateTime? _lastRefreshed;

    /// <summary>#7211: the newest <see cref="LoadAlertsAsync"/> claims the tab, so a slower read for a server or window the operator
    /// has since moved off cannot land over a newer one (the Job History tab's rule, #5703).</summary>
    private readonly ScopedLoadGenerations _loads = new();

    /// <summary>The read's row cap (D7): the newest 500 alerts. <see cref="LoadAlertsAsync"/> passes it to the read and
    /// the count text (<see cref="JobHistoryCap.CountText(int, int, int, string)"/>) says "showing the newest 500" when
    /// the read reached it.</summary>
    internal const int RowCap = 500;

    /// <summary>How many rows the last read returned, before any column filter: the cap belongs to the read.</summary>
    private int _lastReadRowCount;
    private readonly DispatcherTimer _staleDataTimer;

    /// <summary>Raised with a short status message on load/dismiss/mute outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    /// <summary>#5847: builds the Alert Details window's "open the full chain" action for a row, or null when the row has
    /// no Blocking or Deadlocks view to open (set by the shell, which owns the server tabs).</summary>
    public Func<ViewerAlertRow, AlertChainOpener?>? FullChainOpener { get; set; }

    /// <summary>#5847: where the Alert Details window keeps its last size (set by the shell).</summary>
    public AlertDetailWindow.ISizeStore? DetailWindowSizeStore { get; set; }

    public AlertsHistoryTab()
    {
        InitializeComponent();
        /* #6136: each column is at least as wide as its own header ("Channel" was cut to "Channe"). */
        Loaded += (_, _) => DataGridHeaderFit.Apply(this);
        /* #5562: the shared picker; the old combo defaulted to the last 24 hours. */
        TimeRangePickerControl.ZoneProvider = PickerZone;
        TimeRangePickerControl.Value = TimeRangePresets.Find("1d")!;
        /* #5562 R8: the old list's "All" is one choice again, the span the alert table keeps (90 days), not a year. */
        TimeRangePickerControl.SetLongestChoice(ViewerTimeRangeWindow.AlertHistoryLongestChoice, "All");
        /* #5565: a cross-server list has one fixed filter scope, so its filters survive a restart. */
        ColumnFilterScope.SetServer(this, ColumnFilterScope.AllServers);
        _staleDataTimer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(10) };
        _staleDataTimer.Tick += StaleDataTimer_Tick;
    }

    /// <summary>The Tag on the row context menu's write items (#8547), which a read-only seat disables.</summary>
    internal const string AlertWriteMenuItemTag = "AlertWriteItem";

    /// <summary>The tooltip on every alert write control a read-only seat has disabled: the two Dismiss buttons and the row menu's write items.</summary>
    private const string ReadOnlyAlertWriteTip = "This viewer is connected read-only, so alert dismissal and muting are disabled. " + ViewerReadOnlyException.HowToConnectAsAdmin;

    /// <summary>Wires the data service and the column-filter manager, and starts the stale-data ticker.</summary>
    public void Initialize(ViewerDataService dataService)
    {
        _dataService = dataService;
        _filterManager = new DataGridFilterManager<ViewerAlertRow>(AlertsDataGrid);

        /* V8 security hardening: a read-only (viewer-role) connection can't dismiss or mute alerts, so the Dismiss
           buttons and the three write items of the row context menu (Mute This Alert, Mute Similar Alerts, Dismiss
           Selected) are disabled up front with an explaining tooltip (the Dismiss Selected button is also
           selection-gated below). The three handlers also return early on a read-only seat (#8547), so no other path
           opens the Create Mute Rule dialog or dismisses. */
        if (dataService.IsReadOnly)
        {
            DismissAllButton.IsEnabled = false;
            DismissAllButton.ToolTip = ReadOnlyAlertWriteTip;
            DismissSelectedButton.ToolTip = ReadOnlyAlertWriteTip;
            if (TryFindResource("DataGridContextMenu") is ContextMenu rowMenu)
            {
                foreach (var item in rowMenu.Items.OfType<MenuItem>().Where(m => (m.Tag as string) == AlertWriteMenuItemTag))
                {
                    item.IsEnabled = false;
                    item.ToolTip = ReadOnlyAlertWriteTip;
                    ToolTipService.SetShowOnDisabled(item, true);
                }
            }
        }

        _staleDataTimer.Start();
        _ = GateKnownPatternsButtonAsync(dataService);
    }

    /// <summary>#6334: a store older than the known-pattern table (V214) has nothing for the editor to read or write, so the button is
    /// disabled with the same "needs a newer store" wording the editor window shows. An unanswered probe leaves it enabled.</summary>
    private async Task GateKnownPatternsButtonAsync(ViewerDataService dataService)
    {
        try
        {
            if (!await dataService.KnownPatternsSupportedAsync())
            {
                KnownPatternsButton.IsEnabled = false;
                KnownPatternsButton.ToolTip = ViewerDataService.KnownPatternsNeedNewerStoreMessage;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Error("AlertsHistoryTab", "Known patterns store probe failed", ex);
        }
    }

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

    /// <summary>Reloads the alert history (the shell calls this when the Alerts tab becomes visible / on the timer).</summary>
    public Task RefreshAlertsAsync() => LoadAlertsAsync();

    /// <summary><see cref="RefreshAlertsAsync"/> on a load clock the caller owns, so a test reads the phases the load booked (#8549).</summary>
    internal Task RefreshAlertsAsync(ViewerLoadTimer timer) => LoadAlertsAsync(timer);

    /// <summary>The distinct servers this tab's reads have listed. A list that has shown more than one server is a list of several
    /// servers for the rest of its life, whatever one read returns.</summary>
    private readonly HashSet<int> _serversSeen = new();

    /// <summary>
    /// True while the list spans servers: no server is picked in the Server filter and the reads have listed more than one.
    /// Such a list reads on one clock (<see cref="MultiServerTime"/>), and the header, range picker and rows all take it from
    /// here, so the clock does not change when a read comes back empty or the range changes.
    /// </summary>
    internal bool ListSpansServers => GetSelectedServerId() is null && _serversSeen.Count > 1;

    /// <summary>The clock each server's rows carried in the reads so far (#8645), so the picker words a range in the zone the rows beside it use.</summary>
    private readonly Dictionary<int, PerformanceMonitor.Analysis.Baselines.ServerClock> _rowClocks = new();

    /// <summary>The zone the range picker reads typed times in, and the window is worked out in (#8645): the picked server's clock, else the one
    /// server every read so far listed, else the clock a view of several servers reads on. Never the active server tab's
    /// (<see cref="ViewerTimeHelper.ListZoneFor"/>).</summary>
    private TimeZoneInfo PickerZone()
    {
        int? serverId = ListSpansServers ? null : GetSelectedServerId() ?? (_serversSeen.Count == 1 ? _serversSeen.First() : null);
        return ViewerTimeHelper.ListZoneFor(ViewerTimeHelper.CurrentDisplayMode, serverId, _rowClocks, TimeZoneInfo.Local);
    }

    /// <summary>Puts one read's rows on the grid and writes the empty message, the clock header and the count text. Returns how many
    /// rows the grid shows. Split out of the load so a test can drive it with rows.</summary>
    internal int ShowAlerts(List<ViewerAlertRow> alerts)
    {
        _serversSeen.UnionWith(alerts.Select(a => a.ServerId));
        foreach (var row in alerts)
        {
            if (row.Clock is { } rowClock) _rowClocks[row.ServerId] = rowClock;
        }

        if (ListSpansServers)
        {
            /* One read of a list of several servers may hold one server's rows: they still draw on the list's clock. */
            foreach (var row in alerts)
            {
                row.MixedServers = true;
            }
        }

        var (servers, labels) = ServerChoices(alerts);

        /* A row whose own name is not the choice's name keeps its own. */
        var labelOf = servers.Zip(labels).ToDictionary(p => p.First, p => p.Second);
        foreach (var row in alerts)
        {
            row.ServerLabel = labelOf.GetValueOrDefault(new JobHistoryFilterChoices.ServerChoice(row.ServerId, row.ServerName), row.ServerName);
        }

        if (_filterManager != null)
        {
            _filterManager.UpdateData(alerts);
        }
        else
        {
            AlertsDataGrid.ItemsSource = alerts;
        }

        var displayCount = AlertsDataGrid.Items.Count;
        NoAlertsMessage.Visibility = displayCount == 0 ? Visibility.Visible : Visibility.Collapsed;
        DismissAllButton.IsEnabled = displayCount > 0 && _dataService?.IsReadOnly != true;
        AlertTimeHeaderText.Text = TimeColumnTitle.For("Time", ViewerTimeHelper.CurrentDisplayMode, ListSpansServers); // D5: the column names its clock
        NewestSampleHeaderText.Text = TimeColumnTitle.For("Newest Sample", ViewerTimeHelper.CurrentDisplayMode, ListSpansServers);
        TimeRangePickerControl.Refresh(); // the range label names the same clock
        DataGridHeaderFit.Apply(AlertsDataGrid); // #6136: a longer title widens its column
        /* D7: the cap applies to the READ (alerts.Count), not to what a column filter leaves on screen. */
        _lastReadRowCount = alerts.Count;
        AlertCountIndicator.Text = JobHistoryCap.CountText(displayCount, _lastReadRowCount, RowCap, "alert");
        return displayCount;
    }

    /// <param name="loadTimer">The load's phase clock; null starts one that logs a slow load itself (#8549: the tab had no SlowLoad line).</param>
    private async Task LoadAlertsAsync(ViewerLoadTimer? loadTimer = null)
    {
        if (_dataService == null)
        {
            return;
        }

        var timer = loadTimer ?? _firstOpen.Take() ?? new ViewerLoadTimer();
        var gen = _loads.Claim(nameof(LoadAlertsAsync));

        try
        {
            var (sinceUtc, untilUtc, isLive) = GetSelectedWindow();
            int? serverId = GetSelectedServerId();

            var alerts = await ViewerServerTab.Timed(timer, "alert history read", _dataService.GetAlertHistoryWindowAsync(sinceUtc, isLive ? null : untilUtc, serverId, RowCap));

            /* #7211: nothing awaits between this check and the bind below, so an older read never lands over a newer one. */
            if (_loads.Superseded(nameof(LoadAlertsAsync), gen))
            {
                return;
            }

            var displayCount = timer.Step("alert grid bind", () => ShowAlerts(alerts));
            /* #8549: the grid's rows are measured and drawn after this method's own code, so the clock waits for that pass and the line names it. */
            await timer.SettleLayoutAsync(Dispatcher);

            _lastRefreshed = DateTime.UtcNow;
            UpdateStaleDataIndicator();

            ViewerServerTab.ClientStep(timer, "server filter build", () => PopulateServerFilter(alerts));
            StatusChanged?.Invoke($"alert history: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            /* A load the operator has moved past does not report its failure over the newer load's status. */
            if (_loads.Superseded(nameof(LoadAlertsAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Alert History", timer, ex, hasRange: true));
        }
        finally
        {
            /* #8549: a slow load names the read or step that was slow. A caller that passed its own clock reads it and logs nothing. */
            if (loadTimer is null)
            {
                timer.FinishAndLog("Alert History", SlowLoadSink);
            }
        }
    }

    /// <summary>The servers already on offer in the Server filter plus those in the read, and what each is shown as.</summary>
    private (List<JobHistoryFilterChoices.ServerChoice> Servers, IReadOnlyList<string> Labels) ServerChoices(List<ViewerAlertRow> alerts)
    {
        /* The item keeps the plain name in DataContext, because the next read merges by it. */
        var offered = ServerFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Where(i => int.TryParse(i.Tag?.ToString(), out _))
            .Select(i => new JobHistoryFilterChoices.ServerChoice(int.Parse(i.Tag!.ToString()!), (i.DataContext ?? i.Content)?.ToString() ?? string.Empty));
        var servers = JobHistoryFilterChoices.MergeServers(
            offered,
            [],
            alerts.Select(a => new JobHistoryFilterChoices.ServerChoice(a.ServerId, a.ServerName ?? string.Empty)));
        return (servers, JobHistoryFilterChoices.ServerLabels(servers, RegisteredServers?.Invoke()));
    }

    /// <summary>
    /// Brings the Server filter combo up to date after a read (#7211): "All Servers" first, then every server already on offer
    /// plus those in the read. The list only grows (<see cref="JobHistoryFilterChoices.MergeServers"/>, #5703), so a read
    /// narrowed to one server never removes a choice. The picked server is kept, and a pick that cannot be found falls back
    /// to "All Servers" instead of leaving the combo blank while the grid reads every server.
    /// </summary>
    internal void PopulateServerFilter(List<ViewerAlertRow> alerts)
    {
        var currentSelection = ServerFilterComboBox.SelectedIndex > 0
            ? (ServerFilterComboBox.SelectedItem as ComboBoxItem)?.Tag?.ToString()
            : null;

        var (servers, labels) = ServerChoices(alerts);
        var newIds = servers.Select(s => s.ServerId.ToString()).ToList();
        var existingIds = ServerFilterComboBox.Items.OfType<ComboBoxItem>().Skip(1).Select(i => i.Tag?.ToString()).ToList();
        if (newIds.SequenceEqual(existingIds) && ServerFilterComboBox.SelectedIndex >= 0
            && labels.SequenceEqual(ServerFilterComboBox.Items.OfType<ComboBoxItem>().Skip(1).Select(i => i.Content)))
        {
            return;
        }

        ServerFilterComboBox.SelectionChanged -= ServerFilterComboBox_SelectionChanged;

        while (ServerFilterComboBox.Items.Count > 1)
        {
            ServerFilterComboBox.Items.RemoveAt(1);
        }

        foreach (var ((serverId, serverName), label) in servers.Zip(labels))
        {
            ServerFilterComboBox.Items.Add(new ComboBoxItem
            {
                Content = label,
                DataContext = serverName,
                Tag = serverId.ToString()
            });
        }

        var picked = 0;
        if (currentSelection != null)
        {
            for (var i = 1; i < ServerFilterComboBox.Items.Count; i++)
            {
                if ((ServerFilterComboBox.Items[i] as ComboBoxItem)?.Tag?.ToString() == currentSelection)
                {
                    picked = i;
                    break;
                }
            }
        }

        ServerFilterComboBox.SelectedIndex = picked;
        ServerFilterComboBox.SelectionChanged += ServerFilterComboBox_SelectionChanged;
    }

    /// <summary>The picker's window now (#5562): start, end and whether the end slides with now. Both the grid read and
    /// Dismiss All use it, so Dismiss All touches exactly the rows the grid shows.</summary>
    private (DateTime StartUtc, DateTime EndUtc, bool IsLive) GetSelectedWindow()
        => ViewerTimeRangeWindow.Window(TimeRangePickerControl.Value, DateTime.UtcNow, PickerZone());

    /// <summary>The window's span as whole hours back (at least one), for the dismissal log line.</summary>
    private int GetSelectedHoursBack()
    {
        var (startUtc, endUtc, _) = GetSelectedWindow();
        return ViewerTimeRangeWindow.HoursBack(startUtc, endUtc);
    }

    internal int? GetSelectedServerId()
    {
        if (ServerFilterComboBox.SelectedIndex > 0 &&
            ServerFilterComboBox.SelectedItem is ComboBoxItem item &&
            item.Tag is string tagStr &&
            int.TryParse(tagStr, out var serverId))
        {
            return serverId;
        }
        return null;
    }

    #region Column Filter Handlers

    private void FilterButton_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button button || button.Tag is not string columnName)
        {
            return;
        }

        if (_filterPopup == null)
        {
            _filterPopupContent = new ColumnFilterPopup();
            _filterPopupContent.FilterApplied += FilterPopup_FilterApplied;
            _filterPopupContent.FilterCleared += FilterPopup_FilterCleared;

            _filterPopup = new Popup
            {
                Child = _filterPopupContent,
                StaysOpen = false,
                Placement = PlacementMode.Bottom,
                AllowsTransparency = true
            };
        }

        ColumnFilterState? existingFilter = null;
        _filterManager?.Filters.TryGetValue(columnName, out existingFilter);
        _filterPopupContent!.Initialize(columnName, existingFilter, columnHeader: ColumnFilterPopup.ColumnHeaderFor(button));

        _filterPopup.PlacementTarget = button;
        _filterPopup.IsOpen = true;
    }

    internal void FilterPopup_FilterApplied(object? sender, FilterAppliedEventArgs e)
    {
        if (_filterPopup != null)
        {
            _filterPopup.IsOpen = false;
        }

        _filterManager?.SetFilter(e.FilterState);
        AlertCountIndicator.Text = JobHistoryCap.CountText(AlertsDataGrid.Items.Count, _lastReadRowCount, RowCap, "alert");
    }

    private void FilterPopup_FilterCleared(object? sender, EventArgs e)
    {
        if (_filterPopup != null)
        {
            _filterPopup.IsOpen = false;
        }
    }

    #endregion

    #region Stale Data Indicator

    private void StaleDataTimer_Tick(object? sender, EventArgs e) => UpdateStaleDataIndicator();

    private void UpdateStaleDataIndicator()
    {
        if (_lastRefreshed.HasValue)
        {
            var elapsed = DateTime.UtcNow - _lastRefreshed.Value;
            LastRefreshedIndicator.Text = elapsed.TotalSeconds < 5
                ? "Refreshed just now"
                : elapsed.TotalMinutes < 1
                    ? $"Refreshed {(int)elapsed.TotalSeconds}s ago"
                    : $"Refreshed {(int)elapsed.TotalMinutes}m ago";
        }
    }

    #endregion

    #region Event Handlers

    private async void TimeRangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadAlertsAsync();
        }
    }

    private async void ServerFilterComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadAlertsAsync();
        }
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await LoadAlertsAsync();

    private void AlertsDataGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* Read-only connections never enable Dismiss Selected, regardless of selection (V8 hardening). */
        DismissSelectedButton.IsEnabled =
            _dataService?.IsReadOnly != true && AlertsDataGrid.SelectedItems.OfType<ViewerAlertRow>().Any();
    }

    private async void DismissSelected_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null || _dataService.IsReadOnly)
        {
            return;
        }

        var selected = AlertsDataGrid.SelectedItems.OfType<ViewerAlertRow>().ToList();
        if (selected.Count == 0)
        {
            return;
        }

        await DismissSelectedAsync(selected);
    }

    /// <summary>Dismisses <paramref name="selected"/>, reloads, and says so in the status line. A failure shows plain words there (#10088)
    /// and the driver's text goes to the Viewer log.</summary>
    internal async Task DismissSelectedAsync(List<ViewerAlertRow> selected)
    {
        if (_dataService == null)
        {
            return;
        }

        try
        {
            var affected = await _dataService.DismissAlertsAsync(selected);
            ShowActionFailure(null);
            /* Log the dismiss action when the operator opted in (mirrors Lite's App.LogAlertDismissals gate,
               including the partial-dismiss note when fewer rows updated than were selected). */
            if (LogDismissals)
            {
                ViewerLogger.Info("AlertsHistory", affected < selected.Count
                    ? $"Dismissed {affected} of {CountText.Plural(selected.Count, "selected alert")} (some were already dismissed)"
                    : $"Dismissed {CountText.Plural(affected, "selected alert")}");
            }
            await LoadAlertsAsync();
            StatusChanged?.Invoke($"dismissed {CountText.Plural(affected, "alert")} at {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            ReportActionFailure(ViewerRefreshFailure.ActionFailed("AlertsHistory", "Dismiss selected alerts",
                "Could not dismiss the selected alerts, so they are still listed.", ex));
        }
    }

    private async void DismissAll_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var allAlerts = (AlertsDataGrid.ItemsSource as IEnumerable<ViewerAlertRow>)?.ToList();
        if (allAlerts == null || allAlerts.Count == 0)
        {
            return;
        }

        /* #7160: the window write ignores column filters and the row cap, so with either in play it would dismiss alerts
           the grid never showed. Then dismiss the rows on screen by key, the way Dismiss Selected does. */
        var dismissShownRows = AlertDismissScope.UseShownRows(_filterManager?.AnyFilterActive == true, _lastReadRowCount, RowCap);

        var result = MessageBox.Show(
            $"Dismiss {CountText.Plural(allAlerts.Count, "alert")}?\n\nDismissed alerts are hidden from this view but remain in the store.",
            "Dismiss All Alerts",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        await DismissAllAsync(allAlerts, dismissShownRows);
    }

    /// <summary>The write behind Dismiss All, after its confirmation. A failure shows plain words in the status line (#10088).</summary>
    internal async Task DismissAllAsync(List<ViewerAlertRow> allAlerts, bool dismissShownRows)
    {
        if (_dataService == null)
        {
            return;
        }

        try
        {
            var hoursBack = GetSelectedHoursBack();
            int? serverId = GetSelectedServerId();
            /* The same window the grid read (#5562): a range that ended in the past dismisses only the rows up to its end. */
            var (sinceUtc, untilUtc, isLive) = GetSelectedWindow();
            var affected = dismissShownRows
                ? await _dataService.DismissAlertsAsync(allAlerts)
                : await _dataService.DismissAllVisibleAlertsWindowAsync(sinceUtc, isLive ? null : untilUtc, serverId);
            ShowActionFailure(null);
            if (LogDismissals)
            {
                var scope = dismissShownRows ? "the rows shown" : serverId.HasValue ? $"server {serverId.Value}" : "all servers";
                ViewerLogger.Info("AlertsHistory", $"Dismissed all {affected} visible alert(s) ({scope}, last {hoursBack}h)");
            }
            await LoadAlertsAsync();
            StatusChanged?.Invoke($"dismissed {CountText.Plural(affected, "alert")} at {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            ReportActionFailure(ViewerRefreshFailure.ActionFailed("AlertsHistory", "Dismiss all alerts",
                "Could not dismiss the alerts, so they are still listed.", ex));
        }
    }

    #endregion

    #region Context Menu Handlers

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
        DataGridExport.ExportToCsv(sender, "alert_history", ViewerExportSettings.CsvSeparator);

    #endregion

    #region Detail + Mute Handlers

    private void AlertsDataGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (sender is not DataGrid)
        {
            return;
        }

        /* Ignore header / scrollbar / empty-area clicks (#7210). */
        if (DataGridRowHit.RowOf(e.OriginalSource) is not { } row || row.DataContext is not ViewerAlertRow item)
        {
            return;
        }

        ShowDetail(item);
    }

    /* #10092: Enter on a row opens its details, as a double-click does. Handled, so the grid does not also move down a row. */
    private void AlertsDataGrid_PreviewKeyDown(object sender, System.Windows.Input.KeyEventArgs e)
    {
        if (DataGridRowHit.RowToOpenOnEnter(e.Key, e.OriginalSource) is not { } row || row.DataContext is not ViewerAlertRow item)
        {
            return;
        }

        e.Handled = true;
        ShowDetail(item);
    }

    private void ViewAlertDetails_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem)
        {
            return;
        }
        var dataGrid = FindParentDataGrid(menuItem);
        if (dataGrid?.SelectedItem is not ViewerAlertRow item)
        {
            return;
        }

        ShowDetail(item);
    }

    /// <summary>Test seam (#10092): when set, a row's details open through it instead of a modal window, which a test cannot show.</summary>
    internal Action<ViewerAlertRow>? DetailOpener { get; set; }

    private async void ShowDetail(ViewerAlertRow item)
    {
        if (DetailOpener is { } opener)
        {
            opener(item);
            return;
        }

        /* #7084 part 4: an engine alert's detail lists the findings that attached to it instead of paging, read when it
           opens. A failed read leaves the list off: the rest of the detail is the row's own and is complete without it. */
        IReadOnlyList<string>? attached = null;
        if (_dataService is { } data && OpenEngineAlerts.IsAttachable(item.MetricName))
        {
            try
            {
                attached = await data.GetAttachedFindingsAsync(item);
            }
            catch (Exception ex)
            {
                ViewerLogger.Error("AlertsHistoryTab", "Could not read the findings attached to " + item.MetricName, ex);
            }
        }

        var owner = Window.GetWindow(this);
        if (owner.IsGone())
        {
            return;
        }

        var detailWindow = new AlertDetailWindow(item, FullChainOpener?.Invoke(item), DetailWindowSizeStore, attached) { Owner = owner };
        ShowDetailDialog(detailWindow, Dispatcher);
    }

    /// <summary>
    /// #7554: shows the Alert Details window, and when its link was clicked runs the link's action only after the dialog has closed
    /// and focus has gone back to the grid, at input priority so the tab it selects is not taken back by that focus change.
    /// </summary>
    internal static void ShowDetailDialog(AlertDetailWindow window, Dispatcher dispatcher)
    {
        window.ShowDialog();
        if (window.DeferredOpen is { } open)
        {
            dispatcher.BeginInvoke(DispatcherPriority.Input, open);
        }
    }

    private async void MuteThisAlert_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null || _dataService.IsReadOnly || sender is not MenuItem menuItem)
        {
            return;
        }
        var dataGrid = FindParentDataGrid(menuItem);
        if (dataGrid?.SelectedItem is not ViewerAlertRow item)
        {
            return;
        }

        /* The row's own mute context (server + metric + the dimensions parsed from detail_text; #3309's
           custom-alert skip lives inside it). Shared with the tray-toast filter (#3570) so a rule authored
           from this row is judged against the same context the toast filter will later judge it with. */
        await CreateMuteRuleAsync(item.ToMuteContext());
    }

    private async void MuteSimilarAlerts_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null || _dataService.IsReadOnly || sender is not MenuItem menuItem)
        {
            return;
        }
        var dataGrid = FindParentDataGrid(menuItem);
        if (dataGrid?.SelectedItem is not ViewerAlertRow item)
        {
            return;
        }

        /* Metric-only mute: suppress every alert of this type, on any server. */
        var context = new AlertMuteContext
        {
            MetricName = item.MetricName
        };

        await CreateMuteRuleAsync(context);
    }

    private async Task CreateMuteRuleAsync(AlertMuteContext context)
    {
        if (_dataService == null)
        {
            return;
        }

        var recurrence = await _dataService.SupportsMuteRecurrenceAsync();
        var owner = Window.GetWindow(this);
        if (owner.IsGone())
        {
            return;
        }

        var dialog = new MuteRuleEditDialog(context, recurrence) { Owner = owner };
        dialog.Save = () =>
        {
            ScopeToRowServer(dialog.Rule, context);
            return SaveMuteRuleAsync(dialog.Rule);
        };
        if (dialog.ShowDialog() == true)
        {
            await LoadAlertsAsync();
            StatusChanged?.Invoke($"mute rule created at {ViewerTimeHelper.RefreshedStamp()}");
        }
    }

    /// <summary>A server-scoped rule keys on the row's store id (the name is not unique), only while the server name is as the row
    /// spelled it: an edited name is a by-name rule. A second save after a refusal decides it again.</summary>
    internal static void ScopeToRowServer(MuteRule rule, AlertMuteContext context) =>
        rule.ServerId = context.ServerId is not (null or 0)
            && !string.IsNullOrEmpty(rule.ServerName)
            && string.Equals(rule.ServerName, context.ServerName, StringComparison.Ordinal)
                ? context.ServerId
                : null;

    /// <summary>Saves <paramref name="rule"/>. A failure shows plain words in the status line (#10088) and is the answer. Null when it saved.</summary>
    internal async Task<string?> SaveMuteRuleAsync(MuteRule rule)
    {
        if (_dataService == null)
        {
            return "Could not save the mute rule, so it was not applied.";
        }

        try
        {
            if (await _dataService.InsertMuteRuleUnlessDuplicateAsync(rule) is not null)
            {
                ShowActionFailure(null);
                return MuteRuleDuplicates.Notice;
            }
            ShowActionFailure(null);
            /* The "Log alert dismiss and mute actions" opt-in covers mute creation too. */
            if (LogDismissals)
            {
                var expiry = rule.ExpiresAtUtc.HasValue
                    ? rule.ExpiresAtUtc.Value.ToString("u", System.Globalization.CultureInfo.InvariantCulture)
                    : "never";
                ViewerLogger.Info("AlertsHistory",
                    $"Created mute rule (server={rule.ServerName ?? "any"}, metric={rule.MetricName ?? "any"}, expires={expiry})");
            }

            return null;
        }
        catch (Exception ex)
        {
            var failure = ViewerRefreshFailure.ActionFailed("AlertsHistory", "Mute rule save",
                "Could not save the mute rule, so it was not applied.", ex);
            ReportActionFailure(failure);
            return failure;
        }
    }

    /// <summary>#10088: a failed dismiss or mute save goes to the status line and to this tab's one failure line. The status line is
    /// replaced by the next refresh, which runs about every minute, so the tab line is what stays: only the next good dismiss or mute
    /// save clears it, never a reload, since the rows the failed action left are still there.</summary>
    private void ReportActionFailure(string text)
    {
        ShowActionFailure(text);
        StatusChanged?.Invoke(text);
    }

    private void ShowActionFailure(string? text)
    {
        ActionFailureMessage.Text = text ?? "";
        ActionFailureMessage.Visibility = text == null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>The text the failure line shows now, or null when it is hidden.</summary>
    internal string? ActionFailureText => ActionFailureMessage.Visibility == Visibility.Visible ? ActionFailureMessage.Text : null;

    private void ManageMuteRules_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var window = new MuteRulesWindow(_dataService) { Owner = Window.GetWindow(this) };
        window.ShowDialog();
    }

    private void AlertRules_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var window = new AlertRulesWindow(_dataService) { Owner = Window.GetWindow(this) };
        window.ShowDialog();
    }

    private void KnownPatterns_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var window = new KnownPatternsWindow(_dataService) { Owner = Window.GetWindow(this) };
        window.ShowDialog();
    }

    private void CustomViews_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var window = new CustomViewsWindow(_dataService) { Owner = Window.GetWindow(this) };
        window.ShowDialog();
    }

    #endregion
}
