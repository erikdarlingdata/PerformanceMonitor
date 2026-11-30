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
using System.Windows.Threading;
using Microsoft.Win32;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Controls;

public partial class AlertsHistoryTab : UserControl
{
    private LocalDataService? _dataService;
    private DataGridFilterManager<AlertHistoryRow>? _filterManager;
    private readonly ScopedLoadGenerations _loads = new();
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;
    private DateTime? _lastRefreshed;

    /// <summary>The read's row cap (D7): the newest 500 alerts. The count text says "showing the newest 500" when the read
    /// reached it (<see cref="JobHistoryCap.CountText(int, int, int, string)"/>).</summary>
    internal const int RowCap = 500;

    /// <summary>How many rows the last read returned, before any column filter: the cap belongs to the read.</summary>
    private int _lastReadRowCount;
    private readonly DispatcherTimer _staleDataTimer;

    /* #4766: the clock of the open server tab for a server id, or null when that server has no tab open. */
    private Func<int, ServerClock?> _openTabClock = _ => null;

    public MuteRuleService? MuteRuleService { get; set; }

    /// <summary>
    /// Raised after "Dismiss All" clears the visible alerts, so the host can acknowledge the
    /// matching server tab badge(s). The argument is the server_id filter in effect at the time
    /// (null = all servers were shown). See issue #1092.
    /// </summary>
    public event Action<int?>? AlertsDismissed;

    /// <summary>#5847: builds the Alert Details window's "open the full chain" action for a row, or null when the row has
    /// no Blocking or Deadlocks view to open (set by the shell, which owns the server tabs).</summary>
    public Func<AlertHistoryRow, Action?>? FullChainOpener { get; set; }

    /// <summary>#5847: where the Alert Details window keeps its last size (set by the shell).</summary>
    public Windows.AlertDetailWindow.ISizeStore? DetailWindowSizeStore { get; set; }

    public AlertsHistoryTab()
    {
        InitializeComponent();
        /* #6136: each column is at least as wide as its own header, so no title is cut at a fixed width. */
        Loaded += (_, _) => DataGridHeaderFit.Apply(this);
        RangePicker.Value = TimeRangePresets.FromLegacyHours(24)!; /* 24 hours, as the list opened */
        /* #5562 M1: typed times and calendar periods are read in the zone the Time column is worded in (the display mode), as the
           Darling Viewer's Alert History does with its display zone. */
        RangePicker.ZoneProvider = PickerZone;
        /* R8: "All" is a span of 365 days, longer than anything Lite keeps (archive files are deleted by whole month, 3 months
           back, so rows older than 3 months survive until their month's file goes), through the shared control's longest choice. */
        RangePicker.SetLongestChoice(LiteTimeRange.AlertHistoryLongestChoice, "All");
        /* #5565: a cross-server list has one fixed filter scope, so its filters survive a restart. */
        ColumnFilterScope.SetServer(this, ColumnFilterScope.AllServers);
        _staleDataTimer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(10) };
        _staleDataTimer.Tick += StaleDataTimer_Tick;
    }

    /// <summary>
    /// Initializes the control with required dependencies.
    /// </summary>
    /// <param name="openTabClock">#4766: the clock of the open server tab for a server id, or null when that server
    /// has no tab open. The second place a row's clock comes from, after the server's own collected one
    /// (<see cref="StampClocks"/>).</param>
    public void Initialize(LocalDataService dataService, Func<int, ServerClock?> openTabClock)
    {
        _dataService = dataService;
        _openTabClock = openTabClock;
        _filterManager = new DataGridFilterManager<AlertHistoryRow>(AlertsDataGrid);
        _staleDataTimer.Start();
    }

    /// <summary>The distinct servers this tab's reads have listed. A list that has shown more than one server is a list of several
    /// servers for the rest of its life, whatever one read returns.</summary>
    private readonly HashSet<int> _serversSeen = new();

    /// <summary>
    /// True while the list spans servers: no server is picked in the Server filter and the reads have listed more than one. Such
    /// a list reads on one clock (<see cref="PerformanceMonitor.Ui.MultiServerTime"/>), and the header, the range picker and the
    /// rows all take it from here, so the clock does not change when a read comes back empty or the range changes.
    /// </summary>
    internal bool ListSpansServers => GetSelectedServerId() is null && _serversSeen.Count > 1;

    /// <summary>The clock each server's rows were stamped with by the last reads (#8645), so the picker words a range in the zone the rows beside it use.</summary>
    private readonly Dictionary<int, ServerClock> _rowClocks = new();

    /// <summary>The zone the range picker reads typed times and calendar periods in (#8645): <see cref="PickerZoneFor"/> for the server this
    /// list is on, which is the picked server, else the one server every read so far listed, else none.</summary>
    private TimeZoneInfo PickerZone()
    {
        int? serverId = ListSpansServers ? null : GetSelectedServerId() ?? (_serversSeen.Count == 1 ? _serversSeen.First() : null);
        return PickerZoneFor(ServerTimeHelper.CurrentDisplayMode, serverId, _rowClocks, _openTabClock, TimeZoneInfo.Local);
    }

    /// <summary>
    /// The zone the range picker words a range in (#8645). This tab covers every server unless one is picked, so it never takes the
    /// clock of whichever server tab was opened last (<c>ServerTimeHelper.ActiveServerClock</c>): with no server to name it reads the
    /// one clock a view of several servers reads on (<see cref="PerformanceMonitor.Ui.MultiServerTime.MixedZone(TimeDisplayMode, TimeZoneInfo)"/>:
    /// UTC in UTC mode, this machine's zone otherwise), as Job History does. With one server it is that server's clock, the one its rows
    /// were stamped with, else its open tab's, and the machine's zone when neither is known. Pure, so a test names the mode and the machine.
    /// </summary>
    internal static TimeZoneInfo PickerZoneFor(
        TimeDisplayMode mode, int? serverId, IReadOnlyDictionary<int, ServerClock> rowClocks,
        Func<int, ServerClock?>? openTabClock, TimeZoneInfo machine)
    {
        if (serverId is not int one)
        {
            return PerformanceMonitor.Ui.MultiServerTime.MixedZone(mode, machine);
        }

        var clock = rowClocks.TryGetValue(one, out var stamped) ? stamped : openTabClock?.Invoke(one);
        return clock is null
            ? PerformanceMonitor.Ui.MultiServerTime.MixedZone(mode, machine)
            : ServerTimeHelper.DisplayZoneFor(mode, clock);
    }

    /// <summary>
    /// Refreshes the alert history data.
    /// </summary>
    public async void RefreshAlerts()
    {
        await LoadAlertsAsync();
    }

    /// <summary>Puts one read's rows on the grid and writes the empty message, the clock header and the count text. Returns how many
    /// rows the grid shows. Split out of the load so a test can drive it with rows (#5542 L6).</summary>
    internal int ShowAlerts(List<AlertHistoryRow> alerts)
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

        if (_filterManager != null)
            _filterManager.UpdateData(alerts);
        else
            AlertsDataGrid.ItemsSource = alerts;

        var displayCount = AlertsDataGrid.ItemsSource is ICollection<AlertHistoryRow> coll ? coll.Count : alerts.Count;
        NoAlertsMessage.Visibility = displayCount == 0 ? Visibility.Visible : Visibility.Collapsed;
        DismissAllButton.IsEnabled = displayCount > 0 && !_dismissInFlight;
        AlertTimeHeaderText.Text = TimeColumnTitle.For("Time", ServerTimeHelper.CurrentDisplayMode, ListSpansServers); // D5: the column names its clock
        RangePicker.Refresh(); // the range label names the same clock
        DataGridHeaderFit.Apply(AlertsDataGrid); // #6136: the longer title widens its column
        /* D7: the cap applies to the READ (alerts.Count), not to what a column filter leaves on screen. */
        _lastReadRowCount = alerts.Count;
        AlertCountIndicator.Text = JobHistoryCap.CountText(displayCount, _lastReadRowCount, RowCap, "alert");
        return displayCount;
    }

    internal async System.Threading.Tasks.Task LoadAlertsAsync()
    {
        if (_dataService == null) return;

        /* #2933: this tab has no load guard either, and its server/hours combos sit above the grid they
           scope — two changes overlap and the later-starting read can land first, leaving the grid
           answering for a filter the operator moved off. Same idiom as FinOpsTab's. */
        var gen = _loads.Claim(nameof(LoadAlertsAsync));

        try
        {
            var (sinceUtc, untilUtc) = GetSelectedWindow();
            int? serverId = GetSelectedServerId();

            /* #4766: the rows and each server's collected clock come back from ONE hop off the UI thread, and the
               clocks are read once per distinct server id, not once per row. */
            var dataService = _dataService;
            var (alerts, collectedClocks) = await System.Threading.Tasks.Task.Run(async () =>
            {
                var rows = await dataService.GetAlertHistoryWindowAsync(sinceUtc, untilUtc, serverId, RowCap);
                return (rows, await ReadCollectedClocksAsync(dataService, rows));
            });
            if (_loads.Superseded(nameof(LoadAlertsAsync), gen)) return;

            /* Back on the UI thread, where the open tabs can be asked for their clocks. */
            StampClocks(alerts, collectedClocks, _openTabClock);

            var displayCount = ShowAlerts(alerts);
            AppLogger.Debug("AlertsHistory", $"Loaded {displayCount} alert(s) (query returned {alerts.Count}, since={sinceUtc:O}, until={(untilUtc.HasValue ? untilUtc.Value.ToString("O") : "now")}, serverId={serverId?.ToString() ?? "all"})");

            _lastRefreshed = DateTime.UtcNow;
            UpdateStaleDataIndicator();

            PopulateServerFilter(alerts);
            ClearFailure(fromAction: false);
        }
        catch (Exception ex)
        {
            AppLogger.Error("AlertsHistory", $"Failed to load alert history: {ex.Message}", ex);
            SetFailure("The alerts could not be loaded, so the list may be out of date. The log has the reason.", fromAction: false);
        }
    }

    /// <summary>Whether the line shows a failed dismiss or mute save (true) or a failed load (false).</summary>
    private bool _failureFromAction;

    /// <summary>#10088: the one line this tab keeps for a failed load, dismiss or mute save, in plain words (the driver's text goes
    /// to the log only). A load failure stays until the next successful load. A dismiss or mute failure stays until the next
    /// successful dismiss or mute save, and the 30-second reload does not clear it, since the rows it left are still there. A newer
    /// failure of either kind replaces the text.</summary>
    private void SetFailure(string text, bool fromAction)
    {
        _failureFromAction = fromAction;
        ActionFailureMessage.Text = text;
        ActionFailureMessage.Visibility = Visibility.Visible;
    }

    /// <summary>Hides the line when it shows the same kind of failure as <paramref name="fromAction"/>: a good load clears a load
    /// failure and a good dismiss or mute save clears an action failure, never the other way round.</summary>
    private void ClearFailure(bool fromAction)
    {
        if (_failureFromAction != fromAction) return;
        ActionFailureMessage.Text = "";
        ActionFailureMessage.Visibility = Visibility.Collapsed;
    }

    /// <summary>A failed dismiss or mute save.</summary>
    internal void SetActionFailure(string text) => SetFailure(text, fromAction: true);

    /// <summary>The text the failure line shows now, or null when it is hidden.</summary>
    internal string? ActionFailureText => ActionFailureMessage.Visibility == Visibility.Visible ? ActionFailureMessage.Text : null;

    /// <summary>
    /// Each distinct server in <paramref name="rows"/> with its collected clock (#4766), or null where it has none
    /// yet: one <c>GetServerClockAsync</c> per server id, however many rows that server has. A read that fails leaves
    /// that server on the next clock in the chain (its open tab's, then the machine's) rather than failing the whole
    /// list, since the rows are already read and only the Server-mode text depends on the clock.
    /// </summary>
    internal static async System.Threading.Tasks.Task<Dictionary<int, ServerClock?>> ReadCollectedClocksAsync(
        LocalDataService dataService, IEnumerable<AlertHistoryRow> rows)
    {
        var clocks = new Dictionary<int, ServerClock?>();
        foreach (var serverId in rows.Select(r => r.ServerId).Distinct())
        {
            try
            {
                clocks[serverId] = await dataService.GetServerClockAsync(serverId);
            }
            catch (Exception ex)
            {
                clocks[serverId] = null;
                AppLogger.Debug("AlertsHistory", $"Server clock read failed for server {serverId}, its rows take the open tab's or the machine's clock: {ex.Message}");
            }
        }

        return clocks;
    }

    /// <summary>
    /// Stamps each row with the clock of its own server (#4766), one chain per distinct server id:
    /// <see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/> of the server's collected clock
    /// (<paramref name="collected"/>) and its open tab's (<paramref name="openTabClock"/>). Two servers with
    /// different clocks in one list therefore each convert on their own, in Server mode. Pure of the control, so a
    /// test drives it directly; the lookup is called here, on the caller's thread, because the open tabs are UI
    /// objects.
    /// </summary>
    internal static void StampClocks(
        IEnumerable<AlertHistoryRow> rows,
        IReadOnlyDictionary<int, ServerClock?> collected,
        Func<int, ServerClock?>? openTabClock)
    {
        var chosen = new Dictionary<int, ServerClock>();
        var all = rows as IList<AlertHistoryRow> ?? rows.ToList();
        /* #6137: a list of several servers reads on one clock, so each row is told whether it sits in such a list. */
        var mixed = PerformanceMonitor.Ui.MultiServerTime.IsMixed(all.Select(r => r.ServerId));
        foreach (var row in all)
        {
            row.MixedServers = mixed;
            if (!chosen.TryGetValue(row.ServerId, out var clock))
            {
                collected.TryGetValue(row.ServerId, out var own);
                clock = ServerTimeHelper.ClockForServer(own, openTabClock?.Invoke(row.ServerId));
                chosen[row.ServerId] = clock;
            }

            row.Clock = clock;
        }
    }

    /// <summary>
    /// Brings the Server filter combo up to date after a read (#7211): "All Servers" first, then every server already on offer plus
    /// those in the read. The list only grows (<see cref="JobHistoryFilterChoices.MergeServers"/>, as on the Job History tab, #5703), so
    /// a read narrowed to one server, or to a window where the picked server has no alerts, never removes a choice and the operator can
    /// always pick another server or go back to All. The picked server is kept, and a pick that cannot be found falls back to
    /// "All Servers" on purpose instead of leaving the combo blank while the grid reads every server.
    /// </summary>
    internal void PopulateServerFilter(List<AlertHistoryRow> alerts)
    {
        var offered = ServerFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Where(i => int.TryParse(i.Tag?.ToString(), out _))
            .Select(i => new JobHistoryFilterChoices.ServerChoice(int.Parse(i.Tag!.ToString()!), i.Content?.ToString() ?? string.Empty))
            .ToList();

        var currentSelection = ServerFilterComboBox.SelectedIndex > 0
            ? (ServerFilterComboBox.SelectedItem as ComboBoxItem)?.Tag?.ToString()
            : null;

        var servers = JobHistoryFilterChoices.MergeServers(
            offered,
            [],
            alerts.Select(a => new JobHistoryFilterChoices.ServerChoice(a.ServerId, a.ServerName ?? string.Empty)));

        var newIds = servers.Select(s => s.ServerId.ToString()).ToList();
        var existingIds = offered.Select(o => o.ServerId.ToString()).ToList();
        if (newIds.SequenceEqual(existingIds) && ServerFilterComboBox.SelectedIndex >= 0) return;

        ServerFilterComboBox.SelectionChanged -= ServerFilterComboBox_SelectionChanged;

        while (ServerFilterComboBox.Items.Count > 1)
            ServerFilterComboBox.Items.RemoveAt(1);

        foreach (var (serverId, serverName) in servers)
        {
            ServerFilterComboBox.Items.Add(new ComboBoxItem
            {
                Content = serverName,
                Tag = serverId.ToString()
            });
        }

        var picked = 0;
        if (currentSelection != null)
        {
            for (int i = 1; i < ServerFilterComboBox.Items.Count; i++)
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

    /// <summary>The picker's window for the read and for Dismiss All (#5562): the start and, for a range that has finished, its exclusive end (null while it runs to now).</summary>
    private (DateTime sinceUtc, DateTime? untilUtc) GetSelectedWindow()
        => LiteTimeRange.BoundsOf(RangePicker, 24, DateTime.UtcNow);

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
        if (sender is not Button button || button.Tag is not string columnName) return;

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

    private void FilterPopup_FilterApplied(object? sender, FilterAppliedEventArgs e)
    {
        if (_filterPopup != null)
            _filterPopup.IsOpen = false;

        ApplyColumnFilter(e.FilterState);
    }

    /// <summary>Applies a column filter, then rebuilds the count text from what the grid now shows and the last read's size (the
    /// Viewer's tab does the same). The popup's Clear button raises FilterApplied with an empty filter, so clearing comes through here too (#5542 L6).</summary>
    internal void ApplyColumnFilter(ColumnFilterState filterState)
    {
        _filterManager?.SetFilter(filterState);
        AlertCountIndicator.Text = JobHistoryCap.CountText(AlertsDataGrid.Items.Count, _lastReadRowCount, RowCap, "alert");
    }

    private void FilterPopup_FilterCleared(object? sender, EventArgs e)
    {
        if (_filterPopup != null)
            _filterPopup.IsOpen = false;
    }

    #endregion

    #region Stale Data Indicator

    private void StaleDataTimer_Tick(object? sender, EventArgs e)
    {
        UpdateStaleDataIndicator();
    }

    private void UpdateStaleDataIndicator() =>
        StaleDataIndicator.Update(LastRefreshedIndicator, ArchivalWarning, _lastRefreshed);

    #endregion

    #region Event Handlers

    private async void RangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (IsLoaded)
            await LoadAlertsAsync();
    }

    private async void ServerFilterComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (IsLoaded)
            await LoadAlertsAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e)
    {
        await LoadAlertsAsync();
    }

    private void AlertsDataGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* Any, not a list: Ctrl+A on thousands of rows raises this per row on a refresh, and a list per event is rows times rows (#10089). */
        DismissSelectedButton.IsEnabled = AlertsDataGrid.SelectedItems.OfType<AlertHistoryRow>().Any() && !_dismissInFlight;
    }

    /* #5650: a dismiss can wait up to 30 s for the local database (LocalDataService.OpenUserWriteConnectionAsync) while
       archival or a collector write holds it. While it waits, both buttons are off, the line beside them says so, and a
       second click (the context menu's too) is refused rather than queued behind the first. The flag is read and set on
       the dispatcher, so it needs no lock; the write itself runs inside Task.Run, so the window stays responsive. */
    private bool _dismissInFlight;

    private void SetDismissInFlight(bool inFlight)
    {
        _dismissInFlight = inFlight;
        DismissAllButton.IsEnabled = !inFlight && AlertsDataGrid.Items.Count > 0;
        DismissWaitIndicator.Visibility = inFlight ? Visibility.Visible : Visibility.Collapsed;
        if (inFlight)
        {
            DismissSelectedButton.IsEnabled = false;
        }
        else
        {
            AlertsDataGrid_SelectionChanged(this, null!);
        }
    }

    private async void DismissSelected_Click(object sender, RoutedEventArgs e) => await DismissSelectedAsync();

    /// <summary>The confirmation prompt Dismiss All asks. A property so a test answers it without a modal box.</summary>
    internal Func<string, string, MessageBoxButton, MessageBoxImage, MessageBoxResult> ConfirmPrompt { get; set; } = MessageBox.Show;

    /// <summary>Dismiss Selected, archived rows included (#7160): the keyed write puts an archived key in the dismissed_archive_alerts
    /// sidecar, and the view then hides it, the way the window write has always hidden archived rows for Dismiss All.</summary>
    internal async System.Threading.Tasks.Task DismissSelectedAsync()
    {
        if (_dataService == null || _dismissInFlight) return;

        var selected = AlertsDataGrid.SelectedItems
            .OfType<AlertHistoryRow>()
            .ToList();

        if (selected.Count == 0) return;

        SetDismissInFlight(true);
        try
        {
            var affected = await System.Threading.Tasks.Task.Run(() => _dataService.DismissAlertsAsync(selected));
            if (affected < selected.Count && App.LogAlertDismissals)
            {
                AppLogger.Warn("AlertsHistory", $"Dismiss selected: only {affected} of {selected.Count} alert(s) were updated");
            }
            ClearFailure(fromAction: true);
            await LoadAlertsAsync();

            /* Clear the matching server tab badge(s) for the servers whose alerts were dismissed,
               matching Dismiss All's behavior (issue #1092). Selected rows can span servers when
               the filter is "all", so acknowledge each distinct server rather than the filter. */
            foreach (var dismissedServerId in selected.Select(a => a.ServerId).Distinct())
                AlertsDismissed?.Invoke(dismissedServerId);
        }
        catch (TimeoutException ex)
        {
            AppLogger.Warn("AlertsHistory", StoreBusyReport.LogLine("Dismiss selected", ex));
            MessageBox.Show(
                StoreBusyReport.DialogText(ex),
                "Dismiss Unavailable",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
        }
        catch (PendingRestoreException ex)
        {
            MessageBox.Show(ex.Message, "Dismiss Unavailable", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            AppLogger.Error("AlertsHistory", $"Failed to dismiss selected alerts: {ex.Message}", ex);
            SetActionFailure("The alerts could not be dismissed, so they are still listed. The log has the reason.");
        }
        finally
        {
            SetDismissInFlight(false);
        }
    }

    /// <summary>Whether Dismiss All must dismiss the rows on screen by key (a column filter is set or the last read hit the
    /// cap) rather than the whole window (#7160).</summary>
    internal bool DismissAllUsesShownRows()
        => AlertDismissScope.UseShownRows(_filterManager?.AnyFilterActive == true, _lastReadRowCount, RowCap);

    private async void DismissAll_Click(object sender, RoutedEventArgs e) => await DismissAllAsync();

    internal async System.Threading.Tasks.Task DismissAllAsync()
    {
        if (_dataService == null || _dismissInFlight) return;

        var allAlerts = (AlertsDataGrid.ItemsSource as IEnumerable<AlertHistoryRow>)?.ToList();
        if (allAlerts == null || allAlerts.Count == 0) return;

        /* #7160: the window write ignores column filters and the row cap, so with either in play it would dismiss alerts
           the grid never showed. Then dismiss the rows on screen by key, the way Dismiss Selected does. */
        var dismissShownRows = DismissAllUsesShownRows();

        /* Archived rows are dismissed too (#7160): both paths hide them (the window write and the keyed write each put them in the
           dismissed_archive_alerts sidecar), so the count asked about is the count dismissed. */
        var message = $"Dismiss {CountText.Plural(allAlerts.Count, "alert")}?\n\nDismissed alerts are hidden from this view but remain in the database.";

        var result = ConfirmPrompt(
            message,
            "Dismiss All Alerts",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes) return;

        SetDismissInFlight(true);
        try
        {
            /* The same window the grid read (#5562): a range that ended in the past dismisses only the rows up to its end. */
            var (sinceUtc, untilUtc) = GetSelectedWindow();
            int? serverId = GetSelectedServerId();
            var shownRows = dismissShownRows ? allAlerts : null;
            var affected = await System.Threading.Tasks.Task.Run(() => shownRows != null
                ? _dataService.DismissAlertsAsync(shownRows, "DismissAllShown")
                : _dataService.DismissAllVisibleAlertsWindowAsync(sinceUtc, untilUtc, serverId));
            if (affected < allAlerts.Count && App.LogAlertDismissals)
            {
                AppLogger.Warn("AlertsHistory", $"Dismiss all: only {affected} of {allAlerts.Count} alert(s) were updated");
            }
            ClearFailure(fromAction: true);
            await LoadAlertsAsync();

            /* Clear the matching server tab badge(s) so the indicator matches the cleared list (issue #1092). */
            if (shownRows != null)
            {
                foreach (var dismissedServerId in shownRows.Select(a => a.ServerId).Distinct())
                    AlertsDismissed?.Invoke(dismissedServerId);
            }
            else
            {
                AlertsDismissed?.Invoke(serverId);
            }
        }
        catch (TimeoutException ex)
        {
            AppLogger.Warn("AlertsHistory", StoreBusyReport.LogLine("Dismiss all", ex));
            MessageBox.Show(
                StoreBusyReport.DialogText(ex),
                "Dismiss Unavailable",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
        }
        catch (PendingRestoreException ex)
        {
            MessageBox.Show(ex.Message, "Dismiss Unavailable", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            AppLogger.Error("AlertsHistory", $"Failed to dismiss all alerts: {ex.Message}", ex);
            SetActionFailure("The alerts could not be dismissed, so they are still listed. The log has the reason.");
        }
        finally
        {
            SetDismissInFlight(false);
        }
    }

    #endregion

    #region Context Menu Handlers

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
        DataGridExport.ExportToCsv(sender, "alert_history", App.CsvSeparator);

    #endregion

    #region Mute Handlers

    private void AlertsDataGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (sender is not DataGrid) return;

        // Ignore clicks on column headers, the scrollbar or outside rows (#7210)
        if (DataGridRowHit.RowOf(e.OriginalSource) is not { } row) return;
        if (row.DataContext is not AlertHistoryRow item) return;

        ShowDetail(item);
    }

    /// <summary>#10092: Enter on a row opens its details, as a double-click does. Handled, so the grid does not also move down a row.</summary>
    private void AlertsDataGrid_PreviewKeyDown(object sender, System.Windows.Input.KeyEventArgs e)
    {
        if (DataGridRowHit.RowToOpenOnEnter(e.Key, e.OriginalSource) is not { } row) return;
        if (row.DataContext is not AlertHistoryRow item) return;

        e.Handled = true;
        ShowDetail(item);
    }

    /// <summary>
    /// Opens the Alert Details window. #7084 part 4: an engine alert's detail lists the findings that attached to it instead of
    /// paging, read when it opens. A failed read leaves the list off: the rest of the detail is the row's own and is complete
    /// without it.
    /// </summary>
    /// <summary>Test seam (#10092): when set, a row's details open through it instead of a modal window, which a test cannot show.</summary>
    internal Action<AlertHistoryRow>? DetailOpener { get; set; }

    private async void ShowDetail(AlertHistoryRow item)
    {
        if (DetailOpener is { } opener)
        {
            opener(item);
            return;
        }

        IReadOnlyList<string>? attached = null;
        if (_dataService is { } dataService && OpenEngineAlerts.IsAttachable(item.MetricName))
        {
            try
            {
                /* The read takes the DuckDB read lock before its first await and DuckDB.NET's async methods complete
                   synchronously, so awaited straight from this handler it would wait on archival or compaction and then
                   run the query on the dispatcher. Task.Run keeps both off the UI thread (#7180). */
                attached = await System.Threading.Tasks.Task.Run(() => dataService.GetAttachedFindingsAsync(item));
            }
            catch (Exception ex)
            {
                AppLogger.Error("AlertDetail", $"Could not read the findings attached to {item.MetricName}: {ex.Message}", ex);
            }
        }

        var owner = Window.GetWindow(this);
        var detailWindow = new Windows.AlertDetailWindow(item, FullChainOpener?.Invoke(item), DetailWindowSizeStore, attached);
        if (owner != null) detailWindow.Owner = owner;
        ShowDetailDialog(detailWindow, Dispatcher);
    }

    /// <summary>
    /// #7554: shows the Alert Details window, and when its link was clicked runs the link's action only after the dialog has closed
    /// and focus has gone back to the grid, at input priority so the tab it selects is not taken back by that focus change.
    /// </summary>
    internal static void ShowDetailDialog(Windows.AlertDetailWindow window, Dispatcher dispatcher)
    {
        window.ShowDialog();
        if (window.DeferredOpen is { } open)
        {
            dispatcher.BeginInvoke(DispatcherPriority.Input, open);
        }
    }

    private void ViewAlertDetails_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var dataGrid = FindParentDataGrid(menuItem);
        if (dataGrid?.SelectedItem is not AlertHistoryRow item) return;

        ShowDetail(item);
    }

    private async void MuteThisAlert_Click(object sender, RoutedEventArgs e)
    {
        if (MuteRuleService == null) return;
        if (sender is not MenuItem menuItem) return;
        var dataGrid = FindParentDataGrid(menuItem);
        if (dataGrid?.SelectedItem is not AlertHistoryRow item) return;

        var context = new AlertMuteContext
        {
            ServerName = string.IsNullOrEmpty(item.StoredServerName) ? item.ServerName : item.StoredServerName,
            MetricName = item.MetricName
        };
        context.PopulateFromDetailText(item.DetailText);

        var dialog = new Windows.MuteRuleDialog(context) { Owner = Window.GetWindow(this) };
        if (dialog.ShowDialog() == true)
        {
            if (PendingRestoreNotice.Refuse("config_mute_rules", Window.GetWindow(this))) return;
            await SaveMuteRuleAsync(dialog.Rule);
        }
    }

    private async void MuteSimilarAlerts_Click(object sender, RoutedEventArgs e)
    {
        if (MuteRuleService == null) return;
        if (sender is not MenuItem menuItem) return;
        var dataGrid = FindParentDataGrid(menuItem);
        if (dataGrid?.SelectedItem is not AlertHistoryRow item) return;

        var context = new AlertMuteContext
        {
            MetricName = item.MetricName
        };

        var dialog = new Windows.MuteRuleDialog(context) { Owner = Window.GetWindow(this) };
        if (dialog.ShowDialog() == true)
        {
            if (PendingRestoreNotice.Refuse("config_mute_rules", Window.GetWindow(this))) return;
            await SaveMuteRuleAsync(dialog.Rule);
        }
    }

    /// <summary>Saves a mute rule from either menu item. A refused save (false) gets the notice box. A save that throws (#10088)
    /// gets the failure line and no reload, which would clear it. The list reloads after any save that returned.</summary>
    internal async System.Threading.Tasks.Task SaveMuteRuleAsync(MuteRule rule)
    {
        if (MuteRuleService == null) return;
        try
        {
            var saved = await MuteRuleService.AddRuleAsync(rule);
            if (!saved) PendingRestoreNotice.SaveFailed(Window.GetWindow(this));
            else ClearFailure(fromAction: true);
        }
        catch (Exception ex)
        {
            AppLogger.Error("AlertsHistory", $"Failed to save mute rule: {ex.Message}", ex);
            SetActionFailure("The mute rule could not be saved, so it was not applied. The log has the reason.");
            return;
        }
        await LoadAlertsAsync();
    }

    #endregion
}
