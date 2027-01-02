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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Input;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The control-plane server list. Add/Edit/Delete/Enable-Disable write <c>config.config_monitored_servers</c> through
/// <see cref="ViewerDataService"/>, so the service starts or stops collection on its next reload. Favorites stay
/// viewer-local (<see cref="ViewerServerStore"/>).
/// </summary>
public partial class ManageServersWindow : Window
{
    private readonly ViewerServerStore _serverStore;
    private readonly ViewerProfileStore _profileStore;
    private readonly ViewerDataService? _dataService;

    /// <summary>True when servers were modified, so the caller refreshes the sidebar.</summary>
    public bool ServersChanged { get; private set; }

    /// <param name="dataService">The store the server list reads + writes; null (viewer not connected) shows an
    /// empty list with a note — server management needs the store.</param>
    public ManageServersWindow(ViewerServerStore serverStore, ViewerProfileStore profileStore, ViewerDataService? dataService)
    {
        InitializeComponent();
        Closed += (_, _) =>
        {
            _closed = true;
            _gridLoad++;
        };
        _serverStore = serverStore;
        _profileStore = profileStore;
        _dataService = dataService;
        Loaded += async (_, _) => await RefreshGridAsync();
    }

    private int _gridLoad;
    private bool _closed;

    private async Task RefreshGridAsync()
    {
        /* #13606: a closed window has nowhere to show an answer or a failure. */
        if (_closed)
        {
            return;
        }

        var load = ++_gridLoad;
        var appVersion = GetAppVersion();
        ViewerVersionBlock.Text = ServiceVersionText.ViewerLine(appVersion);

        if (_dataService is null)
        {
            ServersGrid.ItemsSource = null;
            ServiceVersionBlock.Text = string.Empty;
            return;
        }

        try
        {
            var rows = await _dataService.GetMonitoredServersAsync();

            /* #5655: the SERVICE's version, from the store, shown once above the grid (the grid used to repeat the VIEWER's own version
               on every row). Defensive like the reads below: if THIS read fails, the line shows "unavailable" and the list still loads.
               A missing table or row reads as unknown (older than 3.11) inside the reader. It sits after GetMonitoredServersAsync in
               the outer try, so when that read throws this line is never assigned: it stays as it was (blank on the first load) and the
               error box above is the message, not "unavailable". */
            string serviceVersion;
            try
            {
                serviceVersion = ServiceVersionText.ServiceLines(await _dataService.GetServiceVersionsAsync(), ViewerTimeHelper.CurrentDisplayMode);
            }
            catch (Exception ex)
            {
                ViewerLogger.Warn("ManageServersWindow", $"service version read failed: {ex.Message}");
                serviceVersion = "Service version: " + ServiceVersionText.Unavailable;
            }

            /* One collection-freshness read for the whole list — the same MAX(collection_time) per server the
               sidebar dots + Overview cards derive freshness from — so the grid shows when the Darling SERVICE
               last collected each server (the viewer never connects to a monitored server). Null when the read
               failed: the column then says so (#13516). */
            Dictionary<int, DateTime>? freshness;
            try
            {
                freshness = await _dataService.GetServerFreshnessAsync();
            }
            catch (Exception ex)
            {
                ViewerLogger.Warn("ManageServersWindow", $"collection-freshness read failed: {ex.Message}");
                freshness = null;
            }

            /* #3967: the registry's first-connect instants, so a server whose whole history retention has
               dropped reads "None retained" rather than "Never" — the registration rule the sidebar dot and the
               Overview card apply. Null when the read failed: a row with no time then cannot say which of the two it is. */
            Dictionary<int, DarlingServer>? registered;
            try
            {
                registered = (await _dataService.GetServersAsync()).ToDictionary(s => s.ServerId);
            }
            catch (Exception ex)
            {
                ViewerLogger.Warn("ManageServersWindow", $"registry read failed: {ex.Message}");
                registered = null;
            }

            /* Every server's own clock, read once for the list (#4766): each row's "Last Collected" converts on ITS
               server's clock, not on the clock of whichever server tab was active last. Defensive like the reads
               above: a failure leaves every row on the viewer machine's offset, the same as a server whose clock
               has not been collected. */
            IReadOnlyDictionary<int, ServerClock> clocks;
            try
            {
                clocks = await _dataService.GetServerClocksAsync(null, CancellationToken.None);
            }
            catch (Exception ex)
            {
                ViewerLogger.Warn("ManageServersWindow", $"server clock read failed: {ex.Message}");
                clocks = new Dictionary<int, ServerClock>();
            }

            /* The flag is filed under the server's id (#4768); the host is what earlier versions filed it under. */
            var items = BuildItems(rows, freshness, registered, clocks, row => _serverStore.IsFavorite(row.ServerId, row.Host), DateTime.UtcNow);

            /* #13606: a reload that began later owns the list. */
            if (load != _gridLoad)
            {
                return;
            }

            ServiceVersionBlock.Text = serviceVersion;
            /* Preserve the selected row across the reload (after Edit/Delete/Enable), matching the sidebar. */
            var previouslySelected = (ServersGrid.SelectedItem as ManagedServerListItem)?.Row.ServerId;
            ServersGrid.ItemsSource = items;
            if (previouslySelected is int prev)
            {
                ServersGrid.SelectedItem = items.Find(i => i.Row.ServerId == prev);
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ManageServersWindow", "Failed to read the configured servers", ex);
            if (load != _gridLoad)
            {
                return;
            }

            MessageBox.Show($"Could not read the configured servers: {ex.Message}",
                "Manage Servers", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /// <summary>The grid's rows. A null <paramref name="freshness"/> or <paramref name="registered"/> is a read that failed.</summary>
    internal static List<ManagedServerListItem> BuildItems(
        IReadOnlyList<MonitoredServerRow> rows, IReadOnlyDictionary<int, DateTime>? freshness, IReadOnlyDictionary<int, DarlingServer>? registered,
        IReadOnlyDictionary<int, ServerClock> clocks, Func<MonitoredServerRow, bool> isFavorite, DateTime nowUtc)
    {
        var items = new List<ManagedServerListItem>(rows.Count);
        foreach (var row in rows)
        {
            var lastCollected = freshness is not null && freshness.TryGetValue(row.ServerId, out var t) ? t : (DateTime?)null;
            var server = registered is not null && registered.TryGetValue(row.ServerId, out var r) ? r : null;
            items.Add(new ManagedServerListItem(row, isFavorite(row))
            {
                LastCollectedUtc = lastCollected,
                LastCollectedUnread = freshness is null || registered is null,
                Clock = ViewerTimeHelper.ClockForServerOrMachine(clocks, row.ServerId, TimeZoneInfo.Local, nowUtc),
                HistoryAgedOut = lastCollected is null && ServerSummaryItem.HistoryAgedOut(server?.RegisteredAt, nowUtc),
                Registry = server,
            });
        }

        return items;
    }

    private static string GetAppVersion()
    {
        var raw = Assembly.GetExecutingAssembly()
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? Assembly.GetExecutingAssembly().GetName().Version?.ToString()
            ?? "0.0.0";

        var plusIndex = raw.IndexOf('+');
        var trimmed = plusIndex >= 0 ? raw[..plusIndex] : raw;
        return Version.TryParse(trimmed, out var v)
            ? new Version(v.Major, v.Minor, v.Build).ToString()
            : trimmed;
    }

    private async void AddButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null)
        {
            return;
        }

        var dialog = new AddServerDialog(_dataService, _serverStore, _profileStore) { Owner = this };
        if (dialog.ShowDialog() == true)
        {
            ServersChanged = true;
            await RefreshGridAsync();
        }
    }

    private void EditButton_Click(object sender, RoutedEventArgs e) => EditSelected();

    /* A double-click on a column header, the scrollbar or the empty area is not a row (#7210). */
    private void ServersGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource))
        {
            EditSelected();
        }
    }

    private async void EditSelected()
    {
        if (_dataService is null || ServersGrid.SelectedItem is not ManagedServerListItem selected)
        {
            return;
        }

        /* The Manage Servers LIST read no longer carries encrypted_password (#1416: a read-only viewer seat
           lost SELECT on it, so MonitoredServersSelectSql omits the column). Editing needs the DPAPI blob to
           keep the password when the user doesn't retype it, so reload the full row by id here — the edit-load
           read (MonitoredServerByIdSql) DOES select the secret, which an admin-role seat can read. On a
           read-only seat this read 42501s and the edit is aborted with a message (a read-only seat can't save
           anyway). */
        MonitoredServerRow? row;
        try
        {
            row = await _dataService.GetMonitoredServerAsync(selected.Row.ServerId);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ManageServersWindow", "Failed to load the server for editing", ex);
            MessageBox.Show($"Could not load the server for editing: {ex.Message}",
                "Edit Server", MessageBoxButton.OK, MessageBoxImage.Error);
            return;
        }

        if (this.IsGone())
        {
            return;
        }

        /* #12951: removed since the list was drawn. Opening the listed copy would let Save add it again. */
        if (row is null)
        {
            await RefreshGridAsync();
            MessageBox.Show(this, "That server was removed since the list was drawn.", "Edit Server",
                MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        var dialog = new AddServerDialog(_dataService, _serverStore, _profileStore, row, selected.IsFavorite) { Owner = this };
        if (dialog.ShowDialog() == true)
        {
            ServersChanged = true;
            await RefreshGridAsync();
        }
    }

    private void EditMenuItem_Click(object sender, RoutedEventArgs e) => EditSelected();

    private void DeleteMenuItem_Click(object sender, RoutedEventArgs e) => DeleteButton_Click(sender, e);

    private async void ToggleEnabledMenuItem_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || ServersGrid.SelectedItem is not ManagedServerListItem selected)
        {
            return;
        }

        var newState = !selected.Row.IsEnabled;
        try
        {
            await _dataService.SetMonitoredServerEnabledAsync(selected.Row.ServerId, newState);
            ServersChanged = true;
            await RefreshGridAsync();
        }
        catch (ViewerReadOnlyException ex)
        {
            MessageBox.Show(ex.Message, "Manage Servers", MessageBoxButton.OK, MessageBoxImage.Information);
        }
        catch (ViewerSchemaSkewException ex)
        {
            MessageBox.Show(ex.Message, "Store out of date", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ManageServersWindow", "Failed to toggle collection", ex);
            MessageBox.Show($"Could not change collection state: {ex.Message}",
                "Manage Servers", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private void CredentialProfiles_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new ManageCredentialProfilesDialog(_profileStore) { Owner = this };
        dialog.ShowDialog();
        if (dialog.ProfilesChanged)
        {
            /* Server rows may reference a profile; refresh to reflect reassignments. */
            _ = RefreshGridAsync();
        }
    }

    private async void ExcludedDatabases_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || ServersGrid.SelectedItem is not ManagedServerListItem selected)
        {
            return;
        }

        var dialog = new ExcludedDatabasesDialog(_dataService, selected.Row, selected.DisplayNameWithIntent) { Owner = this };
        if (dialog.ShowDialog() == true && dialog.ExclusionsModified)
        {
            ServersChanged = true;
            await RefreshGridAsync();
        }
    }

    private async void XeSessionDatabases_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || ServersGrid.SelectedItem is not ManagedServerListItem selected)
        {
            return;
        }

        var dialog = new ExcludedDatabasesDialog(_dataService, selected.Row, selected.DisplayNameWithIntent, xeSessionsMode: true) { Owner = this };
        if (dialog.ShowDialog() == true && dialog.ExclusionsModified)
        {
            ServersChanged = true;
            await RefreshGridAsync();
        }
    }

    private async void DeleteButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || ServersGrid.SelectedItem is not ManagedServerListItem selected)
        {
            return;
        }

        var result = MessageBox.Show(
            $"Delete server '{selected.DisplayNameWithIntent}'?\n\n" +
            "This removes the server definition from the store, so the Darling service stops collecting it on " +
            "its next reload. Already-collected history is kept. The settings saved for this server are deleted, and adding it " +
            "again does not bring them back: tags, collector schedules, alert threshold overrides, identity capacity " +
            "exclusions, saved PerfCast data and access grants.",
            "Delete Server",
            MessageBoxButton.YesNo,
            MessageBoxImage.Warning);

        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        try
        {
            await _dataService.DeleteMonitoredServerAsync(selected.Row.ServerId);
            /* Drop the viewer-local favorite pin too, so a removed server doesn't linger starred. */
            _serverStore.SetFavorite(selected.Row.ServerId, false, selected.Row.Host);
            ServersChanged = true;
            await RefreshGridAsync();
        }
        catch (ViewerReadOnlyException ex)
        {
            MessageBox.Show(ex.Message, "Delete Server", MessageBoxButton.OK, MessageBoxImage.Information);
        }
        catch (ViewerSchemaSkewException ex)
        {
            MessageBox.Show(ex.Message, "Store out of date", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ManageServersWindow", "Failed to delete server", ex);
            MessageBox.Show($"Could not delete the server: {ex.Message}",
                "Delete Server", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);
    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);
    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "servers", ViewerExportSettings.CsvSeparator);

    private void CloseButton_Click(object sender, RoutedEventArgs e) => Close();
}

/// <summary>
/// One grid row projecting a <see cref="MonitoredServerRow"/>. The property names match the grid's columns, and
/// <see cref="Row"/> drives the Edit/Delete/Enable/Excluded-Databases actions.
/// </summary>
public sealed class ManagedServerListItem
{
    public ManagedServerListItem(MonitoredServerRow row, bool isFavorite)
    {
        Row = row ?? throw new ArgumentNullException(nameof(row));
        IsFavorite = isFavorite;
    }

    public MonitoredServerRow Row { get; }

    public bool IsFavorite { get; }

    public string DisplayNameWithIntent => Row.ReadOnlyIntent ? $"{Row.Name} (Read-Only)" : Row.Name;

    public string ServerNameDisplay => Row.ReadOnlyIntent ? $"{Row.Host} (Read-Only)" : Row.Host;

    public string AuthenticationDisplay =>
        Row.IsPostgres ? "Username and password"
        : string.Equals(Row.Auth, ServerStoreCredential.Sql, StringComparison.OrdinalIgnoreCase) ? "SQL Server" : "Windows";

    /// <summary>What the collected registry says about this server (#12805), or null before its first connect.</summary>
    public DarlingServer? Registry { get; set; }

    /// <summary>The engine as the web page words it: the collected engine where there is one, else the configured one.</summary>
    public string EngineDisplay => Registry?.EngineDescription ?? (Row.IsPostgres ? "PostgreSQL" : "SQL Server");

    public string VersionDisplay => Registry?.VersionLabel ?? "";

    public string SameMachineDisplay => Registry is null ? "" : string.Join(", ", Registry.SameMachineAs);

    public string StatusDisplay => Row.IsEnabled ? "Enabled" : "Disabled";

    public decimal MonthlyCostUsd => Row.MonthlyCostUsd;

    /// <summary>The store's creation time (naive UTC), the sort key of the "Added" column; falls back to now for a row read without it.</summary>
    public DateTime CreatedAtUtc => Row.CreatedAt ?? DateTime.UtcNow;

    /// <summary>The "Added" cell (#7343): the registration time on this row's own clock, exactly as <see cref="LastCollectedDisplay"/>
    /// renders its time, so one row never mixes zones. Server mode shows this server's hour, UTC mode UTC, Local mode this
    /// machine's wall time. None of them carries a label.</summary>
    public string CreatedDisplay =>
        ViewerTimeHelper.FormatForDisplay(
            CreatedAtUtc, ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, Clock ?? ViewerTimeHelper.ActiveServerClock),
            "yyyy-MM-dd HH:mm");

    /// <summary>The store's naive-UTC newest collection time for this server (MAX(collection_time) across all
    /// collectors), set once before binding; null when the Darling service has not collected this server yet.</summary>
    public DateTime? LastCollectedUtc { get; set; }

    /// <summary>This row's own server's clock (its time zone where one is known, else its UTC offset; the viewer
    /// machine's offset while none is collected), set once before binding (#4766). Every row of the list
    /// converts on its own clock, so in Server mode each shows its own server's hour and not the active server
    /// tab's. Null (a row built without one) falls back to the active server's clock.</summary>
    public ServerClock? Clock { get; set; }

    /// <summary>True when there is no collection to show because retention has dropped all of it (#3967): the
    /// server registered before the collection log's horizon and nothing newer is left. Set once before
    /// binding.</summary>
    public bool HistoryAgedOut { get; set; }

    /// <summary>True when a read behind the "Last Collected" cell failed, so a missing time says nothing about collection (#13516).</summary>
    public bool LastCollectedUnread { get; set; }

    /// <summary>The "Last Collected" cell in the viewer's timestamp-display mode, formatted on this row's own
    /// <see cref="Clock"/> (adds the UTC offset in the repeated autumn hour, #4766). "None retained" when retention
    /// dropped all of it, "Never" when the service has not collected this server, "Could not be read" when the read failed. It reflects service activity, not a
    /// viewer connection.</summary>
    public string LastCollectedDisplay =>
        LastCollectedUtc is { } utc
            ? ViewerTimeHelper.FormatForDisplay(
                utc, ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, Clock ?? ViewerTimeHelper.ActiveServerClock),
                "yyyy-MM-dd HH:mm")
        : LastCollectedUnread ? "Could not be read"
        : HistoryAgedOut ? "None retained"
        : "Never";
}
