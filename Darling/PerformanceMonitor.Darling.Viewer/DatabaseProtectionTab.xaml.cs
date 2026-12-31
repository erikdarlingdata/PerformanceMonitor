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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Database Protection (#6873): one server's last full backup, log backup and CHECKDB per database, read only. The read is
/// <see cref="ViewerDataService.ReadDatabaseProtectionAsync"/> and the words are <see cref="ViewerDatabaseProtectionText"/>.
/// A server with no capture shows the read's own sentence in place of the list. Load failures surface via <see cref="StatusChanged"/>.
/// </summary>
public partial class DatabaseProtectionTab : UserControl
{
    private ViewerDataService? _dataService;
    private readonly ScopedLoadGenerations _loads = new();
    private bool _binding;

    /// <summary>The server whose figures are on screen (#13501).</summary>
    internal PerformanceMonitor.Ui.ShownServer Shown { get; } = new();

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    public DatabaseProtectionTab()
    {
        InitializeComponent();
    }

    /// <summary>Wires the data service.</summary>
    public void Initialize(ViewerDataService dataService) => _dataService = dataService;

    /// <summary>Reloads the server list and the picked server's databases (the shell calls this when the tab becomes visible).</summary>
    public async Task RefreshAsync()
    {
        if (_dataService == null)
        {
            return;
        }

        var gen = _loads.Claim(nameof(RefreshAsync));
        var timer = new ViewerLoadTimer();
        try
        {
            var servers = await ViewerServerTab.Timed(timer, "server list read", _dataService.GetPickerServersAsync());
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            var pickedId = (ServerComboBox.SelectedItem as DarlingServer)?.ServerId;
            _binding = true;
            try
            {
                ServerComboBox.ItemsSource = servers;
                ServerComboBox.SelectedItem = servers.FirstOrDefault(s => s.ServerId == pickedId) ?? servers.FirstOrDefault();
            }
            finally
            {
                _binding = false;
            }

            await LoadAsync();
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Database Protection", timer, ex));
        }
    }

    private async Task LoadAsync()
    {
        if (_dataService == null || ServerComboBox.SelectedItem is not DarlingServer server)
        {
            Show(null);
            return;
        }

        var gen = _loads.Claim(nameof(LoadAsync));
        var timer = new ViewerLoadTimer();
        try
        {
            var read = await ViewerServerTab.Timed(timer, "database protection read", _dataService.ReadDatabaseProtectionAsync(server, DateTime.UtcNow));
            if (_loads.Superseded(nameof(LoadAsync), gen)) return;

            Show(read);
            Shown.Read(server.ServerId);
            LastRefreshedIndicator.Text = "Last refreshed " + ViewerTimeHelper.RefreshedStamp();
            StatusChanged?.Invoke($"database protection: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(LoadAsync), gen)) return;

            ShowFailedRead(server);

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Database Protection", timer, ex));
        }
    }

    /// <summary>Another server's figures are emptied, this server's own stay with a note.</summary>
    private void ShowFailedRead(DarlingServer server)
    {
        if (!Shown.MustEmpty(server.ServerId))
        {
            LastRefreshedIndicator.Text = PerformanceMonitor.Ui.ShownServer.WithKeptNote(LastRefreshedIndicator.Text);
            return;
        }

        Show(null);
        PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, PerformanceMonitor.Ui.ShownServer.EmptiedText, null);
        LastRefreshedIndicator.Text = "";
    }

    internal void Show(ViewerDatabaseProtectionRead? read)
    {
        if (read is null)
        {
            StatusLine.Text = "";
            ErrorLogLine.Text = "";
            ErrorLogLine.Visibility = Visibility.Collapsed;
            DatabasesDataGrid.ItemsSource = new List<ViewerDatabaseProtectionRow>();
            PlatformColumn.Visibility = Visibility.Collapsed;
            CheckDbOptionsColumn.Visibility = Visibility.Collapsed;
            EmptyMessage.Visibility = Visibility.Collapsed;
            return;
        }

        PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, "", null); // takes the last read's tooltip off
        StatusLine.Text = ViewerDatabaseProtectionText.StatusLine(read);
        if ((read.ShortMessage ?? read.Message) is { } brief)
        {
            PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, brief, read.ShortMessage is null ? null : read.Message);
        }
        var errorLogNote = read.HasCapture ? ViewerDatabaseProtectionText.ErrorLogNote(read) : null;
        ErrorLogLine.Text = errorLogNote is null ? "" : "Error log: " + errorLogNote;
        ErrorLogLine.Visibility = errorLogNote is null ? Visibility.Collapsed : Visibility.Visible;
        var rows = ViewerDatabaseProtectionText.Rows(read);
        DatabasesDataGrid.ItemsSource = rows;
        PlatformColumn.Visibility = ViewerDatabaseProtectionText.ShowsPlatformColumn(rows) ? Visibility.Visible : Visibility.Collapsed;
        CheckDbOptionsColumn.Visibility = rows.Any(r => r.CheckDbOptions.Length > 0) ? Visibility.Visible : Visibility.Collapsed;
        PerformanceMonitor.Ui.EmptyState.SetMessage(EmptyMessage, ViewerDatabaseProtectionText.EmptyText(read));
        EmptyMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private async void ServerComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_binding) return;

        await LoadAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await RefreshAsync();
}
