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
/// Identity Capacity (#6875): one server's identity columns above 10 percent used, time until each runs out, and each
/// database's scan state. Read only, the Viewer twin of the web's panels (<see cref="ViewerDataService.ReadIdentityCapacityAsync"/>,
/// <see cref="ViewerIdentityCapacityText"/>). A server with no scan shows the read's own sentence. Failures surface via <see cref="StatusChanged"/>.
/// </summary>
public partial class IdentityCapacityTab : UserControl
{
    private ViewerDataService? _dataService;
    private readonly ScopedLoadGenerations _loads = new();
    private bool _binding;

    /// <summary>The server whose figures are on screen (#13501).</summary>
    internal PerformanceMonitor.Ui.ShownServer Shown { get; } = new();

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    public IdentityCapacityTab()
    {
        InitializeComponent();
    }

    /// <summary>Wires the data service.</summary>
    public void Initialize(ViewerDataService dataService) => _dataService = dataService;

    /// <summary>Reloads the server list and the picked server's capacity (the shell calls this when the tab becomes visible).</summary>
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

            await LoadCapacityAsync();
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Identity Capacity", timer, ex));
        }
    }

    private async Task LoadCapacityAsync()
    {
        if (_dataService == null || ServerComboBox.SelectedItem is not DarlingServer server)
        {
            Show(null);
            return;
        }

        var gen = _loads.Claim(nameof(LoadCapacityAsync));
        var timer = new ViewerLoadTimer();
        try
        {
            var read = await ViewerServerTab.Timed(timer, "identity capacity read", _dataService.ReadIdentityCapacityAsync(server, DateTime.UtcNow));
            if (_loads.Superseded(nameof(LoadCapacityAsync), gen)) return;

            Show(read);
            Shown.Read(server.ServerId);
            LastRefreshedIndicator.Text = "Last refreshed " + ViewerTimeHelper.RefreshedStamp();
            StatusChanged?.Invoke($"identity capacity: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(LoadCapacityAsync), gen)) return;

            ShowFailedRead(server);

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Identity Capacity", timer, ex));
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

    internal void Show(ViewerIdentityCapacityRead? read)
    {
        if (read is null)
        {
            StatusLine.Text = "";
            ColumnsDataGrid.ItemsSource = new List<ViewerIdentityColumnRow>();
            ScanDataGrid.ItemsSource = new List<ViewerIdentityScanRow>();
            ColumnsEmptyMessage.Visibility = ScanEmptyMessage.Visibility = Visibility.Collapsed;
            return;
        }

        PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, "", null); // takes the last read's tooltip off
        StatusLine.Text = ViewerIdentityCapacityText.StatusLine(read);
        if ((read.ShortMessage ?? read.Message) is { } brief)
        {
            PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, brief, read.ShortMessage is null ? null : read.Message);
        }
        var columns = ViewerIdentityCapacityText.ColumnRows(read);
        var scans = ViewerIdentityCapacityText.ScanRows(read);
        ColumnsDataGrid.ItemsSource = columns;
        ScanDataGrid.ItemsSource = scans;
        PerformanceMonitor.Ui.EmptyState.SetMessage(ColumnsEmptyMessage, ViewerIdentityCapacityText.ColumnsEmptyText(read));
        PerformanceMonitor.Ui.EmptyState.SetMessage(ScanEmptyMessage, ViewerIdentityCapacityText.ScanEmptyText(read));
        ColumnsEmptyMessage.Visibility = columns.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        ScanEmptyMessage.Visibility = scans.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private async void ServerComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_binding) return;

        await LoadCapacityAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await RefreshAsync();
}
