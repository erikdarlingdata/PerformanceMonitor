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
/// Agent Alerts (#6874): one server's SQL Server Agent alerts and the gaps in them, read only, the Viewer twin of the web's
/// Configuration tab panels. A server with no Agent alerts or whose collector is refused shows the read's own sentence in
/// place of the lists. Load failures surface on the host status bar via <see cref="StatusChanged"/>.
/// </summary>
public partial class AgentAlertsTab : UserControl
{
    private ViewerDataService? _dataService;
    private readonly ScopedLoadGenerations _loads = new();
    private bool _binding;

    /// <summary>The server whose figures are on screen (#13501).</summary>
    internal PerformanceMonitor.Ui.ShownServer Shown { get; } = new();

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    public AgentAlertsTab()
    {
        InitializeComponent();
    }

    /// <summary>Wires the data service.</summary>
    public void Initialize(ViewerDataService dataService) => _dataService = dataService;

    /// <summary>Reloads the server list and the picked server's alerts (the shell calls this when the tab becomes visible).</summary>
    public Task RefreshAsync() => RefreshAsync(null);

    /// <summary><see cref="RefreshAsync()"/> on a load clock the caller owns, so a test reads the phases the load booked (#8549). Null starts a clock that logs a slow load itself.</summary>
    internal async Task RefreshAsync(ViewerLoadTimer? loadTimer)
    {
        if (_dataService == null)
        {
            return;
        }

        var timer = loadTimer ?? new ViewerLoadTimer();
        var gen = _loads.Claim(nameof(RefreshAsync));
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

            await LoadAlertsAsync(timer);
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Agent Alerts", timer, ex));
        }
        finally
        {
            /* #8549: the tab wrote no SlowLoad line at all. A slow open now names the read or step that was slow. */
            if (loadTimer is null)
            {
                timer.FinishAndLog("Agent Alerts");
            }
        }
    }

    private async Task LoadAlertsAsync(ViewerLoadTimer? loadTimer = null)
    {
        if (_dataService == null || ServerComboBox.SelectedItem is not DarlingServer server)
        {
            Show(null);
            return;
        }

        var timer = loadTimer ?? new ViewerLoadTimer();
        var gen = _loads.Claim(nameof(LoadAlertsAsync));
        try
        {
            var read = await ViewerServerTab.Timed(timer, "agent alerts read", _dataService.ReadAgentAlertsAsync(server, DateTime.UtcNow));
            if (_loads.Superseded(nameof(LoadAlertsAsync), gen)) return;

            ViewerServerTab.ClientStep(timer, "alerts grid bind", () => Show(read));
            Shown.Read(server.ServerId);
            LastRefreshedIndicator.Text = "Last refreshed " + ViewerTimeHelper.RefreshedStamp();
            StatusChanged?.Invoke($"agent alerts: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(LoadAlertsAsync), gen)) return;

            ShowFailedRead(server);

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Agent Alerts", timer, ex));
        }
        finally
        {
            /* #8549: a load of its own (the server picker changed) logs its slow line here. The full refresh passes its clock and logs it once. */
            if (loadTimer is null)
            {
                timer.FinishAndLog("Agent Alerts");
            }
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

    internal void Show(ViewerAgentAlertsRead? read)
    {
        if (read is null)
        {
            StatusLine.Text = "";
            GapsDataGrid.ItemsSource = new List<ViewerAgentAlertGapRow>();
            AlertsDataGrid.ItemsSource = new List<ViewerAgentAlertRow>();
            GapsEmptyMessage.Visibility = AlertsEmptyMessage.Visibility = Visibility.Collapsed;
            return;
        }

        PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, "", null); // takes the last read's tooltip off
        StatusLine.Text = ViewerAgentAlertsText.StatusLine(read);
        if ((read.ShortMessage ?? read.Message) is { } brief)
        {
            PerformanceMonitor.Ui.EmptyState.SetShortened(StatusLine, brief, read.ShortMessage is null ? null : read.Message);
        }
        var gaps = ViewerAgentAlertsText.GapRows(read);
        var alerts = ViewerAgentAlertsText.AlertRows(read);
        GapsDataGrid.ItemsSource = gaps;
        GapWhichColumn.Visibility = gaps.Any(g => g.Which.Length > 0) ? Visibility.Visible : Visibility.Collapsed;
        AlertsDataGrid.ItemsSource = alerts;
        PerformanceMonitor.Ui.EmptyState.SetMessage(GapsEmptyMessage, ViewerAgentAlertsText.GapsEmptyText(read));
        PerformanceMonitor.Ui.EmptyState.SetMessage(AlertsEmptyMessage, ViewerAgentAlertsText.AlertsEmptyText(read));
        GapsEmptyMessage.Visibility = gaps.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        AlertsEmptyMessage.Visibility = alerts.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private async void ServerComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_binding) return;

        await LoadAlertsAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await RefreshAsync();
}
