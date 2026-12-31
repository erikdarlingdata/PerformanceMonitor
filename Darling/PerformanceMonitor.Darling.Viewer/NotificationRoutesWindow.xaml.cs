/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The notification-routes manager (#3598), <see cref="MuteRulesWindow"/>'s shape over
/// <c>config.config_notification_routes</c>. Each write is awaited and the list reloads from the store. The V131 trigger
/// bumps <c>config_version</c> on every write and the service re-reads the routes on its next sweep.
/// </summary>
public partial class NotificationRoutesWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly ObservableCollection<NotificationRouteRow> _routes = new();

    /// <summary>The servers and tags the scope picker offers and the Status column checks against (#5750); null when they
    /// could not be read, which the Status column says and the picker survives (All servers, plus the route's own scope).</summary>
    private ViewerRouteScopeInputs? _scopeInputs;

    /// <summary>False on the read-only <c>viewer</c> role — bound by the Enabled checkbox's <c>IsEnabled</c>.
    /// Set once at construction (the connection's role does not change while the window is open).</summary>
    public bool RoutesAreEditable { get; }

    public NotificationRoutesWindow(ViewerDataService dataService)
    {
        InitializeComponent();
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        RoutesAreEditable = !dataService.IsReadOnly;

        if (dataService.IsReadOnly)
        {
            ActionButtonsPanel.Visibility = Visibility.Collapsed;
            ReadOnlyBanner.Text = "Read-only connection. Routes can't be changed and URLs are hidden. " + ViewerReadOnlyException.HowToConnectAsAdmin;
            ReadOnlyBanner.Visibility = Visibility.Visible;
        }

        RoutesGrid.ItemsSource = _routes;
        Closed += (_, _) => _reloads.Close();
        Loaded += async (_, _) => await LoadRoutesAsync();
    }

    private readonly PerformanceMonitor.Ui.ReloadOrder _reloads = new();

    private async System.Threading.Tasks.Task LoadRoutesAsync()
    {
        if (_reloads.Closed)
        {
            return;
        }

        var load = _reloads.Begin();
        try
        {
            var routes = await _dataService.GetNotificationRoutesAsync();

            /* Orphan status uses the shared expander on the same three inputs dispatch uses, read through the viewer's own
               connection (the viewer cannot call the service's loader). A failed read leaves them null: scoped routes then read
               "Not active", never "OK". */
            string? scopeReadError = null;
            ViewerRouteScopeInputs? scopeInputs = null;
            try
            {
                scopeInputs = await _dataService.GetNotificationRouteScopeInputsAsync();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                scopeReadError = ex.Message;
            }

            ViewerNotificationRouteScope.Annotate(routes, scopeInputs);

            /* A failed read leaves the use null, which reads "use unknown". */
            try
            {
                var use = await _dataService.GetNotificationRouteAgentUseAsync();
                foreach (var route in routes)
                {
                    route.AgentUse = use.TryGetValue(route.RouteId, out var counts) ? counts : (0, 0);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
            }

            /* #13606: a reload that began later owns the list. */
            if (!_reloads.IsNewest(load))
            {
                return;
            }

            _scopeInputs = scopeInputs;
            _routes.Clear();
            foreach (var route in routes.OrderByDescending(r => r.RouteId))
            {
                _routes.Add(route);
            }

            NoRoutesMessage.Visibility = _routes.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            if (scopeReadError is not null)
            {
                ShowError("Could not read the servers and tags", new InvalidOperationException(scopeReadError));
            }
        }
        catch (Exception ex)
        {
            if (_reloads.IsNewest(load))
            {
                ShowError("Could not read notification routes", ex);
            }
        }
        finally
        {
            _reloads.End(load);
        }
    }

    private async void AddRoute_Click(object sender, RoutedEventArgs e)
    {
        var nobodyCanApprove = await NobodyCanApproveAsync();
        if (this.IsGone())
        {
            return;
        }

        var dialog = new NotificationRouteEditDialog(_scopeInputs, null, null, _routes) { Owner = this, NobodyCanApprove = nobodyCanApprove };
        dialog.Save = () => SaveRouteAsync(dialog, null);
        if (dialog.ShowDialog() == true)
        {
            await LoadRoutesAsync();
        }
    }

    /// <summary>
    /// Saves a route with its webhook destinations sealed (#5366). The key is asked for only when a destination was typed; a
    /// route that keeps its saved values needs none. A key notice is shown once. Answers null when it saved, else the refusal.
    /// </summary>
    private async Task<string?> SaveRouteAsync(NotificationRouteEditDialog dialog, NotificationRouteRow? stored)
    {
        var route = dialog.Route;
        var parent = await _dataService.GetNotificationAsync() ?? NotificationRow.Defaults();
        ViewerPasswordSealer? sealer = null;
        string? refusal = null;
        if (ViewerWebhookSealing.NeedsKey(route, stored))
        {
            var key = await ViewerPasswordKey.GetSealKeyAsync(_dataService, dialog);
            sealer = key.Sealer;
            refusal = key.Refusal;
            if (key.Notice is { } notice)
            {
                MessageBox.Show(dialog, notice, "Notification Routes", MessageBoxButton.OK, MessageBoxImage.Information);
            }
        }

        try
        {
            await _dataService.SaveNotificationRouteSealedAsync(route, stored, parent, sealer, refusal, Environment.UserName, default);
            return null;
        }
        catch (ViewerPasswordRefusedException ex)
        {
            return ex.Message;
        }
    }

    /// <summary>#7109: whether nobody can approve an action, for the editor's sentence. A read that fails shows no sentence.</summary>
    private async System.Threading.Tasks.Task<bool> NobodyCanApproveAsync()
    {
        try
        {
            return await _dataService.NobodyCanApproveAnywhereAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    private async void EditRoute_Click(object sender, RoutedEventArgs e)
    {
        if (RoutesGrid.SelectedItem is not NotificationRouteRow selected)
        {
            return;
        }

        var nobodyCanApprove = await NobodyCanApproveAsync();
        if (this.IsGone())
        {
            return;
        }

        var dialog = new NotificationRouteEditDialog(_scopeInputs, selected, _dataService, _routes) { Owner = this, NobodyCanApprove = nobodyCanApprove };
        dialog.Save = () => SaveRouteAsync(dialog, selected);
        if (dialog.ShowDialog() == true)
        {
            await LoadRoutesAsync();
        }
    }

    private async void ToggleRoute_Click(object sender, RoutedEventArgs e)
    {
        if (RoutesGrid.SelectedItem is not NotificationRouteRow selected)
        {
            return;
        }

        try
        {
            await _dataService.SetNotificationRouteEnabledAsync(selected.RouteId, !selected.Enabled, Environment.UserName);
            await LoadRoutesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not toggle the route", ex);
        }
    }

    private async void DeleteRoute_Click(object sender, RoutedEventArgs e)
    {
        if (RoutesGrid.SelectedItem is not NotificationRouteRow selected)
        {
            return;
        }

        var result = MessageBox.Show(
            $"Delete this route?\n\n{selected.MetricMatch} ({selected.ScopeDisplay}) → {selected.ChannelsDisplay}\n\nAlerts it matched will fall back to the next most specific route, if any, then to the Notifications channels.",
            "Confirm Delete", MessageBoxButton.YesNo, MessageBoxImage.Question);
        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        try
        {
            await _dataService.DeleteNotificationRouteAsync(selected.RouteId, Environment.UserName);
            await LoadRoutesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not delete the route", ex);
        }
    }

    private async void EnabledCheckBox_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not CheckBox cb || cb.DataContext is not NotificationRouteRow route)
        {
            return;
        }

        var mark = _reloads.Mark();
        try
        {
            await _dataService.SetNotificationRouteEnabledAsync(route.RouteId, cb.IsChecked == true, Environment.UserName);
            /* #13606: a reload beside the save can hold the state before it. */
            if (_reloads.RanBeside(mark))
            {
                await LoadRoutesAsync();
            }
        }
        catch (Exception ex)
        {
            /* The two-way binding already wrote the attempted value; reload from the store (unchanged by
               the failed write) to restore the grid to the truth. */
            ShowError("Could not change the enabled state", ex);
            await LoadRoutesAsync();
        }
    }

    /* A double-click on a column header, the scrollbar or the empty area is not a row (#7210). */
    private void RoutesGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource))
        {
            EditRoute_Click(sender, e);
        }
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();

    private void ShowError(string what, Exception ex) =>
        MessageBox.Show($"{what}: {ex.Message}", "Notification Routes", MessageBoxButton.OK, MessageBoxImage.Warning);
}
