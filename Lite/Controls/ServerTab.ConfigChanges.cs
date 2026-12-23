/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The Configuration Changes tab (Lite port of the Darling viewer's): server-config, database-config and trace-flag drift over the
/// window, diffed from append-only snapshots by <c>ConfigChangeDiff</c>. Only the active sub-tab loads (RefreshVisibleTabAsync
/// case 19), and switching reloads via MainTabControl_SelectionChanged. Config is captured on connect and restart, so a change
/// needs two captures to bracket it, else the grid shows a no-data hint.
/// </summary>
public partial class ServerTab : UserControl
{
    /* Configuration Changes sub-tab order (matches the XAML TabItem order). */
    private const int ConfigChangesServerSubTabIndex = 0;
    private const int ConfigChangesDatabaseSubTabIndex = 1;
    private const int ConfigChangesTraceFlagSubTabIndex = 2;

    /// <summary>
    /// Tab 19 — Configuration Changes. Loads the ACTIVE sub-tab only (Server Config / Database Config / Trace
    /// Flag changes), mirroring the System Events tab's visible-only load.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshConfigChangesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            switch (ConfigChangesSubTabControl.SelectedIndex)
            {
                case ConfigChangesDatabaseSubTabIndex:
                    await LoadDatabaseConfigChangesAsync(hoursBack, fromDate, toDate);
                    break;
                case ConfigChangesTraceFlagSubTabIndex:
                    await LoadTraceFlagChangesAsync(hoursBack, fromDate, toDate);
                    break;
                case ConfigChangesServerSubTabIndex:
                default:
                    await LoadServerConfigChangesAsync(hoursBack, fromDate, toDate);
                    break;
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshConfigChangesAsync failed: {ex.Message}");
        }
    }

    private async System.Threading.Tasks.Task LoadServerConfigChangesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetServerConfigChangesAsync(_serverId, hoursBack, fromDate, toDate));
        _serverConfigChangesFilterMgr!.UpdateData(data);
        ShowEngineGap(ServerConfigChangesNoDataMessage, "server_config", data.Count, keepsOwnEmptyText: true);
        ServerConfigChangesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "change") : "";
        await ShowEmptyPanelWatchedAsync(ServerConfigChangesNoDataMessage, ServerConfigChangesWindowTruncatedBanner,
            () => RefreshStoredWindowBannerAsync(QueryWindowRelation.ServerConfig, ServerConfigChangesWindowTruncatedBanner, hoursBack, fromDate, toDate, data.Count));
    }

    private async System.Threading.Tasks.Task LoadDatabaseConfigChangesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetDatabaseConfigChangesAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
        _databaseConfigChangesFilterMgr!.UpdateData(data);
        SetSkipNote(DatabaseConfigChangesNoDataMessage, skip: null);
        DatabaseConfigChangesNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        DatabaseConfigChangesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "change") : "";
        await ShowEmptyPanelWatchedAsync(DatabaseConfigChangesNoDataMessage, DatabaseConfigChangesWindowTruncatedBanner,
            () => RefreshStoredWindowBannerAsync(QueryWindowRelation.DatabaseConfig, DatabaseConfigChangesWindowTruncatedBanner, hoursBack, fromDate, toDate, data.Count));
    }

    private async System.Threading.Tasks.Task LoadTraceFlagChangesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetTraceFlagChangesAsync(_serverId, hoursBack, fromDate, toDate));
        _traceFlagChangesFilterMgr!.UpdateData(data);
        ShowEngineGap(TraceFlagChangesNoDataMessage, "trace_flags", data.Count, keepsOwnEmptyText: true);
        TraceFlagChangesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "change") : "";
        await ShowEmptyPanelWatchedAsync(TraceFlagChangesNoDataMessage, TraceFlagChangesWindowTruncatedBanner,
            () => RefreshStoredWindowBannerAsync(QueryWindowRelation.TraceFlags, TraceFlagChangesWindowTruncatedBanner, hoursBack, fromDate, toDate, data.Count));
    }

    /// <summary>The per-sub-tab Refresh button reloads the active Configuration Changes sub-tab over the
    /// toolbar's current window (mirrors the other tabs' toolbar-driven refresh). It skips RefreshVisibleTabAsync, so it
    /// learns the engine edition and the collector history itself before the loader words its empty state.</summary>
    private async void ConfigChangesRefresh_Click(object sender, RoutedEventArgs e)
    {
        var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

        await RefreshEngineEditionAsync();
        await RefreshCollectorRunsAsync();
        await RefreshConfigChangesAsync(hoursBack, fromDate, toDate);
    }
}
