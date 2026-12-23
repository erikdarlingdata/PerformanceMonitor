/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The System Events tab (system_health parity). The grids parse event_xml from v_system_health_events on read and keep the
/// sp_HealthParser-significant rows. Only the active sub-tab loads, and reads run off the UI thread.
/// </summary>
public partial class ServerTab : UserControl
{
    /* System Events sub-tab order (matches the XAML TabItem order — Corruption + Contention lead, the two
       SYSTEM-component counter-chart tabs sharing one feed, then the grid categories in Darling's order). */
    private const int SystemEventsCorruptionSubTabIndex = 0;
    private const int SystemEventsContentionSubTabIndex = 1;
    private const int SystemEventsSchedulerIssuesSubTabIndex = 2;
    private const int SystemEventsSevereErrorsSubTabIndex = 3;
    private const int SystemEventsMemoryConditionsSubTabIndex = 4;
    private const int SystemEventsMemoryBrokerSubTabIndex = 5;
    private const int SystemEventsMemoryNodeOomSubTabIndex = 6;
    private const int SystemEventsSignificantWaitsSubTabIndex = 7;
    private const int SystemEventsCpuTasksSubTabIndex = 8;
    private const int SystemEventsIoIssuesSubTabIndex = 9;
    private const int SystemEventsDefaultTraceSubTabIndex = 10;
    private const int SystemEventsEntriesSubTabIndex = 11;

    /// <summary>Tab 18, System Events. Loads the active sub-tab only. The two chart sub-tabs share one SYSTEM feed, so one load renders both.</summary>
    private async System.Threading.Tasks.Task RefreshSystemEventsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            switch (SystemEventsSubTabControl.SelectedIndex)
            {
                case SystemEventsSchedulerIssuesSubTabIndex:
                    await LoadSchedulerIssuesAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsSevereErrorsSubTabIndex:
                    await LoadSevereErrorsAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsMemoryConditionsSubTabIndex:
                    await LoadMemoryConditionsAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsMemoryBrokerSubTabIndex:
                    await LoadMemoryBrokerAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsMemoryNodeOomSubTabIndex:
                    await LoadMemoryNodeOomAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsSignificantWaitsSubTabIndex:
                    await LoadSignificantWaitsAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsCpuTasksSubTabIndex:
                    await LoadCpuTasksAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsIoIssuesSubTabIndex:
                    await LoadIoIssuesAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsEntriesSubTabIndex:
                    await LoadSystemHealthEntriesAsync(hoursBack, fromDate, toDate);
                    break;
                case SystemEventsDefaultTraceSubTabIndex:
                    await LoadDefaultTraceEventsAsync(hoursBack, fromDate, toDate);
                    break;
                // Corruption Events (0) and Contention Events (1) share the one SYSTEM feed, so both render
                // from a single load — this is also the default, so the first-shown sub-tab loads on activation.
                case SystemEventsCorruptionSubTabIndex:
                case SystemEventsContentionSubTabIndex:
                default:
                    await RefreshSystemHealthChartsAsync(hoursBack, fromDate, toDate);
                    break;
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshSystemEventsAsync failed: {ex.Message}");
        }
    }

    private async System.Threading.Tasks.Task LoadSchedulerIssuesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetSchedulerIssuesAsync(_serverId, hoursBack, fromDate, toDate));
        _seSchedulerFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(SchedulerIssuesNoDataMessage, data.Count);
        await ShowSkipNoteAsync(SchedulerIssuesNoDataMessage, "system_health_events", data.Count);
        SchedulerIssuesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, SchedulerIssuesWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadSevereErrorsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetSevereErrorsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
        _seSevereErrorFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(SevereErrorsNoDataMessage, data.Count);
        await ShowSkipNoteAsync(SevereErrorsNoDataMessage, "system_health_events", data.Count);
        SevereErrorsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, SevereErrorsWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadMemoryConditionsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetMemoryConditionsAsync(_serverId, hoursBack, fromDate, toDate));
        _seMemoryConditionsFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(MemoryConditionsNoDataMessage, data.Count);
        await ShowSkipNoteAsync(MemoryConditionsNoDataMessage, "system_health_events", data.Count);
        MemoryConditionsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, MemoryConditionsWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadMemoryBrokerAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetMemoryBrokerAsync(_serverId, hoursBack, fromDate, toDate));
        _seMemoryBrokerFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(MemoryBrokerNoDataMessage, data.Count);
        await ShowSkipNoteAsync(MemoryBrokerNoDataMessage, "system_health_events", data.Count);
        MemoryBrokerCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, MemoryBrokerWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadMemoryNodeOomAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetMemoryNodeOomAsync(_serverId, hoursBack, fromDate, toDate));
        _seMemoryNodeOomFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(MemoryNodeOomNoDataMessage, data.Count);
        await ShowSkipNoteAsync(MemoryNodeOomNoDataMessage, "system_health_events", data.Count);
        MemoryNodeOomCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, MemoryNodeOomWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadSignificantWaitsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetSignificantWaitsAsync(_serverId, hoursBack, fromDate, toDate));
        _seSignificantWaitsFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(SignificantWaitsNoDataMessage, data.Count);
        await ShowSkipNoteAsync(SignificantWaitsNoDataMessage, "system_health_events", data.Count);
        SignificantWaitsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, SignificantWaitsWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadCpuTasksAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetCpuTasksAsync(_serverId, hoursBack, fromDate, toDate));
        _seCpuTasksFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(CpuTasksNoDataMessage, data.Count);
        await ShowSkipNoteAsync(CpuTasksNoDataMessage, "system_health_events", data.Count);
        CpuTasksCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, CpuTasksWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadIoIssuesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetIoIssuesAsync(_serverId, hoursBack, fromDate, toDate));
        _seIoIssuesFilterMgr!.UpdateData(data);
        ShowSystemHealthEmptyState(IoIssuesNoDataMessage, data.Count);
        await ShowSkipNoteAsync(IoIssuesNoDataMessage, "system_health_events", data.Count);
        IoIssuesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, IoIssuesWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadSystemHealthEntriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var data = await Task.Run(() => _dataService.GetSystemHealthAsync(_serverId, hoursBack, fromDate, toDate));
            ShowSystemHealthEntries(SystemHealthEntryRow.NewestFirst(data));
        }
        catch (Exception) when (!ReadScope.IsCancelled)
        {
            ShowSystemHealthEntriesReadFailed();
            throw;
        }

        await RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, SystemHealthEntriesWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    internal const string SystemHealthEntriesEmptyText = "No system_health entries in this window.";
    internal const string SystemHealthEntriesFailedText = "The system_health entries could not be read.";

    internal void ShowSystemHealthEntries(List<SystemHealthEntryRow> rows)
    {
        _seEntriesFilterMgr!.UpdateData(rows);
        PerformanceMonitor.Ui.EmptyState.SetMessage(SystemHealthEntriesNoDataMessage, SystemHealthEntriesEmptyText);
        ShowSystemHealthEmptyState(SystemHealthEntriesNoDataMessage, rows.Count);
        SystemHealthEntriesCountIndicator.Text = rows.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(rows.Count, "entry", "entries") : "";
    }

    internal void ShowSystemHealthEntriesReadFailed()
    {
        _seEntriesFilterMgr!.UpdateData(new List<SystemHealthEntryRow>());
        PerformanceMonitor.Ui.EmptyState.SetMessage(SystemHealthEntriesNoDataMessage, SystemHealthEntriesFailedText);
        SystemHealthEntriesNoDataMessage.Visibility = Visibility.Visible;
        SystemHealthEntriesCountIndicator.Text = "";
    }

    private async System.Threading.Tasks.Task LoadDefaultTraceEventsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetDefaultTraceEventsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
        _seDefaultTraceFilterMgr!.UpdateData(data);
        if (DefaultTraceGapNote(_server.DisplayName, _isAzureSqlDatabase) is { } gap)
            PerformanceMonitor.Ui.EmptyState.SetMessage(DefaultTraceNoDataMessage, gap);
        DefaultTraceNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        await ShowSkipNoteAsync(DefaultTraceNoDataMessage, "default_trace_events", data.Count);
        DefaultTraceCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await RefreshStoredWindowBannerAsync(QueryWindowRelation.DefaultTraceEvents, DefaultTraceWindowTruncatedBanner, hoursBack, fromDate, toDate);
    }

    /// <summary>
    /// The note a grid shows when its collector cannot run on this engine: the MCP tools' <c>not_collected</c> sentence
    /// (<see cref="CollectorEngineCapability.NotCollectedMessage"/>). Null where it runs. A server that is not Azure SQL
    /// Database is described by <paramref name="engineEdition"/>, which makes no claim when unknown.
    /// <paramref name="awsRdsKind"/> (#6894): Agent collectors never run on Amazon RDS.
    /// <paramref name="sqlMajorVersion"/> (0 unknown) gives the version sentence on older engines (#9099), except on Azure SQL
    /// Database and Managed Instance, whose major 12 is not a product year (#9113).
    /// </summary>
    internal static string? EngineGapNote(
        string serverName, bool isAzureSqlDatabase, string collectorName, AwsRdsKind awsRdsKind, int sqlMajorVersion = 0,
        int engineEdition = CollectorEngineCapability.UnknownEngineEdition) =>
        CollectorEngineCapability.NotCollectedMessage(
            serverName,
            isAzureSqlDatabase ? CollectorEngineCapability.AzureSqlDatabaseEngineEdition : engineEdition,
            engineKind: null,
            collectorName,
            awsRdsKind,
            sqlMajorVersion: sqlMajorVersion);

    /// <summary>The Default Trace grid's note on an Azure SQL Database, which has no default trace; null anywhere else,
    /// where the grid keeps its "no events in this window" text.</summary>
    internal static string? DefaultTraceGapNote(string serverName, bool isAzureSqlDatabase) =>
        EngineGapNote(serverName, isAzureSqlDatabase, "default_trace_events", awsRdsKind: AwsRdsKind.None);

    /// <summary>The note every sub-tab the system_health session feeds shows on an Azure SQL Database, where the
    /// system_health_events collector does not run: the eight grids and the two chart sub-tabs. Null anywhere else,
    /// where each grid keeps its "no events in this window" text and the charts show.</summary>
    internal static string? SystemHealthGapNote(string serverName, bool isAzureSqlDatabase) =>
        EngineGapNote(serverName, isAzureSqlDatabase, "system_health_events", awsRdsKind: AwsRdsKind.None);

    /// <summary>
    /// #4966: the "Showing since" banner of a grid that reads stored rows over the toolbar's window (System Events, Default Trace
    /// and Config Changes grids, none capped). It probes the UTC window the grid's read took
    /// (<see cref="LocalDataService.GetQueriesTabWindowUtc"/>) through <see cref="RefreshWindowTruncatedBannerAsync"/>. Each
    /// surface calls it after its rows are bound, from the one method its read runs through.
    /// </summary>
    private System.Threading.Tasks.Task<PerformanceMonitor.Common.WatchVerdict?> RefreshStoredWindowBannerAsync(QueryWindowRelation relation, TextBlock banner, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshWindowTruncatedBannerAsync(relation, banner, startUtc, endUtc);
    }

    /// <summary>A system_health grid's empty state: shown when the window has no rows. On an Azure SQL Database it says
    /// that the collector does not run there, in place of the grid's "no events in this window" text.</summary>
    private void ShowSystemHealthEmptyState(TextBlock message, int rowCount)
    {
        if (SystemHealthGapNote(_server.DisplayName, _isAzureSqlDatabase) is { } gap)
            PerformanceMonitor.Ui.EmptyState.SetMessage(message, gap);
        message.Visibility = rowCount == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// #12900: a grid with no rows whose collector's latest run was a named skip says that in place of its all-clear. The
    /// engine sentence wins, and a failed read leaves the grid's own text.
    /// </summary>
    private async System.Threading.Tasks.Task ShowSkipNoteAsync(TextBlock message, string collectorName, int rowCount)
    {
        if (EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, collectorName, awsRdsKind: AwsRdsKind.None) is not null)
            return;

        string? skip = null;
        if (rowCount == 0)
        {
            try
            {
                skip = await System.Threading.Tasks.Task.Run(() => SkippedRunNoteAsync(_dataService, _serverId, _server.DisplayName, collectorName));
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                AppLogger.Info("ServerTab", $"[{_server.DisplayName}] {collectorName} outcome read failed: {ex.Message}");
            }
        }

        SetSkipNote(message, skip);
    }

    /// <summary>The sentence for a collector whose latest run was a named skip, or null when it was not.</summary>
    internal static async System.Threading.Tasks.Task<string?> SkippedRunNoteAsync(LocalDataService data, int serverId, string serverName, string collectorName)
    {
        var (status, errorMessage, observedUtc) = await data.GetLatestCollectorOutcomeAsync(serverId, collectorName);
        return CollectorRuntimePrecondition.IsNamedSkip(status)
            ? CollectorRuntimePrecondition.CollectionOutcomeReaderMessage(serverName, collectorName, status, errorMessage, observedUtc)
            : null;
    }

    /* The sub-tab's own Refresh button runs only its loader, so the nothing-collected note is put back here too. */
    private void SetSkipNote(TextBlock message, string? skip)
    {
        if (message.Tag is not string ownText)
            message.Tag = ownText = message.Text;

        PerformanceMonitor.Ui.EmptyState.SetMessage(message, skip ?? NothingNote ?? ownText);
    }

    /// <summary>The per-sub-tab Refresh button reloads the active System Events sub-tab over the toolbar's
    /// current window (mirrors the other tabs' toolbar-driven refresh). It skips RefreshVisibleTabAsync, so it learns the
    /// engine edition itself before the loader words its empty state.</summary>
    private async void SystemEventsRefresh_Click(object sender, RoutedEventArgs e)
    {
        var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

        await RefreshEngineEditionAsync();
        await RefreshSystemEventsAsync(hoursBack, fromDate, toDate);
    }
}
