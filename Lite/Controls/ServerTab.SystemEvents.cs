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
    private async System.Threading.Tasks.Task<string?> RefreshSystemEventsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var subTab = SystemEventsSubTabControl.SelectedIndex;
        try
        {
            switch (subTab)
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
                    return await RefreshSystemHealthChartsAsync(hoursBack, fromDate, toDate);
            }

            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return FailSystemEvents(subTab, ex);
        }
    }

    private async System.Threading.Tasks.Task LoadSchedulerIssuesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await StripReadAsync("SchedulerIssues", fromDate, () => Task.Run(() => _dataService.GetSchedulerIssuesAsync(_serverId, hoursBack, fromDate, toDate)));
        _seSchedulerFilterMgr!.UpdateData(data);
        SchedulerIssuesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(SchedulerIssuesNoDataMessage, SchedulerIssuesWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadSevereErrorsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetSevereErrorsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
        _seSevereErrorFilterMgr!.UpdateData(data);
        SevereErrorsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(SevereErrorsNoDataMessage, SevereErrorsWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadMemoryConditionsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetMemoryConditionsAsync(_serverId, hoursBack, fromDate, toDate));
        _seMemoryConditionsFilterMgr!.UpdateData(data);
        MemoryConditionsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(MemoryConditionsNoDataMessage, MemoryConditionsWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadMemoryBrokerAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetMemoryBrokerAsync(_serverId, hoursBack, fromDate, toDate));
        _seMemoryBrokerFilterMgr!.UpdateData(data);
        MemoryBrokerCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(MemoryBrokerNoDataMessage, MemoryBrokerWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadMemoryNodeOomAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetMemoryNodeOomAsync(_serverId, hoursBack, fromDate, toDate));
        _seMemoryNodeOomFilterMgr!.UpdateData(data);
        MemoryNodeOomCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(MemoryNodeOomNoDataMessage, MemoryNodeOomWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadSignificantWaitsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetSignificantWaitsAsync(_serverId, hoursBack, fromDate, toDate));
        _seSignificantWaitsFilterMgr!.UpdateData(data);
        SignificantWaitsCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(SignificantWaitsNoDataMessage, SignificantWaitsWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadCpuTasksAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetCpuTasksAsync(_serverId, hoursBack, fromDate, toDate));
        _seCpuTasksFilterMgr!.UpdateData(data);
        CpuTasksCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(CpuTasksNoDataMessage, CpuTasksWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadIoIssuesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetIoIssuesAsync(_serverId, hoursBack, fromDate, toDate));
        _seIoIssuesFilterMgr!.UpdateData(data);
        IoIssuesCountIndicator.Text = data.Count > 0 ? CountText.Plural(data.Count, "event") : "";
        await ShowEventPanelAsync(IoIssuesNoDataMessage, IoIssuesWindowTruncatedBanner, QueryWindowRelation.SystemHealthEvents, "system_health_events", data.Count, hoursBack, fromDate, toDate);
    }

    private async System.Threading.Tasks.Task LoadSystemHealthEntriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var data = await Task.Run(() => _dataService.GetSystemHealthAsync(_serverId, hoursBack, fromDate, toDate));
        var rows = SystemHealthEntryRow.NewestFirst(data, SystemEventRowFormat.Local);
        ShowSystemHealthEntries(rows);
        await ShowPanelNoteAsync(SystemHealthEntriesNoDataMessage, SystemHealthEntriesWindowTruncatedBanner,
            () => RefreshStoredWindowBannerAsync(QueryWindowRelation.SystemHealthEvents, SystemHealthEntriesWindowTruncatedBanner, hoursBack, fromDate, toDate, rows.Count),
            EventLoss(SystemHealthEntriesNoDataMessage, "system_health_events", LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate)));
    }

    internal const string SystemHealthEntriesEmptyText = "No system_health entries in this window.";
    internal const string SystemHealthEntriesFailedText = "The system_health entries could not be read.";

    internal void ShowSystemHealthEntries(List<SystemHealthEntryRow> rows)
    {
        _seEntriesFilterMgr!.UpdateData(rows);
        PerformanceMonitor.Ui.EmptyState.SetMessage(SystemHealthEntriesNoDataMessage, SystemHealthEntriesEmptyText);
        ShowEventEmptyState(SystemHealthEntriesNoDataMessage, rows.Count, "system_health_events");
        SystemHealthEntriesCountIndicator.Text = rows.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(rows.Count, "entry", "entries") : "";
    }

    internal void ShowSystemHealthEntriesReadFailed(string failure = SystemHealthEntriesFailedText)
    {
        _seEntriesFilterMgr!.UpdateData(new List<SystemHealthEntryRow>());
        PerformanceMonitor.Ui.EmptyState.SetMessage(SystemHealthEntriesNoDataMessage, failure);
        SystemHealthEntriesNoDataMessage.Visibility = Visibility.Visible;
        SystemHealthEntriesCountIndicator.Text = "";
    }

    private async System.Threading.Tasks.Task LoadDefaultTraceEventsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var page = await Task.Run(() => _dataService.GetNewestDefaultTraceEventsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter));
        var data = page.Rows;
        _seDefaultTraceFilterMgr!.UpdateData(data);
        DefaultTraceCountIndicator.Text = DefaultTraceCountText.For(data.Count, page.Cuts);
        DefaultTraceCountIndicator.ToolTip = DefaultTraceCountText.ToolTip(page.Cuts, t => ServerTimeHelper.FormatServerTime(t));
        await ShowEventPanelAsync(DefaultTraceNoDataMessage, DefaultTraceWindowTruncatedBanner, QueryWindowRelation.DefaultTraceEvents, "default_trace_events", data.Count, hoursBack, fromDate, toDate);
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
    private System.Threading.Tasks.Task<PerformanceMonitor.Common.WatchVerdict?> RefreshStoredWindowBannerAsync(QueryWindowRelation relation, TextBlock banner, int hoursBack, DateTime? fromDate, DateTime? toDate, int rowCount = 1)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return RefreshWindowTruncatedBannerAsync(relation, banner, startUtc, endUtc, overRows: rowCount > 0);
    }

    /// <summary>
    /// An event grid's empty state (#12948), hidden until all its reads are in: the engine gap, then a skipped run, then how much of the
    /// range was watched, then a cut-off ring buffer (#14230), then the grid's own text.
    /// </summary>
    private async System.Threading.Tasks.Task ShowEventPanelAsync(
        TextBlock message, TextBlock banner, QueryWindowRelation relation, string collectorName, int rowCount, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        message.Visibility = Visibility.Collapsed;
        var range = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        await ShowSkipNoteAsync(message, collectorName, rowCount, range);
        ShowEventEmptyState(message, rowCount, collectorName);
        await ShowPanelNoteAsync(message, banner, () => RefreshStoredWindowBannerAsync(relation, banner, hoursBack, fromDate, toDate, rowCount),
            EventLoss(message, collectorName, range));
    }

    /// <summary>The loss read of an event grid, or null for a collector that logs no cut-off ring buffer. It takes the grid's own text
    /// now, before the judge blanks the element.</summary>
    private Func<System.Threading.Tasks.Task<string?>>? EventLoss(TextBlock message, string collectorName, (DateTime StartUtc, DateTime EndUtc) range)
    {
        if (collectorName != "system_health_events")
            return null;

        var ownText = message.Tag as string ?? message.Text;
        return () => LossSentenceAsync(collectorName, ownText, range.StartUtc, range.EndUtc);
    }

    /// <summary>An event grid's text for no rows. Where its collector does not run on this engine it says that.</summary>
    private void ShowEventEmptyState(TextBlock message, int rowCount, string collectorName)
    {
        if (EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, collectorName, awsRdsKind: AwsRdsKind.None) is { } gap)
            PerformanceMonitor.Ui.EmptyState.SetMessage(message, gap);
        message.Visibility = rowCount == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// #12900: a grid with no rows whose collector's latest run was a named skip says that in place of its all-clear. The
    /// engine sentence wins, and a failed read leaves the grid's own text.
    /// </summary>
    private async System.Threading.Tasks.Task ShowSkipNoteAsync(
        TextBlock message, string collectorName, int rowCount, (DateTime StartUtc, DateTime EndUtc) range)
    {
        if (EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, collectorName, awsRdsKind: AwsRdsKind.None) is not null)
            return;

        string? skip = null;
        if (rowCount == 0)
        {
            try
            {
                skip = await System.Threading.Tasks.Task.Run(() => SkippedRunNoteAsync(_dataService, _serverId, _server.DisplayName, collectorName, range));
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                AppLogger.Info("ServerTab", $"[{_server.DisplayName}] {collectorName} outcome read failed: {ex.Message}");
            }
        }

        SetSkipNote(message, skip);
    }

    /// <summary>The sentence for a collector whose latest run was a named skip, or null when it was not. Over a past <paramref name="range"/>
    /// that is the newest run inside it (#13447).</summary>
    internal static async System.Threading.Tasks.Task<string?> SkippedRunNoteAsync(
        LocalDataService data, int serverId, string serverName, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range = null)
    {
        var (status, errorMessage, observedUtc) = await data.GetLatestCollectorOutcomeAsync(serverId, collectorName, range);
        return CollectorRuntimePrecondition.IsNamedSkip(status)
            ? CollectorRuntimePrecondition.CollectionOutcomeReaderMessage(
                serverName, collectorName, status, errorMessage, observedUtc, pastRange: PerformanceMonitor.Common.WatchedRange.IsPast(range))
            : null;
    }

    private void SetSkipNote(TextBlock message, string? skip)
    {
        if (message.Tag is not string ownText)
            message.Tag = ownText = message.Text;

        PerformanceMonitor.Ui.EmptyState.SetMessage(message, skip ?? NothingNote ?? ownText);
    }

    /// <summary>The per-sub-tab Refresh button reloads the active System Events sub-tab over the toolbar's
    /// current window. It goes through the refresh coordinator, so an older refresh cannot end after it (#13502).</summary>
    private async void SystemEventsRefresh_Click(object sender, RoutedEventArgs e) => await RefreshVisibleTabOnlyAsync();
}
