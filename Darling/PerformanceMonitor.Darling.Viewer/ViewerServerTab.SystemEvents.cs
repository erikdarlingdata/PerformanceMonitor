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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The System Events inner tab (system_health parity). Two chart sub-tabs (Corruption Events, Contention Events)
/// plot every snapshot of one sp_server_diagnostics SYSTEM feed (<see cref="ViewerServerTab.SystemHealthCharts"/>).
/// The other sub-tabs are grids that parse raw event_xml on read: <see cref="ViewerDataService"/> fetches it,
/// <c>SystemHealthParser</c> shreds it and <c>SystemEventSignificance</c> keeps the sp_HealthParser-significant rows.
/// Timestamps render through <see cref="ViewerTimeHelper.ForDisplay"/> from the event's naive-UTC XE @timestamp.
/// </summary>
public partial class ViewerServerTab
{
    /* System Events sub-tab order (matches the XAML TabItem order). Corruption + Contention lead — the
       two SYSTEM-component counter-chart tabs, mirroring the Dashboard's System Events order (its
       Corruption Events tab is the default). Both read the one SYSTEM-component feed and select their own
       columns, so they share a single load (LoadSystemHealthChartsAsync). The rest keep Darling's existing
       relative order. */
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

    private DataGridFilterManager<SchedulerIssueRow>? _seSchedulerFilterMgr;
    private DataGridFilterManager<SevereErrorRow>? _seSevereErrorFilterMgr;
    private DataGridFilterManager<MemoryConditionsRow>? _seMemoryConditionsFilterMgr;
    private DataGridFilterManager<MemoryBrokerRow>? _seMemoryBrokerFilterMgr;
    private DataGridFilterManager<MemoryNodeOomRow>? _seMemoryNodeOomFilterMgr;
    private DataGridFilterManager<SignificantWaitRow>? _seSignificantWaitsFilterMgr;
    private DataGridFilterManager<CpuTasksRow>? _seCpuTasksFilterMgr;
    private DataGridFilterManager<IoIssuesRow>? _seIoIssuesFilterMgr;
    private DataGridFilterManager<DefaultTraceEventRow>? _seDefaultTraceFilterMgr;
    private DataGridFilterManager<SystemHealthEntryRow>? _seEntriesFilterMgr;

    /// <summary>
    /// Registers the eight System Events grids' column-filter managers into <c>_filterManagers</c>
    /// (<c>ViewerServerTab.Filters.cs</c>). The two chart sub-tabs have no grid and register none.
    /// </summary>
    private void InitializeSystemEventsTab()
    {
        _seSchedulerFilterMgr = new DataGridFilterManager<SchedulerIssueRow>(SchedulerIssuesGrid);
        _seSevereErrorFilterMgr = new DataGridFilterManager<SevereErrorRow>(SevereErrorsGrid);
        _seMemoryConditionsFilterMgr = new DataGridFilterManager<MemoryConditionsRow>(MemoryConditionsGrid);
        _seMemoryBrokerFilterMgr = new DataGridFilterManager<MemoryBrokerRow>(MemoryBrokerGrid);
        _seMemoryNodeOomFilterMgr = new DataGridFilterManager<MemoryNodeOomRow>(MemoryNodeOomGrid);
        _seSignificantWaitsFilterMgr = new DataGridFilterManager<SignificantWaitRow>(SignificantWaitsGrid);
        _seCpuTasksFilterMgr = new DataGridFilterManager<CpuTasksRow>(CpuTasksGrid);
        _seIoIssuesFilterMgr = new DataGridFilterManager<IoIssuesRow>(IoIssuesGrid);
        _seDefaultTraceFilterMgr = new DataGridFilterManager<DefaultTraceEventRow>(DefaultTraceGrid);

        _filterManagers[SchedulerIssuesGrid] = _seSchedulerFilterMgr;
        _filterManagers[SevereErrorsGrid] = _seSevereErrorFilterMgr;
        _filterManagers[MemoryConditionsGrid] = _seMemoryConditionsFilterMgr;
        _filterManagers[MemoryBrokerGrid] = _seMemoryBrokerFilterMgr;
        _filterManagers[MemoryNodeOomGrid] = _seMemoryNodeOomFilterMgr;
        _filterManagers[SignificantWaitsGrid] = _seSignificantWaitsFilterMgr;
        _filterManagers[CpuTasksGrid] = _seCpuTasksFilterMgr;
        _filterManagers[IoIssuesGrid] = _seIoIssuesFilterMgr;
        _filterManagers[DefaultTraceGrid] = _seDefaultTraceFilterMgr;
        _seEntriesFilterMgr = new DataGridFilterManager<SystemHealthEntryRow>(SystemHealthEntriesGrid);
        _filterManagers[SystemHealthEntriesGrid] = _seEntriesFilterMgr;
    }

    /// <summary>
    /// A sub-tab switch reloads through <see cref="RefreshActiveInnerTabAsync"/>. Ignores build-time and bubbled child
    /// selections (<see cref="FrameworkElement.IsLoaded"/> and the sub-TabControl's own selection).
    /// </summary>
    private async void SystemEventsSubTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!ReferenceEquals(e.OriginalSource, SystemEventsSubTabControl) || !IsLoaded)
        {
            return;
        }

        await RefreshAfterSubTabPickAsync();
    }

    /// <summary>
    /// Loads the System Events tab's ACTIVE sub-tab only (Lite's visible-only rule). The shell's
    /// <see cref="LoadInnerTabAsync"/> owns the try/catch that surfaces failures on the status bar.
    /// </summary>
    private async Task LoadSystemEventsAsync(ViewerLoadTimer? timer = null)
    {
        switch (SystemEventsSubTabControl.SelectedIndex)
        {
            case SystemEventsSchedulerIssuesSubTabIndex:
                await LoadSchedulerIssuesAsync(timer);
                break;
            case SystemEventsSevereErrorsSubTabIndex:
                await LoadSevereErrorsAsync(timer);
                break;
            case SystemEventsMemoryConditionsSubTabIndex:
                await LoadMemoryConditionsAsync(timer);
                break;
            case SystemEventsMemoryBrokerSubTabIndex:
                await LoadMemoryBrokerAsync(timer);
                break;
            case SystemEventsMemoryNodeOomSubTabIndex:
                await LoadMemoryNodeOomAsync(timer);
                break;
            case SystemEventsSignificantWaitsSubTabIndex:
                await LoadSignificantWaitsAsync(timer);
                break;
            case SystemEventsCpuTasksSubTabIndex:
                await LoadCpuTasksAsync(timer);
                break;
            case SystemEventsIoIssuesSubTabIndex:
                await LoadIoIssuesAsync(timer);
                break;
            case SystemEventsEntriesSubTabIndex:
                await LoadSystemHealthEntriesAsync(timer);
                break;
            case SystemEventsDefaultTraceSubTabIndex:
                await LoadDefaultTraceEventsAsync(timer);
                break;
            // Corruption Events (0) and Contention Events (1) share the one SYSTEM-component feed, so both
            // render from a single load — mirroring the Dashboard's case 0/case 1 → RefreshSystemHealthAsync.
            // This is also the default, so the first-shown sub-tab (Corruption Events) loads on activation.
            case SystemEventsCorruptionSubTabIndex:
            case SystemEventsContentionSubTabIndex:
            default:
                /* #4966: the two chart sub-tabs plot a time axis that already shows the empty span, so they take the grids' banner down. */
                SystemEventsTruncationBanner.Visibility = Visibility.Collapsed;
                await LoadSystemHealthChartsAsync(timer);
                break;
        }
    }

    /// <summary>#13502: a test answers the Scheduler Issues read by hand through this. Null in the app.</summary>
    internal Func<Task<List<SchedulerIssueRow>>>? SchedulerIssuesReadOverride { get; set; }

    private async Task LoadSchedulerIssuesAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Scheduler Issues read", SchedulerIssuesReadOverride?.Invoke() ?? _dataService.GetSchedulerIssuesAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "Scheduler Issues grid build", () => _seSchedulerFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(SchedulerIssuesNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        SchedulerIssuesCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadSevereErrorsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Severe Errors read", _dataService.GetSevereErrorsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "Severe Errors grid build", () => _seSevereErrorFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(SevereErrorsNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        SevereErrorsCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadMemoryConditionsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Memory Conditions read", _dataService.GetMemoryConditionsAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "Memory Conditions grid build", () => _seMemoryConditionsFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(MemoryConditionsNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        MemoryConditionsCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadMemoryBrokerAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Memory Broker read", _dataService.GetMemoryBrokerAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "Memory Broker grid build", () => _seMemoryBrokerFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(MemoryBrokerNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        MemoryBrokerCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadMemoryNodeOomAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Memory Node OOM read", _dataService.GetMemoryNodeOomAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "Memory Node OOM grid build", () => _seMemoryNodeOomFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(MemoryNodeOomNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        MemoryNodeOomCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadSignificantWaitsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Significant Waits read", _dataService.GetSignificantWaitsAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "Significant Waits grid build", () => _seSignificantWaitsFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(SignificantWaitsNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        SignificantWaitsCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadCpuTasksAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "CPU Tasks read", _dataService.GetCpuTasksAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "CPU Tasks grid build", () => _seCpuTasksFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(CpuTasksNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        CpuTasksCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadIoIssuesAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "I/O Issues read", _dataService.GetIoIssuesAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        var data = dataReadTask.Result;
        ClientStep(timer, "I/O Issues grid build", () => _seIoIssuesFilterMgr!.UpdateData(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(IoIssuesNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
        IoIssuesCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "event") : "";
    }

    private async Task LoadSystemHealthEntriesAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "System Events data start read", _dataService.GetSystemHealthEventsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "system_health Entries read", _dataService.GetSystemHealthAsync(_server.ServerId, startUtc, endUtc));
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "System Events");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowSystemHealthEntriesReadFailed();
            throw;
        }

        var data = SystemHealthEntryRow.NewestFirst(dataReadTask.Result, SystemEventRowFormat.Local);
        ClientStep(timer, "system_health Entries grid build", () => ShowSystemHealthEntries(data));
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "System Events", startUtc, data.Select(r => r.EventTime));
        await ShowEmptyRangeAsync(SystemHealthEntriesNoDataMessage, "system_health_events", data.Count, startUtc, endUtc);
    }

    internal const string SystemHealthEntriesEmptyText = "No system_health entries in this window.";
    internal const string SystemHealthEntriesFailedText = "The system_health entries could not be read.";

    internal void ShowSystemHealthEntries(List<SystemHealthEntryRow> rows)
    {
        _seEntriesFilterMgr!.UpdateData(rows);
        /* An empty grid keeps the sentence it has until ShowEmptyRangeAsync words it anew. Only a failed read's sentence goes at once. */
        _ownNoDataText[SystemHealthEntriesNoDataMessage] = SystemHealthEntriesEmptyText;
        if (rows.Count > 0 || SystemHealthEntriesNoDataMessage.Text == SystemHealthEntriesFailedText)
        {
            SystemHealthEntriesNoDataMessage.Visibility = Visibility.Collapsed;
        }

        SystemHealthEntriesCountIndicator.Text = rows.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(rows.Count, "entry", "entries") : "";
    }

    internal void ShowSystemHealthEntriesReadFailed()
    {
        _seEntriesFilterMgr!.UpdateData(new List<SystemHealthEntryRow>());
        PerformanceMonitor.Ui.EmptyState.SetMessage(SystemHealthEntriesNoDataMessage, SystemHealthEntriesFailedText);
        SystemHealthEntriesNoDataMessage.Visibility = Visibility.Visible;
        SystemHealthEntriesCountIndicator.Text = "";
    }

    private async Task LoadDefaultTraceEventsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var dataStartTask = Timed(timer, "Default Trace data start read", _dataService.GetDefaultTraceDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "Default Trace read", _dataService.GetDefaultTraceEventsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Default Trace");
        var page = dataReadTask.Result;
        var data = page.Rows;
        ClientStep(timer, "Default Trace grid build", () => _seDefaultTraceFilterMgr!.UpdateData(data));
        /* A cut kind's oldest event is in the store though not in the grid, so the data starts there. */
        await ShowEventDataStartAsync(SystemEventsTruncationBanner, dataStartTask, "Default Trace", startUtc,
            data.Select(r => r.EventTimeUtc).Concat(page.Cuts.Select(c => (DateTime?)c.FirstUtc)));
        await ShowEmptyRangeAsync(DefaultTraceNoDataMessage, "default_trace_events", data.Count, startUtc, endUtc);
        DefaultTraceCountIndicator.Text = PerformanceMonitor.Common.DefaultTraceCountText.For(data.Count, page.Cuts);
        DefaultTraceCountIndicator.ToolTip = PerformanceMonitor.Common.DefaultTraceCountText.ToolTip(
            page.Cuts, t => ViewerTimeHelper.FormatForDisplay(t, "yyyy-MM-dd HH:mm:ss"));
    }

    /// <summary>
    /// The Default Trace grid's note where default_trace_events cannot run (Azure SQL Database has no default trace),
    /// the same sentence the PostgreSQL panels' <see cref="PanelNote"/> and the MCP <c>not_collected</c> answer give.
    /// Null elsewhere.
    /// </summary>
    internal static string? DefaultTraceGapNote(string serverName, int engineEdition, string? engineKind) =>
        CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, "default_trace_events", awsRdsKind: AwsRdsKind.None);

    /// <summary>
    /// The note the system_health sub-tabs (eight grids, two charts) show where system_health_events cannot run
    /// (an Azure SQL Database). Null elsewhere.
    /// </summary>
    internal static string? SystemHealthGapNote(string serverName, int engineEdition, string? engineKind) =>
        CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, "system_health_events", awsRdsKind: AwsRdsKind.None);

    /// <summary>
    /// The per-sub-tab Refresh button reloads the active System Events sub-tab through <see cref="RefreshActiveInnerTabAsync"/>,
    /// so an older refresh cannot end after it (#13502).
    /// </summary>
    private async void SystemEventsRefresh_Click(object sender, RoutedEventArgs e)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await RefreshActiveInnerTabAsync();
        }
        catch (Exception ex)
        {
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: System Events", null, clock.ElapsedMilliseconds, ex, hasRange: true));
        }
    }
}
