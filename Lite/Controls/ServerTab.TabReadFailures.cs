/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>#13806: what the tabs from Perfmon to Long Queries show once a read of them has failed.</summary>
public partial class ServerTab : UserControl
{
    private const int PerfmonTabIndex = 9;
    private const int DailySummaryTabIndex = 12;

    /// <summary>The failed reads of one load, by what each reads. The reads end on worker threads.</summary>
    private sealed class TabReadFailures
    {
        private readonly ConcurrentQueue<(string What, Exception Error)> _all = new();

        /// <summary>Records the failure of the read of <paramref name="what"/>.</summary>
        internal Action<Exception> Of(string what) => ex => _all.Enqueue((what, ex));

        internal Exception? Error(string what)
        {
            foreach (var failure in _all)
            {
                if (failure.What == what) return failure.Error;
            }

            return null;
        }

        internal string Text(string what) => Error(what) is { } ex ? ReadFailedText(what, ex) : ReadFailedText(what);

        /// <summary>The first read that failed, worded for the status line, or null.</summary>
        internal string? First => _all.TryPeek(out var first) ? ReadFailedText(first.What, first.Error) : null;
    }

    /// <summary>The status line after a read that a pick started on <paramref name="tabIndex"/>. Another tab's line is left alone.</summary>
    private void SayPickOutcome(int tabIndex, string? failure)
    {
        if (MainTabControl.SelectedIndex != tabIndex) return;
        if (failure is null) ClearReadError();
        else ShowReadError(failure);
    }

    /// <summary><see cref="SayPickOutcome"/> for a sub-tab of Blocking. The line of another sub-tab is left alone.</summary>
    private void SayBlockingPick(int subTab, string? failure)
    {
        if (BlockingSubTabControl.SelectedIndex == subTab) SayPickOutcome(BlockingTabIndex, failure);
    }

    /// <summary><see cref="SayPickOutcome"/> for a sub-tab of Queries. The line of another sub-tab is left alone.</summary>
    private void SayQueriesPick(int subTab, string? failure)
    {
        if (QueriesSubTabControl.SelectedIndex == subTab) SayPickOutcome(QueriesTabIndex, failure);
    }

    /* The failure that stands on the Perfmon chart, for a load that a newer pick replaced. */
    private string? _perfmonReadFailure;

    private string FailPerfmonChart(string what, Exception ex)
    {
        _perfmonPickerGen++; // an older read still running draws nothing over the failure
        _perfmonHover?.Clear();
        _perfmonReadFailure = LogReadFailure(what, ex);
        ChartPanel.ShowUnwatched(PerfmonChart, _perfmonReadFailure);
        return _perfmonReadFailure;
    }

    /// <summary><see cref="ShowEmptyPanelWatchedAsync"/> for a panel whose rows are drawn: a failure costs only the note.</summary>
    private async Task ShowPanelNoteAsync(TextBlock message, TextBlock banner, Func<Task<WatchVerdict?>> judge, Func<Task<string?>>? loss = null)
    {
        try
        {
            await ShowEmptyPanelWatchedAsync(message, banner, judge, loss);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] The watched range read failed: {ex.Message}");
            banner.Visibility = Visibility.Collapsed;
        }
    }

    private string FailPanel(Action empty, TextBlock count, TextBlock message, TextBlock banner, string collectorName, string what, Exception ex)
    {
        var failure = LogReadFailure(what, ex);
        empty();
        count.Text = "";
        banner.Visibility = Visibility.Collapsed;
        ShowPanelReadFailed(message, collectorName, what, ex);
        return failure;
    }

    private string FailConfigChanges(int subTab, Exception ex) => subTab switch
    {
        ConfigChangesDatabaseSubTabIndex => FailPanel(() => _databaseConfigChangesFilterMgr!.UpdateData([]), DatabaseConfigChangesCountIndicator,
            DatabaseConfigChangesNoDataMessage, DatabaseConfigChangesWindowTruncatedBanner, "database_config", "database configuration changes", ex),
        ConfigChangesTraceFlagSubTabIndex => FailPanel(() => _traceFlagChangesFilterMgr!.UpdateData([]), TraceFlagChangesCountIndicator,
            TraceFlagChangesNoDataMessage, TraceFlagChangesWindowTruncatedBanner, "trace_flags", "trace flag changes", ex),
        _ => FailPanel(() => _serverConfigChangesFilterMgr!.UpdateData([]), ServerConfigChangesCountIndicator,
            ServerConfigChangesNoDataMessage, ServerConfigChangesWindowTruncatedBanner, "server_config", "server configuration changes", ex),
    };

    private string FailSystemEvents(int subTab, Exception ex)
    {
        const string health = "system_health_events";
        switch (subTab)
        {
            case SystemEventsSchedulerIssuesSubTabIndex:
                return FailPanel(() => _seSchedulerFilterMgr!.UpdateData([]), SchedulerIssuesCountIndicator, SchedulerIssuesNoDataMessage, SchedulerIssuesWindowTruncatedBanner, health, "scheduler issues", ex);
            case SystemEventsSevereErrorsSubTabIndex:
                return FailPanel(() => _seSevereErrorFilterMgr!.UpdateData([]), SevereErrorsCountIndicator, SevereErrorsNoDataMessage, SevereErrorsWindowTruncatedBanner, health, "severe errors", ex);
            case SystemEventsMemoryConditionsSubTabIndex:
                return FailPanel(() => _seMemoryConditionsFilterMgr!.UpdateData([]), MemoryConditionsCountIndicator, MemoryConditionsNoDataMessage, MemoryConditionsWindowTruncatedBanner, health, "memory conditions", ex);
            case SystemEventsMemoryBrokerSubTabIndex:
                return FailPanel(() => _seMemoryBrokerFilterMgr!.UpdateData([]), MemoryBrokerCountIndicator, MemoryBrokerNoDataMessage, MemoryBrokerWindowTruncatedBanner, health, "memory broker events", ex);
            case SystemEventsMemoryNodeOomSubTabIndex:
                return FailPanel(() => _seMemoryNodeOomFilterMgr!.UpdateData([]), MemoryNodeOomCountIndicator, MemoryNodeOomNoDataMessage, MemoryNodeOomWindowTruncatedBanner, health, "memory node events", ex);
            case SystemEventsSignificantWaitsSubTabIndex:
                return FailPanel(() => _seSignificantWaitsFilterMgr!.UpdateData([]), SignificantWaitsCountIndicator, SignificantWaitsNoDataMessage, SignificantWaitsWindowTruncatedBanner, health, "significant waits", ex);
            case SystemEventsCpuTasksSubTabIndex:
                return FailPanel(() => _seCpuTasksFilterMgr!.UpdateData([]), CpuTasksCountIndicator, CpuTasksNoDataMessage, CpuTasksWindowTruncatedBanner, health, "CPU task events", ex);
            case SystemEventsIoIssuesSubTabIndex:
                return FailPanel(() => _seIoIssuesFilterMgr!.UpdateData([]), IoIssuesCountIndicator, IoIssuesNoDataMessage, IoIssuesWindowTruncatedBanner, health, "I/O issues", ex);
            case SystemEventsDefaultTraceSubTabIndex:
                return FailPanel(() => _seDefaultTraceFilterMgr!.UpdateData([]), DefaultTraceCountIndicator, DefaultTraceNoDataMessage, DefaultTraceWindowTruncatedBanner, "default_trace_events", "default trace events", ex);
            case SystemEventsEntriesSubTabIndex:
                var entriesFailure = LogReadFailure("the system_health entries", ex);
                ShowSystemHealthEntriesReadFailed(entriesFailure);
                SystemHealthEntriesWindowTruncatedBanner.Visibility = Visibility.Collapsed;
                return entriesFailure;
            default:
                var chartsFailure = LogReadFailure("the Corruption and Contention Events charts", ex);
                ShowSystemHealthChartsNote(chartsFailure);
                return chartsFailure;
        }
    }
}
