/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab
{
    /// <summary>
    /// The disabled-trace banner: where the switch is, then where the session lives
    /// (<see cref="LongQueryCompletionsCollector.SessionScopeSentence"/>). On Azure SQL Database the session is per monitored
    /// database, so the banner must not say it is on the server.
    /// </summary>
    internal static string LongQueriesDisabledText(bool isAzureSqlDatabase) =>
        "The long-query completion trace is OFF for this server. It is opt-in because a completion trace adds overhead "
        + "on busy servers. Turn it on in Settings → Collector Schedules → Edit (Default or per-server), then tick "
        + "the 'long_query_completions' Enabled box. "
        + LongQueryCompletionsCollector.SessionScopeSentence(isAzureSqlDatabase);

    /// <summary>
    /// The instant the Long Queries grid's "Showing since" notice compares (#4989): the completion's <c>event_time</c>, the XE
    /// <c>@timestamp</c>, which is UTC, not the time a run stored the row. A completion without an event time falls back to its
    /// collection time, also UTC. Unlike the Default Trace grid (<see cref="LocalDataService.QueryWindowRelationTimeIsServerLocal"/>),
    /// it needs no conversion.
    /// </summary>
    internal static DateTime LongQueryRowTimeUtc(LongQueryCompletionRow row) => row.EventTime ?? row.CollectionTime;

    /// <summary>
    /// Tab 20, Long Queries (#1496): completed long-running queries plus attentions (cancels, timeouts) from the opt-in XE session.
    /// The collector is default OFF, so a banner points at the Enabled box (Settings, Collector Schedules, Edit) while it is
    /// disabled. The enabled state is read live each refresh.
    ///
    /// <para>The grid reads only the newest <see cref="LocalDataService.LongQueryGridCap"/> completions, so its "Showing since"
    /// notice goes through the cap-aware step (#4989). A read that hit the cap is worded from its oldest completion, with no slack.
    /// A read under the cap keeps the coverage notice unless a shown completion has an earlier event time: a first run stores
    /// completions up to <see cref="CollectorContext.EventFallbackWindow"/> older than itself, shown at their event time
    /// (<see cref="LongQueryRowTimeUtc"/>), so the notice names the oldest shown (<see cref="EarlierOfFloorAndRowShown"/>), as the
    /// viewer's event grids do.</para>
    /// </summary>
    /// <summary>#7416: the grid leaves the monitor's own statements out until the box is ticked (on an idle server every long
    /// completion is the monitor's). A change reads the data again, unless the control has not loaded.</summary>
    private async void LongQueriesIncludeMonitorCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        await RefreshAllDataAsync(Helpers.LoadStarter.Refresh);
    }

    /// <summary>#7573: whether the Active Queries grid includes the monitor's own statements (off by default, the same switch as Long Query
    /// Completions). Read on the UI thread, before a read is handed to a worker.</summary>
    private bool ActiveQueriesIncludeMonitor => ActiveQueriesIncludeMonitorCheckBox.IsChecked == true;

    private async void ActiveQueriesIncludeMonitorCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        await RefreshAllDataAsync(Helpers.LoadStarter.Refresh);
    }

    private async Task RefreshLongQueriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        LongQueriesDisabledWarning.Text = LongQueriesDisabledText(_isAzureSqlDatabase);
        var traceEnabled = _isLongQueryTraceEnabled();
        LongQueriesDisabledWarning.Visibility = traceEnabled
            ? Visibility.Collapsed
            : Visibility.Visible;
        /* The banner above the grid says the trace is off and where its switch is, so the grid's own empty text does not say it
           again (#8307): with the trace on or off it reads as the grid of a trace with nothing in the window. */
        EmptyState.SetText(LongQueryCompletionsGrid, LongQueriesEmptyText.Text(traceEnabled: true));

        var includeMonitor = LongQueriesIncludeMonitorCheckBox.IsChecked == true;
        try
        {
            var task = Task.Run(() => SafeQueryAsync(() =>
                QueryTagGrid.ReadAsync(_dataService, _serverId, _queryTagChoice, tags => _dataService.GetRecentLongQueryCompletionsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter, tags: tags, includeMonitor: includeMonitor))));
            await task;
            _longQueryFilterMgr!.UpdateData(task.Result);

            /* View-only DESCENDING-by-duration sort — never flips the reader's chronological ORDER BY. */
            SetDefaultSortIfNone(LongQueryCompletionsGrid, "DurationMicroseconds", ListSortDirection.Descending);
            var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
            await RefreshCappedGridBannerAsync(QueryWindowRelation.LongQueryCompletions, LongQueriesWindowTruncatedBanner, windowStart, windowEnd, task.Result, LocalDataService.LongQueryGridCap, LongQueryRowTimeUtc);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshLongQueriesAsync failed: {ex.Message}");
        }
    }
}
