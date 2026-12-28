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
        "The long-query completion trace is off for this server because it adds load on busy servers. "
        + "Turn it on in Settings → Collector Schedules → Edit (Default or per-server), then tick "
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
    /// Long Queries tab (#1496): completions and attentions from the opt-in XE session. The collector is off by default, so a banner
    /// shows while it is disabled, read live each refresh.
    /// <para>The grid reads only the newest <see cref="LocalDataService.LongQueryGridCap"/> completions, so "Showing since" is cap-aware
    /// (#4989): a capped read is worded from its oldest completion, with no slack. An uncapped read keeps the coverage notice unless a
    /// shown completion has an earlier event time (a first run stores completions up to
    /// <see cref="CollectorContext.EventFallbackWindow"/> older), then it names the oldest shown (<see cref="EarlierOfFloorAndRowShown"/>), as the viewer's event grids do.</para>
    /// </summary>
    /// <summary>#7416: the monitor's own statements stay hidden until the box is ticked (on an idle server they are every long completion).
    /// A change rereads, unless the control has not loaded.</summary>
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

    /* The failure that stands on the grid, until a read answers. */
    private string? _longQueriesReadFailure;

    /// <summary>A failed read is no quiet period (#13508), and leaves no rows of an earlier read (#13806).</summary>
    private void ShowLongQueriesReadFailed(string failure)
    {
        BeginEmptyLoad(LongQueryCompletionsGrid);
        _longQueriesReadFailure = failure;
        _longQueryFilterMgr!.UpdateData([]);
        LongQueriesWindowTruncatedBanner.Text = "";
        LongQueriesWindowTruncatedBanner.Visibility = Visibility.Collapsed;
        EmptyState.SetText(LongQueryCompletionsGrid, failure);
        EmptyState.Show(LongQueryCompletionsGrid, isEmpty: true);
    }

    private async Task<string?> RefreshLongQueriesAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        EmptyState.SetShortened(LongQueriesDisabledWarning, LongQueriesDisabledText(_isAzureSqlDatabase), null);
        var traceEnabled = _isLongQueryTraceEnabled();
        LongQueriesDisabledWarning.Visibility = traceEnabled
            ? Visibility.Collapsed
            : Visibility.Visible;
        /* The banner says the trace is off and where its switch is, so an empty grid shows no second message then (#8307, #12805). */
        var ownText = traceEnabled ? LongQueriesEmptyText.Text(traceEnabled: true) : "";
        if (_longQueriesReadFailure is null) EmptyState.SetText(LongQueryCompletionsGrid, ownText);

        var includeMonitor = LongQueriesIncludeMonitorCheckBox.IsChecked == true;
        try
        {
            var failed = new TabReadFailures();
            var task = Task.Run(() => SafeQueryAsync(() =>
                QueryTagGrid.ReadAsync(_dataService, _serverId, _queryTagChoice, tags => _dataService.GetRecentLongQueryCompletionsAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter, tags: tags, includeMonitor: includeMonitor)), failed.Of("long query completions")));
            await task;
            if (task.Result is null)
            {
                ShowLongQueriesReadFailed(failed.Text("long query completions"));
                return failed.First;
            }

            if (_longQueriesReadFailure is not null)
            {
                _longQueriesReadFailure = null;
                EmptyState.SetText(LongQueryCompletionsGrid, ownText);
            }

            _longQueryFilterMgr!.UpdateData(task.Result);

            /* View-only DESCENDING-by-duration sort — never flips the reader's chronological ORDER BY. */
            SetDefaultSortIfNone(LongQueryCompletionsGrid, "DurationMicroseconds", ListSortDirection.Descending);
            var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
            Task<PerformanceMonitor.Common.WatchVerdict?> BannerAsync() =>
                RefreshCappedGridBannerAsync(QueryWindowRelation.LongQueryCompletions, LongQueriesWindowTruncatedBanner, windowStart, windowEnd, task.Result, LocalDataService.LongQueryGridCap, LongQueryRowTimeUtc);
            /* With the trace off the banner speaks and the grid stays silent. */
            if (traceEnabled)
                await ShowEmptyGridWatchedAsync(LongQueryCompletionsGrid, LongQueriesWindowTruncatedBanner, "long_query_completions", task.Result.Count, LongQueriesEmptyText.Text(traceEnabled: true), BannerAsync, (windowStart, windowEnd),
                    () => LossSentenceAsync("long_query_completions", LongQueriesEmptyText.Text(traceEnabled: true), windowStart, windowEnd));
            else
                await BannerAsync();
            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            LongQueriesWindowTruncatedBanner.Visibility = Visibility.Collapsed; // it can describe an earlier range
            return LogReadFailure("the watched range of the long queries", ex);
        }
    }
}
