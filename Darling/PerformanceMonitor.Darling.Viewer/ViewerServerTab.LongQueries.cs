/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab
{
    /// <summary>The newest load of a surface shows its answer or its failure, and an earlier one that ends later is dropped (#13606).</summary>
    private readonly PerformanceMonitor.Ui.ScopedLoadGenerations _loads = new();

    private const string LongQueriesWhat = "long query completions";

    /// <summary>
    /// The disabled-trace banner for a target of <paramref name="engineEdition"/>: where the switch is, then where the session
    /// lives (<see cref="LongQueryCompletionsCollector.SessionScopeSentence"/>). On Azure SQL Database the session is per
    /// monitored database, so the banner must not say it is on the server.
    /// </summary>
    internal static string LongQueriesDisabledText(int engineEdition) =>
        "The long-query completion trace is off for this server because it adds load on busy servers. "
        + "Turn it on in Settings → Collection Schedule → Edit Collector Schedules…, then tick "
        + "the 'long_query_completions' Enabled box. "
        + LongQueryCompletionsCollector.SessionScopeSentence(engineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition);

    /// <summary>
    /// The "trace is off" note's answer: true when the trace is on, false when it is off, null when the check failed.
    /// A failed check is logged (<paramref name="warn"/>, <see cref="ViewerLogger.Warn"/> by default) so the caller leaves the note as it was.
    /// </summary>
    internal static async Task<bool?> TraceEnabledOrNullAsync(Task<bool> check, Action<string, string>? warn = null)
    {
        try
        {
            return await check;
        }
        catch (Exception) when (ViewerReadScope.Current.IsCancellationRequested)
        {
            return null; // the reader picked another sub-tab: no failure to log
        }
        catch (Exception ex)
        {
            (warn ?? ViewerLogger.Warn)(
                "ViewerServerTab",
                $"Long Queries: the trace check failed, so the \"trace is off\" note is left as it was | {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>Sets the "trace is off" note and the empty grid text from the trace check (see <see cref="TraceEnabledOrNullAsync"/>); never throws. Returns the check's answer, null when it failed.</summary>
    private async Task<bool?> ApplyTraceNoteAsync(Task<bool> check)
    {
        var answer = await TraceEnabledOrNullAsync(check);
        if (answer is bool traceEnabled)
        {
            LongQueriesDisabledWarning.Visibility = traceEnabled ? Visibility.Collapsed : Visibility.Visible;
            /* The banner says the trace is off and where its switch is, so an empty grid shows no second message then (#8307, #12805). */
            PerformanceMonitor.Ui.EmptyState.SetText(LongQueryCompletionsGrid, traceEnabled ? PerformanceMonitor.Ui.LongQueriesEmptyText.Text(traceEnabled: true) : "");
        }

        return answer;
    }

    /// <summary>True while the "trace is off" line holds a failed read's sentence instead of its own.</summary>
    private bool _longQueriesFailureLine;

    /// <summary>The trace note after the grid's read failed: the grid keeps what it says about the failure (#13606).</summary>
    private async Task ApplyTraceNoteAfterFailureAsync(Task<bool> check, int gen)
    {
        var answer = await TraceEnabledOrNullAsync(check);
        if (_loads.Superseded(nameof(LoadLongQueriesAsync), gen))
        {
            return;
        }

        if (answer == false)
        {
            _longQueriesFailureLine = false;
            PerformanceMonitor.Ui.EmptyState.SetShortened(LongQueriesDisabledWarning, LongQueriesDisabledText(_server.EngineEdition), null);
            LongQueriesDisabledWarning.Visibility = Visibility.Visible;
        }
        else if (answer == true && !_longQueriesFailureLine)
        {
            LongQueriesDisabledWarning.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>#13606: a failed read is no quiet range. Rows of an earlier read of the picked choice stay, under a line that says so.
    /// Rows of another choice go (#13885).</summary>
    private void ShowLongQueriesReadFailed()
    {
        var ofAnotherChoice = PerformanceMonitor.Ui.EmptyState.HidesOlderRows(LongQueryCompletionsGrid);
        var rowsStay = !ofAnotherChoice && _longQueryFilterMgr!.UnfilteredRows is { Count: > 0 }; // rows a column filter hides count too
        LongQueriesTruncationBanner.Text = rowsStay ? ViewerReadFailure.EarlierRows(LongQueriesWhat) : string.Empty;
        LongQueriesTruncationBanner.Visibility = rowsStay ? Visibility.Visible : Visibility.Collapsed;
        if (!rowsStay)
        {
            PerformanceMonitor.Ui.EmptyState.SetText(LongQueryCompletionsGrid, ViewerReadFailure.Text(LongQueriesWhat));
            if (ofAnotherChoice) _longQueryFilterMgr!.UpdateData([]);
            PerformanceMonitor.Ui.EmptyState.Show(LongQueryCompletionsGrid, isEmpty: true);
        }
    }

    /// <summary>#7573: whether the Active Queries grid and strip include the monitor's own statements (off by default, the same switch as Long Query Completions).</summary>
    private bool ActiveQueriesIncludeMonitor => ActiveQueriesIncludeMonitorCheckBox.IsChecked == true;

    private async void ActiveQueriesIncludeMonitorCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await RefreshActiveInnerTabAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in place of the driver's text. */
            LatestSnapshotIndicator.Text = ViewerRefreshFailure.Report($"{_server.DisplayName}: Active Queries", null, clock.ElapsedMilliseconds, ex, hasRange: true);
        }
    }

    /// <summary>
    /// #7416 item 11: the grid leaves the monitor's own statements out until this box is ticked (on an idle server every
    /// long completion is the monitor's). A change reads the grid again; before the tab has loaded there is nothing to redo.
    /// </summary>
    private async void LongQueriesIncludeMonitorCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await LoadLongQueriesAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in place of the driver's text. */
            PerformanceMonitor.Ui.EmptyState.SetMessage(LongQueriesDisabledWarning, ViewerRefreshFailure.Report($"{_server.DisplayName}: Long Query Completions", null, clock.ElapsedMilliseconds, ex, hasRange: true));
            LongQueriesDisabledWarning.Visibility = Visibility.Visible;
            _longQueriesFailureLine = true;
        }
    }

    /// <summary>
    /// Long Queries inner tab (#1496): completed long-running queries plus attentions (cancels/timeouts) from the opt-in XE
    /// session, over the toolbar's range. The collector is default OFF, so a banner points the operator at the switch while it
    /// is disabled. The grid sorts DESCENDING by duration in the view only, leaving the reader's chronological ORDER BY alone.
    /// </summary>
    private async Task LoadLongQueriesAsync(ViewerLoadTimer? timer = null)
    {
        var gen = _loads.Claim(nameof(LoadLongQueriesAsync));
        var clock = System.Diagnostics.Stopwatch.StartNew();
        PerformanceMonitor.Ui.EmptyState.SetShortened(LongQueriesDisabledWarning, LongQueriesDisabledText(_server.EngineEdition), null);
        if (_longQueriesFailureLine)
        {
            _longQueriesFailureLine = false;
            LongQueriesDisabledWarning.Visibility = Visibility.Collapsed;
        }

        /* #5555: the trace check does not depend on the grid's reads, so it starts beside them and is awaited once the grid is in.
           It used to be awaited first, which put one whole store round trip in front of the grid's two reads on every load. */
        var traceTask = Timed(timer, "trace check", QueriesReadsOverride?.LongQueryTraceEnabled?.Invoke() ?? _dataService.GetLongQueryTraceEnabledAsync(_server.ServerId));
        var (startUtc, endUtc) = GetWindowUtc();
        QueryTagFilter tagFilter;
        try
        {
            tagFilter = await CurrentQueryTagFilterAsync();
        }
        catch (Exception ex)
        {
            /* The picked tag's own read comes first, and without it there are no rows either. */
            _ = ApplyTraceNoteAfterFailureAsync(traceTask, gen);
            if (ViewerReadScope.Current.IsCancellationRequested)
            {
                throw; // the reader picked another sub-tab: no failure to show or log
            }

            if (_loads.Superseded(nameof(LoadLongQueriesAsync), gen))
            {
                _ = ViewerRefreshFailure.Report($"{_server.DisplayName}: Long Query Completions", null, clock.ElapsedMilliseconds, ex, hasRange: true);
                return;
            }

            ShowLongQueriesReadFailed();
            throw;
        }

        var dataStartTask = Timed(timer, "data start", QueriesReadsOverride?.LongQueriesDataStart?.Invoke(startUtc, endUtc) ?? _dataService.GetLongQueriesDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.LongQueries?.Invoke(startUtc, endUtc) ?? _dataService.GetRecentLongQueryCompletionsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter, includeMonitor: LongQueriesIncludeMonitorCheckBox.IsChecked == true));
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Long Queries");
        }
        catch (Exception ex)
        {
            /* The grid's own error is the one the user sees, and at once: nothing here waits for the trace check. The note still
               follows the check's answer when the check finishes (as it did when the check was awaited first), through a helper
               that observes a failed check. */
            _ = ApplyTraceNoteAfterFailureAsync(traceTask, gen);
            if (ViewerReadScope.Current.IsCancellationRequested)
            {
                throw; // the reader picked another sub-tab: no failure to show or log
            }

            if (_loads.Superseded(nameof(LoadLongQueriesAsync), gen))
            {
                _ = ViewerRefreshFailure.Report($"{_server.DisplayName}: Long Query Completions", null, clock.ElapsedMilliseconds, ex, hasRange: true);
                return;
            }

            ShowLongQueriesReadFailed();
            throw;
        }

        /* #5555: the trace check only drives the note, so a failed check leaves the note as it was (logged) and the good grid is bound. */
        await Task.WhenAny(traceTask);
        if (_loads.Superseded(nameof(LoadLongQueriesAsync), gen))
        {
            _ = TraceEnabledOrNullAsync(traceTask);
            _ = DataStartAnswerAsync(dataStartTask, "Long Queries");
            return;
        }

        var traceOn = await ApplyTraceNoteAsync(traceTask);
        var rows = dataReadTask.Result;
        /* #12948: with the trace off its own banner is the reason the grid is empty. */
        string? emptyText = null;
        if (rows.Count == 0 && traceOn != false && LongQueriesDisabledWarning.Visibility != Visibility.Visible)
        {
            var ownText = PerformanceMonitor.Ui.LongQueriesEmptyText.Text(traceEnabled: true);
            emptyText = await Timed(timer, "watched range read", EmptyCaptureNoteAsync("long_query_completions", ownText, startUtc, endUtc)) ?? ownText;
        }
        else if (rows.Count == 0 && traceOn is null)
        {
            emptyText = string.Empty;
        }

        if (_loads.Superseded(nameof(LoadLongQueriesAsync), gen))
        {
            _ = DataStartAnswerAsync(dataStartTask, "Long Queries");
            return;
        }

        if (emptyText is not null)
        {
            PerformanceMonitor.Ui.EmptyState.SetText(LongQueryCompletionsGrid, emptyText);
        }

        /* #13606: the rows below are fresh, so what a failed read said about the earlier ones goes first. */
        if (LongQueriesTruncationBanner.Text == ViewerReadFailure.EarlierRows(LongQueriesWhat))
        {
            LongQueriesTruncationBanner.Visibility = Visibility.Collapsed;
        }

        _longQueryFilterMgr!.UpdateData(rows);
        SetDefaultSortIfNone(LongQueryCompletionsGrid, "DurationMicroseconds", ListSortDirection.Descending);

        await Task.WhenAny(dataStartTask);
        if (_loads.Superseded(nameof(LoadLongQueriesAsync), gen))
        {
            _ = DataStartAnswerAsync(dataStartTask, "Long Queries");
            return;
        }

        /* #4966: the read windows on collection_time but the grid shows event_time, and a first collection stores the events
           the session still held, so the notice names the earlier of the coverage start and the earliest event shown; a full
           page (the read keeps the newest 200) names its oldest event. */
        await ShowEventDataStartAsync(LongQueriesTruncationBanner, dataStartTask, "Long Queries", startUtc, rows.Select(r => r.EventTime), ViewerDataService.LongQueriesRowCap);
    }
}
