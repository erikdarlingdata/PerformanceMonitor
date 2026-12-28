/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #12948: an empty grid, panel or strip says how much of its range was watched, in place of its all-clear. The banner above does not repeat it.
/// </summary>
public partial class ServerTab : UserControl
{
    /* The newest load of each surface, so a verdict that lands late never words a newer load's rows. */
    private static readonly ConditionalWeakTable<DependencyObject, object> s_emptyLoads = new();

    /* The strips whose empty text already says what the banner would. */
    private readonly HashSet<TimeRangeSlicerControl> _unwatchedStrips = [];

    private int _queryStoreGridRows;

    private static object BeginEmptyLoad(DependencyObject surface)
    {
        var load = new object();
        s_emptyLoads.AddOrUpdate(surface, load);
        return load;
    }

    private static bool IsNewestLoad(DependencyObject surface, object load) =>
        s_emptyLoads.TryGetValue(surface, out var newest) && ReferenceEquals(newest, load);

    /// <summary>
    /// Runs <paramref name="judge"/> (the banner step). An empty surface stays blank until the verdict is there, then
    /// <paramref name="say"/> gets its sentence, or null for the surface's own text. A judge that throws leaves the unknown sentence.
    /// <paramref name="loss"/> (<see cref="LossSentenceAsync"/>) is asked only when the verdict has no sentence.
    /// </summary>
    private static async Task WordWhenJudgedAsync(
        DependencyObject surface, TextBlock banner, bool empty, Func<Task<WatchVerdict?>> judge, Action<string?> say, Func<Task<string?>>? loss = null)
    {
        var load = BeginEmptyLoad(surface);
        if (!empty)
        {
            await judge();
            return;
        }

        say(" ");
        var watched = (WatchVerdict?)WatchVerdict.Unknown;
        try
        {
            watched = await judge();
        }
        finally
        {
            /* A cancelled pass is replayed, and the replay words the surface. */
            if (!ReadScope.IsCancelled && IsNewestLoad(surface, load))
            {
                if (watched?.Sentence is { } sentence)
                {
                    say(sentence);
                    banner.Visibility = Visibility.Collapsed;
                }
                else
                {
                    /* #13066: the banner stays over a loss sentence, which does not say where the data starts. */
                    var lost = loss is null ? null : await loss();
                    if (!ReadScope.IsCancelled && IsNewestLoad(surface, load))
                    {
                        say(lost);
                    }
                }
            }
        }
    }

    /// <summary>What a surface says when its read failed, in place of any all-clear (#13508). One sentence, so none of it is cut.</summary>
    internal static string ReadFailedText(string what) => $"The read of {what} failed, and the log has the error.";

    /// <summary>
    /// <see cref="ReadFailedText(string)"/> with the reason (#13796). A short surface shows the first sentence alone, so the reason stands in it.
    /// </summary>
    internal static string ReadFailedText(string what, Exception ex)
    {
        if (DuckDbMemoryLimitSetting.IsOutOfMemory(ex))
        {
            return $"The read of {what} failed because Lite ran out of memory. Pick a shorter range. "
                + DuckDbMemoryLimitSetting.OutOfMemoryHint(PerformanceMonitorLite.Database.DuckDbInitializer.ConfiguredMemoryLimitGb);
        }

        var reason = ex.Message.Split('\n')[0].Trim().TrimEnd('.');
        return reason.Length == 0 ? ReadFailedText(what) : $"The read of {what} failed: {reason}.";
    }

    /* A grid's own empty text, kept while it says that its read failed. */
    private static readonly ConditionalWeakTable<DataGrid, object?> s_ownTextUnderFailure = new();

    /// <summary>
    /// Words a grid after its rows are bound: the failed read while <paramref name="rows"/> is null, its own text again after it.
    /// <paramref name="rows"/> counts what the read returned, since a column filter can hide every row and has its own text.
    /// </summary>
    private static void ShowGridReadState(DataGrid grid, int? rows, string what) => ShowGridReadFailure(grid, rows, ReadFailedText(what));

    /// <summary><see cref="ShowGridReadState"/> with the whole sentence of the failure, shown while <paramref name="rows"/> is null.</summary>
    private static void ShowGridReadFailure(DataGrid grid, int? rows, string failure)
    {
        if (rows is null)
        {
            BeginEmptyLoad(grid); // a late verdict of an older load leaves this alone
            if (!s_ownTextUnderFailure.TryGetValue(grid, out _)) s_ownTextUnderFailure.Add(grid, EmptyState.GetText(grid));
            EmptyState.SetText(grid, failure);
            EmptyState.Show(grid, isEmpty: true);
        }
        else if (s_ownTextUnderFailure.TryGetValue(grid, out var own))
        {
            s_ownTextUnderFailure.Remove(grid);
            EmptyState.SetText(grid, own as string);
            if (rows == 0) EmptyState.Show(grid, isEmpty: true);
        }
    }

    /// <summary>
    /// Puts the failed read over a panel's <c>NoDataMessage</c>; <c>ShowEngineGap</c> restores its own words on the next read. A panel
    /// this engine never fills keeps the note that says so.
    /// </summary>
    private void ShowPanelReadFailed(TextBlock message, string collectorName, string what)
    {
        if (EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, collectorName, _awsRdsKind, _sqlMajorVersion, _engineEdition) is not null) return;
        message.Tag ??= message.Text;
        EmptyState.SetMessage(message, ReadFailedText(what));
        message.Visibility = Visibility.Visible;
    }

    /// <summary>
    /// The read beside a tab's trend. A failure is logged and gives <c>Ok</c> false, so the trend that answered is still drawn (#13508).
    /// </summary>
    private static async Task<(bool Ok, T? Value)> SafeReadAsync<T>(Func<Task<T>> read)
    {
        try
        {
            return (true, await read());
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"Snapshot query failed: {ex.Message}");
            return (false, default);
        }
    }

    /// <summary>A chart whose read failed draws nothing and says so. A chart whose read answered is left as it was drawn.</summary>
    private static void ShowChartReadFailed(ScottPlot.WPF.WpfPlot chart, bool failed, string what)
    {
        if (failed) ChartPanel.ShowUnwatched(chart, ReadFailedText(what));
    }

    /// <summary>Words a grid that shows its text through <see cref="EmptyState"/>. Call it right after the rows are bound.</summary>
    internal static Task ShowEmptyGridWatchedAsync(DataGrid grid, TextBlock banner, int rows, string ownText, Func<Task<WatchVerdict?>> judge, Func<Task<string?>>? loss = null) =>
        WordWhenJudgedAsync(grid, banner, rows == 0, judge, sentence =>
        {
            EmptyState.SetText(grid, sentence ?? ownText);
            EmptyState.Show(grid, isEmpty: true);
        }, loss);

    /// <summary>
    /// <paramref name="ownText"/> with the loss clause when the collector's runs over the range logged lost events, else null (#13066).
    /// A failed read is logged and gives null.
    /// </summary>
    internal static async Task<string?> LossSentenceAsync(
        LocalDataService dataService, int serverId, string collectorName, string ownText, DateTime startUtc, DateTime endUtc, TimeZoneInfo zone)
    {
        try
        {
            var loss = await Task.Run(() => dataService.GetLossRunsInWindowAsync(serverId, collectorName, startUtc, endUtc));
            return loss is { } window && !ReadScope.IsCancelled
                ? RingBufferLossAnswer.EmptyText(ownText, window, t => DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss"))
                : null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"The {collectorName} lost-events read failed: {ex.Message}");
            return null;
        }
    }

    private Task<string?> LossSentenceAsync(string collectorName, string ownText, DateTime startUtc, DateTime endUtc) =>
        LossSentenceAsync(_dataService, _serverId, collectorName, ownText, startUtc, endUtc, GetPickerZone());

    /// <summary>
    /// <see cref="ShowEmptyGridWatchedAsync(DataGrid, TextBlock, int, string, Func{Task{WatchVerdict?}})"/> for a grid whose collector can have a
    /// note (an engine gap, a skipped run, no run, nothing collected), which says more than the verdict.
    /// </summary>
    private Task ShowEmptyGridWatchedAsync(
        DataGrid grid, TextBlock banner, string collectorName, int rows, string ownText, Func<Task<WatchVerdict?>> judge, (DateTime StartUtc, DateTime EndUtc) range, Func<Task<string?>>? loss = null)
    {
        string? note = null;
        return WordWhenJudgedAsync(grid, banner, rows == 0,
            async () =>
            {
                note = rows == 0 ? await GridNoteAsync(collectorName, range) : null;
                var watched = await judge();
                return note is null ? watched : null;
            },
            sentence =>
            {
                EmptyState.SetText(grid, note ?? sentence ?? ownText);
                EmptyState.Show(grid, isEmpty: true);
            },
            loss is null ? null : () => note is null ? loss() : Task.FromResult<string?>(null));
    }

    /// <summary>
    /// Words a panel's <c>NoDataMessage</c>. Any other text already in it (an engine gap, a skipped run, a collector that never ran,
    /// nothing collected) says more and stays.
    /// </summary>
    internal static Task ShowEmptyPanelWatchedAsync(TextBlock message, TextBlock banner, Func<Task<WatchVerdict?>> judge)
    {
        if (message.Tag is not string ownText)
        {
            message.Tag = ownText = message.Text;
        }

        return WordWhenJudgedAsync(message, banner, message.Visibility == Visibility.Visible && Says(message, ownText), judge,
            sentence => EmptyState.SetMessage(message, sentence ?? ownText));
    }

    /// <summary>
    /// Words an empty strip. <paramref name="outranks"/> (an engine gap or nothing collected) says more than the verdict.
    /// <paramref name="load"/> is the strip's <see cref="BeginStripLoad"/>.
    /// </summary>
    private async Task ShowEmptyStripWatchedAsync(
        TimeRangeSlicerControl strip, object load, TextBlock banner, string ownText, string? outranks, Func<Task<WatchVerdict?>> judge,
        Func<Task<string?>>? loss = null)
    {
        WatchVerdict? watched = null;
        string? lost = null;
        if (outranks is null)
        {
            try
            {
                watched = await judge();
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
            {
                AppLogger.Info("ServerTab", $"[{_server.DisplayName}] the watched range read failed: {ex.Message}");
                watched = WatchVerdict.Unknown;
            }

            if (watched?.Sentence is null && loss is not null && !ReadScope.IsCancelled && IsNewestLoad(strip, load))
            {
                lost = await loss();
            }
        }

        if (ReadScope.IsCancelled || !IsNewestLoad(strip, load))
        {
            return;
        }

        strip.ShowEmpty(outranks ?? watched?.Sentence ?? lost ?? ownText);
        if (watched?.Sentence is not null || NothingNote is not null)
        {
            _unwatchedStrips.Add(strip);
            banner.Visibility = Visibility.Collapsed;
        }
    }

    private object BeginStripLoad(TimeRangeSlicerControl strip)
    {
        _unwatchedStrips.Remove(strip);
        return BeginEmptyLoad(strip);
    }

    /// <summary>The banner of a grid whose empty text is its strip's: hidden when the strip already carries the sentence.</summary>
    private void HideBannerSaidByStrip(TimeRangeSlicerControl strip, TextBlock banner, int rows)
    {
        if (rows == 0 && _unwatchedStrips.Contains(strip))
        {
            banner.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>
    /// #13021: a trend's points, and for a trend without one why its chart is not an all-clear. Judged before the draw, so a refresh never
    /// flashes the plain empty chart over a range nobody watched.
    /// </summary>
    private static async Task<(List<QueryTrendPoint> Points, string? Unwatched)> WithWatchAsync(
        Task<List<QueryTrendPoint>?> read, string what, Func<Task<string?>> unwatched, Func<Exception?> error)
    {
        var points = await read;
        if (points is null) return ([], error() is { } ex ? ReadFailedText(what, ex) : ReadFailedText(what)); // #13508
        return (points, points.Count > 0 ? null : await unwatched());
    }

    /// <summary>What an empty trend chart says: an engine gap or nothing collected first, then how much was watched, or null for an all-clear.</summary>
    private async Task<string?> TrendUnwatchedAsync(string collectorName, DateTime startUtc, DateTime endUtc)
    {
        var outranks = EmptyPanelText(collectorName, 0, "");
        if (outranks.Length > 0)
        {
            return outranks;
        }

        var watched = await JudgeCollectorAsync(collectorName, startUtc, endUtc);
        /* A superseded pass draws nothing over the newer one. */
        ReadScope.Current.ThrowIfCancellationRequested();
        return watched?.Sentence;
    }

    /// <summary>The verdict of a collector whose relation has none of its own (query_stats, query_store), in this tab's zone.</summary>
    private Task<WatchVerdict?> JudgeCollectorAsync(string collectorName, DateTime startUtc, DateTime endUtc)
    {
        var zone = GetPickerZone();
        return Task.Run(async () => (WatchVerdict?)await _dataService.JudgeWatchedRangeAsync(_serverId, collectorName, startUtc, endUtc,
            t => DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss")));
    }

    /* #13796: what a grid with a strip on the Queries tab shows once a read of it has failed. */

    private const int TopProceduresSubTabIndex = 3;
    private const int QueryHeatmapSubTabIndex = 6;

    /// <summary>
    /// A load of a Queries sub-tab failed. The rows and the strip of the earlier range go, unless a newer read owns the grid or a pick of the
    /// same choice drew meanwhile. A pick of the same choice that still reads keeps its strip and draws over the failure. <paramref name="unreadStrip"/> is null once the rows are drawn: a later step failed, so only its comparison goes.
    /// Returns the line for the status line, null when a newer load answers for the tab. The reason stands in the grid.
    /// </summary>
    private string? FailQueriesLoad(int subTab, StripGridReads.Ticket? mine, TimeRangeSlicerControl? unreadStrip, Exception ex)
    {
        var failure = LogQueriesFailure(subTab, ex);
        if (mine is { OwnsStrip: false }) return null;
        if (mine is null) return SubTabNotRead(subTab);

        if (unreadStrip is null)
        {
            if (mine.IsNewest) DropFailedComparison(subTab, failure);
        }
        else if (mine.EmptiesGridAfterFailure())
        {
            var pickToCome = mine.PickStillReads;
            if (!pickToCome) mine.TakeGrid();
            EmptyFailedGrid(subTab, mine, failure);
            if (!pickToCome || !unreadStrip.HasData) EmptyStrip(unreadStrip, failure);
        }
        else if (mine.StripIsOfAnotherChoice)
        {
            /* Live rows or a newer pick hold the grid. No load is left to replace the strip of the earlier choice. */
            EmptyStrip(unreadStrip, ComparisonBaselineNote.StripNotLoaded);
        }

        return SubTabNotRead(subTab);
    }

    /// <summary>A failed read of a Queries sub-tab in the few words the status line has room for. The reason stands in the sub-tab.</summary>
    private string SubTabNotRead(int subTab) => $"{((TabItem)QueriesSubTabControl.Items[subTab]).Header} could not be read.";

    /// <summary>A pick on the strip failed: the rows of the earlier pick go. The strip stays, so another part of it can be picked.</summary>
    private void FailQueriesPick(int subTab, StripGridReads.Ticket mine, Exception ex)
    {
        var failure = LogQueriesFailure(subTab, ex);
        if (mine.Drew)
        {
            if (mine.IsNewest) DropFailedComparison(subTab, failure);
            return;
        }

        if (!mine.EmptiesGridAfterFailure()) return;

        EmptyFailedGrid(subTab, mine, failure);
        var strip = StripOf(subTab);
        if (!strip.HasData) EmptyStrip(strip, failure);
    }

    /// <summary>A read of the sub-tab's grid has answered with <paramref name="rows"/> rows. It puts back the text the grid had
    /// before the failure, so a caller that writes its own text does that afterwards.</summary>
    private void EndQueriesFailure(int subTab, int rows)
    {
        ClearReadError();
        ShowGridReadFailure(GridOf(subTab), rows, "");
        var strip = StripOf(subTab);
        if (_failedStripText is { } text && strip.EmptyText == text)
        {
            EmptyMessageOf(subTab).Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>The sentence of the newest failure, to tell it from a strip's own empty text.</summary>
    private string? _failedStripText;

    private string LogQueriesFailure(int subTab, Exception ex)
    {
        AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] The read of {WhatOf(subTab)} failed: {ex.Message}");
        return ReadFailedText(WhatOf(subTab), ex);
    }

    /// <summary>The count of a grid whose read failed: no sentence about an empty window is true of it.</summary>
    private const int RowsNotKnown = -1;

    private void EmptyFailedGrid(int subTab, StripGridReads.Ticket mine, string failure)
    {
        _failedStripText = failure;
        /* The grid's text gives way to this one, which can still say that nothing ran. */
        EmptyMessageOf(subTab).Visibility = Visibility.Collapsed;
        DropFailedComparison(subTab, null);
        switch (subTab)
        {
            case ActiveQueriesSubTabIndex:
                _snapshotGridNotes++; // a note still being read describes the rows that go
                _querySnapshotsFilterMgr!.UpdateData([]);
                ActiveQueriesWindowTruncatedBanner.Visibility = Visibility.Collapsed;
                LiveLine.StoredRows(mine);
                LiveSnapshotIndicator.Text = LiveLine.Text;
                break;
            case TopQueriesByDurationSubTabIndex:
                _queryStatsFilterMgr!.UpdateData([]);
                _queryStatsRowCount = RowsNotKnown;
                QueryStatsWindowTruncatedBanner.Visibility = Visibility.Collapsed;
                break;
            case TopProceduresSubTabIndex:
                _procStatsFilterMgr!.UpdateData([]);
                ProcStatsWindowTruncatedBanner.Visibility = Visibility.Collapsed;
                ProcStatsLeftOutBanner.Visibility = Visibility.Collapsed;
                break;
            case QueryStoreByDurationSubTabIndex:
                _queryStoreFilterMgr!.UpdateData([]);
                _queryStoreGridRows = RowsNotKnown;
                QueryStoreWindowTruncatedBanner.Visibility = Visibility.Collapsed;
                break;
        }

        ShowGridReadFailure(GridOf(subTab), rows: null, failure);
    }

    /// <summary>
    /// Empties the comparison beside a grid and ends one that is still being read. With a <paramref name="failure"/> the comparison itself
    /// failed and says so in its place. Without one the grid takes its place back.
    /// </summary>
    private void DropFailedComparison(int subTab, string? failure)
    {
        switch (subTab)
        {
            case TopQueriesByDurationSubTabIndex:
                _loads.Claim(nameof(RefreshQueryStatsComparisonAsync));
                QueryStatsComparisonGrid.ItemsSource = null;
                if (failure is null) SetQueryStatsComparisonMode(false);
                else if (QueryStatsComparisonGrid.Visibility == Visibility.Visible)
                    ComparisonBaselineNote.ShowEmpty(QueryStatsComparisonEmptyText, QueryStatsEmptyMessage, QueryStatsComparisonStripNote, failure, hasRows: false);
                break;
            case TopProceduresSubTabIndex:
                _loads.Claim(nameof(RefreshProcStatsComparisonAsync));
                ProcStatsComparisonGrid.ItemsSource = null;
                if (failure is null) SetProcStatsComparisonMode(false);
                else if (ProcStatsComparisonGrid.Visibility == Visibility.Visible)
                    ComparisonBaselineNote.ShowEmpty(ProcStatsComparisonEmptyText, ProcStatsEmptyMessage, ProcStatsComparisonStripNote, failure, hasRows: false);
                break;
            case QueryStoreByDurationSubTabIndex:
                _loads.Claim(nameof(RefreshQueryStoreComparisonAsync));
                QueryStoreComparisonGrid.ItemsSource = null;
                if (failure is null) SetQueryStoreComparisonMode(false);
                else if (QueryStoreComparisonGrid.Visibility == Visibility.Visible)
                    ComparisonBaselineNote.ShowEmpty(QueryStoreComparisonEmptyText, QueryStoreEmptyMessage, QueryStoreComparisonStripNote, failure, hasRows: false);
                break;
        }
    }

    private DataGrid GridOf(int subTab) => subTab switch
    {
        TopQueriesByDurationSubTabIndex => QueryStatsGrid,
        TopProceduresSubTabIndex => ProcedureStatsGrid,
        QueryStoreByDurationSubTabIndex => QueryStoreGrid,
        _ => QuerySnapshotsGrid,
    };

    private TimeRangeSlicerControl StripOf(int subTab) => subTab switch
    {
        TopQueriesByDurationSubTabIndex => QueryStatsSlicer,
        TopProceduresSubTabIndex => ProcStatsSlicer,
        QueryStoreByDurationSubTabIndex => QueryStoreSlicer,
        _ => ActiveQueriesSlicer,
    };

    /// <summary>The sentence in the grid's cell, written by the strip and, for Top Queries, by the grid's own empty text.</summary>
    private TextBlock EmptyMessageOf(int subTab) => subTab switch
    {
        TopQueriesByDurationSubTabIndex => QueryStatsEmptyMessage,
        TopProceduresSubTabIndex => ProcStatsEmptyMessage,
        QueryStoreByDurationSubTabIndex => QueryStoreEmptyMessage,
        _ => ActiveQueriesEmptyMessage,
    };

    private static string WhatOf(int subTab) => subTab switch
    {
        ActiveQueriesSubTabIndex => "the active queries",
        TopQueriesByDurationSubTabIndex => "the top queries",
        TopProceduresSubTabIndex => "the top procedures",
        QueryStoreByDurationSubTabIndex => "the Query Store queries",
        _ => "this tab",
    };
}
