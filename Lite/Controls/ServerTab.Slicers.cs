/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Controls.Primitives;
using System.ComponentModel;
using System.Windows.Data;
using System.Windows.Threading;
using Microsoft.Data.SqlClient;
using Microsoft.Win32;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>
    /// #11757: a range the user picks on a strip is a user-started load, timed and written as a range pick. The read hands its
    /// rows with <see cref="TabFirstLoad.RowsHanded"/>. A pick a newer pick or load replaced writes nothing. A selection the strip carried
    /// across its own reload (<see cref="SlicerRangeEventArgs.Carried"/>) runs the read and writes no line.
    /// </summary>
    private async System.Threading.Tasks.Task RunSlicerPickAsync(Controls.SlicerRangeEventArgs e, StripGridReads.Ticket mine, Func<System.Threading.Tasks.Task> read)
    {
        if (e.Carried)
        {
            /* The strip raises it as its load ends, so hiding the tab stops it too (#13886). */
            await ReadToEndAsync(() => ReadWhileShownAsync(read, ReadScope.Pass));
            return;
        }

        var (key, label) = CurrentFirstLoadKey();
        var pick = ++_slicerPickGeneration;
        FirstLoad.Pick(key, LoadStarter.RangePick);
        await FirstLoad.RunAsync(key, label, async () =>
        {
            await ReadToEndAsync(read);
            return 0;
        }, () => pick != _slicerPickGeneration || !mine.IsNewest);

        async System.Threading.Tasks.Task ReadToEndAsync(Func<System.Threading.Tasks.Task> run)
        {
            try
            {
                await run();
            }
            finally
            {
                mine.EndPick();
            }
        }
    }

    /// <summary>
    /// #13886: a read that nothing waits for, such as a strip's load. It can outlive the refresh pass that starts it, and hiding or closing the
    /// server tab stops it. A newer request does so only when <paramref name="within"/> is the pass (<see cref="ReadScope.Pass"/>, #11847).
    /// </summary>
    private System.Threading.Tasks.Task ReadWhileShownAsync(Func<System.Threading.Tasks.Task> read, CancellationToken within = default) =>
        Refresher.ReadBesideAsync(async token =>
        {
            ReadScope.Enter(token, pass: within);
            await read();
        }, within);

    /// <summary>The newest range pick on any strip of this tab, so a pick that finishes after a newer one writes no line (#11757).</summary>
    private int _slicerPickGeneration;

    /// <summary>#13019: the order of each grid's loads and strip picks, so an older one that ends late draws nothing.
    /// All but the heatmap's hold <see cref="QueriesChoice"/> per read, which the constructor hands them.</summary>
    private readonly StripGridReads _activeQueriesReads;
    private readonly StripGridReads _queryStatsReads;
    private readonly StripGridReads _procStatsReads;
    private readonly StripGridReads _queryStoreGridReads;
    private readonly StripGridReads _blockedProcessReads;
    private readonly StripGridReads _deadlockReads;
    /// <summary>#13502: the order of the heatmap's loads and metric picks. It has no strip.</summary>
    private readonly StripGridReads _heatmapReads = new();

    /// <summary>
    /// #13796: the time range and the filters the user has chosen now. A range that slides with the clock stays equal, and so does a drill-down
    /// or a typed range with the same two instants.
    /// </summary>
    private object QueriesChoice() =>
        (RangePicker.Value, string.Join('\n', _selectedDatabases.Order(StringComparer.Ordinal)), _queryTagChoice, ActiveQueriesIncludeMonitor);

    /// <summary>#13019: a test answers the reads that go through <see cref="StripReadAsync"/> by hand. Null in the app.</summary>
    internal Func<string, DateTime?, System.Threading.Tasks.Task<object>>? StripReadsOverride { get; set; }

    /// <summary>One read of a grid with a strip, of the strip, or of another surface that a test answers by hand.</summary>
    private async System.Threading.Tasks.Task<T> StripReadAsync<T>(string what, DateTime? fromUtc, Func<System.Threading.Tasks.Task<T>> read) =>
        StripReadsOverride is { } answer ? (T)await answer(what, fromUtc) : await read();

    /// <summary>
    /// The runs in which a strip's collector looked, which tell a quiet minute from one without collection (#13506). Null for an empty strip or one
    /// of hours, and when the read fails: the strip then shows no gap. The Query Store strip (<paramref name="byIntervalStart"/>, #13905) needs them for hours only, and ends at its last row without them.
    /// </summary>
    private async System.Threading.Tasks.Task<StripRuns?> StripRunsAsync(string collectorName, int hoursBack, DateTime? fromDate, DateTime? toDate, int buckets, bool byIntervalStart = false)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        if (buckets == 0 || StripReadsOverride is not null || (SlicerBuckets.MinutesFor(startUtc, endUtc) >= 60) != byIntervalStart) return null;
        return (await RunsOrNullAsync([collectorName], startUtc, byIntervalStart ? StripGaps.RunsEnd(endUtc) : endUtc))?[collectorName];
    }

    /// <summary>
    /// Where the rows of a grid and of the strip above it start (#13851), read once for both the strip and the banner
    /// (<see cref="ProbeWindowFloorOrNullAsync"/>). A load that a newer one replaces can leave it unread, so it runs as a read nothing waits for.
    /// </summary>
    private System.Threading.Tasks.Task<DateTime?> ReadStoredStartAsync(QueryWindowRelation relation, DateTime startUtc, DateTime endUtc)
    {
        var read = Task.FromResult<DateTime?>(null);
        if (StripReadsOverride is not null) return read;
        _ = ReadWhileShownAsync(() => read = ProbeWindowFloorOrNullAsync(
            () => Task.Run(() => _dataService.GetQueryWindowFloorAsync(relation, _serverId, startUtc, endUtc)),
            $"[{_server.DisplayName}] {relation}", startUtc, endUtc, ReadScope.Current), ReadScope.Pass);
        return read;
    }

    /// <summary>The start a strip gets: null when the banner does not call the range cut, and when the read was stopped or failed.</summary>
    internal static async System.Threading.Tasks.Task<DateTime?> StripStoredStartAsync(System.Threading.Tasks.Task<DateTime?>? read, DateTime startUtc)
    {
        if (read is null) return null;
        await Task.WhenAny(read);
        return read.Status == System.Threading.Tasks.TaskStatus.RanToCompletion && PerformanceMonitorLite.Mcp.McpQueryTools.IsWindowTruncated(read.Result, startUtc) ? read.Result : null;
    }

    /// <summary>
    /// The runs for the strip of a blocking or deadlock grid, at every width: it ends where the chart beside it does (#13834). Null for an
    /// empty strip and when the read fails.
    /// </summary>
    private async System.Threading.Tasks.Task<StripRuns?> EventStripRunsAsync(string[] collectors, int hoursBack, DateTime? fromDate, DateTime? toDate, int buckets)
    {
        if (buckets == 0 || StripReadsOverride is not null) return null;
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var runs = await RunsOrNullAsync(collectors, startUtc, endUtc);
        /* #13865: an end that lies ahead is cut to now, as the strip's LoadData cuts it: no collector has run there. */
        return StripRuns.Together([.. collectors.Select(c => runs?[c])], StripSelection.WindowEnd(startUtc, endUtc, DateTime.UtcNow));
    }

    /// <summary>
    /// The spans the blocking and the deadlock charts draw no line over, because no collector looked (#13798). A chart without events needs
    /// none. One read serves both, because the first draw waits for it.
    /// </summary>
    private async System.Threading.Tasks.Task<(IReadOnlyList<(double From, double To)> Blocking, IReadOnlyList<(double From, double To)> Deadlocks)> UnwatchedSpansAsync(
        IReadOnlyCollection<string?> blockingSources, bool hasDeadlocks, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var blocking = blockingSources.Count == 0 ? [] : PerformanceMonitor.Ui.EventSeries.BlockingCollectors(blockingSources);
        string[] collectors = hasDeadlocks ? [.. blocking, "deadlocks"] : blocking;
        if (collectors.Length == 0) return ([], []);
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var runs = await RunsOrNullAsync(collectors, startUtc, endUtc);
        return (blocking.Length == 0 ? [] : PerformanceMonitor.Ui.EventSeries.UnwatchedSpans(blocking.Select(c => runs?[c]), startUtc, endUtc),
            hasDeadlocks ? PerformanceMonitor.Ui.EventSeries.UnwatchedSpans([runs?["deadlocks"]], startUtc, endUtc) : []);
    }

    /// <summary>The collectors' runs over the range by name, or null when the read fails.</summary>
    private async System.Threading.Tasks.Task<IReadOnlyDictionary<string, StripRuns>?> RunsOrNullAsync(string[] collectorNames, DateTime startUtc, DateTime endUtc)
    {
        try
        {
            return await Task.Run(() => _dataService.GetStripRunsAsync(_serverId, collectorNames, startUtc, endUtc));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] The {string.Join(", ", collectorNames)} runs behind a time strip or chart could not be read: {ex.Message}");
            return null;
        }
    }

    /// <summary>#13019: starts a load of the tab's window on <paramref name="reads"/>.</summary>
    private static StripGridReads.Ticket BeginLoad(StripGridReads reads, int hoursBack, DateTime? fromDate, DateTime? toDate, ComparisonChoice? choice = null)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return reads.BeginLoad(startUtc, endUtc, choice);
    }

    /// <summary>#13019: after a failed load or strip read, the strip raises its pick again or says it did not load (<see cref="StripGridReads.Ticket.StripAfterFailure"/>), with <paramref name="failure"/> when the caller has the reason.</summary>
    private void SettleFailedStrip(StripGridReads.Ticket? mine, Controls.TimeRangeSlicerControl? strip, string? failure = null)
    {
        if (mine is null || strip is null) return;
        switch (mine.StripAfterFailure(strip.IsNarrowed ? strip.SelectionStartUtc : null, strip.IsNarrowed ? strip.SelectionEndUtc : null))
        {
            case StripGridReads.AfterFailure.RaisePick:
                strip.RaiseSelection();
                break;
            case StripGridReads.AfterFailure.EmptyStrip:
                EmptyStrip(strip, failure ?? PerformanceMonitor.Ui.ComparisonBaselineNote.StripNotLoaded);
                break;
        }

        /* #13885: no newer load reads the strip for this choice, so it does not go on saying "Loading...". */
        if (strip.IsShowingLoading && mine.OwnsStrip && PerformanceMonitor.Ui.ReadChoice.IsCurrent)
        {
            EmptyStrip(strip, failure ?? PerformanceMonitor.Ui.ComparisonBaselineNote.StripNotLoaded);
        }
    }

    private void EmptyStrip(Controls.TimeRangeSlicerControl strip, string sentence)
    {
        /* A sort redraws the strip from this data, so it goes too. */
        if (strip == ActiveQueriesSlicer) _activeQueriesSlicerData = null;
        else if (strip == QueryStatsSlicer) _queryStatsSlicerData = null;
        else if (strip == ProcStatsSlicer) _procStatsSlicerData = null;
        else if (strip == QueryStoreSlicer) _queryStoreSlicerData = null;
        else if (strip == BlockingSlicer) _blockingSlicerData = null;
        BeginStripLoad(strip); // a late verdict of an older load leaves the sentence alone
        strip.ShowEmpty(sentence);
    }

    /// <summary>#13019: the pick of the tab's whole range, for a grid whose load <see cref="StripGridReads.Ticket.GridNeedsWholeRange"/>.</summary>
    private static Controls.SlicerRangeEventArgs WholeRange(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        return new Controls.SlicerRangeEventArgs(startUtc, endUtc, carried: true);
    }

    private async void OnBlockingSlicerChanged(object? sender, Controls.SlicerRangeEventArgs e)
    {
        if (!_blockedProcessReads.TryBeginPick(e.Carried, out var mine)) return;
        /* #11847: a selection the strip carries across its reload raises this inside the refresh pass, so the read runs in the pass's
           scope and is cancelled when the pass is superseded. A cancel must not leave an async void method (the dispatcher shows the
           error dialog), so RunHandlerAsync ends it quietly: the replay reloads the carried selection. */
        await ReadScope.RunHandlerAsync(() => RunSlicerPickAsync(e, mine, async () =>
        {
            var bprRead = await StripReadAsync("BlockedProcess", e.StartUtc, () => Task.Run(() => _dataService.ReadRecentBlockedProcessReportsAsync(_serverId, 0, e.ReadStartUtc, e.EndUtc, SelectedDatabaseFilter)));
            var emptyText = await BlockedProcessGridTextAsync(bprRead.Rows.Count, (e.StartUtc, e.EndUtc), mine);
            if (!mine.TakeGrid()) return;
            EndBlockingFailure(BlockedProcessReportsSubTabIndex, bprRead.Rows.Count, emptyText);
            _blockedProcessFilterMgr!.UpdateData(bprRead.Rows);
            TabFirstLoad.RowsHanded();
            /* A slicer drag re-reads the grid over a narrower window, which can itself start after the stored coverage does
               (#4966): the banner follows the SAME UTC pair the read took, as the Queries grids' slicer handlers do. */
            await RefreshCappedGridBannerAsync(QueryWindowRelation.BlockedProcessReports, BlockedProcessReportsWindowTruncatedBanner, e.StartUtc, e.EndUtc, bprRead.Rows, LocalDataService.BlockedProcessReportGridCap, BlockedProcessRowTimeUtc, bprRead.CappedSourceStartUtc, mine: mine);
        }),
            ex => FailBlockingPick(BlockedProcessReportsSubTabIndex, mine, ex));
    }

    private async void OnDeadlockSlicerChanged(object? sender, Controls.SlicerRangeEventArgs e)
    {
        if (!_deadlockReads.TryBeginPick(e.Carried, out var mine)) return;
        /* #11847: runs in the pass's scope when the strip carries a selection, see OnBlockingSlicerChanged. */
        await ReadScope.RunHandlerAsync(() => RunSlicerPickAsync(e, mine, async () =>
        {
            var dlr = await StripReadAsync("Deadlock", e.StartUtc, () => Task.Run(() => _dataService.GetRecentDeadlocksAsync(_serverId, 0, e.ReadStartUtc, e.EndUtc)));
            var (details, ownText) = await ParseDeadlocksOffUiThreadAsync(dlr);
            var emptyText = await WatchedGridTextAsync(mine, "deadlocks", dlr.Count, ownText, (e.StartUtc, e.EndUtc));
            if (!mine.TakeGrid()) return;
            EndBlockingFailure(DeadlocksSubTabIndex, details.Count, emptyText);
            _deadlockFilterMgr!.UpdateData(details);
            TabFirstLoad.RowsHanded();
            /* Same as OnBlockingSlicerChanged (#4966): the banner follows the UTC pair this read took. */
            await RefreshCappedGridBannerAsync(QueryWindowRelation.Deadlocks, DeadlocksWindowTruncatedBanner, e.StartUtc, e.EndUtc, dlr, LocalDataService.DeadlockGridCap, DeadlockRowTimeUtc, mine: mine);
        }),
            ex => FailBlockingPick(DeadlocksSubTabIndex, mine, ex));
    }

    // ── Active Queries Slicer ──

    private System.Threading.Tasks.Task LoadActiveQueriesSlicerAsync(StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null) =>
        ReadWhileShownAsync(() => ReadActiveQueriesSlicerAsync(mine, storedStartRead));

    private async System.Threading.Tasks.Task ReadActiveQueriesSlicerAsync(StripGridReads.Ticket? mine, System.Threading.Tasks.Task<DateTime?>? storedStartRead)
    {
        if (mine is { OwnsStrip: false }) return;
        var load = BeginStripLoad(ActiveQueriesSlicer);
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var includeMonitorStrip = ActiveQueriesIncludeMonitor;
            var data = await StripReadAsync("ActiveQueriesSlicer", fromDate, () => Task.Run(() => _dataService.GetActiveQuerySlicerDataAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter, includeMonitorStrip)));
            if (mine is { OwnsStrip: false }) return;
            var runs = await StripRunsAsync("query_snapshots", hoursBack, fromDate, toDate, data.Count);
            var storedStart = await StripStoredStartAsync(storedStartRead, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate).Item1);
            if (mine is { OwnsStrip: false }) return; // #13019: a newer load owns the strip
            ReadScope.Current.ThrowIfCancellationRequested();
            _activeQueriesSlicerData = data;
            _activeQueriesSlicerMetric = "Sessions";
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
            {
                const string ownText = "No active query samples in this window.";
                var text = EmptyPanelText("query_snapshots", data.Count, ownText);
                var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                await ShowEmptyStripWatchedAsync(ActiveQueriesSlicer, load, ActiveQueriesWindowTruncatedBanner, ownText, text == ownText ? null : text,
                    () => JudgeRelationForBannerAsync(QueryWindowRelation.QuerySnapshots, windowStart, windowEnd, overRows: false),
                    async () => (await SnapshotRangeReachAsync(windowStart, windowEnd, SelectedDatabaseFilter ?? [])).EmptyText(null, ownText));
                if (!ReadScope.IsCancelled) mine?.TakeStrip(); // after the wait, in which the earlier strip is still up
            }
            else
            {
                mine?.TakeStrip();
                ActiveQueriesSlicer.LoadData(data, "Sessions", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd), runs, storedStart);
            }

            if (mine?.GridNeedsWholeRange(ActiveQueriesSlicer.IsNarrowed) == true)
                OnActiveQueriesSlicerChanged(ActiveQueriesSlicer, WholeRange(hoursBack, fromDate, toDate));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] LoadActiveQueriesSlicerAsync failed: {ex.Message}");
            SettleFailedStrip(mine, ActiveQueriesSlicer);
        }
    }

    private string _activeQueriesSlicerMetric = "Sessions";
    private List<TimeSliceBucket>? _activeQueriesSlicerData;

    private async void OnActiveQueriesSlicerChanged(object? sender, Controls.SlicerRangeEventArgs e)
    {
        if (e.Carried && _activeQueriesReads.ShowsRowsWithoutStrip)
        {
            return;
        }

        if (!_activeQueriesReads.TryBeginPick(e.Carried, out var mine)) return;
        var includeMonitor = ActiveQueriesIncludeMonitor;
        /* #11847: runs in the pass's scope when a failed load raises the pick again, see OnBlockingSlicerChanged. */
        await ReadScope.RunHandlerAsync(() => RunSlicerPickAsync(e, mine, async () =>
        {
            var snapshots = await StripReadAsync("ActiveQueries", e.StartUtc, () => Task.Run(() => _dataService.GetLatestQuerySnapshotsAsync(_serverId, 0, e.ReadStartUtc, e.EndUtc, SelectedDatabaseFilter, includeMonitor: includeMonitor)));
            var emptyText = await SnapshotGridTextAsync(mine, snapshots.Count, (e.StartUtc, e.EndUtc), e.ReadStartUtc);
            if (!mine.TakeGrid()) return;
            EndQueriesFailure(ActiveQueriesSubTabIndex, snapshots.Count);
            PerformanceMonitor.Ui.EmptyState.SetText(QuerySnapshotsGrid, emptyText);
            _querySnapshotsFilterMgr!.UpdateData(snapshots);
            TabFirstLoad.RowsHanded();
            LiveLine.StoredRows(mine, carried: e.Carried);
            LiveSnapshotIndicator.Text = LiveLine.Text;
            /* The banner takes e.StartUtc/e.EndUtc, the selection's own UTC bounds (same as the three Queries grids). */
            await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QuerySnapshots, ActiveQueriesWindowTruncatedBanner, e.StartUtc, e.EndUtc, overRows: snapshots.Count > 0, mine: mine);
            if (!mine.IsNewest) return;
            HideBannerSaidByStrip(ActiveQueriesSlicer, ActiveQueriesWindowTruncatedBanner, snapshots.Count);
        }),
            ex => FailQueriesPick(ActiveQueriesSubTabIndex, mine, ex));
    }

    // ── Query Stats Slicer ──

    private string _queryStatsSlicerMetric = "TotalCpu";
    private List<TimeSliceBucket>? _queryStatsSlicerData;
    private int _queryStatsRowCount;

    /// <summary>
    /// The Top Queries grid's own empty sentence (<see cref="PerformanceMonitor.Ui.TopQueriesEmptyText"/>), shown when the strip has
    /// samples and the ranking returned no row. Called after each grid read and each strip load. The strip's own sentence stands when
    /// the window holds no samples, and nothing shows over the comparison grid.
    /// </summary>
    private void UpdateQueryStatsEmptyMessage(int? rowCount = null)
    {
        if (rowCount.HasValue) _queryStatsRowCount = rowCount.Value;
        if (QueryStatsSlicer.EmptyText is not null) return;
        var text = QueryStatsGrid.Visibility == Visibility.Visible
            ? PerformanceMonitor.Ui.TopQueriesEmptyText.Text(_queryStatsRowCount, QueryStatsSlicer.HasData)
            : null;
        PerformanceMonitor.Ui.EmptyState.SetMessage(QueryStatsEmptyMessage, text ?? "");
        QueryStatsEmptyMessage.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>Loads the strip over the two instants the grid read took, so its window is the grid's window.</summary>
    private System.Threading.Tasks.Task LoadQueryStatsSlicerAsync(DateTime startUtc, DateTime endUtc, StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null) =>
        ReadWhileShownAsync(() => ReadQueryStatsSlicerAsync(startUtc, endUtc, mine, storedStartRead));

    private async System.Threading.Tasks.Task ReadQueryStatsSlicerAsync(DateTime startUtc, DateTime endUtc, StripGridReads.Ticket? mine, System.Threading.Tasks.Task<DateTime?>? storedStartRead)
    {
        if (mine is { OwnsStrip: false }) return;
        var load = BeginStripLoad(QueryStatsSlicer);
        try
        {
            var data = await StripReadAsync("QueryStatsSlicer", startUtc, () => Task.Run(() => _dataService.GetQueryStatsSlicerDataAsync(_serverId, 0, startUtc, endUtc, SelectedDatabaseFilter)));
            if (mine is { OwnsStrip: false }) return;
            var runs = await StripRunsAsync("query_stats", 0, startUtc, endUtc, data.Count);
            var storedStart = await StripStoredStartAsync(storedStartRead, startUtc);
            if (mine is { OwnsStrip: false }) return; // #13019: a newer load owns the strip
            ReadScope.Current.ThrowIfCancellationRequested();
            _queryStatsSlicerData = data;
            /* #12805: the grid under the strip opens sorted by total duration, so the strip does too. */
            _queryStatsSlicerMetric = "TotalElapsed";
            foreach (var bucket in data) bucket.Value = bucket.TotalElapsed;
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(0, startUtc, endUtc, DateTime.UtcNow);
            if (data.Count == 0)
            {
                const string ownText = "No query statistics in this window.";
                var text = EmptyPanelText("query_stats", data.Count, ownText);
                var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(0, startUtc, endUtc);
                await ShowEmptyStripWatchedAsync(QueryStatsSlicer, load, QueryStatsWindowTruncatedBanner, ownText, text == ownText ? null : text,
                    () => JudgeCollectorAsync("query_stats", windowStart, windowEnd));
                ReadScope.Current.ThrowIfCancellationRequested(); // the grid's sentence below reads the strip
                mine?.TakeStrip();
            }
            else
            {
                mine?.TakeStrip();
                QueryStatsSlicer.LoadData(data, "Total Duration (ms)", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd), runs, storedStart);
            }
            UpdateQueryStatsEmptyMessage();

            if (mine?.GridNeedsWholeRange(QueryStatsSlicer.IsNarrowed) == true)
                OnQueryStatsSlicerChanged(QueryStatsSlicer, new Controls.SlicerRangeEventArgs(startUtc, endUtc, carried: true));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] LoadQueryStatsSlicerAsync failed: {ex.Message}");
            SettleFailedStrip(mine, QueryStatsSlicer);
        }
    }

    private async void OnQueryStatsSlicerChanged(object? sender, Controls.SlicerRangeEventArgs e)
    {
        if (e.Carried && _queryStatsReads.LoadsAnotherChoice(CurrentComparisonChoice)) return;
        if (!_queryStatsReads.TryBeginPick(e.Carried, out var mine)) return;
        await (_queryStatsReads.Picking = PickQueryStatsAsync(e, mine));
    }

    private async System.Threading.Tasks.Task PickQueryStatsAsync(Controls.SlicerRangeEventArgs e, StripGridReads.Ticket mine)
    {
        using var bars = _cpuByDatabase?.WaitForPage();
        var comparison = BeginComparison(TopQueriesByDurationSubTabIndex, e);
        /* #11847: runs in the pass's scope when a failed load raises the pick again, see OnBlockingSlicerChanged. */
        await ReadScope.RunHandlerAsync(() => RunSlicerPickAsync(e, mine, async () =>
        {
            var (databases, tag) = (SelectedDatabaseFilter, _queryTagChoice);
            var queryStats = await StripReadAsync("QueryStats", e.StartUtc, () => ReadTopQueriesAsync(0, e.ReadStartUtc, e.EndUtc));
            var emptyText = await WatchedGridTextAsync(mine, "query_stats", queryStats.Count, NoRowsInWindowText, (e.StartUtc, e.EndUtc));
            if (!mine.TakeGrid()) return;
            EndQueriesFailure(TopQueriesByDurationSubTabIndex, queryStats.Count);
            PerformanceMonitor.Ui.EmptyState.SetText(QueryStatsGrid, emptyText);
            _queryStatsFilterMgr!.UpdateData(queryStats);
            KeepRowsRange(QueryStatsGrid, e.ReadStartUtc, e.EndUtc);
            RenewCpuByDatabase((mine.Choice, e.ReadStartUtc, e.EndUtc), e.ReadStartUtc, e.EndUtc, databases, tag);
            TabFirstLoad.RowsHanded();
            UpdateQueryStatsEmptyMessage(queryStats.Count);
            /* #4284: the comparison reads UTC collection_time directly, with no offset conversion of its own
               (same as the banner below), so it takes e.StartUtc/e.EndUtc, the selection's own UTC bounds. */
            await RefreshQueryStatsComparisonAsync(comparison, e.StartUtc, e.EndUtc);
            if (!mine.IsNewest) return;
            await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStats, QueryStatsWindowTruncatedBanner, e.StartUtc, e.EndUtc, mine: mine);
        }),
            ex => FailQueriesPick(TopQueriesByDurationSubTabIndex, mine, ex, comparison));
    }

    // ── Query Store Slicer ──

    private string _queryStoreSlicerMetric = "TotalCpu";
    private List<TimeSliceBucket>? _queryStoreSlicerData;

    /// <summary>#11695: the one Query Store by Duration read in flight on this tab. The grid read of a refresh pass, the strip read
    /// (loaded without waiting for it) and the grid read of a slicer range pick each go through it, so a second read starts only when the first ends.</summary>
    internal QueryStoreReadGate QueryStoreReads { get; } = new();

    /// <summary>#11757: the answer of this tab's last Query Store by Duration grid read, served again by the next Refresh when nothing it reads has changed.
    /// Its probes run before <see cref="QueryStoreReads"/>, so an answer served again never waits behind the strip or another read.</summary>
    private readonly QueryStoreKeptAnswer _queryStoreKept = new();

    /// <summary>
    /// The Query Store strip's load. #11757: a newer request that supersedes the refresh pass takes the strip's read out of the gate's
    /// queue or interrupts its statement, so the next read does not wait behind it. A stopped strip draws nothing.
    /// </summary>
    private System.Threading.Tasks.Task LoadQueryStoreSlicerAsync(StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null) =>
        ReadWhileShownAsync(() => ReadQueryStoreSlicerAsync(mine, storedStartRead), ReadScope.Pass);

    private async System.Threading.Tasks.Task ReadQueryStoreSlicerAsync(StripGridReads.Ticket? mine, System.Threading.Tasks.Task<DateTime?>? storedStartRead)
    {
        if (mine is { OwnsStrip: false }) return;
        var ct = ReadScope.Current;
        var load = BeginStripLoad(QueryStoreSlicer);
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var data = await StripReadAsync("QueryStoreSlicer", fromDate, () => Task.Run(() => QueryStoreReads.RunAsync(() => _dataService.GetQueryStoreSlicerDataAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter, ct), ct)));
            if (mine is { OwnsStrip: false }) return;
            var runs = await StripRunsAsync("query_store", hoursBack, fromDate, toDate, data.Count, byIntervalStart: true);
            var storedStart = await StripStoredStartAsync(storedStartRead, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate).Item1);
            if (ct.IsCancellationRequested || mine is { OwnsStrip: false })
            {
                return;
            }

            _queryStoreSlicerData = data;
            _queryStoreSlicerMetric = "TotalElapsed";
            foreach (var bucket in data) bucket.Value = bucket.TotalElapsed;
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
            {
                var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                await ShowEmptyStripWatchedAsync(QueryStoreSlicer, load, QueryStoreWindowTruncatedBanner, QueryStoreEmptyWindowText, outranks: null,
                    () => JudgeCollectorAsync("query_store", windowStart, windowEnd));
                if (!ReadScope.IsCancelled) mine?.TakeStrip();
                if (ct.IsCancellationRequested || !IsNewestLoad(QueryStoreSlicer, load))
                {
                    return;
                }

                var healthSchedule = _queryStoreHealthSchedule();
                await ShowQueryStoreEmptyReasonAsync(
                    QueryStoreSlicer, _dataService, _serverId, _server.DisplayName,
                    healthSchedule?.Enabled ?? true,
                    healthSchedule?.FrequencyMinutes is int minutes and > 0
                        ? minutes
                        : PerformanceMonitor.Collectors.CollectorScheduleDefaults.All["query_store_health"].FrequencyMinutes);
            }
            else
            {
                mine?.TakeStrip();
                QueryStoreSlicer.LoadData(data, "Total Duration (ms)", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd), runs, storedStart, byIntervalStart: true);
            }

            if (mine?.GridNeedsWholeRange(QueryStoreSlicer.IsNarrowed) == true)
                OnQueryStoreSlicerChanged(QueryStoreSlicer, WholeRange(hoursBack, fromDate, toDate));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] LoadQueryStoreSlicerAsync failed: {ex.Message}");
            SettleFailedStrip(mine, QueryStoreSlicer);
        }
    }

    /// <summary>What the Query Store panel says over a window that holds no rows.</summary>
    internal const string QueryStoreEmptyWindowText = PerformanceMonitor.Common.McpHelpers.QueryStoreNoIntervalInPanelWindowShort;

    /// <summary>Asks the store why the Query Store panel's window is empty and shows it on the slicer (#8541). A readable
    /// secondary Lite does not collect from gets the <c>get_query_store_top</c> sentence. Otherwise a
    /// <c>query_store_health</c> capture older than <see cref="QueryStoreSnapshotStaleness.Threshold"/> gets the stale
    /// sentence. Reads run off the UI thread. The empty sentence stays if there is no reason or a read fails, and nothing
    /// shows if the slicer moved on.</summary>
    internal static async System.Threading.Tasks.Task ShowQueryStoreEmptyReasonAsync(
        Controls.TimeRangeSlicerControl slicer, LocalDataService dataService, int serverId, string serverName, bool healthCollectorEnabled, int healthIntervalMinutes)
    {
        ArgumentNullException.ThrowIfNull(slicer);
        ArgumentNullException.ThrowIfNull(dataService);
        ArgumentNullException.ThrowIfNull(serverName);
        ArgumentOutOfRangeException.ThrowIfNegative(healthIntervalMinutes);

        var shown = slicer.EmptyText;
        if (shown is null)
        {
            return;
        }

        var (readableSecondary, staleCapture) = await System.Threading.Tasks.Task.Run(async () =>
        {
            try
            {
                if (await PerformanceMonitorLite.Mcp.McpRuntimePrecondition.QueryStoreReadableSecondaryMessageAsync(dataService, serverId, serverName) is { } secondary)
                {
                    return (ReadableSecondary: (string?)secondary, StaleCapture: (string?)null);
                }

                var captures = await dataService.GetLatestQueryStoreHealthAsync(serverId);
                return (
                    ReadableSecondary: (string?)null,
                    StaleCapture: captures.Count == 0
                        ? null
                        : QueryStoreSnapshotStaleness.PanelNote(
                            DateTime.SpecifyKind(captures[0].CaptureTime, DateTimeKind.Utc), DateTime.UtcNow, "query_store_health",
                            healthCollectorEnabled, healthIntervalMinutes));
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                AppLogger.Info("ServerTab", $"[{serverName}] ShowQueryStoreEmptyReasonAsync failed: {ex.Message}");
                return (ReadableSecondary: (string?)null, StaleCapture: (string?)null);
            }
        });
        /* #12805: the panel keeps the capture's age in view. The collector's schedule goes to the tooltip. */
        var text = readableSecondary ?? shown;
        string? detail = null;
        if (readableSecondary is null)
        {
            detail = shown == QueryStoreEmptyWindowText ? PerformanceMonitor.Common.McpHelpers.QueryStoreNoIntervalInPanelWindow : null;
            if (staleCapture is not null)
            {
                detail = (detail ?? shown) + " " + staleCapture;
                text += " " + PerformanceMonitor.Common.ShortText.FirstSentence(staleCapture, max: 0);
            }
        }

        if ((readableSecondary ?? detail) is not null && ReferenceEquals(slicer.EmptyText, shown))
        {
            slicer.ShowEmpty(text, detail);
        }
    }

    private async void OnQueryStoreSlicerChanged(object? sender, Controls.SlicerRangeEventArgs e)
    {
        if (e.Carried && _queryStoreGridReads.LoadsAnotherChoice(CurrentComparisonChoice)) return;
        if (!_queryStoreGridReads.TryBeginPick(e.Carried, out var mine)) return;
        await (_queryStoreGridReads.Picking = PickQueryStoreAsync(e, mine));
    }

    private async System.Threading.Tasks.Task PickQueryStoreAsync(Controls.SlicerRangeEventArgs e, StripGridReads.Ticket mine)
    {
        var comparison = BeginComparison(QueryStoreByDurationSubTabIndex, e);
        /* #11847: runs in the pass's scope when the strip carries a selection, see OnBlockingSlicerChanged. */
        await ReadScope.RunHandlerAsync(() => RunSlicerPickAsync(e, mine, async () =>
        {
            var qsData = await Task.Run(() => QueryStoreReads.RunAsync(() => QueryTagGrid.ReadAsync(_dataService, _serverId, _queryTagChoice, tags => _dataService.GetQueryStoreTopQueriesAsync(_serverId, 0, 50, e.StartUtc, e.EndUtc, SelectedDatabaseFilter, tags: tags)), ReadScope.Current));
            var emptyText = await WatchedGridTextAsync(mine, "query_store", qsData.Count, NoRowsInWindowText, (e.StartUtc, e.EndUtc));
            if (!mine.TakeGrid()) return;
            EndQueriesFailure(QueryStoreByDurationSubTabIndex, qsData.Count);
            PerformanceMonitor.Ui.EmptyState.SetText(QueryStoreGrid, emptyText);
            BindQueryStoreRows(qsData);
            KeepRowsRange(QueryStoreGrid, e.StartUtc, e.EndUtc);
            TabFirstLoad.RowsHanded();
            /* #4284: UTC comparison and banner bounds -- see the twin comment in OnQueryStatsSlicerChanged above. */
            await RefreshQueryStoreComparisonAsync(comparison, e.StartUtc, e.EndUtc);
            if (!mine.IsNewest) return;
            await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QueryStoreStats, QueryStoreWindowTruncatedBanner, e.StartUtc, e.EndUtc, mine: mine);
        }),
            ex => FailQueriesPick(QueryStoreByDurationSubTabIndex, mine, ex, comparison));
    }

    // ── Procedure Stats Slicer ──

    private string _procStatsSlicerMetric = "TotalCpu";
    private List<TimeSliceBucket>? _procStatsSlicerData;

    private System.Threading.Tasks.Task LoadProcStatsSlicerAsync(StripGridReads.Ticket? mine = null, System.Threading.Tasks.Task<DateTime?>? storedStartRead = null) =>
        ReadWhileShownAsync(() => ReadProcStatsSlicerAsync(mine, storedStartRead));

    private async System.Threading.Tasks.Task ReadProcStatsSlicerAsync(StripGridReads.Ticket? mine, System.Threading.Tasks.Task<DateTime?>? storedStartRead)
    {
        if (mine is { OwnsStrip: false }) return;
        var load = BeginStripLoad(ProcStatsSlicer);
        try
        {
            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();

            var data = await StripReadAsync("ProcStatsSlicer", fromDate, () => Task.Run(() => _dataService.GetProcStatsSlicerDataAsync(_serverId, hoursBack, fromDate, toDate, SelectedDatabaseFilter)));
            if (mine is { OwnsStrip: false }) return;
            var runs = await StripRunsAsync("procedure_stats", hoursBack, fromDate, toDate, data.Count);
            var storedStart = await StripStoredStartAsync(storedStartRead, LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate).Item1);
            if (mine is { OwnsStrip: false }) return; // #13019: a newer load owns the strip
            ReadScope.Current.ThrowIfCancellationRequested();
            _procStatsSlicerData = data;
            _procStatsSlicerMetric = "TotalElapsed";
            foreach (var bucket in data) bucket.Value = bucket.TotalElapsed;
            var (slicerStart, slicerEnd) = PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
            if (data.Count == 0)
            {
                const string ownText = "No procedure statistics in this window.";
                var text = EmptyPanelText("procedure_stats", data.Count, ownText);
                var (windowStart, windowEnd) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
                await ShowEmptyStripWatchedAsync(ProcStatsSlicer, load, ProcStatsWindowTruncatedBanner, ownText, text == ownText ? null : text,
                    () => JudgeRelationForBannerAsync(QueryWindowRelation.ProcedureStats, windowStart, windowEnd, overRows: false));
                if (!ReadScope.IsCancelled) mine?.TakeStrip();
            }
            else
            {
                mine?.TakeStrip();
                ProcStatsSlicer.LoadData(data, "Total Duration (ms)", slicerStart, slicerEnd, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(slicerStart, slicerEnd), runs, storedStart);
            }

            if (mine?.GridNeedsWholeRange(ProcStatsSlicer.IsNarrowed) == true)
                OnProcStatsSlicerChanged(ProcStatsSlicer, WholeRange(hoursBack, fromDate, toDate));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] LoadProcStatsSlicerAsync failed: {ex.Message}");
            SettleFailedStrip(mine, ProcStatsSlicer);
        }
    }

    private async void OnProcStatsSlicerChanged(object? sender, Controls.SlicerRangeEventArgs e)
    {
        if (e.Carried && _procStatsReads.LoadsAnotherChoice(CurrentComparisonChoice)) return;
        if (!_procStatsReads.TryBeginPick(e.Carried, out var mine)) return;
        await (_procStatsReads.Picking = PickProcStatsAsync(e, mine));
    }

    private async System.Threading.Tasks.Task PickProcStatsAsync(Controls.SlicerRangeEventArgs e, StripGridReads.Ticket mine)
    {
        var comparison = BeginComparison(TopProceduresSubTabIndex, e);
        /* #11847: runs in the pass's scope when a failed load raises the pick again, see OnBlockingSlicerChanged. */
        await ReadScope.RunHandlerAsync(() => RunSlicerPickAsync(e, mine, async () =>
        {
            var (procStats, procLeftOut) = await StripReadAsync("ProcStats", e.StartUtc, () => ReadTopProceduresAsync(0, e.ReadStartUtc, e.EndUtc));
            var emptyText = await ProcStatsGridTextAsync(mine, procStats.Count, (e.StartUtc, e.EndUtc));
            if (!mine.TakeGrid()) return;
            EndQueriesFailure(TopProceduresSubTabIndex, procStats.Count);
            PerformanceMonitor.Ui.EmptyState.SetText(ProcedureStatsGrid, emptyText);
            _procStatsFilterMgr!.UpdateData(procStats);
            KeepRowsRange(ProcedureStatsGrid, e.ReadStartUtc, e.EndUtc);
            TabFirstLoad.RowsHanded();
            /* #4284: UTC comparison and banner bounds -- see the twin comment in OnQueryStatsSlicerChanged above. */
            await RefreshProcStatsComparisonAsync(comparison, e.StartUtc, e.EndUtc);
            if (!mine.IsNewest) return;
            await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.ProcedureStats, ProcStatsWindowTruncatedBanner, e.StartUtc, e.EndUtc, overRows: procStats.Count > 0, mine: mine);
            if (!mine.IsNewest) return;
            HideBannerSaidByStrip(ProcStatsSlicer, ProcStatsWindowTruncatedBanner, procStats.Count);
            await UpdateProcStatsLeftOutBannerAsync(procStats.Count, procLeftOut, e.StartUtc, e.EndUtc, mine);
        }),
            ex => FailQueriesPick(TopProceduresSubTabIndex, mine, ex, comparison));
    }
}
