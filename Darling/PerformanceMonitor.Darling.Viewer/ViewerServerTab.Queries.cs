/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Ui;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

using SnapshotRunReach = PerformanceMonitor.Collectors.SnapshotRunReach;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries tab's sub-tab dispatch. The index constants match <c>QueriesSubTabControl</c> in
/// <c>ViewerServerTab.xaml</c> one for one. A sub-tab switch reloads only the newly visible sub-tab.
/// </summary>
public partial class ViewerServerTab
{
    /* Queries sub-tab order — matches Lite's QueriesSubTabControl (W1f-2), keeping Query Heatmap last, the
       Darling-only LIVE "Current Active Queries" tab inserted right after the stored "Active Queries" tab,
       the Query Store Regressions grid (Dashboard parity) inserted right after Query Store — matching
       the Dashboard's Query Store → Query Store Regressions adjacency — and the Darling-only Query Store
       Clutter grid (#3797) after that: Performance Trends, Active Queries, Current Active Queries (live),
       the three grids, Query Store Regressions, Query Store Clutter, Plan Corrections, Query Heatmap. Every
       reference below uses the NAMED constant, so inserting a tab only shifts these values — no
       literal-index caller needs touching. */
    private const int PerformanceTrendsSubTabIndex = 0;
    private const int ActiveQueriesSubTabIndex = 1;
    private const int CurrentActiveQueriesSubTabIndex = 2;
    private const int TopQueriesSubTabIndex = 3;
    private const int TopProceduresSubTabIndex = 4;
    private const int QueryStoreSubTabIndex = 5;
    private const int QueryStoreRegressionsSubTabIndex = 6;
    /* #3797, inserted after Query Store Regressions: the per-database clutter view answers the question the
       two Query Store grids above raise, and it is Darling-only for now — Lite has every input and no port
       */
    private const int QueryStoreClutterSubTabIndex = 7;
    private const int PlanCorrectionsSubTabIndex = 8;
    private const int QueryHeatmapSubTabIndex = 9;

    private string _queryStatsSlicerMetric = "TotalCpu";
    private List<TimeSliceBucket>? _queryStatsSlicerData;
    private int _queryStatsRowCount;

    /// <summary>
    /// The Top Queries grid's own empty sentence (<see cref="TopQueriesEmptyText"/>), for when the strip above it has samples
    /// and the ranking returned no row. The range load records the count and the strip load words the sentence, and the slicer
    /// handler does both. The strip's sentence stands when the window holds no samples, and nothing shows over the comparison grid.
    /// </summary>
    private void UpdateQueryStatsEmptyMessage(int? rowCount = null)
    {
        if (rowCount.HasValue) _queryStatsRowCount = rowCount.Value;
        if (QueryStatsSlicer.EmptyText is not null) return;
        var text = QueryStatsGrid.Visibility == Visibility.Visible
            ? TopQueriesEmptyText.Text(_queryStatsRowCount, QueryStatsSlicer.HasData)
            : null;
        PerformanceMonitor.Ui.EmptyState.SetMessage(QueryStatsEmptyMessage, text ?? "");
        QueryStatsEmptyMessage.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }
    private string _procStatsSlicerMetric = "TotalCpu";
    private List<TimeSliceBucket>? _procStatsSlicerData;
    private string _queryStoreSlicerMetric = "TotalCpu";
    private List<TimeSliceBucket>? _queryStoreSlicerData;

    /* #8549: the plan the interval table served the Query Store slicer with on the last range load, or null when raw served it.
       A slicer drag re-reads the grid alone, so its banner names the slicer's start from this. */
    private QueryStoreIntervalWide.WideReadPlan? _queryStoreSlicerPlan;

    /// <summary>
    /// Wires the Queries tab from the constructor: the grids' bar-cell maxima hook (<see cref="SetupBarCellMaxes"/>) and each
    /// slicer's RangeChanged handler.
    /// </summary>
    private void InitializeQueriesTab()
    {
        SetupBarCellMaxes();

        QueryStatsSlicer.RangeChanged += OnQueryStatsSlicerChanged;
        ProcStatsSlicer.RangeChanged += OnProcStatsSlicerChanged;
        QueryStoreSlicer.RangeChanged += OnQueryStoreSlicerChanged;

        /* W1f-2 sub-tabs: theme the trend + heatmap charts up front, build the heatmap hover popup +
           drill-down menu, and wire the Active Queries slicer (each in its own partial). */
        InitializeQueryTrendCharts();
        InitializeActiveQueriesTab();
        InitializeQueryHeatmap();

        /* Default sub-tab is Performance Trends (no comparison), so start the Compare combo disabled. */
        UpdateCompareDropdownState();
    }

    /// <summary>Tears down the W1f-2 sub-tabs' chart hover helpers — forwarded from the tab's single
    /// <see cref="Dispose"/> so the whole tab tears down through one path.</summary>
    private void DisposeQueriesTabHelpers()
    {
        _barCellMaxesWatch?.Release();
        DisposeQueryTrendHelpers();
    }

    /// <summary>
    /// A Queries sub-tab switch reloads through <see cref="RefreshActiveInnerTabAsync"/> (as <see cref="BlockingSubTabs_SelectionChanged"/>).
    /// Gated on <see cref="System.Windows.FrameworkElement.IsLoaded"/> and the sub-TabControl's own selection, so build-time and
    /// bubbled selections (the child grids, the Compare combo) are ignored.
    /// </summary>
    private async void QueriesSubTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!ReferenceEquals(e.OriginalSource, QueriesSubTabControl) || !IsLoaded)
        {
            return;
        }

        var pickedAt = System.Diagnostics.Stopwatch.GetTimestamp();

        /* Comparison applies only to the three grid sub-tabs; disable the Compare combo elsewhere. */
        UpdateCompareDropdownState();

        /* A drill-down (heatmap / per-chart / Overview lane) switches to Active Queries programmatically and
           loads its own filtered snapshot; skip the auto-refresh so it doesn't clobber that via an async race
           (the guard is set/cleared around the tab switches in NavigateToActiveQueriesForWindowAsync). */
        if (_suppressDrillDownAutoRefresh)
        {
            return;
        }

        BeginPickedComparison(); // #13800: the choice can have changed on another tab
        /* #11683: the pick is when the reader's wait starts, so the clock of the load it starts counts from here. */
        _subTabPickedAt = pickedAt;
        await RefreshAfterSubTabPickAsync();
    }

    /// <summary>
    /// Loads the Queries tab's ACTIVE sub-tab only: Top Queries, Top Procedures and Query Store each read their grid, slicer
    /// and comparison over the toolbar's window. The shell's <see cref="LoadInnerTabAsync"/> owns the try/catch.
    /// </summary>
    private async Task LoadQueriesAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc, tierNowUtc) = GetWindowUtcWithTierClock();

        switch (QueriesSubTabControl.SelectedIndex)
        {
            case PerformanceTrendsSubTabIndex:
                await LoadPerformanceTrendsAsync(startUtc, endUtc, tierNowUtc, timer);
                break;
            case ActiveQueriesSubTabIndex:
                await LoadActiveQueriesAsync(startUtc, endUtc, timer);
                break;
            case CurrentActiveQueriesSubTabIndex:
                /* LIVE, on-demand only — never auto-fetch on tab selection or a toolbar-range refresh (a live
                   server hit is an explicit operator action). The Refresh button drives the fetch; the tab keeps
                   its last snapshot / hint until then. */
                break;
            case TopProceduresSubTabIndex:
                await LoadTopProceduresAsync(startUtc, endUtc, timer);
                break;
            case QueryStoreSubTabIndex:
                await LoadQueryStoreAsync(startUtc, endUtc, timer);
                break;
            case QueryStoreRegressionsSubTabIndex:
                await LoadQueryStoreRegressionsAsync(startUtc, endUtc, timer);
                break;
            case QueryStoreClutterSubTabIndex:
                await LoadQueryStoreClutterAsync(startUtc, endUtc, timer);
                break;
            case PlanCorrectionsSubTabIndex:
                await LoadPlanCorrectionsAsync(startUtc, endUtc, timer);
                break;
            case QueryHeatmapSubTabIndex:
                await LoadQueryHeatmapAsync(startUtc, endUtc, timer);
                break;
            case TopQueriesSubTabIndex:
            default:
                await LoadTopQueriesAsync(startUtc, endUtc, timer);
                break;
        }
    }

    /// <summary>Walk finding D15: hands a started store read to a load's phase clock (<see cref="ViewerLoadTimer"/>) and back
    /// unchanged. #5555: the clock is the one <see cref="LoadInnerTabAsync"/> passes down to the loader it calls, never a field,
    /// so a read that starts outside that load (a Daily Summary drill, a slicer drag) passes null and is the task itself: it can
    /// not land in another load's line or rename it.</summary>
    internal static Task<T> Timed<T>(ViewerLoadTimer? timer, string phase, Task<T> read) => timer?.Track(phase, read) ?? read;

    /// <summary>#9887: the store reads of the Queries sub-tabs the slow-load line times, so a test can hand a sub-tab a read it holds and count what the line names.
    /// A member left null reads the data service, and the property below is null in the product.</summary>
    internal sealed record QueriesSubTabReads
    {
        public Func<DateTime, DateTime, Task<ViewerRoutedRead<ViewerQueryStatsRow>>>? TopQueriesGrid { get; init; }
        public Func<DateTime, DateTime, Task<IReadOnlyList<DatabaseCpu>>>? TopQueriesCpuByDatabase { get; init; }
        public Func<DateTime, DateTime, Task<ViewerRoutedRead<ViewerProcedureStatsRow>>>? TopProceduresGrid { get; init; }
        public Func<DateTime, DateTime, Task<(List<ViewerQueryStoreRow> Rows, QueryStoreIntervalWide.WideReadPlan? Plan)>>? QueryStoreGrid { get; init; }
        public Func<DateTime, DateTime, Task<List<TimeSliceBucket>>>? TopQueriesSlicer { get; init; }
        public Func<DateTime, DateTime, Task<List<TimeSliceBucket>>>? TopProceduresSlicer { get; init; }
        public Func<DateTime, DateTime, Task<(List<TimeSliceBucket> Buckets, QueryStoreIntervalWide.WideReadPlan? Plan)>>? QueryStoreSlicer { get; init; }
        /* #11493: the comparison reads, handed (current start, current end, baseline start, baseline end). */
        public Func<DateTime, DateTime, DateTime, DateTime, Task<List<QueryStatsComparisonItem>>>? QueryStatsComparison { get; init; }
        public Func<DateTime, DateTime, DateTime, DateTime, Task<List<ProcedureStatsComparisonItem>>>? ProcStatsComparison { get; init; }
        public Func<DateTime, DateTime, DateTime, DateTime, Task<List<QueryStatsComparisonItem>>>? QueryStoreComparison { get; init; }
        /* #13344: why a baseline has no rows and where the stored ones start, handed (baseline start, baseline end). */
        public Func<DateTime, DateTime, Task<(WatchVerdict Verdict, DateTime? DataStart)>>? EmptyBaseline { get; init; }
        public Func<DateTime, DateTime, Task<WatchVerdict>>? ComparedRange { get; init; }
        /* #13665: the databases whose Query Store stopped, handed (start, end) of one compared period. */
        public Func<DateTime, DateTime, Task<IReadOnlyList<QueryStoreStop>?>>? QueryStoreStops { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? RegressionsDataStart { get; init; }
        public Func<DateTime, DateTime, Task<ViewerQueryStoreRegressionsRead>>? Regressions { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? ClutterDataStart { get; init; }
        public Func<DateTime, DateTime, Task<ViewerDataService.QueryStoreClutterResult>>? Clutter { get; init; }
        public Func<Task<(string? ReadableSecondary, string? StaleCapture)>>? ClutterEmptyReason { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? PlanCorrectionsDataStart { get; init; }
        public Func<DateTime, DateTime, Task<List<PlanCorrectionRow>>>? PlanCorrections { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? HeatmapDataStart { get; init; }
        public Func<HeatmapMetric, DateTime, DateTime, Task<HeatmapResult>>? Heatmap { get; init; }
        /* #13019: the grid reads of a strip pick on three grids outside the Queries sub-tabs above. */
        public Func<DateTime, DateTime, Task<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)>>? ActiveQueriesLoad { get; init; }
        public Func<DateTime, DateTime, Task<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)>>? ActiveQueriesPick { get; init; }
        public Func<Task<(DateTime? BatchTime, List<ViewerQuerySnapshotRow> Rows)>>? ActiveQueriesLatest { get; init; }
        /* #13682, #13703: what the run behind that batch did not read, handed the batch's time. */
        public Func<DateTime, Task<SnapshotRunReach?>>? ActiveQueriesLatestReach { get; init; }
        /* #13720: what the runs of a range did not read, handed (start, end) and the picked databases. */
        public Func<DateTime, DateTime, IReadOnlyList<string>, Task<PerformanceMonitor.Collectors.SnapshotRangeReach>>? ActiveQueriesRangeReach { get; init; }
        public Func<Task<bool>>? LongQueryTraceEnabled { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? LongQueriesDataStart { get; init; }
        public Func<DateTime, DateTime, Task<List<ViewerLongQueryRow>>>? LongQueries { get; init; }
        public Func<DateTime, DateTime, Task<ViewerBlockedProcessReportsRead>>? BlockedProcessLoad { get; init; }
        public Func<DateTime, DateTime, Task<List<ViewerDeadlockRow>>>? DeadlockLoad { get; init; }
        public Func<DateTime, DateTime, Task<ViewerBlockedProcessReportsRead>>? BlockedProcessPick { get; init; }
        public Func<DateTime, DateTime, Task<List<ViewerDeadlockRow>>>? DeadlockPick { get; init; }
    }

    /// <summary>A test's stand-in for the Queries sub-tabs' reads; null in the product.</summary>
    internal QueriesSubTabReads? QueriesReadsOverride { get; set; }

    /// <summary>#9887: <see cref="Timed{T}"/> for a read whose result wraps its rows (the regressions and clutter reads answer a record), so
    /// the slow-load line counts them. <paramref name="rowsOf"/> runs only once the read has succeeded.</summary>
    internal static Task<T> Timed<T>(ViewerLoadTimer? timer, string phase, Task<T> read, Func<T, long?> rowsOf) => timer?.Track(phase, read, rowsOf) ?? read;

    /// <summary><see cref="Timed{T}"/> for a task with no result (a join of several reads, or a read the caller awaits for effect).</summary>
    internal static Task Timed(ViewerLoadTimer? timer, string phase, Task read) => timer?.Track(phase, read) ?? read;

    /// <summary>#8549: runs a stretch of client work (a grid build, a chart draw) as a named step on the load's clock, so a slow load's line says
    /// which step kept the UI thread busy. With no clock (a refresh that is not an inner-tab load) it is just the work.</summary>
    internal static void ClientStep(ViewerLoadTimer? timer, string step, Action work)
    {
        /* #9194: a load whose sub-tab was left draws nothing more, so no chart or grid on it is half drawn. */
        ViewerReadScope.Current.ThrowIfCancellationRequested();

        if (timer is null)
        {
            work();
            return;
        }

        timer.Step(step, work);
    }

    /// <summary>#13019: the order of each grid's loads and strip picks, so an older one that ends late draws nothing.</summary>
    private readonly StripGridReads _queryStatsReads;
    private readonly StripGridReads _procStatsReads;
    private readonly StripGridReads _queryStoreReads;

    /// <summary>#13019: after a failed load or strip read, the strip raises its pick again or says it did not load (<see cref="StripGridReads.Ticket.StripAfterFailure"/>).</summary>
    private void SettleFailedStrip(StripGridReads.Ticket mine, TimeRangeSlicerControl strip)
    {
        if (ViewerReadScope.Current.IsCancellationRequested)
        {
            return;
        }

        switch (mine.StripAfterFailure(strip.IsNarrowed ? strip.SelectionStartUtc : null, strip.IsNarrowed ? strip.SelectionEndUtc : null))
        {
            case StripGridReads.AfterFailure.RaisePick:
                strip.RaiseSelection();
                break;
            case StripGridReads.AfterFailure.EmptyStrip:
                EmptyStrip(strip, StripNotLoadedText);
                break;
        }

        /* #13885: no newer load reads the strip for this choice, so it does not go on saying "Loading...". */
        if (strip.IsShowingLoading && mine.OwnsStrip && ReadChoice.IsCurrent)
        {
            EmptyStrip(strip, StripNotLoadedText);
        }
    }

    private void EmptyStrip(TimeRangeSlicerControl strip, string text)
    {
        /* A sort redraws the strip from this data, so it goes too. */
        if (strip == QueryStatsSlicer) _queryStatsSlicerData = null;
        else if (strip == ProcStatsSlicer) _procStatsSlicerData = null;
        else if (strip == QueryStoreSlicer) _queryStoreSlicerData = null;
        else if (strip == ActiveQueriesSlicer) _activeQueriesSlicerData = null;
        else if (strip == BlockingSlicer) _blockingSlicerData = null;
        strip.ShowEmpty(text);
    }

    /// <summary>
    /// #13806: a load or a pick failed before it drew, so the rows of the earlier range go through <paramref name="emptyGrid"/>. A failed load
    /// takes the strip too, unless a pick of the same choice still reads. False when nothing was emptied: the read was cancelled, it had
    /// drawn, or a newer read has the grid.
    /// </summary>
    private bool EmptyAfterFailedRead(StripGridReads.Ticket mine, Exception ex, bool isLoad, TimeRangeSlicerControl strip, Action emptyGrid)
    {
        if (ex is OperationCanceledException || ViewerReadScope.Current.IsCancellationRequested || mine.Drew || !mine.EmptiesGridAfterFailure())
        {
            return false;
        }

        var stripGoes = isLoad && !mine.PickStillReads;
        if (stripGoes)
        {
            /* An older pick of another choice draws nothing from here on. */
            mine.TakeGrid();
        }

        if (stripGoes || !strip.HasData)
        {
            /* The Active Queries strip hands its text to the grid's own cell. The other grids have the comparison's text above it. */
            EmptyStrip(strip, strip == ActiveQueriesSlicer ? GridNotLoadedText : StripNotLoadedText);
        }

        emptyGrid();
        return true;
    }

    private Task LoadTopQueriesAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null) =>
        WithComparisonAsync(QueryStatsGrid, QueryStatsComparisonGrid, startUtc, endUtc, () => ReadTopQueriesAsync(startUtc, endUtc, timer));

    private async Task ReadTopQueriesAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        timer?.Surface = "Queries > Top Queries by Duration";
        var choice = CurrentComparisonChoice;
        var mine = _queryStatsReads.BeginLoad(startUtc, endUtc, choice);
        using var bars = _cpuByDatabase?.WaitForPage();
        var tagFilter = await TagFilterOrEmptyGridAsync(mine, QueryStatsSlicer, () => EmptyFailedQueryStatsGrid(choice));
        var floorTask = Timed(timer, "data start", _dataService.GetQueryStatsWindowFloorAsync(_server.ServerId, startUtc, endUtc));
        var databases = SelectedDatabaseFilter;
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.TopQueriesGrid?.Invoke(startUtc, endUtc) ?? _dataService.GetTopQueriesByCpuRoutedAsync(_server.ServerId, startUtc, endUtc, databaseNames: databases, tags: tagFilter), read => read.Rows.Count);
        /* Walk finding D15: the slicer's read does not depend on the grid's, so it starts beside it and is awaited after the grid
           is bound. It used to start only once the grid read was in, which put its whole round trip behind the grid's. */
        var slicerTask = Timed(timer, "slicer read", QueriesReadsOverride?.TopQueriesSlicer?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        /* #11493: the comparison read uses neither the grid's answer nor the slicer's, so it starts beside them (null when Compare is None) and
           is awaited where it was before. It used to start only once both were in, which put its whole round trip behind theirs. */
        var comparison = StartQueryStatsComparison(startUtc, endUtc, tagFilter, timer)?.For(choice);
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            if (mine.TakeGrid())
            {
                ClearNotLoadedText(QueryStatsGrid, QueryStatsComparisonGrid, QueryStatsEmptyText);
                _queryStatsFilterMgr!.UpdateData(rows);
                KeepRowsRange(QueryStatsGrid, startUtc, endUtc);
                RenewCpuByDatabase(choice with { Compare = 0 }, startUtc, endUtc, databases, tagFilter);
                _queryStatsRowCount = rows.Count;
            }

            SetDefaultSortIfNone(QueryStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
            /* #4231 stage 3: an hourly-routed page holds no per-caller detail (see
               ViewerDataService.GetTopQueriesByCpuTierAsync) — the raw-floor banner (#4231 stage 1/2) and this
               tier disclosure are independent facts, so both may show at once (a window aged past raw AND
               routed to hourly). */
            var served = QueryStatsHourlyServedOnLoad(read, startUtc, endUtc, out var slicerReadsRollup);
            var floor = await DataStartOrNullAsync(floorTask, "Query Stats");
            if (mine.IsNewest)
            {
                UpdateTruncationBanner(QueryStatsTruncationBanner, floor, startUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdges), served);
            }

            /* #13865: read once, after the rows and the banner are up, and used by the banner and the strip. */
            var reachesBack = served is null ? false : await read.RollupReachesBack();
            if (reachesBack == true && mine.IsNewest)
            {
                var quiet = read.AsQuietStart();
                UpdateTruncationBanner(QueryStatsTruncationBanner, floor, startUtc, HourlyBannerSuffix(quiet.Tier, quiet.IoRoute, quiet.HourlyEdges),
                    QueryStatsHourlyServedOnLoad(quiet, startUtc, endUtc, out _));
            }

            if (!mine.OwnsStrip)
            {
                _ = ViewerDataService.ObserveAsync(slicerTask);
                _ = comparison?.Observe();
                return;
            }

            _queryStatsSlicerReadsRollup = slicerReadsRollup;
            await LoadQueryStatsSlicerAsync(mine, startUtc, endUtc, slicerReadsRollup && reachesBack != false ? null : StripSourceStart(floor, served), slicerTask,
                () => Timed(timer, "slicer read (retry)", _dataService.GetQueryStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter)), timer);
            if (mine.GridNeedsWholeRange(QueryStatsSlicer.IsNarrowed))
            {
                OnQueryStatsSlicerChanged(QueryStatsSlicer, new SlicerRangeEventArgs(startUtc, endUtc, carried: true));
            }
        }
        catch (Exception ex)
        {
            /* #5555: the grid's own error is the one the user sees, and at once. The slicer read is still observed, so a
               fault in it is not left unobserved, but nothing waits for it. */
            _ = ViewerDataService.ObserveAsync(slicerTask);
            _ = comparison?.Observe();
            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, QueryStatsSlicer, () => EmptyFailedQueryStatsGrid(choice)))
            {
                SettleFailedStrip(mine, QueryStatsSlicer);
            }

            throw;
        }

        await ApplyQueryStatsComparisonAsync(comparison, mine);
    }

    /// <summary>#4231 stage 3: the Queries-tab grid header's hourly-routing disclosure — appended to the
    /// existing "Showing since" banner (#4278) rather than a new widget, per the lane's ruling.</summary>
    private const string HourlyTierSuffix = ". Aggregated hourly: per-caller detail, reads, writes, spills and min/max CPU and duration are not kept, so they show blank";

    /// <summary>#5329: the same disclosure when the io hourly rollup served the grid: it keeps logical reads, physical reads
    /// and logical writes (the grid fills them), so those are not named as blank.</summary>
    private const string HourlyIoTierSuffix = ". Aggregated hourly: per-caller detail, spills and min/max CPU and duration are not kept, so they show blank";

    /// <summary>
    /// #5329: the banner suffix an hourly-routed grid carries: <see cref="HourlyTierSuffix"/> plus the window's real edges
    /// (<see cref="ViewerDataService.HourlyEdges"/>) in the display clock. Null for a raw read. An hourly read whose
    /// edges did not move carries the tier suffix alone.
    /// </summary>
    internal static string? HourlyBannerSuffix(string tier, bool ioRoute, HourlyWindowEdges.Edges? edges)
    {
        if (tier != "hourly")
        {
            return null;
        }

        var suffix = ioRoute ? HourlyIoTierSuffix : HourlyTierSuffix;
        return edges is { } moved ? $"{suffix}. {QueryTagUsageNotes.Hourly(moved, QueryTagUsageNotes.Stamper(1))}" : suffix;
    }

    /// <summary>
    /// What an hourly-routed grid covers, for <see cref="UpdateTruncationBanner"/> (#5329): it starts at this server's first
    /// rollup bucket (<paramref name="FirstBucket"/>, null when none), not the raw floor. <paramref name="SlicerReadsRollup"/>
    /// means the slicer above reads the same rollup and so starts there too (#10111).
    /// </summary>
    internal readonly record struct HourlyServed(DateTime? FirstBucket, bool SlicerReadsRollup = false);

    /// <summary>#10111: whether the Top Queries strip in view read the hourly rollup, as its last load decided.</summary>
    private bool _queryStatsSlicerReadsRollup;

    /// <summary>#10111: whether the Top Procedures strip in view read the hourly rollup, as its last load decided.</summary>
    private bool _procStatsSlicerReadsRollup;

    /// <summary>The <see cref="HourlyServed"/> of a routed read, or null for a raw one (whose banner names raw's floor).</summary>
    internal static HourlyServed? HourlyServedOf(string tier, DateTime? firstBucket, bool slicerReadsRollup = false) =>
        tier == "hourly" ? new HourlyServed(firstBucket, slicerReadsRollup) : null;

    /// <summary>#10111: what a Top Queries load tells its banner about the read. The strip above the grid was read for the load's window, so
    /// whether it reads the hourly rollup is decided here from that window and returned in <paramref name="slicerReadsRollup"/>, for the slicer
    /// changes that follow to carry (<see cref="QueryStatsHourlyServedOnSlicerChange"/>).</summary>
    internal static HourlyServed? QueryStatsHourlyServedOnLoad(ViewerRoutedRead<ViewerQueryStatsRow> read, DateTime startUtc, DateTime endUtc, out bool slicerReadsRollup)
    {
        slicerReadsRollup = ViewerDataService.QueryStatsSlicerReadsRollup(read.Tier, read.IoRoute, startUtc, endUtc);
        return HourlyServedOf(read.Tier, read.HourlyFirstBucket, slicerReadsRollup);
    }

    /// <summary>#10111: what a Top Queries slicer change tells its banner. The strip in view is the one the last load read, so its source is
    /// the one that load decided (<paramref name="loadedSlicerReadsRollup"/>), not one worked out from the selection.</summary>
    internal static HourlyServed? QueryStatsHourlyServedOnSlicerChange(ViewerRoutedRead<ViewerQueryStatsRow> read, bool loadedSlicerReadsRollup) =>
        HourlyServedOf(read.Tier, read.HourlyFirstBucket, loadedSlicerReadsRollup);

    /// <summary>#10111: <see cref="QueryStatsHourlyServedOnLoad"/> for the Top Procedures grid.</summary>
    internal static HourlyServed? ProcStatsHourlyServedOnLoad(ViewerRoutedRead<ViewerProcedureStatsRow> read, DateTime startUtc, DateTime endUtc, out bool slicerReadsRollup)
    {
        slicerReadsRollup = ViewerDataService.ProcStatsSlicerReadsRollup(read.Tier, read.IoRoute, startUtc, endUtc);
        return HourlyServedOf(read.Tier, read.HourlyFirstBucket, slicerReadsRollup);
    }

    /// <summary>#10111: <see cref="QueryStatsHourlyServedOnSlicerChange"/> for the Top Procedures grid.</summary>
    internal static HourlyServed? ProcStatsHourlyServedOnSlicerChange(ViewerRoutedRead<ViewerProcedureStatsRow> read, bool loadedSlicerReadsRollup) =>
        HourlyServedOf(read.Tier, read.HourlyFirstBucket, loadedSlicerReadsRollup);

    private const string ProcedureStatsEmptyText = "No procedure executions in this window.";

    /* #13050: what the empty Top Procedures grid was told of its range, so the strip above it does not ask again. Null when the grid has rows. */
    private (DateTime StartUtc, DateTime EndUtc, bool ReadRaw, string? Sentence)? _procStatsGridNote;

    /// <summary>#12948: an empty grid says so when no run in the range succeeded.</summary>
    private async Task SetProcedureStatsEmptyTextAsync(ViewerRoutedRead<ViewerProcedureStatsRow> read, DateTime startUtc, DateTime endUtc, StripGridReads.Ticket mine)
    {
        if (!mine.IsNewest)
        {
            return;
        }

        _procStatsGridNote = null;
        if (read.Rows.Count == 0)
        {
            var readRaw = read.Tier == "raw";
            var claim = await EmptyRoutedRangeNoteAsync("procedure_stats", startUtc, endUtc, readRaw);
            if (mine.IsNewest)
            {
                _procStatsGridNote = (startUtc, endUtc, readRaw, claim);
                EmptyState.SetText(ProcedureStatsGrid, claim ?? ProcedureStatsEmptyText);
            }
        }
    }

    private Task LoadTopProceduresAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null) =>
        WithComparisonAsync(ProcedureStatsGrid, ProcStatsComparisonGrid, startUtc, endUtc, () => ReadTopProceduresAsync(startUtc, endUtc, timer));

    private async Task ReadTopProceduresAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        timer?.Surface = "Queries > Top Procedures by Duration";
        var choice = CurrentComparisonChoice;
        var mine = _procStatsReads.BeginLoad(startUtc, endUtc, choice);
        var tagFilter = await TagFilterOrEmptyGridAsync(mine, ProcStatsSlicer, () => EmptyFailedProcStatsGrid(choice));
        var floorTask = Timed(timer, "data start", _dataService.GetProcedureStatsWindowFloorAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.TopProceduresGrid?.Invoke(startUtc, endUtc) ?? _dataService.GetTopProceduresByCpuRoutedAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter), read => read.Rows.Count);
        var slicerTask = Timed(timer, "slicer read", QueriesReadsOverride?.TopProceduresSlicer?.Invoke(startUtc, endUtc) ?? _dataService.GetProcStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        /* #11493: the comparison read starts beside the grid and slicer reads (see LoadTopQueriesAsync). */
        var comparison = StartProcStatsComparison(startUtc, endUtc, tagFilter, timer)?.For(choice);
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Procedure Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            await SetProcedureStatsEmptyTextAsync(read, startUtc, endUtc, mine);
            if (mine.TakeGrid())
            {
                ClearNotLoadedText(ProcedureStatsGrid, ProcStatsComparisonGrid, ProcedureStatsEmptyText);
                _procStatsFilterMgr!.UpdateData(rows);
                KeepRowsRange(ProcedureStatsGrid, startUtc, endUtc);
            }

            SetDefaultSortIfNone(ProcedureStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
            /* #4231 stage 3b: an hourly-routed page holds no object_type/sql_handle/plan_handle — the raw-floor
               banner and this tier disclosure are independent facts, same reasoning as the Queries sub-tab. */
            var served = ProcStatsHourlyServedOnLoad(read, startUtc, endUtc, out var slicerReadsRollup);
            var floor = await DataStartOrNullAsync(floorTask, "Procedure Stats");
            if (mine.IsNewest)
            {
                UpdateTruncationBanner(ProcStatsTruncationBanner, floor, startUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdges), served);
                await UpdateProcStatsLeftOutBannerAsync(read, startUtc, endUtc, mine, timer);
            }

            /* #13865: read once, after the rows and the banner are up, and used by the banner and the strip. */
            var reachesBack = served is null ? false : await read.RollupReachesBack();
            if (reachesBack == true && mine.IsNewest)
            {
                var quiet = read.AsQuietStart();
                UpdateTruncationBanner(ProcStatsTruncationBanner, floor, startUtc, HourlyBannerSuffix(quiet.Tier, quiet.IoRoute, quiet.HourlyEdges),
                    ProcStatsHourlyServedOnLoad(quiet, startUtc, endUtc, out _));
            }

            if (!mine.OwnsStrip)
            {
                _ = ViewerDataService.ObserveAsync(slicerTask);
                _ = comparison?.Observe();
                return;
            }

            _procStatsSlicerReadsRollup = slicerReadsRollup;
            await LoadProcStatsSlicerAsync(mine, startUtc, endUtc, slicerReadsRollup && reachesBack != false ? null : StripSourceStart(floor, served), slicerTask,
                () => Timed(timer, "slicer read (retry)", _dataService.GetProcStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter)), timer);
            if (mine.GridNeedsWholeRange(ProcStatsSlicer.IsNarrowed))
            {
                OnProcStatsSlicerChanged(ProcStatsSlicer, new SlicerRangeEventArgs(startUtc, endUtc, carried: true));
            }
        }
        catch (Exception ex)
        {
            /* #5555: the grid's own error is the one the user sees, and at once. The slicer read is still observed, so a
               fault in it is not left unobserved, but nothing waits for it. */
            _ = ViewerDataService.ObserveAsync(slicerTask);
            _ = comparison?.Observe();
            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, ProcStatsSlicer, () => EmptyFailedProcStatsGrid(choice)))
            {
                SettleFailedStrip(mine, ProcStatsSlicer);
            }

            throw;
        }

        await ApplyProcStatsComparisonAsync(comparison, mine);
    }

    /// <summary>
    /// #6651 (#5633 item 4): says what the Top Procedures read left out. The ranking skips databases the server does not list,
    /// so the page names them (the words the web page and get_top_procedures_by_cpu use), and an EMPTY page says only that no
    /// procedure ran in a database the server still has, from the collector's run history. Collapsed when nothing was left out.
    /// </summary>
    private async Task UpdateProcStatsLeftOutBannerAsync(ViewerRoutedRead<ViewerProcedureStatsRow> read, DateTime startUtc, DateTime endUtc, StripGridReads.Ticket mine, ViewerLoadTimer? timer = null)
    {
        CollectorRunFacts? facts = null;
        WatchVerdict? watched = null;
        if (read.Rows.Count == 0 && read.LeftOutDatabases is { Count: > 0 })
        {
            /* #9887: the run-history read of an empty page is a store read, so the slow-load line books it and does not call it client work. */
            facts = await Timed(timer, "run facts read", _dataService.GetProcedureStatsRunFactsAsync(_server.ServerId, startUtc, endUtc));
            /* #13750: too few runs can be a new collector or a pruned run history. */
            watched = facts.HasDeltaBaseline ? null
                : await Timed(timer, "watched range read", _dataService.JudgeWatchedRangeAsync(_server.ServerId, "procedure_stats", null, startUtc, endUtc, BannerTime));
        }

        if (!mine.IsNewest)
        {
            return;
        }

        var text = DatabasesLeftOut.ProcedureBanner(read.LeftOutDatabases, read.Rows.Count, facts, (int)Math.Max(1, Math.Round((endUtc - startUtc).TotalHours)), watched);
        ProcStatsLeftOutBanner.Text = text ?? "";
        ProcStatsLeftOutBanner.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }

    private Task LoadQueryStoreAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null) =>
        WithComparisonAsync(QueryStoreGrid, QueryStoreComparisonGrid, startUtc, endUtc, () => ReadQueryStoreAsync(startUtc, endUtc, timer));

    private async Task ReadQueryStoreAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        timer?.Surface = "Queries > Query Store by Duration";
        var choice = CurrentComparisonChoice;
        var mine = _queryStoreReads.BeginLoad(startUtc, endUtc, choice);
        var tagFilter = await TagFilterOrEmptyGridAsync(mine, QueryStoreSlicer, () => EmptyFailedQueryStoreGrid(choice));
        var floorTask = Timed(timer, "data start", _dataService.GetQueryStoreWindowFloorAsync(_server.ServerId, startUtc, endUtc));
        /* #3953 clause 4: only a genuine custom range is a literal end the gate must honor against
           applied_through. A preset's endUtc is GetWindowUtc()'s own DateTime.UtcNow (the viewer's clock, not
           the store's), so passing it as a literal here would send a slow-clocked viewer to raw on every
           ordinary read (M1) — null tells the gate this end is open. */
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.QueryStoreGrid?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreTopQueriesWithReachAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, literalEndUtc: IsCustomRange ? endUtc : null, tags: tagFilter), read => read.Rows.Count);
        /* Walk finding D15: the slicer's read starts beside the grid's (see LoadTopQueriesAsync). */
        var slicerTask = Timed(timer, "slicer read", QueriesReadsOverride?.QueryStoreSlicer?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreSlicerWithReachAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        /* #11493: the comparison read starts beside the grid and slicer reads (see LoadTopQueriesAsync). */
        var comparison = StartQueryStoreComparison(startUtc, endUtc, tagFilter, timer)?.For(choice);
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Store");
            var (rows, widePlan) = dataReadTask.Result;
            if (mine.TakeGrid())
            {
                ClearNotLoadedText(QueryStoreGrid, QueryStoreComparisonGrid, null);
                _queryStoreFilterMgr!.UpdateData(rows);
                KeepRowsRange(QueryStoreGrid, startUtc, endUtc);
            }

            SetDefaultSortIfNone(QueryStoreGrid, "TotalDurationMs", ListSortDirection.Descending);
            /* #8549: the banner names the slicer's start from the source that served the slicer, so it is written once that read has answered. */
            var slicerPlan = await QueryStoreSlicerPlanAsync(slicerTask);
            /* #9287: the slow-load line says what each read read: closed days from the rollups, the rest from the interval table. */
            if (widePlan?.Source is { } gridSource)
            {
                timer?.NotePhase("grid read", gridSource.Describe());
            }

            if (slicerPlan?.Source is { } slicerSource)
            {
                timer?.NotePhase("slicer read", slicerSource.Describe());
            }

            var floor = await DataStartOrNullAsync(floorTask, "Query Store");
            if (mine.IsNewest)
            {
                ShowQueryStoreStart(floor, startUtc, endUtc, widePlan, slicerPlan);
            }

            if (!mine.OwnsStrip)
            {
                _ = ViewerDataService.ObserveAsync(slicerTask);
                _ = comparison?.Observe();
                return;
            }

            _queryStoreSlicerPlan = slicerPlan;
            await LoadQueryStoreSlicerAsync(mine, startUtc, endUtc, floor, slicerTask, timer);
            if (mine.GridNeedsWholeRange(QueryStoreSlicer.IsNarrowed))
            {
                OnQueryStoreSlicerChanged(QueryStoreSlicer, new SlicerRangeEventArgs(startUtc, endUtc, carried: true));
            }
        }
        catch (Exception ex)
        {
            /* #5555: the grid's own error is the one the user sees, and at once. The slicer read is still observed, so a
               fault in it is not left unobserved, but nothing waits for it. */
            _ = ViewerDataService.ObserveAsync(slicerTask);
            _ = comparison?.Observe();
            /* #13010: the strip's read failed after the grid's answered, so the comparison on screen is of the range before. Checked before
               the strip is settled, because that can start a pick. */
            if (ex is not OperationCanceledException && mine.IsNewest && !mine.PickDrewMeanwhile && choice == CurrentComparisonChoice && QueryStoreComparisonGrid.Visibility == Visibility.Visible)
            {
                HideComparison(QueryStoreGrid, QueryStoreComparisonGrid);
            }

            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, QueryStoreSlicer, () => EmptyFailedQueryStoreGrid(choice)))
            {
                SettleFailedStrip(mine, QueryStoreSlicer);
            }

            throw;
        }

        await ApplyQueryStoreComparisonAsync(comparison, mine);
    }

    /// <summary>
    /// #4231: the Queries-tab grid header's "Showing since &lt;effective start&gt;" disclosure, shown when <paramref name="floor"/>
    /// sits past <see cref="RawWindowFloor.IsTruncated"/>'s slack after <paramref name="requestedStartUtc"/>, collapsed otherwise.
    /// The time is <c>yyyy-MM-dd HH:mm:ss</c> in the display zone on the invariant culture (<see cref="BannerTime"/>).
    /// <para>#12998: a plan whose start is at or after <paramref name="rangeEndUtc"/> covers none of the range. The table can still
    /// hold rows of it that the gate cannot prove, so the banner says no complete history, and names where that starts and why.</para>
    /// </summary>
    internal static void UpdateTruncationBanner(TextBlock banner, DateTime? floor, DateTime requestedStartUtc, string? tierSuffix = null,
        HourlyServed? hourly = null, QueryStoreIntervalWide.WideReadPlan? widePlan = null, QueryStoreIntervalWide.WideReadPlan? slicerPlan = null,
        DateTime? rangeEndUtc = null, TimeZoneInfo? zone = null)
    {
        static string StartsAt(QueryStoreIntervalWide.WideReadPlan plan) =>
            $"it starts {BannerTime(plan.ReadStart)}{QueryStoreIntervalWide.BannerReason(plan.StartBound)}";

        if (widePlan is { UseTable: true } gridPlan && gridPlan.ReadStart >= rangeEndUtc)
        {
            banner.Text = $"No complete Query Store history for this range, {StartsAt(gridPlan)}";
            banner.Visibility = Visibility.Visible;
            return;
        }

        if (slicerPlan is { UseTable: true } sliced && sliced.ReadStart >= rangeEndUtc)
        {
            /* The slicer has no start in the range. Raw's floor is the grid's own only when raw served the grid. */
            UpdateTruncationBanner(banner, widePlan is null ? floor : null, requestedStartUtc, tierSuffix, hourly, widePlan);
            banner.Text = banner.Visibility == Visibility.Visible
                ? $"{banner.Text} · slicer: no complete history for this range, {StartsAt(sliced)}"
                : $"Slicer: no complete history for this range, {StartsAt(sliced)}";
            banner.Visibility = Visibility.Visible;
            return;
        }

        /* #4689: when the interval table served, the rows start at the plan's EffectiveStart, not at raw's
           floor. The banner names that start and the bound that set it, and the slicer's start beside it when
           the slicer starts somewhere else.
           #8549: the slicer's start is its own source's. The interval table serves the Query Store slicer over a
           window of seven days or more, and a shorter one raw no longer holds (slicerPlan is the plan that served it). The Top Queries and Top Procedures
           slicers read the hourly rollup the grid reads when HourlyServed.SlicerReadsRollup says so, and raw
           otherwise. So the slicer's start is that plan's EffectiveStart, the grid's first bucket, or raw's floor.
           A slicer that starts at the instant "Showing since" names is not named again.
           #5329: the same shape when the HOURLY rollups served: the grid starts at this server's first bucket
           (the Query Stats / Procedure Stats arms' per-server probe), so "Showing since" names that start and raw's
           floor is named as the slicer's. An hourly read that found no bucket has no start to name (the grid is
           empty), and an hourly start inside the slack is the hour alignment alone, which the edges note states. */
        DateTime? servedStart = widePlan?.EffectiveStart;
        var startReason = servedStart is null ? string.Empty : QueryStoreIntervalWide.BannerReason(widePlan!.Value.StartBound);
        var hourlyServed = servedStart is null && hourly is not null;
        if (hourlyServed)
        {
            servedStart = hourly!.Value.FirstBucket;
        }

        var slicerTableStart = slicerPlan?.EffectiveStart;
        if (servedStart is not null || hourlyServed)
        {
            var wideTruncated = RawWindowFloor.IsTruncated(servedStart, requestedStartUtc);
            /* The grid's start here is servedStart, so the floor is the slicer's alone: the interval table's start
               when that table served the slicer, raw's otherwise. A truncated one is named whether or not the grid
               itself was cut.
               #10111: a slicer that reads the rollup the grid reads starts at the grid's first bucket, or at a raw row
               before it in the partial hour at the window's start. Raw's floor is not its start, so it is not named as
               one. With no bucket in the window that slicer shows raw rows only, and raw's floor stays its start. */
            floor = StripSourceStart(floor, hourlyServed ? hourly : null, slicerPlan);
            var slicerTruncated = RawWindowFloor.IsTruncated(floor, requestedStartUtc);
            if (wideTruncated || slicerTruncated || !string.IsNullOrEmpty(tierSuffix))
            {
                var slicerSince = slicerTruncated
                    ? BannerTime(RawWindowFloor.EffectiveStart(floor, requestedStartUtc))
                    : null;
                /* #5329: "the grid shows the full window" is the wide plan's claim and is true only there. On the hourly
                   route the edges note in the suffix says where the grid really starts and stops, so the claim would
                   contradict it, and an empty grid (no bucket) has no start to name at all. */
                string text;
                if (wideTruncated)
                {
                    var showingSince = BannerTime(servedStart!.Value);
                    text = $"Showing since {showingSince}{startReason}"
                        + (widePlan?.Source?.BannerNote() is { } rollupNote ? $", {rollupNote}" : string.Empty)
                        + (slicerSince is null || slicerSince == showingSince ? string.Empty : $", slicer since {slicerSince}");
                }
                else if (hourlyServed && hourly!.Value.FirstBucket is null)
                {
                    text = slicerSince is null ? "No rollup bucket in the window" : $"Slicer since {slicerSince}";
                }
                else if (hourlyServed)
                {
                    text = $"Showing {BannerTime(requestedStartUtc)}"
                        + (slicerSince is null ? string.Empty : $", slicer since {slicerSince}");
                }
                else
                {
                    text = slicerSince is null
                        ? $"Showing {BannerTime(requestedStartUtc)}"
                        : $"Slicer since {slicerSince} (the grid shows the full window)";
                }

                banner.Text = text + tierSuffix;
                banner.Visibility = Visibility.Visible;
            }
            else
            {
                banner.Visibility = Visibility.Collapsed;
            }

            return;
        }

        var truncated = RawWindowFloor.IsTruncated(floor, requestedStartUtc);
        /* #8549: raw served the grid and the interval table served the slicer (the grid's gate said raw, the slicer's
           said the table). A cut table start is the slicer's, named beside the grid's unless it is the same instant. */
        /* #13514: a list that is not on the open tab's clock passes its own zone. */
        var gridSince = !truncated ? null
            : zone is null ? BannerTime(RawWindowFloor.EffectiveStart(floor, requestedStartUtc))
            : PerformanceMonitor.Ui.DisplayZone.Format(RawWindowFloor.EffectiveStart(floor, requestedStartUtc), zone, "yyyy-MM-dd HH:mm:ss");
        var tableSlicerSince = RawWindowFloor.IsTruncated(slicerTableStart, requestedStartUtc)
            ? BannerTime(RawWindowFloor.EffectiveStart(slicerTableStart, requestedStartUtc))
            : null;
        if (tableSlicerSince == gridSince)
        {
            tableSlicerSince = null;
        }

        /* #4231 stage 3: the raw-floor truncation and the hourly-tier suffix are independent facts (a window
           can be BOTH aged past raw's floor and routed to the hourly rollup) — so the banner shows whenever
           either is true, not only when the raw floor was cut. */
        if (!truncated && tableSlicerSince is null && string.IsNullOrEmpty(tierSuffix))
        {
            banner.Visibility = Visibility.Collapsed;
            return;
        }

        if (tableSlicerSince is not null)
        {
            banner.Text = (truncated
                ? $"Showing since {gridSince}, slicer since {tableSlicerSince}"
                : $"Slicer since {tableSlicerSince} (the grid shows the full window)") + tierSuffix;
        }
        else
        {
            banner.Text = truncated
                ? $"Showing since {gridSince}{tierSuffix}"
                : $"Showing {BannerTime(requestedStartUtc)}{tierSuffix}";
        }

        banner.Visibility = Visibility.Visible;
    }

    /// <summary>#13855: the start the Query Store grid's banner names, which the comparison's note repeats (<see cref="StoredStartAsShown"/>). Null when it names none.</summary>
    private DateTime? _queryStoreShownStart;

    private void ShowQueryStoreStart(DateTime? floor, DateTime startUtc, DateTime endUtc, QueryStoreIntervalWide.WideReadPlan? widePlan, QueryStoreIntervalWide.WideReadPlan? slicerPlan)
    {
        UpdateTruncationBanner(QueryStoreTruncationBanner, floor, startUtc, widePlan: widePlan, slicerPlan: slicerPlan, rangeEndUtc: endUtc);
        var start = widePlan?.EffectiveStart ?? floor;
        _queryStoreShownStart = start >= endUtc || RawWindowFloor.IsTruncated(start, startUtc) ? start : null;
    }

    /// <summary>
    /// #8549: the plan the interval table served the Query Store slicer with, or null when raw served it. Null too when the slicer's
    /// read failed: the load's own await of that read reports the failure, and the banner then names no slicer start of the table's.
    /// </summary>
    internal static async Task<QueryStoreIntervalWide.WideReadPlan?> QueryStoreSlicerPlanAsync(
        Task<(List<TimeSliceBucket> Buckets, QueryStoreIntervalWide.WideReadPlan? Plan)> slicerRead)
    {
        try
        {
            return (await slicerRead).Plan;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// The "Showing since" instant in the display zone with the ambiguous-hour offset, but on the invariant culture, as Lite's
    /// banner and the web's notice are: a non-Gregorian calendar would print another year. It shows seconds, since a
    /// whole-minute note could print the range's own start minute. Every such note on the server tab uses this.
    /// </summary>
    internal static string BannerTime(DateTime naiveUtc) =>
        PerformanceMonitor.Ui.DisplayZone.Format(naiveUtc, ViewerTimeHelper.CurrentDisplayZone(), "yyyy-MM-dd HH:mm:ss");

    /// <summary>
    /// Where a data-start probe says the data starts, or null when the probe throws. The probe only drives the "Showing since"
    /// disclosure, so its failure must not unwind the refresh past the slicer, comparison or charts that follow. The answer goes
    /// to <see cref="UpdateTruncationBanner"/>, for which a null floor names no cut, the failure is logged
    /// (<paramref name="warn"/>, <see cref="ViewerLogger.Warn"/> by default), and the refresh goes on.
    /// </summary>
    internal static async Task<DateTime?> DataStartOrNullAsync(Task<DateTime?> probe, string surface, Action<string, string>? warn = null) =>
        (await DataStartAnswerAsync(probe, surface, warn)).Start;

    /// <summary>
    /// <see cref="DataStartOrNullAsync"/> with the two kinds of nothing kept apart (#4966): a probe that found no coverage answers
    /// null with <c>Failed</c> false, and one that threw answers null with <c>Failed</c> true (logged the same way). An event
    /// surface needs the difference: with no coverage it still names the earliest event it lists, and after a failure it names
    /// nothing (<see cref="ViewerEventDataStart.Of"/>).
    /// </summary>
    internal static async Task<(bool Failed, DateTime? Start)> DataStartAnswerAsync(Task<DateTime?> probe, string surface, Action<string, string>? warn = null)
    {
        try
        {
            return (false, await probe);
        }
        catch (OperationCanceledException)
        {
            /* A tab that cancelled its own superseded load (#8549) cancelled the probe too: no banner for it and no warning. */
            return (false, null);
        }
        catch (Exception ex)
        {
            (warn ?? ViewerLogger.Warn)(
                "ViewerServerTab",
                $"{surface}: the data-start probe failed, so no \"Showing since\" banner is shown | {ex.GetType().Name}: {ex.Message}");
            return (true, null);
        }
    }

    /// <summary>
    /// Loads the Query Store Regressions grid, the Dashboard's baseline-vs-recent view, over the toolbar's window. It has no
    /// slicer, comparison or overlay, because the read is already a contrast and not a single time series. #9889: the default
    /// sort is Total Impact descending, the order the caption names and the read ranks its top rows in. It is a grid-view-only
    /// SortDescription and does NOT touch the read's additional-duration ORDER BY.
    /// </summary>
    private async Task LoadQueryStoreRegressionsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #9887: the slow-load line names this sub-tab and its reads, so the store time of a slow open is not booked as client work. */
        timer?.Surface = "Queries > Query Store Regressions";
        /* #4966: the probe starts beside the read and asks about the baseline window (the data layer keys it there), and the banner
           step compares its answer with that window's start. The rows are ranked by added duration, not by time, so they name no
           earlier start and the cap rule does not apply. */
        var floorTask = Timed(timer, "data start", QueriesReadsOverride?.RegressionsDataStart?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreRegressionsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var floorReadTask = Timed(timer, "grid read", QueriesReadsOverride?.Regressions?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreRegressionsWithScopeAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter,
            literalEndUtc: IsCustomRange ? endUtc : null, /* #5809: the interval table gate's clause 4, as the grid passes it (#3953). */
            dataStartProbe: floorTask), /* #6750: the rates divide from the data start the banner names. */
            regressions => regressions.Rows.Count);
        try
        {
            /* #11683: a first open builds the grid's template, its 35 columns and their headers, which is UI-thread work that
               would otherwise run unnamed behind the bind. Both reads are in flight, so the build runs beside the store's share, and the line names it. */
            if (!_queryStoreRegressionsGridBuilt)
            {
                ClientStep(timer, "build regressions grid", BuildQueryStoreRegressionsGrid);
            }
        }
        catch
        {
            _ = ViewerDataService.ObserveAsync(floorReadTask);
            _ = ViewerDataService.ObserveAsync(floorTask);
            throw;
        }

        await AwaitGridReadAsync(floorReadTask, floorTask, "Query Store Regressions", QueryStoreRegressionsGrid, QueryStoreRegressionsTruncationBanner,
            () => ShowQueryStoreRegressionsRows(new ViewerQueryStoreRegressionsRead([], null)));
        var read = floorReadTask.Result;
        /* #6750: when the interval tables served below raw's floor, the banner names where the cost baseline started, not raw's floor.
           The read has awaited the probe already, so swapping the task here loses nothing. */
        floorTask = ServedStartOr(read, floorTask);
        var gridNamesStart = false;
        if (read.Rows.Count == 0)
        {
            var claim = await EmptyRoutedRangeNoteAsync("query_store", startUtc, endUtc, readRaw: read.Source == "raw");
            var afterRange = floorTask.IsCompletedSuccessfully ? QueryStoreRegressionsStartAfterRangeText(floorTask.Result, endUtc) : null;
            gridNamesStart = claim is null && afterRange is not null;
            EmptyState.SetText(QueryStoreRegressionsGrid, claim ?? afterRange ?? QueryStoreRegressionsEmptyText);
        }

        ShowQueryStoreRegressionsRows(read);
        KeepRowsRange(QueryStoreRegressionsGrid, startUtc, endUtc);
        await ShowQueryStoreRegressionsDataStartAsync(QueryStoreRegressionsTruncationBanner, floorTask, startUtc, endUtc, gridNamesStart);
        AddQueryStoreRegressionsEmptyBaselineNote(QueryStoreRegressionsTruncationBanner, floorTask, startUtc, endUtc);
        AddQueryStoreRegressionsAfterEndNote(QueryStoreRegressionsTruncationBanner, read);
        SetQueryStoreRegressionsDefaultSort();
    }

    /// <summary>What a strip says when its read failed.</summary>
    internal const string StripNotLoadedText = PerformanceMonitor.Ui.ComparisonBaselineNote.StripNotLoaded;

    /// <summary>#13010: what an emptied grid says when its read failed.</summary>
    internal const string GridNotLoadedText = "This range did not load. The status bar says why.";

    /// <summary>#13010: awaits a grid's read. A failed one empties the grid, so the last range's rows, banner and empty text do not stand for this one.</summary>
    private static async Task AwaitGridReadAsync(
        Task read, Task<DateTime?> probe, string surface, DataGrid grid, TextBlock banner, Action clearRows)
    {
        try
        {
            await AwaitReadWatchingProbeAsync(read, probe, surface);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            EmptyState.SetText(grid, GridNotLoadedText);
            clearRows();
            banner.Visibility = Visibility.Collapsed;
            throw;
        }
    }

    /// <summary>What the Top Queries grid says with no rows.</summary>
    private const string QueryStatsEmptyText = "No rows in this window.";

    /// <summary>The count of a grid whose read failed: no sentence about an empty window is true of it.</summary>
    private const int RowsNotKnown = -1;

    /// <summary>The tag filter is a load's first read, so its failure empties the grid as the grid's own does.</summary>
    private async Task<QueryTagFilter> TagFilterOrEmptyGridAsync(StripGridReads.Ticket mine, TimeRangeSlicerControl strip, Action emptyGrid)
    {
        try
        {
            return await CurrentQueryTagFilterAsync();
        }
        catch (Exception ex)
        {
            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, strip, emptyGrid))
            {
                SettleFailedStrip(mine, strip);
            }

            throw;
        }
    }

    private void EmptyFailedQueryStatsGrid(ComparisonChoice choice) =>
        EmptyFailedGrid(QueryStatsGrid, QueryStatsComparisonGrid, choice, () =>
        {
            _queryStatsFilterMgr!.UpdateData([]);
            _cpuByDatabase?.Fail(EmptyState.NotLoadedText);
            UpdateQueryStatsEmptyMessage(RowsNotKnown);
            QueryStatsTruncationBanner.Visibility = Visibility.Collapsed;
        });

    private void EmptyFailedProcStatsGrid(ComparisonChoice choice) =>
        EmptyFailedGrid(ProcedureStatsGrid, ProcStatsComparisonGrid, choice, () =>
        {
            _procStatsGridNote = null;
            _procStatsFilterMgr!.UpdateData([]);
            ProcStatsTruncationBanner.Visibility = ProcStatsLeftOutBanner.Visibility = Visibility.Collapsed;
        });

    private void EmptyFailedQueryStoreGrid(ComparisonChoice choice) =>
        EmptyFailedGrid(QueryStoreGrid, QueryStoreComparisonGrid, choice, () =>
        {
            _queryStoreFilterMgr!.UpdateData([]);
            QueryStoreTruncationBanner.Visibility = Visibility.Collapsed;
        });

    /// <summary>
    /// #13010: empties both grids of a sub-tab with a comparison. The strip's empty message shares their cell, and <see cref="EmptyState"/>
    /// draws nothing beside it, so the sentence goes where the comparison's empty text stands. The comparison grid is left alone when the read was for
    /// another choice than the picked one: it waits for the newer load (#13800).
    /// </summary>
    private void EmptyFailedGrid(DataGrid grid, DataGrid comparisonGrid, ComparisonChoice choice, Action clearRows)
    {
        EmptyState.SetText(grid, GridNotLoadedText);
        clearRows();
        if (choice != CurrentComparisonChoice)
        {
            return;
        }

        _notLoadedChoices[grid] = PickedChoice;
        HideComparison(grid, comparisonGrid);
        ShowComparisonEmptyText(comparisonGrid, GridNotLoadedText);
        EmptyState.SetTextsHidden(grid, true); // the sentence shows once
    }

    /// <summary>The choice whose read failed, for each grid <see cref="EmptyFailedGrid"/> emptied.</summary>
    private readonly Dictionary<DataGrid, ComparisonChoice> _notLoadedChoices = [];

    /// <summary>#13885: <see cref="GridNotLoadedText"/> is about the choice whose read failed, so another choice takes it off before it says "Loading...".</summary>
    private void ClearOlderNotLoadedTexts()
    {
        void Clear(DataGrid grid, DataGrid comparisonGrid, string? ownText)
        {
            if (_notLoadedChoices.TryGetValue(grid, out var failed) && failed != PickedChoice)
            {
                _notLoadedChoices.Remove(grid);
                ClearNotLoadedText(grid, comparisonGrid, ownText);
            }
        }

        Clear(QueryStatsGrid, QueryStatsComparisonGrid, QueryStatsEmptyText);
        Clear(ProcedureStatsGrid, ProcStatsComparisonGrid, ProcedureStatsEmptyText);
        Clear(QueryStoreGrid, QueryStoreComparisonGrid, null);
    }

    /// <summary>#13010: takes <see cref="GridNotLoadedText"/> off a sub-tab once a read of its grid has answered. Call it before the rows are bound.</summary>
    private void ClearNotLoadedText(DataGrid grid, DataGrid comparisonGrid, string? ownText)
    {
        if (EmptyState.GetText(grid) == GridNotLoadedText)
        {
            EmptyState.SetText(grid, ownText);
        }

        if (ComparisonEmptyTextOf(comparisonGrid).Text != GridNotLoadedText)
        {
            return;
        }

        ShowComparisonEmptyText(comparisonGrid, null);
        if (!PanelOf(comparisonGrid).IsShown)
        {
            EmptyState.SetTextsHidden(grid, false);
            ComparisonBaselineNote.HideStripSentenceOverRows(StripMessageOf(comparisonGrid), grid);
        }
    }

    private bool _queryStoreRegressionsGridBuilt;

    /// <summary>
    /// #11683: applies the Query Store Regressions grid's template and lays it out once, on the first open, so the work of building its
    /// columns and headers is a named step of the load and runs while the store reads are in flight. A later load finds it built.
    /// </summary>
    internal void BuildQueryStoreRegressionsGrid()
    {
        if (_queryStoreRegressionsGridBuilt)
        {
            return;
        }

        _queryStoreRegressionsGridBuilt = true;
        QueryStoreRegressionsGrid.ApplyTemplate();
        QueryStoreRegressionsGrid.UpdateLayout();
    }

    /// <summary>The rows of one read, the databases it left out and the note that it stopped at its row cap (#9889).</summary>
    internal void ShowQueryStoreRegressionsRows(ViewerQueryStoreRegressionsRead read)
    {
        _queryStoreRegressionsFilterMgr!.UpdateData(read.Rows);
        ShowDatabasesLeftOutBanner(QueryStoreRegressionsLeftOutBanner, read.DatabasesLeftOut);
        var note = read.CapNote;
        QueryStoreRegressionsCapNote.Text = note ?? string.Empty;
        QueryStoreRegressionsCapNote.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>
    /// #9889: the grid opens by Total Impact, largest first, the order its caption names ("ranked by total added duration"). A sort the
    /// user chose is kept, as <see cref="SetDefaultSortIfNone"/> allows.
    /// </summary>
    internal void SetQueryStoreRegressionsDefaultSort() =>
        SetDefaultSortIfNone(QueryStoreRegressionsGrid, nameof(ViewerQueryStoreRegressionRow.AdditionalDurationMs), ListSortDirection.Descending);

    /// <summary>
    /// What the Query Store Regressions grid says when it has no rows. The read compares the range with the 7 days before it,
    /// so a range as long as the stored history has no earlier data to compare with and lists nothing, which is not always
    /// "nothing got worse".
    /// </summary>
    internal const string QueryStoreRegressionsEmptyText =
        "No regressions. A range that reaches the start of the stored Query Store data has nothing earlier to compare with.";

    /// <summary>
    /// The banner text for a grid whose read left databases out (#6654), or null when none were left out. The grid has no
    /// envelope to carry <see cref="DatabasesLeftOut.Note"/>, and without this a store whose only regressions were in a dropped
    /// database would show the empty text that blames the baseline window. At most <see cref="DatabasesLeftOut.MaxNamed"/> names,
    /// with the full count when there are more, and the way out in this grid's words (the database picker).
    /// </summary>
    internal static string? DatabasesLeftOutBannerText(IReadOnlyList<string>? leftOut)
    {
        var all = DatabasesLeftOut.Distinct(leftOut);
        if (all is null)
        {
            return null;
        }

        var named = DatabasesLeftOut.Named(all)!;
        var more = all.Count > named.Count
            ? string.Create(CultureInfo.InvariantCulture, $" ({all.Count} in all; the first {DatabasesLeftOut.MaxNamed} are listed)")
            : string.Empty;
        return "Left out of this grid: " + string.Join(", ", named) + more + ". The server's newest database snapshot no longer lists "
            + (all.Count == 1 ? "it" : "them") + " (dropped or detached since an earlier snapshot did). Pick the database in the filter to read its history.";
    }

    /// <summary>Shows <paramref name="banner"/> with <see cref="DatabasesLeftOutBannerText"/>, or collapses it when no database was left out.</summary>
    internal static void ShowDatabasesLeftOutBanner(TextBlock banner, IReadOnlyList<string>? leftOut)
    {
        var text = DatabasesLeftOutBannerText(leftOut);
        banner.Text = text ?? string.Empty;
        banner.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>
    /// Raises or hides the Query Store Regressions "Showing since" banner (#4966). The read compares the range with the 7 days
    /// before it, so the notice keys on that earlier window: a short baseline shows even when the range is covered whole.
    /// Internal so store-backed tests run the tab's step.
    /// </summary>
    /// <param name="banner">The grid's banner.</param>
    /// <param name="probe">The grid's data-start probe, started beside its read.</param>
    /// <param name="startUtc">The start of the RANGE the grid just drew (not of its baseline).</param>
    /// <param name="endUtc">The end of that range.</param>
    /// <param name="gridNamesStart">The empty grid already says the data starts after the range, so the banner does not repeat it (#13075).</param>
    internal static async Task ShowQueryStoreRegressionsDataStartAsync(
        TextBlock banner, Task<DateTime?> probe, DateTime startUtc, DateTime endUtc, bool gridNamesStart = false)
    {
        var since = await DataStartOrNullAsync(probe, "Query Store Regressions");
        if (QueryStoreRegressionsStartAfterRangeText(since, endUtc) is { } afterRange)
        {
            banner.Text = afterRange;
            banner.Visibility = gridNamesStart ? Visibility.Collapsed : Visibility.Visible;
            return;
        }

        UpdateTruncationBanner(banner, since, ViewerDataService.QueryStoreRegressionsBaselineStart(startUtc));
    }

    /// <summary>#13021: what the banner and the empty grid say when the stored data starts at or after the range's end, else null.</summary>
    internal static string? QueryStoreRegressionsStartAfterRangeText(DateTime? sinceUtc, DateTime endUtc) =>
        sinceUtc is { } since && since >= endUtc ? $"The stored Query Store data starts {BannerTime(since)}, after this range." : null;

    /// <summary>
    /// #6750: the start the regressions banner names. When the interval tables served below raw's floor, the read compared cost
    /// from <see cref="ViewerQueryStoreRegressionsRead.CostBaselineStart"/>, so the banner names that instant. Otherwise the raw probe.
    /// </summary>
    internal static Task<DateTime?> ServedStartOr(ViewerQueryStoreRegressionsRead read, Task<DateTime?> probe) =>
        read.CostBaselineStart is DateTime cost ? Task.FromResult<DateTime?>(cost) : probe;

    /// <summary>
    /// #6750: after <see cref="ShowQueryStoreRegressionsDataStartAsync"/>, a store that starts at or after the range's start has a
    /// baseline with no hours: timeouts and errors are flagged on recent runs alone, and cost only against a run that predates the
    /// window that was collected later. The banner says so, because "Showing since" alone read as a shorter baseline. A probe that
    /// failed or was cancelled adds nothing, since the first step already logged it. A start at or after <paramref name="endUtc"/>
    /// adds nothing either: the range holds no recent run to flag (#13021).
    /// </summary>
    internal static void AddQueryStoreRegressionsEmptyBaselineNote(TextBlock banner, Task<DateTime?> probe, DateTime startUtc, DateTime endUtc)
    {
        if (banner.Visibility == Visibility.Visible && probe.IsCompletedSuccessfully && probe.Result is DateTime since && since >= startUtc && since < endUtc)
        {
            banner.Text += QueryStoreRegressionsEmptyBaselineSuffix;
        }
    }

    /// <summary>#13005: adds <see cref="ViewerQueryStoreRegressionsRead.AfterEndNote"/> to the banner, and shows the banner when it has nothing else to say.</summary>
    internal static void AddQueryStoreRegressionsAfterEndNote(TextBlock banner, ViewerQueryStoreRegressionsRead read)
    {
        if (read.AfterEndNote is not { } note)
        {
            return;
        }

        banner.Text = banner.Visibility == Visibility.Visible ? banner.Text + " · " + note : note;
        banner.Visibility = Visibility.Visible;
    }

    /// <summary>What the regressions banner adds when the store starts at or after the range's start (#6750).</summary>
    internal const string QueryStoreRegressionsEmptyBaselineSuffix =
        ". The baseline holds no hours, so timeouts and errors are flagged on recent runs alone, and a cost flag can come only from a run before the window that was collected later";

    /// <summary>
    /// Loads the Plan Corrections grid (#1952), the engine's own automatic plan correction recommendations over the toolbar's
    /// window. It has no slicer or comparison, because the read is the engine's finding and not a time series. The default sort
    /// is the engine's score descending, in the grid view only, so the read's chronological ORDER BY stands.
    /// </summary>
    private async Task LoadPlanCorrectionsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #9887: the slow-load line names this sub-tab and its reads (see LoadQueryStoreRegressionsAsync). The read answers a list, so its rows are counted as they are. */
        timer?.Surface = "Queries > Plan Corrections";
        var dataStartTask = Timed(timer, "data start", QueriesReadsOverride?.PlanCorrectionsDataStart?.Invoke(startUtc, endUtc) ?? _dataService.GetPlanCorrectionsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.PlanCorrections?.Invoke(startUtc, endUtc) ?? _dataService.GetPlanCorrectionsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Plan Corrections");
        var rows = dataReadTask.Result;
        if (rows.Count == 0)
        {
            ApplyPlanCorrectionEmptyTexts(PlanCorrectionTarget());
            /* Where the version has no automatic tuning, the grid already says so. */
            if (_planCorrectionOwnText == PlanCorrectionsQuietWindowText
                && await Timed(timer, "watched range read", EmptyRangeNoteAsync("plan_correction", startUtc, endUtc)) is { } note)
            {
                PerformanceMonitor.Ui.EmptyState.SetText(PlanCorrectionGrid, note);
            }
        }

        _planCorrectionFilterMgr!.UpdateData(rows);
        /* #4966: the notice names the earlier of the coverage start and the earliest row shown. A full grid left out recommendations
           and not hours, so its limit goes beside that notice (#13802). */
        await ShowEventDataStartAsync(PlanCorrectionsTruncationBanner, dataStartTask, "Plan Corrections", startUtc, rows.Select(r => (DateTime?)r.CollectionTime));
        PlanCorrectionGridLimit.Show(PlanCorrectionsTruncationBanner, rows.Count, ViewerDataService.PlanCorrectionsRowCap);
        SetDefaultSortIfNone(PlanCorrectionGrid, "Score", ListSortDirection.Descending);
    }

    // ── Slicers (Lite's ServerTab.Slicers.cs; the slicer sends UTC bounds, the viewer reads take naive UTC) ──

    /// <summary>
    /// Awaits a tab's chart read started beside the grid's (#9365). The grid is already bound, so a chart failure must not fail
    /// the refresh: retried once (unless superseded), then one warning, the status line text, and null for an empty chart.
    /// Cancellation rethrows.
    /// </summary>
    /// <param name="read">The read the loader started beside the grid's.</param>
    /// <param name="again">Starts the same read once more.</param>
    internal async Task<List<TimeSliceBucket>?> ReadSlicerWithOneRetryAsync(string surface, Task<List<TimeSliceBucket>> read, Func<Task<List<TimeSliceBucket>>> again)
    {
        var clock = Stopwatch.StartNew();
        Exception failure;
        try
        {
            return await read;
        }
        catch (Exception first) when (!ViewerReadScope.Current.IsCancellationRequested)
        {
            failure = first;
        }

        var retried = false;
        if (!_refreshRequested)
        {
            retried = true;
            try
            {
                return await again();
            }
            catch (Exception second) when (!ViewerReadScope.Current.IsCancellationRequested)
            {
                failure = second;
            }
        }

        _partialFailureText = ViewerRefreshFailure.Report($"{_server.DisplayName}: {surface}", "slicer read", clock.ElapsedMilliseconds, failure, ViewerRefreshFailure.GridIsCurrent, retried, hasRange: true);
        return null;
    }

    /* #13021: the newest watched range note a Queries strip read, so the comparison grid under it does not read it again. */
    private (string Collector, DateTime StartUtc, DateTime EndUtc, string? Sentence)? _stripRangeNote;

    /// <summary>#13021: how much of an empty window <paramref name="collectorName"/> watched, or null when it watched it all.</summary>
    private async Task<string?> ReadRangeNoteAsync(string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw, ViewerLoadTimer? timer)
    {
        var sentence = collectorName == "procedure_stats" && _procStatsGridNote is { } grid && (grid.StartUtc, grid.EndUtc, grid.ReadRaw) == (startUtc, endUtc, readRaw)
            ? grid.Sentence
            : await Timed(timer, "watched range read",
                _dataService.EmptyRangeClaimAsync(_server.ServerId, collectorName, startUtc, endUtc, readRaw, ViewerReadScope.Current));
        _stripRangeNote = (collectorName, startUtc, endUtc, sentence);
        return sentence;
    }

    /// <summary>A blank that holds an empty strip until its note is read. Each is its own instance, so a load knows its own by reference.</summary>
    private static string PendingStripText() => new(' ', 1);

    /// <summary>
    /// #13021: an empty strip claims an empty window only when its collector watched it. The strip stays blank until that is known,
    /// and a note that lands after a newer load wrote the strip is dropped.
    /// </summary>
    private async Task ShowEmptyStripWatchedAsync(
        TimeRangeSlicerControl strip, string ownText, string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw, ViewerLoadTimer? timer)
    {
        var pending = PendingStripText();
        strip.ShowEmpty(pending);
        var note = await ReadRangeNoteAsync(collectorName, startUtc, endUtc, readRaw, timer);
        if (ReferenceEquals(strip.EmptyText, pending))
        {
            strip.ShowEmpty(note ?? ownText);
        }
    }

    private async Task LoadQueryStatsSlicerAsync(StripGridReads.Ticket mine, DateTime startUtc, DateTime endUtc, DateTime? sourceStartUtc, Task<List<TimeSliceBucket>> read, Func<Task<List<TimeSliceBucket>>> again, ViewerLoadTimer? timer = null)
    {
        var data = await ReadSlicerWithOneRetryAsync("Queries > Top Queries by Duration", read, again);
        if (!mine.OwnsStrip)
        {
            return;
        }

        var bucketMinutes = ViewerDataService.SlicerWidthMinutes(data, startUtc, endUtc);
        var runs = await StripRunsAsync("query_stats", startUtc, endUtc, data?.Count ?? 0, timer, bucketMinutes);
        /* #13019: a newer load owns the strip. */
        if (!mine.TakeStrip())
        {
            return;
        }

        if (data is null)
        {
            _queryStatsSlicerData = new List<TimeSliceBucket>();
            QueryStatsSlicer.ShowEmpty(StripNotLoadedText);
            UpdateQueryStatsEmptyMessage();
            return;
        }

        _queryStatsSlicerData = data;
        /* #12805: the grid under the strip opens sorted by total duration, so the strip does too. */
        _queryStatsSlicerMetric = "TotalElapsed";
        foreach (var bucket in data) bucket.Value = bucket.TotalElapsed;
        if (data.Count == 0)
            await ShowEmptyStripWatchedAsync(QueryStatsSlicer, "No query statistics in this window.", "query_stats", startUtc, endUtc, readRaw: !_queryStatsSlicerReadsRollup, timer);
        else
            QueryStatsSlicer.LoadData(data, "Total Duration (ms)", startUtc, endUtc, bucketMinutes, runs, RoutedStripStart(data, sourceStartUtc, startUtc, _queryStatsSlicerReadsRollup));
        UpdateQueryStatsEmptyMessage();
    }

    private async void OnQueryStatsSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        if (e.Carried && _queryStatsReads.LoadsAnotherChoice(CurrentComparisonChoice))
        {
            return;
        }

        if (!_queryStatsReads.TryBeginPick(e.Carried, out var mine))
        {
            return;
        }

        var choice = CurrentComparisonChoice;
        using var bars = _cpuByDatabase?.WaitForPage();
        var begun = BeginComparison(QueryStatsGrid, QueryStatsComparisonGrid, e);
        var timer = new ViewerLoadTimer();
        ComparisonRead<QueryStatsComparisonItem>? comparison = null;
        try
        {
            var tagFilter = await CurrentQueryTagFilterAsync();
            if (!mine.IsNewest)
            {
                return;
            }

            var floorTask = _dataService.GetQueryStatsWindowFloorAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var databases = SelectedDatabaseFilter;
            var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.TopQueriesGrid?.Invoke(e.ReadStartUtc, e.EndUtc) ?? _dataService.GetTopQueriesByCpuRoutedAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: databases, tags: tagFilter));
            /* #11493: the comparison read starts beside the grid's, not after it. */
            comparison = StartQueryStatsComparison(e.StartUtc, e.EndUtc, tagFilter)?.For(choice);
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            if (!mine.TakeGrid())
            {
                _ = comparison?.Observe();
                return;
            }

            ClearNotLoadedText(QueryStatsGrid, QueryStatsComparisonGrid, QueryStatsEmptyText);
            _queryStatsFilterMgr!.UpdateData(rows);
            KeepRowsRange(QueryStatsGrid, e.ReadStartUtc, e.EndUtc);
            RenewCpuByDatabase((choice with { Compare = 0 }, e.ReadStartUtc, e.EndUtc), e.ReadStartUtc, e.EndUtc, databases, tagFilter);
            UpdateQueryStatsEmptyMessage(rows.Count);
            var floor = await DataStartOrNullAsync(floorTask, "Query Stats");
            if (!mine.IsNewest)
            {
                _ = comparison?.Observe();
                return;
            }

            /* #10111: the strip in view was read for the tab's window, so its source is the one that load recorded. */
            UpdateTruncationBanner(QueryStatsTruncationBanner, floor, e.StartUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdges),
                QueryStatsHourlyServedOnSlicerChange(read, _queryStatsSlicerReadsRollup));
            /* #13865: the same quiet-start answer as the load's. */
            if (read.Tier == "hourly" && await read.RollupReachesBack() == true && mine.IsNewest)
            {
                var quiet = read.AsQuietStart();
                UpdateTruncationBanner(QueryStatsTruncationBanner, floor, e.StartUtc, HourlyBannerSuffix(quiet.Tier, quiet.IoRoute, quiet.HourlyEdges),
                    QueryStatsHourlyServedOnSlicerChange(quiet, _queryStatsSlicerReadsRollup));
            }

            await ApplyQueryStatsComparisonAsync(comparison, mine);
        }
        catch (Exception ex)
        {
            _ = comparison?.Observe();
            EmptyAfterFailedRead(mine, ex, isLoad: false, QueryStatsSlicer, () => EmptyFailedQueryStatsGrid(choice));
            if (ex is not OperationCanceledException)
            {
                FailComparison(QueryStatsComparisonGrid, begun);
            }

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Top Queries by Duration", timer, ex, hasRange: true);
            /* #13019: an older pick's failure is logged only, the grid shows a newer answer. */
            if (mine.IsNewest)
            {
                StatusChanged?.Invoke(failure);
            }
        }
        finally
        {
            mine.EndPick();
        }
    }

    private async Task LoadProcStatsSlicerAsync(StripGridReads.Ticket mine, DateTime startUtc, DateTime endUtc, DateTime? sourceStartUtc, Task<List<TimeSliceBucket>> read, Func<Task<List<TimeSliceBucket>>> again, ViewerLoadTimer? timer = null)
    {
        var data = await ReadSlicerWithOneRetryAsync("Queries > Top Procedures by Duration", read, again);
        if (!mine.OwnsStrip)
        {
            return;
        }

        var bucketMinutes = ViewerDataService.SlicerWidthMinutes(data, startUtc, endUtc);
        var runs = await StripRunsAsync("procedure_stats", startUtc, endUtc, data?.Count ?? 0, timer, bucketMinutes);
        /* #13019: a newer load owns the strip. */
        if (!mine.TakeStrip())
        {
            return;
        }

        if (data is null)
        {
            _procStatsSlicerData = new List<TimeSliceBucket>();
            ProcStatsSlicer.ShowEmpty(StripNotLoadedText);
            return;
        }

        _procStatsSlicerData = data;
        _procStatsSlicerMetric = "TotalElapsed";
        foreach (var bucket in data) bucket.Value = bucket.TotalElapsed;
        if (data.Count == 0)
            await ShowEmptyStripWatchedAsync(ProcStatsSlicer, "No procedure statistics in this window.", "procedure_stats", startUtc, endUtc, readRaw: !_procStatsSlicerReadsRollup, timer);
        else
            ProcStatsSlicer.LoadData(data, "Total Duration (ms)", startUtc, endUtc, bucketMinutes, runs, RoutedStripStart(data, sourceStartUtc, startUtc, _procStatsSlicerReadsRollup));
    }

    private async void OnProcStatsSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        if (e.Carried && _procStatsReads.LoadsAnotherChoice(CurrentComparisonChoice))
        {
            return;
        }

        if (!_procStatsReads.TryBeginPick(e.Carried, out var mine))
        {
            return;
        }

        var choice = CurrentComparisonChoice;
        var begun = BeginComparison(ProcedureStatsGrid, ProcStatsComparisonGrid, e);
        var timer = new ViewerLoadTimer();
        ComparisonRead<ProcedureStatsComparisonItem>? comparison = null;
        try
        {
            var tagFilter = await CurrentQueryTagFilterAsync();
            if (!mine.IsNewest)
            {
                return;
            }

            var floorTask = _dataService.GetProcedureStatsWindowFloorAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.TopProceduresGrid?.Invoke(e.ReadStartUtc, e.EndUtc) ?? _dataService.GetTopProceduresByCpuRoutedAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter));
            /* #11493: the comparison read starts beside the grid's, not after it. */
            comparison = StartProcStatsComparison(e.StartUtc, e.EndUtc, tagFilter)?.For(choice);
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Procedure Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            await SetProcedureStatsEmptyTextAsync(read, e.StartUtc, e.EndUtc, mine);
            if (!mine.TakeGrid())
            {
                _ = comparison?.Observe();
                return;
            }

            ClearNotLoadedText(ProcedureStatsGrid, ProcStatsComparisonGrid, ProcedureStatsEmptyText);
            _procStatsFilterMgr!.UpdateData(rows);
            KeepRowsRange(ProcedureStatsGrid, e.ReadStartUtc, e.EndUtc);
            var floor = await DataStartOrNullAsync(floorTask, "Procedure Stats");
            if (!mine.IsNewest)
            {
                _ = comparison?.Observe();
                return;
            }

            /* #10111: the strip in view was read for the tab's window, so its source is the one that load recorded. */
            UpdateTruncationBanner(ProcStatsTruncationBanner, floor, e.StartUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdges),
                ProcStatsHourlyServedOnSlicerChange(read, _procStatsSlicerReadsRollup));
            await UpdateProcStatsLeftOutBannerAsync(read, e.StartUtc, e.EndUtc, mine);
            /* #13865: the same quiet-start answer as the load's. */
            if (read.Tier == "hourly" && await read.RollupReachesBack() == true && mine.IsNewest)
            {
                var quiet = read.AsQuietStart();
                UpdateTruncationBanner(ProcStatsTruncationBanner, floor, e.StartUtc, HourlyBannerSuffix(quiet.Tier, quiet.IoRoute, quiet.HourlyEdges),
                    ProcStatsHourlyServedOnSlicerChange(quiet, _procStatsSlicerReadsRollup));
            }

            await ApplyProcStatsComparisonAsync(comparison, mine);
        }
        catch (Exception ex)
        {
            _ = comparison?.Observe();
            EmptyAfterFailedRead(mine, ex, isLoad: false, ProcStatsSlicer, () => EmptyFailedProcStatsGrid(choice));
            if (ex is not OperationCanceledException)
            {
                FailComparison(ProcStatsComparisonGrid, begun);
            }

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Top Procedures by Duration", timer, ex, hasRange: true);
            /* #13019: an older pick's failure is logged only, the grid shows a newer answer. */
            if (mine.IsNewest)
            {
                StatusChanged?.Invoke(failure);
            }
        }
        finally
        {
            mine.EndPick();
        }
    }

    private async Task LoadQueryStoreSlicerAsync(StripGridReads.Ticket mine, DateTime startUtc, DateTime endUtc, DateTime? floor, Task<(List<TimeSliceBucket> Buckets, QueryStoreIntervalWide.WideReadPlan? Plan)> read, ViewerLoadTimer? timer = null)
    {
        var (data, plan) = await read;
        var runs = await StripRunsAsync("query_store", startUtc, endUtc, data.Count, timer, byIntervalStart: true);
        /* A newer load owns the strip. */
        if (!mine.TakeStrip())
        {
            return;
        }

        _queryStoreSlicerData = data;
        _queryStoreSlicerMetric = "TotalElapsed";
        foreach (var bucket in data) bucket.Value = bucket.TotalElapsed;
        if (data.Count == 0)
        {
            QueryStoreSlicer.ShowEmpty(PendingStripText());
            await ShowQueryStoreEmptyReasonAsync(QueryStoreSlicer, _dataService, _server,
                async () => await ReadRangeNoteAsync("query_store", startUtc, endUtc, readRaw: plan is null, timer) ?? QueryStoreEmptyWindowText);
        }
        else
            QueryStoreSlicer.LoadData(data, "Total Duration (ms)", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc), runs, StripStoredStart(StripSourceStart(floor, null, plan), startUtc), byIntervalStart: true);
    }

    /// <summary>What the Query Store panel says over a window that holds no rows.</summary>
    internal const string QueryStoreEmptyWindowText = PerformanceMonitor.Common.McpHelpers.QueryStoreNoIntervalInPanelWindowShort;

    /// <summary>
    /// #8541: follows the Query Store panel saying its window is empty. It asks the store why
    /// (<see cref="ViewerDataService.GetQueryStoreEmptyReasonAsync"/>) and shows the readable-secondary sentence the MCP reads
    /// give, or the stale-capture sentence, on the same slicer. The empty-window sentence stays when the store has no reason.
    /// Nothing is shown when the slicer moved on while the store was asked.
    /// #13021: <paramref name="windowText"/> words the window once no readable secondary explains it. Without it the text on the slicer stands.
    /// </summary>
    internal static async Task ShowQueryStoreEmptyReasonAsync(
        TimeRangeSlicerControl slicer, ViewerDataService dataService, DarlingServer server, Func<Task<string>>? windowText = null)
    {
        ArgumentNullException.ThrowIfNull(slicer);
        ArgumentNullException.ThrowIfNull(dataService);
        ArgumentNullException.ThrowIfNull(server);

        var shown = slicer.EmptyText;
        if (shown is null)
        {
            return;
        }

        var (readableSecondary, staleCapture) = await dataService.GetQueryStoreEmptyReasonAsync(server.ServerId, server.DisplayName);
        var text = readableSecondary;
        string? detail = null;
        if (text is null)
        {
            /* #12805: the panel keeps the capture's age in view. The collector's schedule goes to the tooltip. */
            text = windowText is null ? shown : await windowText();
            detail = text == QueryStoreEmptyWindowText ? PerformanceMonitor.Common.McpHelpers.QueryStoreNoIntervalInPanelWindow : null;
            if (staleCapture is not null)
            {
                detail = (detail ?? text) + " " + staleCapture;
                text += " " + PerformanceMonitor.Common.ShortText.FirstSentence(staleCapture, max: 0);
            }
        }

        if (ReferenceEquals(slicer.EmptyText, shown))
        {
            slicer.ShowEmpty(text, detail);
        }
    }

    private async void OnQueryStoreSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        if (e.Carried && _queryStoreReads.LoadsAnotherChoice(CurrentComparisonChoice))
        {
            return;
        }

        if (!_queryStoreReads.TryBeginPick(e.Carried, out var mine))
        {
            return;
        }

        var choice = CurrentComparisonChoice;
        var begun = BeginComparison(QueryStoreGrid, QueryStoreComparisonGrid, e);
        var timer = new ViewerLoadTimer();
        ComparisonRead<QueryStatsComparisonItem>? comparison = null;
        try
        {
            var tagFilter = await CurrentQueryTagFilterAsync();
            if (!mine.IsNewest)
            {
                return;
            }

            var floorTask = _dataService.GetQueryStoreWindowFloorAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            /* #3953 clause 4: a slicer selection is always a literal, user-drawn sub-range, never a preset. */
            var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.QueryStoreGrid?.Invoke(e.StartUtc, e.EndUtc) ?? _dataService.GetQueryStoreTopQueriesWithReachAsync(_server.ServerId, e.StartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, literalEndUtc: e.EndUtc, tags: tagFilter));
            /* #11493: the comparison read starts beside the grid's, not after it. */
            comparison = StartQueryStoreComparison(e.StartUtc, e.EndUtc, tagFilter)?.For(choice);
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Store");
            var (rows, widePlan) = dataReadTask.Result;
            if (!mine.TakeGrid())
            {
                _ = comparison?.Observe();
                return;
            }

            ClearNotLoadedText(QueryStoreGrid, QueryStoreComparisonGrid, null);
            _queryStoreFilterMgr!.UpdateData(rows);
            KeepRowsRange(QueryStoreGrid, e.StartUtc, e.EndUtc);
            var floor = await DataStartOrNullAsync(floorTask, "Query Store");
            if (!mine.IsNewest)
            {
                _ = comparison?.Observe();
                return;
            }

            /* #8549: the interval table can serve a dragged range too, so the banner takes the grid's plan as a range load's does. The
               drag does not re-read the slicer, so the slicer's start is still the one its last read reported. */
            ShowQueryStoreStart(floor, e.StartUtc, e.EndUtc, widePlan, _queryStoreSlicerPlan);
            await ApplyQueryStoreComparisonAsync(comparison, mine);
        }
        catch (Exception ex)
        {
            _ = comparison?.Observe();
            EmptyAfterFailedRead(mine, ex, isLoad: false, QueryStoreSlicer, () => EmptyFailedQueryStoreGrid(choice));
            if (ex is not OperationCanceledException)
            {
                FailComparison(QueryStoreComparisonGrid, begun);
            }

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Query Store by Duration", timer, ex, hasRange: true);
            /* #13019: an older pick's failure is logged only, the grid shows a newer answer. */
            if (mine.IsNewest)
            {
                StatusChanged?.Invoke(failure);
            }
        }
        finally
        {
            mine.EndPick();
        }
    }

    // ── Sort-driven slicer metric re-labeling (Lite's ServerTab.Grids.cs *Grid_Sorting) ──

    /// <summary>Sorting the Top Queries grid swaps the slicer's aggregate curve to match the sorted column.</summary>
    private void QueryStatsGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_queryStatsSlicerData == null || _queryStatsSlicerData.Count == 0) return;

        var col = SortColumnPath(e.Column);
        var (metric, label) = col switch
        {
            "TotalCpuMs" => ("TotalCpu", "Total CPU (ms)"),
            "AvgCpuMs" => ("AvgCpu", "Avg CPU (ms)"),
            "TotalElapsedMs" => ("TotalElapsed", "Total Duration (ms)"),
            "AvgElapsedMs" => ("AvgElapsed", "Avg Duration (ms)"),
            "TotalLogicalReads" => ("TotalReads", "Total Reads"),
            "AvgReads" => ("AvgReads", "Avg Reads"),
            "TotalLogicalWrites" => ("TotalWrites", "Total Writes"),
            "TotalPhysicalReads" => ("TotalPhysReads", "Total Physical Reads"),
            _ => ("TotalCpu", "Total CPU (ms)"),
        };

        if (metric == _queryStatsSlicerMetric) return;
        _queryStatsSlicerMetric = metric;

        foreach (var bucket in _queryStatsSlicerData)
        {
            var n = bucket.SessionCount > 0 ? bucket.SessionCount : 1;
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "AvgCpu" => bucket.TotalCpu / n,
                "TotalElapsed" => bucket.TotalElapsed,
                "AvgElapsed" => bucket.TotalElapsed / n,
                "TotalReads" => bucket.TotalReads,
                "AvgReads" => bucket.TotalReads / n,
                "TotalWrites" => bucket.TotalWrites,
                "TotalPhysReads" => bucket.TotalPhysicalReads,
                _ => bucket.TotalCpu,
            };
        }

        QueryStatsSlicer.UpdateMetric(label);

        // Re-compute overlay with new metric if a row is selected
        if (QueryStatsGrid.SelectedItem != null)
            QueryStatsGrid_SelectionChanged(QueryStatsGrid, null!);
    }

    /// <summary>Sorting the Top Procedures grid swaps the slicer's aggregate curve to match the sorted column.</summary>
    private void ProcedureStatsGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_procStatsSlicerData == null || _procStatsSlicerData.Count == 0) return;

        var col = SortColumnPath(e.Column);
        var (metric, label) = col switch
        {
            "TotalCpuMs" => ("TotalCpu", "Total CPU (ms)"),
            "AvgCpuMs" => ("AvgCpu", "Avg CPU (ms)"),
            "TotalElapsedMs" => ("TotalElapsed", "Total Duration (ms)"),
            "AvgElapsedMs" => ("AvgElapsed", "Avg Duration (ms)"),
            "TotalLogicalReads" or "AvgReads" => ("TotalReads", "Total Reads"),
            "TotalLogicalWrites" => ("TotalWrites", "Total Writes"),
            /* #3556's Darling half: the #3547 bug one grid over — this arm mapped the physical sort to the
               LOGICAL series under a physical label. The shared slicer reader has always mapped ordinal 6's
               total_physical_reads into TotalPhysicalReads; only this handler pointed at the wrong series. */
            "TotalPhysicalReads" => ("TotalPhysReads", "Total Physical Reads"),
            _ => ("TotalCpu", "Total CPU (ms)"),
        };

        if (metric == _procStatsSlicerMetric) return;
        _procStatsSlicerMetric = metric;

        foreach (var bucket in _procStatsSlicerData)
        {
            var n = bucket.SessionCount > 0 ? bucket.SessionCount : 1;
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "AvgCpu" => bucket.TotalCpu / n,
                "TotalElapsed" => bucket.TotalElapsed,
                "AvgElapsed" => bucket.TotalElapsed / n,
                "TotalReads" => bucket.TotalReads,
                "TotalWrites" => bucket.TotalWrites,
                "TotalPhysReads" => bucket.TotalPhysicalReads,
                _ => bucket.TotalCpu,
            };
        }

        ProcStatsSlicer.UpdateMetric(label);

        if (ProcedureStatsGrid.SelectedItem != null)
            ProcedureStatsGrid_SelectionChanged(ProcedureStatsGrid, null!);
    }

    /// <summary>Sorting the Query Store grid swaps the slicer's aggregate curve to match the sorted column.</summary>
    private void QueryStoreGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_queryStoreSlicerData == null || _queryStoreSlicerData.Count == 0) return;

        var col = SortColumnPath(e.Column);
        var (metric, label) = col switch
        {
            "TotalCpuMs" => ("TotalCpu", "Total CPU (ms)"),
            "AvgCpuTimeMs" => ("AvgCpu", "Avg CPU (ms)"),
            "TotalDurationMs" => ("TotalElapsed", "Total Duration (ms)"),
            "AvgDurationMs" => ("AvgElapsed", "Avg Duration (ms)"),
            /* #3556: the plotted bucket values are execution-weighted slice TOTALS, so the old "Avg"
               labels under-claimed what the bars showed. Total labels, matching the physical arm below. */
            "AvgLogicalReads" => ("TotalReads", "Total Reads"),
            "AvgLogicalWrites" => ("TotalWrites", "Total Writes"),
            /* #3547's Darling half: this arm still mapped physical to the LOGICAL series under a physical
               label — the swap Lite fixed in #3550, never ported here. The reader side needed nothing: the
               slicer SQL computes total_physical_reads and the shared reader maps it. */
            "AvgPhysicalReads" => ("TotalPhysReads", "Total Physical Reads"),
            "TotalExecutions" => ("Sessions", "Executions"),
            _ => ("TotalCpu", "Total CPU (ms)"),
        };

        if (metric == _queryStoreSlicerMetric) return;
        _queryStoreSlicerMetric = metric;

        foreach (var bucket in _queryStoreSlicerData)
        {
            var n = bucket.SessionCount > 0 ? bucket.SessionCount : 1;
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "AvgCpu" => bucket.TotalCpu / n,
                "TotalElapsed" => bucket.TotalElapsed,
                "AvgElapsed" => bucket.TotalElapsed / n,
                "TotalReads" => bucket.TotalReads,
                "TotalWrites" => bucket.TotalWrites,
                "TotalPhysReads" => bucket.TotalPhysicalReads,
                "Sessions" => bucket.SessionCount,
                _ => bucket.TotalCpu,
            };
        }

        QueryStoreSlicer.UpdateMetric(label);

        if (QueryStoreGrid.SelectedItem != null)
            QueryStoreGrid_SelectionChanged(QueryStoreGrid, null!);
    }

    /// <summary>The sorted column's member path (SortMemberPath, else the bound Binding path) — Lite's fallback.</summary>
    private static string SortColumnPath(DataGridColumn column)
    {
        var col = column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col) && column is DataGridBoundColumn bc &&
            bc.Binding is System.Windows.Data.Binding b)
        {
            col = b.Path.Path;
        }
        return col;
    }

    /// <summary>
    /// Sets the grid's default sort when the user has not sorted it yet (Lite's SetDefaultSortIfNone), so the first render
    /// matches the read's ORDER BY. The filter manager preserves sort across reloads.
    /// </summary>
    private static void SetDefaultSortIfNone(DataGrid grid, string bindingPath, ListSortDirection direction)
    {
        if (grid.Items.SortDescriptions.Count > 0) return;

        grid.Items.SortDescriptions.Add(new SortDescription(bindingPath, direction));
        foreach (var column in grid.Columns)
        {
            if (column.SortMemberPath == bindingPath ||
                (column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b && b.Path.Path == bindingPath))
            {
                column.SortDirection = direction;
                return;
            }
        }
    }
}
