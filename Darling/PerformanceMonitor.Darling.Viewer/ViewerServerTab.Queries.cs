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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries inner tab's sub-tab dispatch — TEN sub-tabs, counted off <c>QueriesSubTabControl</c> in
/// <c>ViewerServerTab.xaml</c> and matching the index constants below one for one. Seven are Lite's:
/// Performance Trends and Active Queries (W1f-2), the Top Queries / Top Procedures / Query Store grids
/// (W1f-1), Plan Corrections (#1952), and Query Heatmap last (W1f-2). Three are Darling-only — the LIVE
/// Current Active Queries tab, Query Store Regressions (Dashboard parity) and Query Store Clutter (#3797).
/// Copied from Lite's <c>ServerTab</c> (Refresh / Slicers / Grids partials) with reads rewired to the
/// <see cref="ViewerDataService"/> Postgres reads. A sub-tab switch reloads through the shell's
/// overlap-guarded <see cref="RefreshActiveInnerTabAsync"/> (the Queries tab is the active inner tab
/// whenever its sub-tabs are visible), and <see cref="LoadQueriesAsync"/> loads only the newly-visible
/// sub-tab (Lite's subTabOnly gating) over the toolbar's settable window. The three grids each carry a UTC
/// time-range slicer whose drag re-reads over the selection; sorting a grid re-labels the slicer's
/// aggregate curve (Lite's *Grid_Sorting). The Performance Trends charts / Active Queries grid+slicer /
/// Query Heatmap live in their own partials (<c>ViewerServerTab.QueryTrends.cs</c> /
/// <c>.ActiveQueries.cs</c> / <c>.QueryHeatmap.cs</c>). The grids also carry the slicer overlay-on-select
/// (#1409, <c>ViewerServerTab.SlicerOverlay.cs</c>) and the per-row double-click history windows
/// (<c>ViewerServerTab.History.cs</c>), so all four Lite interactions — drag-to-narrow, sort-driven metric
/// re-labeling, overlay-on-select, and double-click-for-history — are wired.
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
    /// The Top Queries grid's own empty sentence (<see cref="TopQueriesEmptyText"/>): the strip above it has samples, so its sentence
    /// is not showing, and the ranking returned no row. The range load records the count and the strip load words the sentence;
    /// the slicer handler does both. The strip's own sentence stands when the window holds no samples, and nothing shows over the
    /// comparison grid.
    /// </summary>
    private void UpdateQueryStatsEmptyMessage(int? rowCount = null)
    {
        if (rowCount.HasValue) _queryStatsRowCount = rowCount.Value;
        if (QueryStatsSlicer.EmptyText is not null) return;
        var text = QueryStatsGrid.Visibility == Visibility.Visible
            ? TopQueriesEmptyText.Text(_queryStatsRowCount, QueryStatsSlicer.HasData)
            : null;
        QueryStatsEmptyMessage.Text = text ?? "";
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
    /// Wires the Queries tab up-front (from the constructor, after InitializeComponent): the three grids'
    /// in-grid bar-cell maxima recompute hook (<see cref="SetupBarCellMaxes"/>) and each slicer's
    /// RangeChanged handler (dragging a slicer re-reads its grid over the selection).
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
    /// A Queries sub-tab switch reloads through the shell's overlap-guarded
    /// <see cref="RefreshActiveInnerTabAsync"/> (mirrors <see cref="BlockingSubTabs_SelectionChanged"/>).
    /// Gated on <see cref="System.Windows.FrameworkElement.IsLoaded"/> and the sub-TabControl's own
    /// selection so build-time and bubbled selections (the child grids, the Compare combo) are ignored.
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

        /* #11683: the pick is when the reader's wait starts, so the clock of the load it starts counts from here. */
        _subTabPickedAt = pickedAt;
        await RefreshAfterSubTabPickAsync();
    }

    /// <summary>
    /// Loads the Queries tab's ACTIVE sub-tab only (Lite's subTabOnly gating): Top Queries / Top
    /// Procedures / Query Store each read their grid + slicer + comparison over the toolbar's settable window.
    /// The shell's <see cref="LoadInnerTabAsync"/> owns the try/catch that surfaces failures.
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
        public Func<DateTime, DateTime, Task<ViewerRoutedRead<ViewerProcedureStatsRow>>>? TopProceduresGrid { get; init; }
        public Func<DateTime, DateTime, Task<(List<ViewerQueryStoreRow> Rows, QueryStoreIntervalWide.WideReadPlan? Plan)>>? QueryStoreGrid { get; init; }
        /* #11493: the comparison reads, handed (current start, current end, baseline start, baseline end). */
        public Func<DateTime, DateTime, DateTime, DateTime, Task<List<QueryStatsComparisonItem>>>? QueryStatsComparison { get; init; }
        public Func<DateTime, DateTime, DateTime, DateTime, Task<List<ProcedureStatsComparisonItem>>>? ProcStatsComparison { get; init; }
        public Func<DateTime, DateTime, DateTime, DateTime, Task<List<QueryStatsComparisonItem>>>? QueryStoreComparison { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? RegressionsDataStart { get; init; }
        public Func<DateTime, DateTime, Task<ViewerQueryStoreRegressionsRead>>? Regressions { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? ClutterDataStart { get; init; }
        public Func<DateTime, DateTime, Task<ViewerDataService.QueryStoreClutterResult>>? Clutter { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? PlanCorrectionsDataStart { get; init; }
        public Func<DateTime, DateTime, Task<List<PlanCorrectionRow>>>? PlanCorrections { get; init; }
        public Func<DateTime, DateTime, Task<DateTime?>>? HeatmapDataStart { get; init; }
        public Func<HeatmapMetric, DateTime, DateTime, Task<HeatmapResult>>? Heatmap { get; init; }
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

    private async Task LoadTopQueriesAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        timer?.Surface = "Queries > Top Queries by Duration";
        var tagFilter = await CurrentQueryTagFilterAsync();
        var floorTask = Timed(timer, "data start", _dataService.GetQueryStatsWindowFloorAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.TopQueriesGrid?.Invoke(startUtc, endUtc) ?? _dataService.GetTopQueriesByCpuRoutedAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter), read => read.Rows.Count);
        /* Walk finding D15: the slicer's read does not depend on the grid's, so it starts beside it and is awaited after the grid
           is bound. It used to start only once the grid read was in, which put its whole round trip behind the grid's. */
        var slicerTask = Timed(timer, "slicer read", _dataService.GetQueryStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        /* #11493: the comparison read uses neither the grid's answer nor the slicer's, so it starts beside them (null when Compare is None) and
           is awaited where it was before. It used to start only once both were in, which put its whole round trip behind theirs. */
        var comparison = StartQueryStatsComparison(startUtc, endUtc, timer);
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            _queryStatsFilterMgr!.UpdateData(rows);
            _queryStatsRowCount = rows.Count;
            SetDefaultSortIfNone(QueryStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
            /* #4231 stage 3: an hourly-routed page holds no per-caller detail (see
               ViewerDataService.GetTopQueriesByCpuTierAsync) — the raw-floor banner (#4231 stage 1/2) and this
               tier disclosure are independent facts, so both may show at once (a window aged past raw AND
               routed to hourly). */
            var served = QueryStatsHourlyServedOnLoad(read, startUtc, endUtc, out _queryStatsSlicerReadsRollup);
            UpdateTruncationBanner(QueryStatsTruncationBanner, await DataStartOrNullAsync(floorTask, "Query Stats"), startUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdgesNote), served);
            await LoadQueryStatsSlicerAsync(startUtc, endUtc, slicerTask,
                () => Timed(timer, "slicer read (retry)", _dataService.GetQueryStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter)));
        }
        catch
        {
            /* #5555: the grid's own error is the one the user sees, and at once. The slicer read is still observed, so a
               fault in it is not left unobserved, but nothing waits for it. */
            _ = ViewerDataService.ObserveAsync(slicerTask);
            _ = comparison?.Observe();
            throw;
        }

        await ApplyQueryStatsComparisonAsync(comparison);
    }

    /// <summary>#4231 stage 3: the Queries-tab grid header's hourly-routing disclosure — appended to the
    /// existing "Showing since" banner (#4278) rather than a new widget, per the lane's ruling.</summary>
    private const string HourlyTierSuffix = ". Aggregated hourly: per-caller detail, reads, writes, spills and min/max CPU and duration are not kept, so they show blank";

    /// <summary>#5329: the same disclosure when the io hourly rollup served the grid: it keeps logical reads, physical reads
    /// and logical writes (the grid fills them), so those are not named as blank.</summary>
    private const string HourlyIoTierSuffix = ". Aggregated hourly: per-caller detail, spills and min/max CPU and duration are not kept, so they show blank";

    /// <summary>
    /// #5329: the banner suffix an hourly-routed grid carries: <see cref="HourlyTierSuffix"/> plus the window's real edges
    /// (<see cref="ViewerDataService.HourlyEdgesNote"/>, the MCP tools' own text: the hourly rollup starts on the hour, a
    /// rollup that starts after the window's start, and a materialization ceiling before its end). Null for a raw read, so
    /// the raw route's banner is unchanged. A hourly read whose edges did not move carries the tier suffix alone.
    /// </summary>
    internal static string? HourlyBannerSuffix(string tier, bool ioRoute, string? edgesNote)
    {
        if (tier != "hourly")
        {
            return null;
        }

        var suffix = ioRoute ? HourlyIoTierSuffix : HourlyTierSuffix;
        return string.IsNullOrEmpty(edgesNote) ? suffix : $"{suffix}. Window edges: {edgesNote}";
    }

    /// <summary>
    /// #5329: what an hourly-routed grid really covers, for <see cref="UpdateTruncationBanner"/>. The grid sums the rollup
    /// buckets this server holds, so its start is <paramref name="FirstBucket"/> (per server, null when none), not the raw
    /// table's floor, which the comparison reads and the slicer reads when it stays on raw.
    ///
    /// <para>#10111: <paramref name="SlicerReadsRollup"/> is true when the slicer above the grid reads the same rollup for the window's
    /// whole hours (<see cref="ViewerDataService.QueryStatsSlicerReadsRollup"/>, <see cref="ViewerDataService.ProcStatsSlicerReadsRollup"/>).
    /// That slicer starts where the grid starts, not at raw's floor.</para>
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

    private async Task LoadTopProceduresAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        timer?.Surface = "Queries > Top Procedures by Duration";
        var tagFilter = await CurrentQueryTagFilterAsync();
        var floorTask = Timed(timer, "data start", _dataService.GetProcedureStatsWindowFloorAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.TopProceduresGrid?.Invoke(startUtc, endUtc) ?? _dataService.GetTopProceduresByCpuRoutedAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter), read => read.Rows.Count);
        var slicerTask = Timed(timer, "slicer read", _dataService.GetProcStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        /* #11493: the comparison read starts beside the grid and slicer reads (see LoadTopQueriesAsync). */
        var comparison = StartProcStatsComparison(startUtc, endUtc, timer);
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Procedure Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            _procStatsFilterMgr!.UpdateData(rows);
            SetDefaultSortIfNone(ProcedureStatsGrid, "TotalElapsedMs", ListSortDirection.Descending);
            /* #4231 stage 3b: an hourly-routed page holds no object_type/sql_handle/plan_handle — the raw-floor
               banner and this tier disclosure are independent facts, same reasoning as the Queries sub-tab. */
            var served = ProcStatsHourlyServedOnLoad(read, startUtc, endUtc, out _procStatsSlicerReadsRollup);
            UpdateTruncationBanner(ProcStatsTruncationBanner, await DataStartOrNullAsync(floorTask, "Procedure Stats"), startUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdgesNote), served);
            await UpdateProcStatsLeftOutBannerAsync(read, startUtc, endUtc, timer);
            await LoadProcStatsSlicerAsync(startUtc, endUtc, slicerTask,
                () => Timed(timer, "slicer read (retry)", _dataService.GetProcStatsSlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter)));
        }
        catch
        {
            /* #5555: the grid's own error is the one the user sees, and at once. The slicer read is still observed, so a
               fault in it is not left unobserved, but nothing waits for it. */
            _ = ViewerDataService.ObserveAsync(slicerTask);
            _ = comparison?.Observe();
            throw;
        }

        await ApplyProcStatsComparisonAsync(comparison);
    }

    /// <summary>
    /// #6651 (#5633 item 4): says what the Top Procedures read left out. The grid's ranking skips the databases the server no longer
    /// lists, so the page names them (the words the web page and get_top_procedures_by_cpu use), and an EMPTY page says only that
    /// no procedure ran in a database the server still has, from the collector's own run history, never "nothing was recorded".
    /// Collapsed when nothing was left out.
    /// </summary>
    private async Task UpdateProcStatsLeftOutBannerAsync(ViewerRoutedRead<ViewerProcedureStatsRow> read, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        CollectorRunFacts? facts = null;
        if (read.Rows.Count == 0 && read.LeftOutDatabases is { Count: > 0 })
        {
            /* #9887: the run-history read of an empty page is a store read, so the slow-load line books it and does not call it client work. */
            facts = await Timed(timer, "run facts read", _dataService.GetProcedureStatsRunFactsAsync(_server.ServerId, startUtc, endUtc));
        }

        var text = DatabasesLeftOut.ProcedureBanner(read.LeftOutDatabases, read.Rows.Count, facts, (int)Math.Max(1, Math.Round((endUtc - startUtc).TotalHours)));
        ProcStatsLeftOutBanner.Text = text ?? "";
        ProcStatsLeftOutBanner.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }

    private async Task LoadQueryStoreAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        timer?.Surface = "Queries > Query Store by Duration";
        var tagFilter = await CurrentQueryTagFilterAsync();
        var floorTask = Timed(timer, "data start", _dataService.GetQueryStoreWindowFloorAsync(_server.ServerId, startUtc, endUtc));
        /* #3953 clause 4: only a genuine custom range is a literal end the gate must honor against
           applied_through. A preset's endUtc is GetWindowUtc()'s own DateTime.UtcNow (the viewer's clock, not
           the store's), so passing it as a literal here would send a slow-clocked viewer to raw on every
           ordinary read (M1) — null tells the gate this end is open. */
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.QueryStoreGrid?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreTopQueriesWithReachAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, literalEndUtc: IsCustomRange ? endUtc : null, tags: tagFilter), read => read.Rows.Count);
        /* Walk finding D15: the slicer's read starts beside the grid's (see LoadTopQueriesAsync). */
        var slicerTask = Timed(timer, "slicer read", _dataService.GetQueryStoreSlicerWithReachAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        /* #11493: the comparison read starts beside the grid and slicer reads (see LoadTopQueriesAsync). */
        var comparison = StartQueryStoreComparison(startUtc, endUtc, timer);
        try
        {
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Store");
            var (rows, widePlan) = dataReadTask.Result;
            _queryStoreFilterMgr!.UpdateData(rows);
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

            _queryStoreSlicerPlan = slicerPlan;
            UpdateTruncationBanner(QueryStoreTruncationBanner, await DataStartOrNullAsync(floorTask, "Query Store"), startUtc, widePlan: widePlan, slicerPlan: slicerPlan);
            await LoadQueryStoreSlicerAsync(startUtc, endUtc, slicerTask);
        }
        catch
        {
            /* #5555: the grid's own error is the one the user sees, and at once. The slicer read is still observed, so a
               fault in it is not left unobserved, but nothing waits for it. */
            _ = ViewerDataService.ObserveAsync(slicerTask);
            _ = comparison?.Observe();
            throw;
        }

        await ApplyQueryStoreComparisonAsync(comparison);
    }

    /// <summary>
    /// #4231: the Queries-tab grid header's disclosure — "Showing since &lt;effective start&gt;" when
    /// <paramref name="floor"/> sits past <see cref="RawWindowFloor.IsTruncated"/>'s slack after
    /// <paramref name="requestedStartUtc"/>, collapsed otherwise. The chart-title idiom
    /// (<see cref="DescribeTrendCoverage"/>) states the same fact on Performance Trends; this is its grid-header
    /// form, in <c>yyyy-MM-dd HH:mm:ss</c>, with seconds as Lite's banner has them, in the display zone and on the
    /// invariant culture (<see cref="BannerTime"/>).
    /// </summary>
    internal static void UpdateTruncationBanner(TextBlock banner, DateTime? floor, DateTime requestedStartUtc, string? tierSuffix = null,
        HourlyServed? hourly = null, QueryStoreIntervalWide.WideReadPlan? widePlan = null, QueryStoreIntervalWide.WideReadPlan? slicerPlan = null)
    {
        /* #4689: when the interval table served, the rows start at the plan's EffectiveStart, not at raw's
           floor. The banner names that start and the bound that set it, and the slicer's start beside it when
           the slicer starts somewhere else.
           #8549: the slicer's start is its own source's. The interval table serves the Query Store slicer over a
           window of seven days or more (slicerPlan is the plan that served it). The Top Queries and Top Procedures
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
            if (hourlyServed && hourly!.Value.SlicerReadsRollup && servedStart is { } gridStart)
            {
                floor = floor is { } rawFloor && rawFloor < gridStart ? rawFloor : gridStart;
            }
            else
            {
                floor = slicerTableStart ?? floor;
            }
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
                        + (widePlan?.Source?.BannerNote() is { } rollupNote ? $" · {rollupNote}" : string.Empty)
                        + (slicerSince is null || slicerSince == showingSince ? string.Empty : $" · slicer since {slicerSince}");
                }
                else if (hourlyServed && hourly!.Value.FirstBucket is null)
                {
                    text = slicerSince is null ? "No rollup bucket in the window" : $"Slicer since {slicerSince}";
                }
                else if (hourlyServed)
                {
                    text = $"Showing {BannerTime(requestedStartUtc)}"
                        + (slicerSince is null ? string.Empty : $" · slicer since {slicerSince}");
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
        var gridSince = truncated ? BannerTime(RawWindowFloor.EffectiveStart(floor, requestedStartUtc)) : null;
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
                ? $"Showing since {gridSince} · slicer since {tableSlicerSince}"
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
    /// The instant a "Showing since" banner names, in the display zone with the ambiguous-hour offset suffix (the same
    /// zone and suffix <see cref="ViewerTimeHelper.FormatForDisplay(DateTime, string)"/> gives) but on the invariant
    /// culture, as Lite's banner (<c>DisplayZone.Format</c>) and the web's notice are. A banner is one line of
    /// disclosure, not a grid cell, and a machine whose default calendar is not the Gregorian one (Thai Buddhist,
    /// Hijri) would otherwise print 2026 as 2569 or 1448. <c>FormatForDisplay</c> stays on the current culture on
    /// purpose for the grids' own columns. The time carries its seconds (Lite's banner does too): a grid that reaches
    /// back no further than its oldest row names that row, and a note in whole minutes could print the range's own
    /// start minute for a row some seconds into it, which reads as if the grid started at the range's start.
    /// This is the one formatter every "Showing since" note on the server tab goes through.
    /// </summary>
    private static string BannerTime(DateTime naiveUtc) =>
        PerformanceMonitor.Ui.DisplayZone.Format(naiveUtc, ViewerTimeHelper.CurrentDisplayZone(), "yyyy-MM-dd HH:mm:ss");

    /// <summary>
    /// Where a data-start probe says the data starts (Active Queries, Current Waits, and the Queries tab's Query Stats,
    /// Procedure Stats and Query Store window-floor probes: the caller starts the probe before its grid read and awaits
    /// it here), or null when the probe throws. The probe is only the "Showing since" disclosure, so its failure must
    /// not unwind the refresh past the slicer, the comparison or the charts that follow it: the answer goes on to
    /// <see cref="UpdateTruncationBanner"/>, for which a null floor names no cut (the banner hides, unless the hourly-tier
    /// suffix or the interval-table plan the Queries tab passes beside it still has something to say), the failure is
    /// logged (<paramref name="warn"/> takes the log source and the message, <see cref="ViewerLogger.Warn"/> by
    /// default), and the refresh goes on.
    /// </summary>
    internal static async Task<DateTime?> DataStartOrNullAsync(Task<DateTime?> probe, string surface, Action<string, string>? warn = null) =>
        (await DataStartAnswerAsync(probe, surface, warn)).Start;

    /// <summary>
    /// <see cref="DataStartOrNullAsync"/> with the two kinds of nothing kept apart (#4966): a probe that found no coverage in
    /// the window answers null with <c>Failed</c> false, and a probe that threw answers null with <c>Failed</c> true (logged
    /// the same way). An event surface needs the difference: with no coverage it still names the earliest event it lists, and
    /// after a failure it names nothing (<see cref="ViewerEventDataStart.Of"/>).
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
    /// Loads the Query Store Regressions grid — the Dashboard's regressions view (baseline-vs-recent Query
    /// Store performance) ported to Darling's store, over the toolbar's settable window. Like the Dashboard
    /// grid (and unlike the three per-source grids) it has no slicer / comparison / slicer-overlay: the read
    /// is already a baseline-vs-recent contrast, not a single time series. #9889: the default sort is Total Impact
    /// descending, the order the caption above the grid names and the order the read ranks its top rows in — a
    /// grid-view-only SortDescription that does NOT touch the read's additional-duration ORDER BY (the TVF's ranking).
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

        await AwaitReadWatchingProbeAsync(floorReadTask, floorTask, "Query Store Regressions");
        var read = floorReadTask.Result;
        ShowQueryStoreRegressionsRows(read);
        /* #6750: when the interval tables served below raw's floor, the banner names where the cost baseline started, not raw's floor.
           The read has awaited the probe already, so swapping the task here loses nothing. */
        floorTask = ServedStartOr(read, floorTask);
        await ShowQueryStoreRegressionsDataStartAsync(QueryStoreRegressionsTruncationBanner, floorTask, startUtc);
        AddQueryStoreRegressionsEmptyBaselineNote(QueryStoreRegressionsTruncationBanner, floorTask, startUtc);
        SetQueryStoreRegressionsDefaultSort();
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
    /// What the Query Store Regressions grid says when it has no rows. An empty answer is not always "nothing got worse": the read
    /// compares the range with the 7 days before it, so a range as long as the stored history (Last 7 days on a store that holds about
    /// a week of Query Store data) has no earlier data to compare with and lists nothing, while Last 24 hours on the same store does.
    /// The words say so, instead of the bare "No data for the selected time range.".
    /// </summary>
    internal const string QueryStoreRegressionsEmptyText =
        "No regressions to show. Each query is compared with the 7 days before the selected range, so a range that reaches back to the start of the stored Query Store data has nothing earlier to compare with.";

    /// <summary>
    /// The banner text for a grid whose read left databases out (#6654 review), or null when none were left out. The grid has no
    /// envelope to carry <see cref="DatabasesLeftOut.Note"/>, and without this a store whose only regressions were in a dropped database
    /// would show the empty text that blames the baseline window. The same rule as <see cref="DatabasesLeftOut"/>: at most
    /// <see cref="DatabasesLeftOut.MaxNamed"/> names, with the full count when there are more, and the same reason and way out, in
    /// this grid's words (the database picker, not a tool argument).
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
    /// Raises or hides the "Showing since" banner of the Query Store Regressions grid (#4966). The read compares the range with
    /// the baseline of the 7 days before it, so the notice keys on that EARLIER window: a server added two days ago covers the
    /// range whole but has two days of baseline, not seven, and a note compared with the range's own start would stay silent. The
    /// probe's answer (<paramref name="probe"/>, started beside the read: <see cref="ViewerDataService.GetQueryStoreRegressionsDataStartAsync"/>)
    /// is therefore compared with <see cref="ViewerDataService.QueryStoreRegressionsBaselineStart"/> of the range's start, through
    /// <see cref="UpdateTruncationBanner"/>. The probe is awaited through <see cref="DataStartOrNullAsync"/>, so a probe that
    /// throws costs this banner and nothing after it. <c>internal static</c> so the store-backed tests run the same step as the tab.
    /// </summary>
    /// <param name="banner">The grid's banner.</param>
    /// <param name="probe">The grid's data-start probe, started beside its read.</param>
    /// <param name="startUtc">The start of the RANGE the grid just drew (not of its baseline).</param>
    internal static async Task ShowQueryStoreRegressionsDataStartAsync(TextBlock banner, Task<DateTime?> probe, DateTime startUtc) =>
        UpdateTruncationBanner(
            banner,
            await DataStartOrNullAsync(probe, "Query Store Regressions"),
            ViewerDataService.QueryStoreRegressionsBaselineStart(startUtc));

    /// <summary>
    /// #6750: the start the regressions banner names. When the interval tables served below raw's floor, the read compared cost from
    /// <see cref="ViewerQueryStoreRegressionsRead.CostBaselineStart"/>, so the banner names that instant; a banner over raw's probe would
    /// show raw's floor for a read that compared days earlier. Otherwise the tab's raw probe.
    /// </summary>
    internal static Task<DateTime?> ServedStartOr(ViewerQueryStoreRegressionsRead read, Task<DateTime?> probe) =>
        read.CostBaselineStart is DateTime cost ? Task.FromResult<DateTime?>(cost) : probe;

    /// <summary>
    /// #6750: after <see cref="ShowQueryStoreRegressionsDataStartAsync"/>, a store that starts at or after the range's start has a
    /// baseline that holds no hours: timeouts and errors are flagged on recent runs alone, and cost only against a run from before the
    /// window that was collected later. "Showing since" alone read as a
    /// shorter baseline, so the banner says so. A separate step so the banner call above keeps its shape. The probe has been awaited by
    /// then, so a probe that failed or was cancelled adds nothing (the first step already logged it).
    /// </summary>
    internal static void AddQueryStoreRegressionsEmptyBaselineNote(TextBlock banner, Task<DateTime?> probe, DateTime startUtc)
    {
        if (banner.Visibility == Visibility.Visible && probe.IsCompletedSuccessfully && probe.Result is DateTime since && since >= startUtc)
        {
            banner.Text += QueryStoreRegressionsEmptyBaselineSuffix;
        }
    }

    /// <summary>What the regressions banner adds when the store starts at or after the range's start (#6750).</summary>
    internal const string QueryStoreRegressionsEmptyBaselineSuffix =
        " · the baseline holds no hours, so timeouts and errors are flagged on recent runs alone, and a cost flag can come only from a run before the window that was collected later";

    /// <summary>
    /// Loads the Plan Corrections grid (#1952) — the engine's own automatic plan correction recommendations
    /// over the toolbar's settable window. Like the regressions grid it has no slicer / comparison: the read
    /// is the engine's finding, not a time series over one metric. The default sort is the engine's own
    /// ranking (score descending) as a grid-view-only SortDescription, so the read's chronological ORDER BY
    /// stands.
    /// </summary>
    private async Task LoadPlanCorrectionsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #9887: the slow-load line names this sub-tab and its reads (see LoadQueryStoreRegressionsAsync). The read answers a list, so its rows are counted as they are. */
        timer?.Surface = "Queries > Plan Corrections";
        var dataStartTask = Timed(timer, "data start", QueriesReadsOverride?.PlanCorrectionsDataStart?.Invoke(startUtc, endUtc) ?? _dataService.GetPlanCorrectionsDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.PlanCorrections?.Invoke(startUtc, endUtc) ?? _dataService.GetPlanCorrectionsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Plan Corrections");
        var rows = dataReadTask.Result;
        _planCorrectionFilterMgr!.UpdateData(rows);
        /* #4966: the read keeps the newest 200 rows, and the collector re-captures every open recommendation on each cycle, so a
           few recommendations fill the page within hours and a wide range is answered from its newest hours. A full page names its
           oldest row, over a range the store covers too; a read under the cap names the earlier of the coverage start and the
           earliest row shown. The rows window on collection_time, the column they show, so there is no earlier event time to name. */
        await ShowEventDataStartAsync(PlanCorrectionsTruncationBanner, dataStartTask, "Plan Corrections", startUtc, rows.Select(r => (DateTime?)r.CollectionTime), ViewerDataService.PlanCorrectionsRowCap);
        SetDefaultSortIfNone(PlanCorrectionGrid, "Score", ListSortDirection.Descending);
    }

    // ── Slicers (Lite's ServerTab.Slicers.cs; the slicer sends UTC bounds, the viewer reads take naive UTC) ──

    /// <summary>
    /// #9365: awaits a tab's chart (slicer) read, which started beside the grid's. The grid is already bound when this runs, so a failure of
    /// the chart alone must not fail the refresh: it is tried once more inside the same refresh (never when the refresh was cancelled by a
    /// sub-tab pick, or a newer refresh is already queued, which reads again anyway), and a second failure writes ONE warning line naming
    /// the tab and the read, leaves the plain-words text for the status line and answers null so the caller draws an empty chart.
    /// A cancelled load rethrows, as before.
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

    private async Task LoadQueryStatsSlicerAsync(DateTime startUtc, DateTime endUtc, Task<List<TimeSliceBucket>> read, Func<Task<List<TimeSliceBucket>>> again)
    {
        var data = await ReadSlicerWithOneRetryAsync("Queries > Top Queries by Duration", read, again);
        if (data is null)
        {
            _queryStatsSlicerData = new List<TimeSliceBucket>();
            QueryStatsSlicer.ShowEmpty("The time-range chart did not load.");
            UpdateQueryStatsEmptyMessage();
            return;
        }

        _queryStatsSlicerData = data;
        _queryStatsSlicerMetric = "TotalCpu";
        if (data.Count == 0)
            QueryStatsSlicer.ShowEmpty("No query statistics in the selected time window.");
        else
            QueryStatsSlicer.LoadData(data, "Total CPU (ms)", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc));
        UpdateQueryStatsEmptyMessage();
    }

    private async void OnQueryStatsSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        ComparisonRead<QueryStatsComparisonItem>? comparison = null;
        try
        {
            var tagFilter = await CurrentQueryTagFilterAsync();
            var floorTask = _dataService.GetQueryStatsWindowFloorAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", _dataService.GetTopQueriesByCpuRoutedAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter));
            /* #11493: the comparison read starts beside the grid's, not after it. */
            comparison = StartQueryStatsComparison(e.StartUtc, e.EndUtc);
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            _queryStatsFilterMgr!.UpdateData(rows);
            UpdateQueryStatsEmptyMessage(rows.Count);
            /* #10111: the strip in view was read for the tab's window, so its source is the one that load recorded. */
            UpdateTruncationBanner(QueryStatsTruncationBanner, await DataStartOrNullAsync(floorTask, "Query Stats"), e.StartUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdgesNote),
                QueryStatsHourlyServedOnSlicerChange(read, _queryStatsSlicerReadsRollup));
            await ApplyQueryStatsComparisonAsync(comparison);
        }
        catch (Exception ex)
        {
            _ = comparison?.Observe();
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Top Queries by Duration", timer, ex, hasRange: true));
        }
    }

    private async Task LoadProcStatsSlicerAsync(DateTime startUtc, DateTime endUtc, Task<List<TimeSliceBucket>> read, Func<Task<List<TimeSliceBucket>>> again)
    {
        var data = await ReadSlicerWithOneRetryAsync("Queries > Top Procedures by Duration", read, again);
        if (data is null)
        {
            _procStatsSlicerData = new List<TimeSliceBucket>();
            ProcStatsSlicer.ShowEmpty("The time-range chart did not load.");
            return;
        }

        _procStatsSlicerData = data;
        _procStatsSlicerMetric = "TotalCpu";
        if (data.Count == 0)
            ProcStatsSlicer.ShowEmpty("No procedure statistics in the selected time window.");
        else
            ProcStatsSlicer.LoadData(data, "Total CPU (ms)", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc));
    }

    private async void OnProcStatsSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        ComparisonRead<ProcedureStatsComparisonItem>? comparison = null;
        try
        {
            var tagFilter = await CurrentQueryTagFilterAsync();
            var floorTask = _dataService.GetProcedureStatsWindowFloorAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", _dataService.GetTopProceduresByCpuRoutedAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, tags: tagFilter));
            /* #11493: the comparison read starts beside the grid's, not after it. */
            comparison = StartProcStatsComparison(e.StartUtc, e.EndUtc);
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Procedure Stats");
            var read = dataReadTask.Result;
            var rows = read.Rows;
            _procStatsFilterMgr!.UpdateData(rows);
            /* #10111: the strip in view was read for the tab's window, so its source is the one that load recorded. */
            UpdateTruncationBanner(ProcStatsTruncationBanner, await DataStartOrNullAsync(floorTask, "Procedure Stats"), e.StartUtc, HourlyBannerSuffix(read.Tier, read.IoRoute, read.HourlyEdgesNote),
                ProcStatsHourlyServedOnSlicerChange(read, _procStatsSlicerReadsRollup));
            await UpdateProcStatsLeftOutBannerAsync(read, e.StartUtc, e.EndUtc);
            await ApplyProcStatsComparisonAsync(comparison);
        }
        catch (Exception ex)
        {
            _ = comparison?.Observe();
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Top Procedures by Duration", timer, ex, hasRange: true));
        }
    }

    private async Task LoadQueryStoreSlicerAsync(DateTime startUtc, DateTime endUtc, Task<(List<TimeSliceBucket> Buckets, QueryStoreIntervalWide.WideReadPlan? Plan)> read)
    {
        var data = (await read).Buckets;
        _queryStoreSlicerData = data;
        _queryStoreSlicerMetric = "TotalCpu";
        if (data.Count == 0)
        {
            QueryStoreSlicer.ShowEmpty(QueryStoreEmptyWindowText);
            await ShowQueryStoreEmptyReasonAsync(QueryStoreSlicer, _dataService, _server);
        }
        else
            QueryStoreSlicer.LoadData(data, "Total CPU (ms)", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc));
    }

    /// <summary>What the Query Store panel says over a window that holds no rows.</summary>
    internal const string QueryStoreEmptyWindowText = "No Query Store data in the selected time window.";

    /// <summary>
    /// #8541: the step that follows the Query Store panel saying its window is empty. It asks the store why
    /// (<see cref="ViewerDataService.GetQueryStoreEmptyReasonAsync"/>) and shows the answer on the same slicer: the readable-secondary
    /// sentence the MCP reads give, in place of the empty-window sentence, or the stale-capture sentence after it. The empty-window
    /// sentence shows first and stays when the store has no reason to give. Nothing is shown when the slicer moved on while the
    /// store was asked (it loaded data, or says something else).
    /// </summary>
    internal static async Task ShowQueryStoreEmptyReasonAsync(TimeRangeSlicerControl slicer, ViewerDataService dataService, DarlingServer server)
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
        var text = readableSecondary ?? (staleCapture is null ? null : shown + " " + staleCapture);
        if (text is not null && ReferenceEquals(slicer.EmptyText, shown))
        {
            slicer.ShowEmpty(text);
        }
    }

    private async void OnQueryStoreSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        ComparisonRead<QueryStatsComparisonItem>? comparison = null;
        try
        {
            var tagFilter = await CurrentQueryTagFilterAsync();
            var floorTask = _dataService.GetQueryStoreWindowFloorAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            /* #3953 clause 4: a slicer selection is always a literal, user-drawn sub-range, never a preset. */
            var dataReadTask = Timed(timer, "grid read", _dataService.GetQueryStoreTopQueriesWithReachAsync(_server.ServerId, e.StartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, literalEndUtc: e.EndUtc, tags: tagFilter));
            /* #11493: the comparison read starts beside the grid's, not after it. */
            comparison = StartQueryStoreComparison(e.StartUtc, e.EndUtc);
            await AwaitReadWatchingProbeAsync(dataReadTask, floorTask, "Query Store");
            var (rows, widePlan) = dataReadTask.Result;
            _queryStoreFilterMgr!.UpdateData(rows);
            /* #8549: the interval table can serve a dragged range too, so the banner takes the grid's plan as a range load's does. The
               drag does not re-read the slicer, so the slicer's start is still the one its last read reported. */
            UpdateTruncationBanner(QueryStoreTruncationBanner, await DataStartOrNullAsync(floorTask, "Query Store"), e.StartUtc, widePlan: widePlan, slicerPlan: _queryStoreSlicerPlan);
            await ApplyQueryStoreComparisonAsync(comparison);
        }
        catch (Exception ex)
        {
            _ = comparison?.Observe();
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Query Store by Duration", timer, ex, hasRange: true));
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
    /// Sets the grid's default sort when the user has not sorted it yet (Lite's SetDefaultSortIfNone) —
    /// so the first render matches the read's ORDER BY. The filter manager preserves sort across reloads,
    /// so this only fires on the initial load.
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
