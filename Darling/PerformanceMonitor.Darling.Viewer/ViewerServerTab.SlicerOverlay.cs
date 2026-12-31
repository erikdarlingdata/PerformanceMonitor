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
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The slicer overlay-on-select (#683): selecting a Top Queries / Top Procedures / Query Store row draws that
/// item's execution timeline (<see cref="TimeRangeSlicerControl.SetOverlay"/> / <c>ClearOverlay</c>) on the
/// sub-tab's slicer, in the slicer's current sort metric (<see cref="ComputeOverlayPoints"/>). The <c>delta_*</c>
/// reads are already per-interval, so no row-over-row differencing is needed.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>
    /// The runs in which a strip's collector looked, which tell a quiet minute from one without collection (#13506). Null for an empty strip or one
    /// of hours, and when the read fails: the strip then shows no gap. The Query Store strip (<paramref name="byIntervalStart"/>, #13905) needs them for hours only, and ends at its last row without them.
    /// </summary>
    private async Task<StripRuns?> StripRunsAsync(string collectorName, DateTime startUtc, DateTime endUtc, int buckets, ViewerLoadTimer? timer, int? bucketMinutes = null, bool byIntervalStart = false)
    {
        if (buckets == 0 || ((bucketMinutes ?? SlicerBuckets.MinutesFor(startUtc, endUtc)) >= 60) != byIntervalStart) return null;
        if (byIntervalStart && QueriesReadsOverride?.QueryStoreSlicer is not null) return null;
        return await RunsOrNullAsync(collectorName, startUtc, byIntervalStart ? StripGaps.RunsEnd(endUtc) : endUtc, timer);
    }

    /// <summary>
    /// Where the rows a strip was read from start (#13851): the plan of the interval table, the rollup's first bucket or a raw row before it when the
    /// strip reads the rollup, else raw's <paramref name="floor"/>. The banner names the same instant.
    /// </summary>
    internal static DateTime? StripSourceStart(DateTime? floor, HourlyServed? hourly, QueryStoreIntervalWide.WideReadPlan? slicerPlan = null) =>
        slicerPlan?.EffectiveStart is { } tableStart ? tableStart
        : hourly is { SlicerReadsRollup: true, FirstBucket: { } first } && !(floor < first) ? first
        : floor;

    /// <summary>The start a strip gets: null unless the banner over the grid calls the range cut (<see cref="RawWindowFloor.IsTruncated(DateTime?, DateTime)"/>).</summary>
    internal static DateTime? StripStoredStart(DateTime? sourceStart, DateTime startUtc) =>
        RawWindowFloor.IsTruncated(sourceStart, startUtc) ? sourceStart : null;

    /// <summary><see cref="StripStoredStart"/> for a strip whose read picks raw or the rollup. A short range on the raw tier can still read its whole hours from
    /// the rollup, which can start before raw. With a database filter no row would show that, so that strip keeps its zeros.</summary>
    private DateTime? RoutedStripStart(List<TimeSliceBucket> data, DateTime? sourceStartUtc, DateTime startUtc, bool readsRollup) =>
        data is ViewerDataService.HourlySlicerBuckets && !readsRollup && SelectedDatabaseFilter is not null ? null : StripStoredStart(sourceStartUtc, startUtc);

    /// <summary>
    /// The runs for the strip of a blocking or deadlock grid, at every width: it ends where the chart beside it does (#13834). Null for an
    /// empty strip and when a read fails.
    /// </summary>
    private async Task<StripRuns?> EventStripRunsAsync(string[] collectors, DateTime startUtc, DateTime endUtc, int buckets, ViewerLoadTimer? timer)
    {
        if (buckets == 0) return null;
        using var readFanOut = ViewerReadFanOut.Of(collectors.Length);
        var runs = await Task.WhenAll(collectors.Select(c => RunsOrNullAsync(c, startUtc, endUtc, timer)));
        /* #13865: an end that lies ahead is cut to now, as the strip's LoadData cuts it: no collector has run there. */
        return StripRuns.Together(runs, StripSelection.WindowEnd(startUtc, endUtc, DateTime.UtcNow));
    }

    /// <summary>
    /// The spans the blocking and the deadlock charts draw no line over, because no collector looked (#13798). A chart without events needs
    /// none. The reads run together, because the first draw waits for them.
    /// </summary>
    private async Task<(IReadOnlyList<(double From, double To)> Blocking, IReadOnlyList<(double From, double To)> Deadlocks)> UnwatchedSpansAsync(
        IReadOnlyCollection<string?> blockingSources, bool hasDeadlocks, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var blocking = blockingSources.Count == 0 ? [] : EventSeries.BlockingCollectors(blockingSources);
        string[] collectors = hasDeadlocks ? [.. blocking, "deadlocks"] : blocking;
        if (collectors.Length == 0) return ([], []);
        using var readFanOut = ViewerReadFanOut.Of(collectors.Length);
        var runs = await Task.WhenAll(collectors.Select(c => RunsOrNullAsync(c, startUtc, endUtc, timer)));
        return (blocking.Length == 0 ? [] : EventSeries.UnwatchedSpans(runs.Take(blocking.Length), startUtc, endUtc),
            hasDeadlocks ? EventSeries.UnwatchedSpans(runs.TakeLast(1), startUtc, endUtc) : []);
    }

    /// <summary>A collector's runs over the range, or null when the read fails.</summary>
    private async Task<StripRuns?> RunsOrNullAsync(string collectorName, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        try
        {
            return await Timed(timer, "collector runs read", _dataService.GetStripRunsAsync(_server.ServerId, collectorName, startUtc, endUtc));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("ViewerServerTab", $"The {collectorName} runs behind a time strip or chart could not be read | {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>Wires the three query grids' SelectionChanged to their slicer overlay. Called once from the constructor.</summary>
    private void WireSlicerOverlays()
    {
        QueryStatsGrid.SelectionChanged += QueryStatsGrid_SelectionChanged;
        ProcedureStatsGrid.SelectionChanged += ProcedureStatsGrid_SelectionChanged;
        QueryStoreGrid.SelectionChanged += QueryStoreGrid_SelectionChanged;
    }

    private async void QueryStatsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (QueryStatsGrid.SelectedItem is not ViewerQueryStatsRow row || string.IsNullOrEmpty(row.QueryHash))
        {
            /* A refresh momentarily clears the selection (UpdateData rebinds the grid); don't wipe the
               overlay then — only when the user actually deselects. Mirrors Lite's _isRefreshing guard. */
            if (!_refreshInFlight)
            {
                _loads.Claim(nameof(QueryStatsGrid_SelectionChanged));
                QueryStatsSlicer.ClearOverlay();
            }

            return;
        }

        var gen = _loads.Claim(nameof(QueryStatsGrid_SelectionChanged));
        try
        {
            var (startUtc, endUtc) = GetWindowUtc();
            var timeline = await _dataService.GetQueryStatsItemTimelineAsync(
                _server.ServerId, row.DatabaseName, row.QueryHash, startUtc, endUtc);
            if (_loads.Superseded(nameof(QueryStatsGrid_SelectionChanged), gen)) return;
            QueryStatsSlicer.SetOverlay(ComputeOverlayPoints(timeline, _queryStatsSlicerMetric), row.QueryHash);
        }
        catch
        {
            if (!_loads.Superseded(nameof(QueryStatsGrid_SelectionChanged), gen)) QueryStatsSlicer.ClearOverlay();
        }
    }

    private async void ProcedureStatsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (ProcedureStatsGrid.SelectedItem is not ViewerProcedureStatsRow row || string.IsNullOrEmpty(row.ObjectName))
        {
            if (!_refreshInFlight)
            {
                _loads.Claim(nameof(ProcedureStatsGrid_SelectionChanged));
                ProcStatsSlicer.ClearOverlay();
            }

            return;
        }

        var gen = _loads.Claim(nameof(ProcedureStatsGrid_SelectionChanged));
        try
        {
            var (startUtc, endUtc) = GetWindowUtc();
            var timeline = await _dataService.GetProcStatsItemTimelineAsync(
                _server.ServerId, row.DatabaseName, row.SchemaName, row.ObjectName, startUtc, endUtc);
            var label = row.ObjectName.Length > 30 ? row.ObjectName[..30] + "..." : row.ObjectName;
            if (_loads.Superseded(nameof(ProcedureStatsGrid_SelectionChanged), gen)) return;
            ProcStatsSlicer.SetOverlay(ComputeOverlayPoints(timeline, _procStatsSlicerMetric), label);
        }
        catch
        {
            if (!_loads.Superseded(nameof(ProcedureStatsGrid_SelectionChanged), gen)) ProcStatsSlicer.ClearOverlay();
        }
    }

    private async void QueryStoreGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (QueryStoreGrid.SelectedItem is not ViewerQueryStoreRow row)
        {
            if (!_refreshInFlight)
            {
                _loads.Claim(nameof(QueryStoreGrid_SelectionChanged));
                QueryStoreSlicer.ClearOverlay();
            }

            return;
        }

        var gen = _loads.Claim(nameof(QueryStoreGrid_SelectionChanged));
        try
        {
            var (startUtc, endUtc) = GetWindowUtc();
            var timeline = await _dataService.GetQueryStoreItemTimelineAsync(
                _server.ServerId, row.DatabaseName, row.QueryId, row.PlanId, startUtc, endUtc);
            var label = !string.IsNullOrWhiteSpace(row.ModuleName)
                ? row.ModuleName
                : $"Query {row.QueryId} / Plan {row.PlanId}";
            if (_loads.Superseded(nameof(QueryStoreGrid_SelectionChanged), gen)) return;
            QueryStoreSlicer.SetOverlay(ComputeOverlayPoints(timeline, _queryStoreSlicerMetric), label);
        }
        catch
        {
            if (!_loads.Superseded(nameof(QueryStoreGrid_SelectionChanged), gen)) QueryStoreSlicer.ClearOverlay();
        }
    }

    /// <summary>
    /// Projects an item's timeline to the (naive-UTC time, value) points the slicer overlays, using the field that
    /// matches the slicer's sort metric. Zero-value cycles are dropped so an idle stretch draws no flat baseline.
    /// </summary>
    internal static List<(DateTime TimeUtc, double Value)> ComputeOverlayPoints(
        IReadOnlyList<ViewerDataService.ItemTimelinePoint> timeline, string slicerMetric)
    {
        Func<ViewerDataService.ItemTimelinePoint, double> selector = slicerMetric switch
        {
            "TotalCpu" or "AvgCpu" => p => p.CpuMs,
            "TotalReads" or "AvgReads" => p => p.Reads,
            "TotalWrites" => p => p.Writes,
            "TotalPhysReads" => p => p.PhysicalReads,
            _ => p => p.ElapsedMs, /* TotalElapsed / AvgElapsed / Sessions / default */
        };

        var points = new List<(DateTime TimeUtc, double Value)>();
        foreach (var p in timeline)
        {
            var value = selector(p);
            if (value > 0)
                points.Add((p.PointTime, value));
        }
        return points;
    }
}
