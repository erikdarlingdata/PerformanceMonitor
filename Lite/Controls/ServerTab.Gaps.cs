/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>#12805: Query Store Regressions (Queries) and Resource Semaphore (Memory).</summary>
public partial class ServerTab : UserControl
{
    private const int QueryStoreRegressionsSubTabIndex = 7;
    private const int RegressionsRowCap = 50;

    private DataGridFilterManager<QueryStoreRegressionRow>? _regressionFilterMgr;
    private DataGridFilterManager<ResourceSemaphorePressureGridRow>? _semaphorePressureFilterMgr;
    private DataGridFilterManager<ResourceSemaphoreSnapshotGridRow>? _semaphoreFilterMgr;

    internal static string RegressionsEmptyText(bool hasBaseline, bool hasRecent) =>
        !hasBaseline ? "No Query Store data before the selected range to compare with."
        : !hasRecent ? "No Query Store data in this window."
        : "No query regressed against the 7 days before.";

    /// <summary>What the rows alone do not say: the row cap, a baseline shorter than 7 days, and the dropped databases left out. Empty when none applies.</summary>
    internal static string RegressionsNote(int shown, long total, string? baselineStartLocal, IReadOnlyList<string>? leftOut)
    {
        var culture = System.Globalization.CultureInfo.InvariantCulture;
        var parts = new List<string>();
        if (total > shown)
        {
            parts.Add(string.Create(culture, $"Showing the top {shown:N0} of {total:N0}, ranked by total added duration."));
        }

        if (baselineStartLocal is not null)
        {
            parts.Add($"The baseline starts at {baselineStartLocal}: older data is not stored.");
        }

        if (leftOut is { Count: > 0 })
        {
            parts.Add($"Dropped databases left out: {string.Join(", ", leftOut)}.");
        }

        return string.Join(" ", parts);
    }

    internal async Task<string?> LoadQueryStoreRegressionsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var databases = SelectedDatabaseFilter;
        try
        {
            /* As get_query_store_regressions: dropped databases leave the ranking (#6654), and the rates divide from the data start (#6750). */
            var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
            var baselineStart = startUtc.AddDays(-LocalDataService.BaselineLookbackDays);
            var leftOutRead = Task.Run(() => _dataService.GetDatabasesLeftOutOfRankingAsync(_serverId, databases, baselineStart, endUtc));
            var floorRead = Task.Run(() => _dataService.GetQueryWindowFloorAsync(QueryWindowRelation.QueryStoreStats, _serverId, baselineStart, endUtc));
            await Task.WhenAll(leftOutRead, floorRead);
            var leftOut = leftOutRead.Result;
            var dataStart = Mcp.McpQueryTools.EffectiveWindowStart(floorRead.Result, baselineStart);
            var (rows, hasBaseline, hasRecent) = await Task.Run(() => QueryStoreReads.RunAsync(() => _dataService.GetQueryStoreRegressionsWithCoverageAsync(
                _serverId, hoursBack, RegressionsRowCap, databases, asOfUtc: endUtc, excludedDatabases: leftOut, dataStartUtc: dataStart, fromDate: fromDate, toDate: toDate)));
            EmptyState.SetText(QueryStoreRegressionsGrid, RegressionsEmptyText(hasBaseline, hasRecent));
            _regressionFilterMgr!.UpdateData(rows);
            KeepRowsRange(QueryStoreRegressionsGrid, startUtc, endUtc);
            var shortBaseline = dataStart < startUtc && dataStart - baselineStart > QueryStoreRegressionRules.WindowFloorSlack;
            QueryStoreRegressionsCapNote.Text = RegressionsNote(
                rows.Count, rows.Count > 0 ? rows[0].TotalCount : 0, shortBaseline ? ServerTimeHelper.FormatServerTime(dataStart) : null, leftOut);
            QueryStoreRegressionsCapNote.Visibility = QueryStoreRegressionsCapNote.Text.Length > 0 ? Visibility.Visible : Visibility.Collapsed;
            await ShowGridNoteAsync(QueryStoreRegressionsGrid, "query_store", rows.Count, RegressionsEmptyText(hasBaseline, hasRecent), (baselineStart, endUtc));
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] Query Store regressions read failed: {ex.Message}");
            var failure = ReadFailedText("the Query Store regressions", ex);
            QueryStoreRegressionsCapNote.Visibility = Visibility.Collapsed;
            BeginEmptyLoad(QueryStoreRegressionsGrid);
            EmptyState.SetText(QueryStoreRegressionsGrid, failure);
            _regressionFilterMgr!.UpdateData(new List<QueryStoreRegressionRow>());
            return SubTabNotRead(QueryStoreRegressionsSubTabIndex);
        }
    }

    internal async Task<string?> LoadResourceSemaphoreAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var windowTask = ReadOrFailAsync("the resource semaphore pressure", () => Task.Run(() => _dataService.GetResourceSemaphoreWindowAsync(_serverId, hoursBack, fromDate, toDate)));
            var latestTask = ReadOrFailAsync("the resource semaphore snapshot", () => Task.Run(() => _dataService.GetResourceSemaphoreSnapshotAsync(_serverId, hoursBack, fromDate, toDate)));
            await Task.WhenAll(windowTask, latestTask);
            if (ReadScope.IsCancelled) return null;

            var (window, windowFailure) = windowTask.Result;
            var (latest, latestFailure) = latestTask.Result;
            EmptyState.SetText(ResourceSemaphorePressureGrid, windowFailure ?? "No resource semaphore data.");
            EmptyState.SetText(ResourceSemaphoreGrid, latestFailure ?? "No resource semaphore data.");
            _semaphorePressureFilterMgr!.UpdateData((window ?? []).ConvertAll(r => new ResourceSemaphorePressureGridRow(r)));
            _semaphoreFilterMgr!.UpdateData((latest ?? []).ConvertAll(r => new ResourceSemaphoreSnapshotGridRow(r)));
            ResourceSemaphoreCollectedText.Text = SnapshotCollectedText(latest?.Count > 0 ? latest[0].CollectionTime : null, GetPickerZone(), "--");
            return JoinFailures(windowFailure, latestFailure);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            var failure = LogReadFailure("the resource semaphore data", ex);
            EmptyState.SetText(ResourceSemaphorePressureGrid, failure);
            EmptyState.SetText(ResourceSemaphoreGrid, failure);
            _semaphorePressureFilterMgr!.UpdateData(new List<ResourceSemaphorePressureGridRow>());
            _semaphoreFilterMgr!.UpdateData(new List<ResourceSemaphoreSnapshotGridRow>());
            ResourceSemaphoreCollectedText.Text = "--";
            return failure;
        }
    }

    private void QueryStoreRegressionsGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (QueryStoreRegressionsGrid.SelectedItem is not QueryStoreRegressionRow item || item.QueryId == 0) return;

        var (fromUtc, toUtc) = RowsRangeUtc(QueryStoreRegressionsGrid);
        var window = new Windows.QueryStoreHistoryWindow(_dataService, _serverId, _server.ServerName, item.DatabaseName, item.QueryId, 0,
            item.QueryTextSample, GetHoursBack(), LivePlanConnectionString(item.DatabaseName), GetPickerZone, fromUtc, toUtc);
        window.Owner = Window.GetWindow(this);
        window.ShowDialog();
    }
}

/// <summary><c>sys.dm_exec_query_resource_semaphores.resource_semaphore_id</c> by name, as the Viewer's ResourceSemaphoreNames.</summary>
internal static class ResourceSemaphoreName
{
    public static string Of(int? id) => id switch
    {
        0 => "Regular",
        1 => "Small query",
        null => "-",
        _ => id.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
    };
}

public sealed record ResourceSemaphorePressureGridRow(MemoryGrantWindowRow Row)
{
    public int PoolId => Row.PoolId;
    public string PoolName => ResourceGovernorPools.Name(Row.PoolId);
    public int? ResourceSemaphoreId => Row.ResourceSemaphoreId;
    public string SemaphoreName => ResourceSemaphoreName.Of(Row.ResourceSemaphoreId);
    public long Snapshots => Row.SnapshotsInWindow;
    public long PeakWaiters => Row.PeakWaiterCount;
    public DateTime PeakWaitersAt => Row.PeakWaitersAt;
    /* A peak of 0 has no instant: the read picks an arbitrary snapshot then. */
    public string? PeakWaitersAtLocal => Row.PeakWaiterCount > 0 ? ServerTimeHelper.FormatServerTime(Row.PeakWaitersAt) : null;
    public double PeakGrantedMb => Row.PeakGrantedMemoryMb;
    public DateTime PeakGrantedAt => Row.PeakGrantedAt;
    public string? PeakGrantedAtLocal => Row.PeakGrantedMemoryMb > 0 ? ServerTimeHelper.FormatServerTime(Row.PeakGrantedAt) : null;
    public double MinAvailableMb => Row.MinAvailableMemoryMb;
    public long TimeoutsInWindow => Row.TimeoutErrorsInWindow;
    public long ForcedGrantsInWindow => Row.ForcedGrantsInWindow;
    public DateTime FirstSnapshotAt => Row.FirstSnapshotAt;
    public string FirstSnapshotLocal => ServerTimeHelper.FormatServerTime(Row.FirstSnapshotAt);
    public DateTime LastSnapshotAt => Row.LastSnapshotAt;
    public string LastSnapshotLocal => ServerTimeHelper.FormatServerTime(Row.LastSnapshotAt);
}

public sealed record ResourceSemaphoreSnapshotGridRow(ResourceSemaphoreRow Row)
{
    public int PoolId => Row.PoolId;
    public string PoolName => ResourceGovernorPools.Name(Row.PoolId);
    public int ResourceSemaphoreId => Row.ResourceSemaphoreId;
    public string SemaphoreName => ResourceSemaphoreName.Of(Row.ResourceSemaphoreId);
    public double TargetMemoryMb => Row.TargetMemoryMb;
    public double? MaxTargetMemoryMb => Row.MaxTargetMemoryMb;
    public double TotalMemoryMb => Row.TotalMemoryMb;
    public double AvailableMemoryMb => Row.AvailableMemoryMb;
    public double GrantedMemoryMb => Row.GrantedMemoryMb;
    public double UsedMemoryMb => Row.UsedMemoryMb;
    public int GranteeCount => Row.GranteeCount;
    public int WaiterCount => Row.WaiterCount;
    public long TimeoutErrorCount => Row.TimeoutErrorCount;
    public long ForcedGrantCount => Row.ForcedGrantCount;
    /* Null, a dash, on the stored interval 0: no delta was knowable. */
    public long? TimeoutErrorCountDelta => DeltaSeriesShaping.ReadableDelta(Row.TimeoutErrorCountDelta, Row.SampleIntervalSeconds);
    public long? ForcedGrantCountDelta => DeltaSeriesShaping.ReadableDelta(Row.ForcedGrantCountDelta, Row.SampleIntervalSeconds);
    public int? SampleIntervalSeconds => Row.SampleIntervalSeconds;
    public string IntervalDisplay => DeltaSeriesShaping.IntervalDisplay(Row.SampleIntervalSeconds);
}
