/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #4966: the "Showing since" note on the Blocking tab's charts that draw a zero baseline or zero ends. Each chart names its
/// own source's start (Lock Wait Trend: wait_stats, Blocking Trend and the blocking pair: blocked process reports with the DMV
/// snapshots, Deadlock Trend and pair: deadlocks) through the shared step (<c>RefreshWindowTruncatedBannerAsync</c>). Blocking and
/// Deadlock name the EARLIER of coverage start and earliest point drawn (<see cref="ServerTab.EarlierOfFloorAndRowShown"/>).
/// The Lock Wait Trend is a rate series and names its coverage alone. Same wording and placement as the viewer's (#5030).
/// </summary>
public partial class ServerTab
{
    private const string NoBlockedProcessReportsText = "No blocked process reports in this window.";
    private const string NoDeadlocksText = DeadlockGridEmptyText.NoDeadlocks;

    /// <summary>The time of the earliest bucket a count chart draws as an event: only buckets with a non-zero count (a zero bucket is the chart's baseline). Null when it draws none.</summary>
    internal static DateTime? EarliestBlockingTrendPointDrawn(IEnumerable<TrendPoint> data) =>
        data.Where(p => p.Count > 0).Select(p => (DateTime?)p.Time).Min();

    /// <summary>The earliest per-minute blocking-severity bucket that holds an event. Null when none does.</summary>
    internal static DateTime? EarliestBlockingStatsPointDrawn(IEnumerable<BlockingDurationStatsPoint> data) =>
        data.Where(p => p.EventCount > 0).Select(p => (DateTime?)p.Time).Min();

    /// <summary>The earliest deadlock-severity bucket. Null when there is none.</summary>
    internal static DateTime? EarliestDeadlockStatsPointDrawn(IEnumerable<PerformanceMonitor.Common.DeadlockSeverityStatsPoint> data) =>
        data.Select(p => (DateTime?)p.Time).Min();

    /// <summary>
    /// #5098: whether the window holds an XE blocked process report. The Blocking Stats note then probes the XE collector alone, so a DMV
    /// covering the window cannot hide where the XE data starts, and the trend's note takes the earlier of the two (#14516). A window that can never get a note starts no check.
    /// </summary>
    private async System.Threading.Tasks.Task<bool> BlockingReadTookXeAsync(DateTime start, DateTime end, IReadOnlyList<string>? databaseNames)
    {
        if (!McpQueryTools.CanWindowBeTruncated(start, end))
        {
            return false;
        }

        try
        {
            return await Task.Run(() => _dataService.HasBlockedProcessReportsInWindowAsync(_serverId, start, end, databaseNames));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Warn("BlockingCharts", $"[{_server.DisplayName}] the blocked-process-report source check failed, so the note probes both sources: {ex.Message}");
            return false;
        }
    }

    /// <summary>
    /// #5098: the blocking chart's note. The DMV branch is the shared step. The XE branch names the combined start
    /// (<see cref="LocalDataService.GetBlockingXeDataStartAsync"/>, or <see cref="LocalDataService.GetBlockingTrendDataStartAsync"/> for the trend) through the same guarded probe, so a failed probe costs only the note.
    /// </summary>
    private async System.Threading.Tasks.Task<WatchVerdict?> RefreshBlockingBannerAsync(
        bool blockingFromXe, TextBlock banner, DateTime start, DateTime end, DateTime? earliestDrawn, IReadOnlyList<string>? databaseNames, bool overRows = true, bool isTrend = false, bool drewSnapshots = false)
    {
        if (!blockingFromXe)
        {
            return await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.BlockedProcessReports, banner, start, end, earliestDrawn, overRows: overRows);
        }

        var floor = await ProbeWindowFloorOrNullAsync(
            () => Task.Run(() => isTrend
                ? _dataService.GetBlockingTrendDataStartAsync(_serverId, start, end, databaseNames)
                : _dataService.GetBlockingXeDataStartAsync(_serverId, start, end, databaseNames)),
            $"[{_server.DisplayName}] {QueryWindowRelation.BlockedProcessReports}", start, end);
        /* #12948: a chart that drew the reports alone was watched by their collector alone. */
        var watched = await JudgeRelationForBannerAsync(QueryWindowRelation.BlockedProcessReports, start, end, includeAlsoCovered: drewSnapshots);
        ApplyWindowFloorToBanner(banner, EarlierOfFloorAndRowShown(floor, earliestDrawn), start, GetPickerZone(), watched, end);
        return watched;
    }

    /// <summary>
    /// An empty chart's flat zero line and its text say that the range was watched (#12948). When it was not, the sentence takes the plot's
    /// place, as in the Viewer, and <paramref name="banner"/> does not repeat it. <paramref name="lost"/>, the loss sentence of a watched
    /// range, takes the plot's place too and leaves the banner, because it does not say where the data starts (#13066).
    /// </summary>
    internal static void ShowEmptyChartWatched(ScottPlot.WPF.WpfPlot chart, TextBlock banner, bool empty, WatchVerdict? watched, string? lost = null)
    {
        var unwatched = empty ? watched?.Sentence : null;
        PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(chart, unwatched ?? (empty ? lost : null));
        if (unwatched is not null)
        {
            banner.Visibility = System.Windows.Visibility.Collapsed;
        }
    }

    /// <summary>The loss sentence of an empty chart whose verdict has none, else null (#13066).</summary>
    private async System.Threading.Tasks.Task<string?> ChartLossAsync(
        bool empty, WatchVerdict? watched, string collectorName, string ownText, DateTime start, DateTime end) =>
        empty && watched?.Sentence is null && !ReadScope.IsCancelled ? await LossSentenceAsync(collectorName, ownText, start, end) : null;

    /// <summary>The Trends sub-tab's three notes, over the SAME UTC window the three reads took.</summary>
    private async System.Threading.Tasks.Task RefreshBlockingTrendsBannersAsync(
        List<LockWaitTrendPoint> lockWait, List<TrendPoint> blocking, List<TrendPoint> deadlocks,
        int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<string>? databaseNames = null)
    {
        var (start, end) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var blockingFromXe = await BlockingReadTookXeAsync(start, end, databaseNames);
        var lockWaitWatched = await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.WaitStats, LockWaitTrendTruncationBanner, start, end, overRows: lockWait.Count > 0);
        ShowEmptyChartWatched(LockWaitTrendChart, LockWaitTrendTruncationBanner, lockWait.Count == 0, lockWaitWatched);
        var blockingWatched = await RefreshBlockingBannerAsync(blockingFromXe, BlockingTrendTruncationBanner, start, end, EarliestBlockingTrendPointDrawn(blocking), databaseNames, overRows: blocking.Count > 0,
            isTrend: true, drewSnapshots: BlockingWaits.Combine(blocking.Select(p => p.Source)) is BlockingWaits.SnapshotSource or BlockingWaits.MixedSource);
        ShowEmptyChartWatched(BlockingTrendChart, BlockingTrendTruncationBanner, blocking.Count == 0, blockingWatched,
            await ChartLossAsync(blocking.Count == 0, blockingWatched, "blocked_process_report", NoBlockedProcessReportsText, start, end));
        var deadlocksWatched = await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.Deadlocks, DeadlockTrendTruncationBanner, start, end, EarliestBlockingTrendPointDrawn(deadlocks), overRows: deadlocks.Count > 0);
        ShowEmptyChartWatched(DeadlockTrendChart, DeadlockTrendTruncationBanner, deadlocks.Count == 0, deadlocksWatched,
            await ChartLossAsync(deadlocks.Count == 0, deadlocksWatched, "deadlocks", NoDeadlocksText, start, end));
    }

    /// <summary>A chart that draws rows takes its plot back at once, not after the reads behind its note (#12948).</summary>
    private static void GivePlotBack(ScottPlot.WPF.WpfPlot chart, bool hasRows)
    {
        if (hasRows)
        {
            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(chart, null);
        }
    }

    /// <summary>A count of the Blocking Stats strip: "--" for a zero nobody watched (#12948).</summary>
    internal static string WatchedCountText(long count, WatchVerdict? watched) =>
        count == 0 && watched?.Sentence is not null ? "--" : count.ToString("N0");

    /// <summary>The Current Waits sub-tab's note. Both charts read waiting_tasks, so one verdict serves the two.</summary>
    private async System.Threading.Tasks.Task RefreshCurrentWaitsBannerAsync(int waits, int blocked, DateTime start, DateTime end)
    {
        var watched = await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.WaitingTasks, CurrentWaitsWindowTruncatedBanner, start, end, overRows: waits > 0);
        /* The two charts share one banner, so it goes only when both plots carry the sentence. */
        PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(CurrentWaitsDurationChart, waits == 0 ? watched?.Sentence : null);
        PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(CurrentWaitsBlockedChart, blocked == 0 && watched is not null
            ? watched.Sentence ?? PerformanceMonitor.Ui.BlockedSessionsEmptyText.For(SelectedDatabaseFilter is { Count: > 0 })
            : null);
        if (waits == 0 && blocked == 0 && watched?.Sentence is not null)
        {
            CurrentWaitsWindowTruncatedBanner.Visibility = System.Windows.Visibility.Collapsed;
        }
    }

    /// <summary>The Blocking Stats sub-tab's two notes (one per chart pair).</summary>
    private async System.Threading.Tasks.Task RefreshBlockingStatsBannersAsync(
        List<BlockingDurationStatsPoint> durationStats, List<PerformanceMonitor.Common.DeadlockSeverityStatsPoint> deadlockSeverity, long deadlockCount,
        int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<string>? databaseNames = null)
    {
        var (start, end) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var blockingFromXe = await BlockingReadTookXeAsync(start, end, databaseNames);
        var blockingWatched = await RefreshBlockingBannerAsync(blockingFromXe, BlockingStatsBlockingTruncationBanner, start, end, EarliestBlockingStatsPointDrawn(durationStats), databaseNames, overRows: durationStats.Count > 0);
        var blockingLost = await ChartLossAsync(durationStats.Count == 0, blockingWatched, "blocked_process_report", NoBlockedProcessReportsText, start, end);
        ShowEmptyChartWatched(BlockingDurationChart, BlockingStatsBlockingTruncationBanner, durationStats.Count == 0, blockingWatched, blockingLost);
        ShowEmptyChartWatched(BlockingTotalDurationChart, BlockingStatsBlockingTruncationBanner, durationStats.Count == 0, blockingWatched, blockingLost);
        BlockingStatsEventCountText.Text = WatchedCountText(durationStats.Sum(s => (long)s.EventCount), blockingWatched);
        var deadlocksWatched = await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.Deadlocks, BlockingStatsDeadlockTruncationBanner, start, end, EarliestDeadlockStatsPointDrawn(deadlockSeverity), overRows: deadlockSeverity.Count > 0);
        var deadlocksLost = await ChartLossAsync(deadlockSeverity.Count == 0 && deadlockCount == 0, deadlocksWatched, "deadlocks", NoDeadlocksText, start, end);
        ShowEmptyChartWatched(DeadlockWaitChart, BlockingStatsDeadlockTruncationBanner, deadlockSeverity.Count == 0, deadlocksWatched, deadlocksLost);
        ShowEmptyChartWatched(DeadlockTotalWaitChart, BlockingStatsDeadlockTruncationBanner, deadlockSeverity.Count == 0, deadlocksWatched, deadlocksLost);
        BlockingStatsDeadlockCountText.Text = WatchedCountText(deadlockCount, deadlocksWatched);
        BlockingStatsDeadlockVictimsText.Text = WatchedCountText(deadlockSeverity.Sum(d => (long)d.VictimCount), deadlocksWatched);
    }
}
