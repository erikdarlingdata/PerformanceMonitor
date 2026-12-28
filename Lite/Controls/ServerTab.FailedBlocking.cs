/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>#13806: what the Blocking tab shows once a read of it has failed.</summary>
public partial class ServerTab : UserControl
{
    /* The failure each grid sub-tab still shows. A read that drew nothing reports it again, so it does not end a newer read's failure. */
    private readonly Dictionary<int, string> _blockingFailures = [];

    private string? StandingBlockingFailure(int subTab) => _blockingFailures.GetValueOrDefault(subTab);

    private (DataGrid Grid, TimeRangeSlicerControl Strip, TextBlock Message, TextBlock Banner, string What) BlockingParts(int subTab) =>
        subTab == DeadlocksSubTabIndex
            ? (DeadlockGrid, DeadlockSlicer, DeadlockEmptyMessage, DeadlocksWindowTruncatedBanner, "the deadlocks")
            : (BlockedProcessReportGrid, BlockingSlicer, BlockingEmptyMessage, BlockedProcessReportsWindowTruncatedBanner, "the blocked process reports");

    /// <summary>
    /// A load of a grid sub-tab failed. The rows and the strip of the earlier range go, unless a newer read owns the grid or a pick of the same
    /// choice drew meanwhile. A pick of the same choice that still reads keeps its strip. Once the load has drawn, only its strip and banner go.
    /// Returns the failure for the status line, null when a newer load or the rows of a pick answer for the tab.
    /// </summary>
    private string? FailBlockingLoad(int subTab, StripGridReads.Ticket mine, Exception ex)
    {
        var (_, strip, _, banner, what) = BlockingParts(subTab);
        var failure = LogReadFailure(mine.Drew ? $"the time covered by {what}" : what, ex);
        if (!mine.OwnsStrip) return null;

        if (mine.Drew)
        {
            if (mine.IsNewest) banner.Visibility = Visibility.Collapsed;
            SettleFailedStrip(mine, strip);
        }
        else if (mine.EmptiesGridAfterFailure())
        {
            var pickToCome = mine.PickStillReads;
            if (!pickToCome) mine.TakeGrid();
            EmptyFailedBlockingGrid(subTab, failure);
            if (!pickToCome || !strip.HasData) EmptyStrip(strip, failure);
        }
        else if (mine.StripIsOfAnotherChoice)
        {
            /* A newer pick holds the grid. No load is left to replace the strip of the earlier choice. */
            EmptyStrip(strip, ComparisonBaselineNote.StripNotLoaded);
        }

        /* The grid shows a pick made under this choice, on the strip of this choice, so nothing is missing. */
        if (mine.PickDrewMeanwhile && !mine.StripIsOfAnotherChoice) return null;
        _blockingFailures[subTab] = failure;
        return failure;
    }

    /// <summary>The read of a sub-tab's strip failed under rows that were drawn. Returns the failure as <see cref="FailBlockingLoad"/> does.</summary>
    private string? FailBlockingStrip(int subTab, StripGridReads.Ticket? mine, Exception ex)
    {
        var (_, strip, _, _, what) = BlockingParts(subTab);
        var failure = LogReadFailure($"the time strip of {what}", ex);
        if (mine is { OwnsStrip: false }) return null;

        _blockingFailures[subTab] = failure;
        SettleFailedStrip(mine, strip, failure);
        return failure;
    }

    /// <summary>A pick on the strip failed: the rows of the earlier pick go. The strip stays, so another part of it can be picked.</summary>
    private void FailBlockingPick(int subTab, StripGridReads.Ticket mine, Exception ex)
    {
        var (_, strip, _, banner, what) = BlockingParts(subTab);
        var failure = LogReadFailure(mine.Drew ? $"the time covered by {what}" : what, ex);
        if (mine.Drew)
        {
            if (!mine.IsNewest) return;
            banner.Visibility = Visibility.Collapsed;
        }
        else
        {
            if (!mine.EmptiesGridAfterFailure()) return;
            EmptyFailedBlockingGrid(subTab, failure);
            if (!strip.HasData) EmptyStrip(strip, failure);
        }

        _blockingFailures[subTab] = failure;
        SayBlockingPick(subTab, failure);
    }

    /// <summary>
    /// A read of the sub-tab's grid has answered with <paramref name="rows"/> rows. Call it right before they are bound. The grid takes
    /// <paramref name="ownText"/>, not the text it had before the failure, which can be a note about an earlier range.
    /// </summary>
    private void EndBlockingFailure(int subTab, int rows, string ownText)
    {
        var (grid, strip, message, _, _) = BlockingParts(subTab);
        SayBlockingPick(subTab, null);
        ShowGridReadFailure(grid, rows, "");
        EmptyState.SetText(grid, ownText);
        if (_blockingFailures.Remove(subTab, out var failure) && strip.EmptyText == failure) message.Visibility = Visibility.Collapsed;
    }

    private void EmptyFailedBlockingGrid(int subTab, string failure)
    {
        var (grid, _, message, banner, _) = BlockingParts(subTab);
        /* The grid's text gives way to this one, which can still say that nothing was blocked. */
        message.Visibility = Visibility.Collapsed;
        banner.Visibility = Visibility.Collapsed;
        if (subTab == DeadlocksSubTabIndex) _deadlockFilterMgr!.UpdateData([]);
        else _blockedProcessFilterMgr!.UpdateData([]);
        ShowGridReadFailure(grid, rows: null, failure);
    }

    /// <summary>A step after the chart reads failed, so the banners still describe the earlier range. Returns the failure for the status line.</summary>
    private string FailBlockingCharts(int subTab, Exception ex)
    {
        TextBlock[] banners = subTab switch
        {
            0 => [LockWaitTrendTruncationBanner, BlockingTrendTruncationBanner, DeadlockTrendTruncationBanner],
            1 => [CurrentWaitsWindowTruncatedBanner],
            _ => [BlockingStatsBlockingTruncationBanner, BlockingStatsDeadlockTruncationBanner],
        };
        foreach (var banner in banners) banner.Visibility = Visibility.Collapsed;
        return LogReadFailure("the time covered by the blocking charts", ex);
    }

    private static void ShowChartFailure(ScottPlot.WPF.WpfPlot chart, string? failure)
    {
        if (failure is not null) ChartPanel.ShowUnwatched(chart, failure);
    }
}
