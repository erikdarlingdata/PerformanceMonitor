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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab
{
    /// <summary>#8307: the CPU Scheduler page scrolls as one: a wheel over its grid that is at its end moves the page (<see cref="PageScroll.ForwardWheel"/>).</summary>
    private void PageScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>
    /// #8307: the page's least height follows the grid: the chart's floor over the grid's rows (<see cref="PageScroll.ChartOverGridMinHeight"/>).
    /// The handler writes layout from a layout event, so it acts only when the grid's height changed (a width change such as a
    /// scroll bar appearing changes nothing it reads) and the value differs from the page's, or the minimum would feed back into
    /// the grid's size without end.
    /// </summary>
    private void CpuSchedulerGrid_SizeChanged(object sender, SizeChangedEventArgs e)
    {
        if (!e.HeightChanged)
        {
            return;
        }

        var minHeight = PageScroll.ChartOverGridMinHeight(e.NewSize.Height);
        if (Math.Abs(CpuSchedulerPage.MinHeight - minHeight) > 0.5)
        {
            CpuSchedulerPage.MinHeight = minHeight;
        }
    }
}

/// <summary>
/// The CPU Scheduler tab, the Lite port of the Darling viewer's. A point-in-time snapshot collector, so the trend chart plots
/// the runnable, blocked and queued task counts directly (no delta math) and the latest snapshot renders as a metric/value grid
/// whose warning rows come from the collector's own pressure flags. Loads on tab activation via RefreshVisibleTabAsync, so no
/// SelectionChanged handler is needed. The projection and pressure classification are the shared
/// <see cref="CpuSchedulerMetrics"/> (Common).
/// </summary>
public partial class ServerTab : UserControl
{
    private ChartHoverHelper? _cpuSchedulerHover;

    private CpuSchedulerChartRenderer? _cpuSchedRendererField;
    private CpuSchedulerChartRenderer CpuSchedRenderer =>
        _cpuSchedRendererField ??= new CpuSchedulerChartRenderer(_chartHelper, t => t, GetPickerZone);

    /// <summary>Applies the shared chrome + hover to the scheduler chart up front (constructor), so it
    /// doesn't flash white before the tab's first load — matching the CPU/Memory charts.</summary>
    private void InitializeCpuSchedulerChart()
    {
        ApplyTheme(CpuSchedulerChart);
        CpuSchedulerChart.Refresh();
        _cpuSchedulerHover = new ChartHoverHelper(CpuSchedulerChart, "tasks", displayZone: GetPickerZone);
    }

    private const string CpuSchedulerEmptyText = "No CPU scheduler data in this window.";

    /// <summary>
    /// Loads the CPU Scheduler tab over the toolbar's window: the pressure trend and the latest-snapshot read fire concurrently,
    /// then the chart and grid render.
    /// </summary>
    private async System.Threading.Tasks.Task<string?> RefreshCpuSchedulerAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var trendTask = Helpers.MethodProfiler.TimeAsync("CpuScheduler.Trend", () => ReadOrFailAsync("the CPU scheduler trend", () => Task.Run(() => _dataService.GetCpuSchedulerTrendAsync(_serverId, hoursBack, fromDate, toDate))));
            var snapshotTask = Helpers.MethodProfiler.TimeAsync("CpuScheduler.Snapshot", () => ReadOrFailAsync("the CPU scheduler snapshot", () => Task.Run(() => _dataService.GetCpuSchedulerSnapshotAsync(_serverId, hoursBack, fromDate, toDate))));

            await System.Threading.Tasks.Task.WhenAll(trendTask, snapshotTask);

            if (ReadScope.IsCancelled) return null;

            var (trend, trendFailure) = trendTask.Result;
            var (snapshot, snapshotFailure) = snapshotTask.Result;
            GivePlotBack(CpuSchedulerChart, trend is not null);
            UpdateCpuSchedulerChart(trend ?? [], hoursBack, fromDate, toDate);
            CpuSchedulerGrid.ItemsSource = CpuSchedulerGridRow.Build(snapshot);

            var gap = CpuSchedulerGapNote(_server.DisplayName, _isAzureSqlDatabase);
            PerformanceMonitor.Ui.CpuSchedulerPageState.Show(CpuSchedulerGrid, CpuSchedulerNoDataMessage, CpuSchedulerPage,
                gap, snapshotFailure is not null || trend?.Count != 0,
                snapshotFailure ?? CpuSchedulerEmptyText);
            if (gap is not null && trend?.Count == 0)
            {
                /* The note says why, so the chart says nothing of its own. */
                ClearChart(CpuSchedulerChart);
                ApplyTheme(CpuSchedulerChart);
                CpuSchedulerChart.Refresh();
            }

            if (trendFailure is not null) ShowChartsRead(trendFailure, CpuSchedulerChart);
            return JoinFailures(trendFailure, snapshotFailure);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("the CPU scheduler data", ex);
        }
    }

    /// <summary>The scheduler pressure trend: three fixed series (Runnable / Blocked / Queued task counts)
    /// plotted directly (point-in-time collector), a flat labelled zero-line window when the range has no
    /// data. Mirrors Darling's RenderCpuSchedulerChart.</summary>
    private void UpdateCpuSchedulerChart(List<CpuSchedulerTrendPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        CpuSchedRenderer.Render(CpuSchedulerChart, _cpuSchedulerHover, data, ChartXStart(rangeStart, rangeEnd), rangeEnd.ToOADate());
        if (data.Count == 0) return;
        SetYUnit(CpuSchedulerChart, "count");
        KeepPlottedInView(CpuSchedulerChart, rangeStart, rangeEnd);
    }

    /// <summary>The CPU Scheduler tab's note on an Azure SQL Database, where the cpu_scheduler_stats collector does not
    /// run; null anywhere else, where the tab shows no note.</summary>
    internal static string? CpuSchedulerGapNote(string serverName, bool isAzureSqlDatabase) =>
        EngineGapNote(serverName, isAzureSqlDatabase, "cpu_scheduler_stats", awsRdsKind: AwsRdsKind.None);

    /// <summary>Tears down the scheduler hover helper (mirrors the other tabs' dispose) so its tooltip
    /// popup + chart event handlers don't outlive a closed server tab.</summary>
    public void DisposeCpuSchedulerHelpers()
    {
        _cpuSchedulerHover?.Dispose();
    }
}
