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
    /// #8307: the page's least height follows the grid: the chart's floor over the rows the grid takes
    /// (<see cref="PageScroll.ChartOverGridMinHeight"/>), so the page scrolls only when the two do not fit. The handler writes layout from
    /// a layout event, so it acts only on a change in the grid's height (a width change alone, such as the page's scroll bar
    /// appearing, changes nothing it reads) and only when the value it would set differs from the one the page has, so the page's
    /// minimum cannot feed back into the grid's size without end.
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
/// The CPU Scheduler tab — the Lite port of the Darling viewer's CPU Scheduler surface (itself the
/// Dashboard-parity port of the cpu_scheduler_stats reporting). A point-in-time snapshot collector, so
/// the trend chart plots the runnable / blocked / queued task counts directly over the settable window
/// (no delta math) and the latest snapshot renders as a metric/value grid whose warning rows highlight
/// (the collector's own CASE-computed pressure flags). Loads on tab activation via the
/// RefreshVisibleTabAsync switch (mirroring tempdb / Latches &amp; Spinlocks), so no SelectionChanged
/// handler is needed. The chart rides the shared ChartStyle / ChartHoverHelper + the same SeriesColors +
/// Y-floor-at-0 helpers as Lite's other multi-series trends. The metric/value projection + pressure
/// classification are the shared <see cref="CpuSchedulerMetrics"/> (Common); this file keeps only the
/// per-app data read and the chart render.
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

    /// <summary>
    /// Loads the CPU Scheduler tab over the toolbar's settable window: the pressure trend and the
    /// latest-snapshot metric read fire concurrently, then the chart and metric grid render. Mirrors the
    /// tempdb tab's full-refresh branch.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshCpuSchedulerAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var trendTask = Helpers.MethodProfiler.TimeAsync("CpuScheduler.Trend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetCpuSchedulerTrendAsync(_serverId, hoursBack, fromDate, toDate))));
            var snapshotTask = Helpers.MethodProfiler.TimeAsync("CpuScheduler.Snapshot", () => Task.Run(() => _dataService.GetCpuSchedulerSnapshotAsync(_serverId, hoursBack, fromDate, toDate)));

            await System.Threading.Tasks.Task.WhenAll(trendTask, snapshotTask);

            UpdateCpuSchedulerChart(trendTask.Result, hoursBack, fromDate, toDate);
            CpuSchedulerGrid.ItemsSource = CpuSchedulerGridRow.Build(snapshotTask.Result);

            var gap = CpuSchedulerGapNote(_server.DisplayName, _isAzureSqlDatabase);
            CpuSchedulerNoDataMessage.Text = gap ?? "";
            CpuSchedulerNoDataMessage.Visibility = gap is null ? Visibility.Collapsed : Visibility.Visible;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] RefreshCpuSchedulerAsync failed: {ex.Message}");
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
