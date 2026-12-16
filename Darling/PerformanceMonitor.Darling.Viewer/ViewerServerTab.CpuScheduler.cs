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
using System.Windows;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab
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
/// The CPU Scheduler sub-tab (under the CPU tab, alongside CPU Utilization) — the Darling-viewer surface
/// for the cpu_scheduler_stats collector (scheduler / worker-thread / runnable-task / NUMA / OS-memory
/// pressure), mirroring the Dashboard's CPU-pressure reporting. A point-in-time collector, so the trend
/// chart plots the runnable / blocked / queued task counts directly over the settable window and the
/// latest snapshot renders as a metric/value grid whose warning rows highlight (the collector's own
/// CASE-computed pressure flags). Loaded from <c>LoadCpuAsync</c> alongside CPU Utilization (the CPU
/// tab's full-refresh branch), so the CPU sub-TabControl needs no SelectionChanged handler. Chart chrome
/// flows through the shared <see cref="ChartStyle"/> / <see cref="ChartPalette"/> and the ChartHelpers
/// bridge, so the Y-floor-at-0 fix applies. The metric/value projection + pressure classification are the
/// shared <see cref="CpuSchedulerMetrics"/> (Common); this file keeps only the per-app data read and the
/// chart render.
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _cpuSchedulerHover;

    /// <summary>Applies the shared chrome + hover to the scheduler chart up front (constructor).</summary>
    private void InitializeCpuSchedulerChart()
    {
        ApplyTheme(CpuSchedulerChart);
        CpuSchedulerChart.Refresh();
        _cpuSchedulerHover = new ChartHoverHelper(CpuSchedulerChart, "tasks", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Loads the CPU Scheduler sub-tab over the toolbar's settable window: the pressure trend and the
    /// latest-snapshot metric read fire concurrently, then the chart and metric grid render.
    /// </summary>
    private async Task LoadCpuSchedulerAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        /* #11847: three reads are in flight: these two and the CPU utilization read LoadCpuAsync starts beside them. */
        using var readFanOut = ViewerReadFanOut.Of(3);

        /* #9112: both reads are named on the load's clock, the chart and grid builds are named client steps. */
        var reads = CpuReads;
        var trendTask = Timed(timer, "CPU scheduler trend read", reads.SchedulerTrend(startUtc, endUtc));
        var snapshotTask = Timed(timer, "CPU scheduler snapshot read", reads.SchedulerSnapshot(startUtc, endUtc));
        await Task.WhenAll(trendTask, snapshotTask);

        ClientStep(timer, "CPU scheduler chart draw", () => RenderCpuSchedulerChart(trendTask.Result));
        ClientStep(timer, "CPU scheduler grid build", () => CpuSchedulerGrid.ItemsSource = CpuSchedulerGridRow.Build(snapshotTask.Result));

        var gap = CpuSchedulerGapNote(_server.DisplayName, _server.EngineEdition, _server.EngineKind);
        CpuSchedulerNoDataMessage.Text = gap ?? "";
        CpuSchedulerNoDataMessage.Visibility = gap is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>The CPU Scheduler tab's note where the cpu_scheduler_stats collector cannot run (Azure SQL Database),
    /// the same sentence <see cref="PanelNote"/> gives; null anywhere else, where the tab shows no note.</summary>
    internal static string? CpuSchedulerGapNote(string serverName, int engineEdition, string? engineKind) =>
        CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, "cpu_scheduler_stats", awsRdsKind: AwsRdsKind.None);

    private CpuSchedulerChartRenderer? _cpuSchedRendererField;
    private CpuSchedulerChartRenderer CpuSchedRenderer =>
        _cpuSchedRendererField ??= new CpuSchedulerChartRenderer(_chartHelper, static utc => utc, ViewerTimeHelper.CurrentDisplayZone);

    private void RenderCpuSchedulerChart(List<CpuSchedulerTrendPoint> data)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        CpuSchedRenderer.Render(CpuSchedulerChart, _cpuSchedulerHover, data,
            ChartXStart(startUtc, endUtc), endUtc.ToOADate());
        ViewerChartCards.SetUnit(CpuSchedulerChart, "count"); // #8151: the shared renderer names the axis; the card carries the name
        KeepPlottedInView(CpuSchedulerChart, startUtc, endUtc);
    }

    /// <summary>Tears down the scheduler hover helper (mirrors the other tabs' dispose).</summary>
    public void DisposeCpuSchedulerHelpers()
    {
        _cpuSchedulerHover?.Dispose();
    }
}
