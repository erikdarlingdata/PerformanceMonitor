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
    /// #8307: sets the page's least height to the chart's floor over the grid's rows (<see cref="PageScroll.ChartOverGridMinHeight"/>).
    /// Acts only on a height change and only when the value differs, so the page minimum cannot feed back into the grid size.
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
/// The CPU Scheduler sub-tab: trend chart of runnable / blocked / queued task counts plus the latest snapshot as a
/// metric/value grid. Projection and pressure classification are the shared <see cref="CpuSchedulerMetrics"/>.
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
        await LoadParts.SettleAsync(Task.WhenAll(trendTask, snapshotTask));
        var parts = new LoadParts(this, timer, "CPU Scheduler");
        var trend = parts.Answered(trendTask, "CPU scheduler trend read", CpuSchedulerChart) ? trendTask.Result : null;
        var snapshotAnswered = parts.Answered(snapshotTask, "CPU scheduler snapshot read", CpuSchedulerGrid);

        if (trend is not null)
        {
            ClientStep(timer, "CPU scheduler chart draw", () => RenderCpuSchedulerChart(trend));
        }

        var gap = CpuSchedulerGapNote(_server.DisplayName, _server.EngineEdition, _server.EngineKind);
        if (snapshotAnswered)
        {
            ClientStep(timer, "CPU scheduler grid build", () => CpuSchedulerGrid.ItemsSource = CpuSchedulerGridRow.Build(snapshotTask.Result));
            /* A chart whose read failed does not say that there is no data, so an empty grid says it itself. */
            PerformanceMonitor.Ui.CpuSchedulerPageState.Show(CpuSchedulerGrid, CpuSchedulerNoDataMessage, CpuSchedulerPage,
                gap, trend is not { Count: 0 }, "No CPU scheduler data in this window.");
        }
        else
        {
            /* An earlier empty snapshot hides the grid, and the failure is told in it. */
            CpuSchedulerGrid.Visibility = Visibility.Visible;
        }

        parts.Finish();
        if (snapshotAnswered && gap is not null && trend is { Count: 0 })
        {
            /* The note says why, so the chart says nothing of its own. */
            ClearChart(CpuSchedulerChart);
            ApplyTheme(CpuSchedulerChart);
            CpuSchedulerChart.Refresh();
        }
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
        NoteDrawn(CpuSchedulerChart);
        CpuSchedRenderer.Render(CpuSchedulerChart, _cpuSchedulerHover, data,
            ChartXStart(startUtc, endUtc), endUtc.ToOADate());
        if (data.Count == 0) return;
        ViewerChartCards.SetUnit(CpuSchedulerChart, "count"); // #8151: the shared renderer names the axis; the card carries the name
        KeepPlottedInView(CpuSchedulerChart, startUtc, endUtc);
    }

    /// <summary>Tears down the scheduler hover helper (mirrors the other tabs' dispose).</summary>
    public void DisposeCpuSchedulerHelpers()
    {
        _cpuSchedulerHover?.Dispose();
    }
}
