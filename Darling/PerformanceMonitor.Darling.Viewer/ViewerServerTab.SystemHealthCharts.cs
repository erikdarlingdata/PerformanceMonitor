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
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The System Events tab's two chart sub-tabs, Corruption Events and Contention Events. Both read the one SYSTEM-component
/// feed (<see cref="ViewerDataService.GetSystemHealthAsync"/>), so a single load draws all eight charts. They plot every
/// collected snapshot (no significance filter) over the toolbar window (<see cref="ViewerServerTab.GetWindowUtc"/>).
/// The chart bodies are the shared <see cref="SystemHealthChartRenderer"/>.
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _badPagesHover;
    private ChartHoverHelper? _dumpRequestsHover;
    private ChartHoverHelper? _accessViolationsHover;
    private ChartHoverHelper? _writeAccessViolationsHover;
    private ChartHoverHelper? _nonYieldingTasksHover;
    private ChartHoverHelper? _latchWarningsHover;
    private ChartHoverHelper? _sickSpinlocksHover;
    private ChartHoverHelper? _cpuComparisonHover;

    private SystemHealthChartRenderer? _sysHealthRendererField;
    /// <summary>The shared System Events counter-chart renderer, bound to the viewer's display zone (it plots the UTC instant).</summary>
    private SystemHealthChartRenderer SysHealthRenderer =>
        _sysHealthRendererField ??= new SystemHealthChartRenderer(_chartHelper, static utc => utc, ViewerTimeHelper.CurrentDisplayZone);

    /// <summary>Applies the shared chrome + hover to the eight Corruption/Contention charts up front
    /// (constructor), so they don't flash white before the tab's first load — matching the CPU/Latch charts.
    /// Hover units mirror the Dashboard's (events / backoffs / %).</summary>
    private void InitializeSystemHealthCharts()
    {
        foreach (var chart in new[]
        {
            BadPagesChart, DumpRequestsChart, AccessViolationsChart, WriteAccessViolationsChart,
            NonYieldingTasksChart, LatchWarningsChart, SickSpinlocksChart, CpuComparisonChart,
        })
        {
            ApplyTheme(chart);
            chart.Refresh();
        }

        _badPagesHover = new ChartHoverHelper(BadPagesChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _dumpRequestsHover = new ChartHoverHelper(DumpRequestsChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _accessViolationsHover = new ChartHoverHelper(AccessViolationsChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _writeAccessViolationsHover = new ChartHoverHelper(WriteAccessViolationsChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _nonYieldingTasksHover = new ChartHoverHelper(NonYieldingTasksChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _latchWarningsHover = new ChartHoverHelper(LatchWarningsChart, "events", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _sickSpinlocksHover = new ChartHoverHelper(SickSpinlocksChart, "backoffs", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _cpuComparisonHover = new ChartHoverHelper(CpuComparisonChart, "%", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Loads both chart sub-tabs from one SYSTEM-component read over the toolbar window. The read is bounded on both
    /// ends, so no client-side end-trim is needed.
    /// </summary>
    private async Task LoadSystemHealthChartsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        /* #9112: the read is named on the load's clock, and the eight chart draws are one named client step. */
        var data = await Timed(timer, "System Health read", _dataService.GetSystemHealthAsync(_server.ServerId, startUtc, endUtc));
        /* Eight empty charts read as an all-clear, so a range that was not watched to its end (#13043) or whose runs read a cut-off
           ring buffer (#14230) says so instead. */
        var emptyNote = data.Count > 0 ? null : await EmptyCaptureNoteAsync("system_health_events", SystemHealthEntriesEmptyText, startUtc, endUtc);

        double xMin = ChartXStart(startUtc, endUtc);
        double xMax = endUtc.ToOADate();

        ClientStep(timer, "System Health chart draw", () => DrawSystemHealthCharts(data, startUtc, endUtc, xMin, xMax, emptyNote));
    }

    private void DrawSystemHealthCharts(List<SystemHealthRecord> data, DateTime startUtc, DateTime endUtc, double xMin, double xMax, string? emptyNote)
    {
        // Corruption Events (2x2).
        SysHealthRenderer.RenderCounterChart(BadPagesChart, _badPagesHover, data, d => d.BadPagesDetected, "Bad Pages",
            ChartPalette.CyclingColor(3), xMin, xMax);
        SysHealthRenderer.RenderCounterChart(DumpRequestsChart, _dumpRequestsHover, data, d => d.IntervalDumpRequests, "Dump Requests",
            ChartPalette.CyclingColor(2), xMin, xMax);
        SysHealthRenderer.RenderCounterChart(AccessViolationsChart, _accessViolationsHover, data, d => d.IsAccessViolationOccurred, "Access Violations",
            ChartPalette.CyclingColor(4), xMin, xMax);
        SysHealthRenderer.RenderCounterChart(WriteAccessViolationsChart, _writeAccessViolationsHover, data, d => d.WriteAccessViolationCount, "Write Access Violations",
            ChartPalette.CyclingColor(0), xMin, xMax);

        // Contention Events (2x2).
        SysHealthRenderer.RenderCounterChart(NonYieldingTasksChart, _nonYieldingTasksHover, data, d => d.NonYieldingTasksReported, "Non-Yielding Tasks",
            ChartPalette.CyclingColor(3), xMin, xMax);
        SysHealthRenderer.RenderCounterChart(LatchWarningsChart, _latchWarningsHover, data, d => d.LatchWarnings, "Latch Warnings",
            ChartPalette.CyclingColor(2), xMin, xMax);
        SysHealthRenderer.RenderSickSpinlocksChart(SickSpinlocksChart, _sickSpinlocksHover, data, xMin, xMax);
        SysHealthRenderer.RenderCpuComparisonChart(CpuComparisonChart, _cpuComparisonHover, data, xMin, xMax);

        // #8151: the shared renderer names each axis; the card carries the name and the Y axis shows only the unit.
        foreach (var counter in new[] { BadPagesChart, DumpRequestsChart, AccessViolationsChart, WriteAccessViolationsChart, NonYieldingTasksChart, LatchWarningsChart, SickSpinlocksChart })
        {
            ViewerChartCards.SetUnit(counter, "count");
        }

        ViewerChartCards.SetUnit(CpuComparisonChart, "%");

        KeepPlottedInView(BadPagesChart, startUtc, endUtc);
        KeepPlottedInView(DumpRequestsChart, startUtc, endUtc);
        KeepPlottedInView(AccessViolationsChart, startUtc, endUtc);
        KeepPlottedInView(WriteAccessViolationsChart, startUtc, endUtc);
        KeepPlottedInView(NonYieldingTasksChart, startUtc, endUtc);
        KeepPlottedInView(LatchWarningsChart, startUtc, endUtc);
        KeepPlottedInView(SickSpinlocksChart, startUtc, endUtc);
        KeepPlottedInView(CpuComparisonChart, startUtc, endUtc);

        ShowSystemHealthChartsNote(emptyNote);
    }

    /// <summary>
    /// Where system_health_events cannot run (an Azure SQL Database), or where an empty range is no all-clear
    /// (<paramref name="emptyNote"/>, #13043, #14230), hides the two chart sub-tabs' charts and shows the note instead. Elsewhere the
    /// charts show and the note stays hidden.
    /// </summary>
    private void ShowSystemHealthChartsNote(string? emptyNote)
    {
        var note = SystemHealthGapNote(_server.DisplayName, _server.EngineEdition, _server.EngineKind) ?? emptyNote;
        foreach (var (message, charts) in new (System.Windows.Controls.TextBlock, System.Windows.Controls.Grid)[]
                 {
                     (CorruptionEventsNoDataMessage, CorruptionEventsCharts),
                     (ContentionEventsNoDataMessage, ContentionEventsCharts),
                 })
        {
            EmptyState.SetMessage(message, note ?? "");
            message.Visibility = note is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
            charts.Visibility = note is null ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        }
    }

    /// <summary>Tears down the eight Corruption/Contention hover helpers (mirrors the other tabs' dispose)
    /// so their tooltip popups + chart event handlers don't outlive a closed server tab.</summary>
    public void DisposeSystemHealthChartHelpers()
    {
        _badPagesHover?.Dispose();
        _dumpRequestsHover?.Dispose();
        _accessViolationsHover?.Dispose();
        _writeAccessViolationsHover?.Dispose();
        _nonYieldingTasksHover?.Dispose();
        _latchWarningsHover?.Dispose();
        _sickSpinlocksHover?.Dispose();
        _cpuComparisonHover?.Dispose();
    }
}
