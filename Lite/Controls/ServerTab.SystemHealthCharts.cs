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
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The System Events tab's Corruption Events and Contention Events chart sub-tabs. Both read the one SYSTEM-component feed
/// (<see cref="LocalDataService.GetSystemHealthAsync"/>), so one load renders all eight charts. They plot every collected
/// snapshot, with no significance filter, and counts floor at 0. The chart bodies are the shared
/// <see cref="SystemHealthChartRenderer"/>. This partial keeps the data read, hover wiring and display-time projection.
/// </summary>
public partial class ServerTab : UserControl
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
    /// <summary>The shared System Events counter-chart renderer, bound to the tab's display zone (<see cref="GetPickerZone"/>).</summary>
    private SystemHealthChartRenderer SysHealthRenderer =>
        _sysHealthRendererField ??= new SystemHealthChartRenderer(_chartHelper, t => t, GetPickerZone);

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

        _badPagesHover = new ChartHoverHelper(BadPagesChart, "events", displayZone: GetPickerZone);
        _dumpRequestsHover = new ChartHoverHelper(DumpRequestsChart, "events", displayZone: GetPickerZone);
        _accessViolationsHover = new ChartHoverHelper(AccessViolationsChart, "events", displayZone: GetPickerZone);
        _writeAccessViolationsHover = new ChartHoverHelper(WriteAccessViolationsChart, "events", displayZone: GetPickerZone);
        _nonYieldingTasksHover = new ChartHoverHelper(NonYieldingTasksChart, "events", displayZone: GetPickerZone);
        _latchWarningsHover = new ChartHoverHelper(LatchWarningsChart, "events", displayZone: GetPickerZone);
        _sickSpinlocksHover = new ChartHoverHelper(SickSpinlocksChart, "backoffs", displayZone: GetPickerZone);
        _cpuComparisonHover = new ChartHoverHelper(CpuComparisonChart, "%", displayZone: GetPickerZone);
    }

    /// <summary>
    /// Loads both Corruption + Contention chart sub-tabs from a single SYSTEM-component read over the
    /// toolbar's settable window. Mirrors the Dashboard's one-refresh-feeds-both.
    /// </summary>
    private async System.Threading.Tasks.Task<string?> RefreshSystemHealthChartsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var failed = new TabReadFailures();
        var data = await Task.Run(() => SafeQueryAsync(() => _dataService.GetSystemHealthAsync(_serverId, hoursBack, fromDate, toDate), failed.Of("the Corruption and Contention Events charts")));
        if (data is null)
        {
            ShowSystemHealthChartsNote(failed.First);
            return failed.First;
        }

        /* Eight empty charts read as an all-clear, so a range that was not watched to its end (#13043) or whose runs read a cut-off
           ring buffer (#14230) says so instead. */
        string? emptyNote = null;
        if (data.Count == 0)
        {
            var (startUtc, endUtc) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
            emptyNote = await TrendUnwatchedAsync("system_health_events", startUtc, endUtc)
                ?? await LossSentenceAsync("system_health_events", SystemHealthEntriesEmptyText, startUtc, endUtc);
            /* A superseded pass draws nothing over the newer one. */
            ReadScope.Current.ThrowIfCancellationRequested();
        }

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

        double xMin = ChartXStart(rangeStart, rangeEnd);
        double xMax = rangeEnd.ToOADate();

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

        SetYUnit(BadPagesChart, "events");
        KeepPlottedInView(BadPagesChart, rangeStart, rangeEnd);
        SetYUnit(DumpRequestsChart, "events");
        KeepPlottedInView(DumpRequestsChart, rangeStart, rangeEnd);
        SetYUnit(AccessViolationsChart, "events");
        KeepPlottedInView(AccessViolationsChart, rangeStart, rangeEnd);
        SetYUnit(WriteAccessViolationsChart, "events");
        KeepPlottedInView(WriteAccessViolationsChart, rangeStart, rangeEnd);
        SetYUnit(NonYieldingTasksChart, "events");
        KeepPlottedInView(NonYieldingTasksChart, rangeStart, rangeEnd);
        SetYUnit(LatchWarningsChart, "events");
        KeepPlottedInView(LatchWarningsChart, rangeStart, rangeEnd);
        SetYUnit(SickSpinlocksChart, "backoffs");
        KeepPlottedInView(SickSpinlocksChart, rangeStart, rangeEnd);
        SetYUnit(CpuComparisonChart, "%");
        KeepPlottedInView(CpuComparisonChart, rangeStart, rangeEnd);

        ShowSystemHealthChartsNote(emptyNote);
        return null;
    }

    /// <summary>
    /// On an Azure SQL Database, where the system_health_events collector does not run, and over an empty range that was not
    /// watched to its end or lost events (<paramref name="emptyNote"/>, #13043, #14230), the charts are hidden and the note shows in their place.
    /// Elsewhere the charts show.
    /// </summary>
    private void ShowSystemHealthChartsNote(string? emptyNote)
    {
        var note = SystemHealthGapNote(_server.DisplayName, _isAzureSqlDatabase) ?? emptyNote;
        foreach (var (message, charts) in new (TextBlock, Grid)[]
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
