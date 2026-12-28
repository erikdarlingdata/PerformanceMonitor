/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>#13806: what the Wait Stats, CPU, Memory, File I/O and TempDB tabs show once a read of theirs has failed.</summary>
public partial class ServerTab : UserControl
{
    private const int WaitStatsTabIndex = 1;
    private const int MemoryTabIndex = 5;
    private const int MemoryClerksSubTabIndex = 1;

    /// <summary>A read's answer, or the logged sentence of its failure. A cancelled read throws, so its pass draws nothing.</summary>
    private async Task<(T? Value, string? Failure)> ReadOrFailAsync<T>(string what, Func<Task<T>> read)
    {
        try
        {
            return (await read(), null);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return (default, LogReadFailure(what, ex));
        }
    }

    private string LogReadFailure(string what, Exception ex)
    {
        AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] The read of {what} failed: {(ex is DuckDB.NET.Data.DuckDBException ? ex.Message : ex.ToString())}");
        return ReadFailedText(what, ex);
    }

    /// <summary>The failures of a tab's reads as one line, or null when every read answered.</summary>
    private static string? JoinFailures(params string?[] failures)
    {
        var said = failures.OfType<string>().Distinct().ToList();
        return said.Count == 0 ? null : string.Join(" ", said);
    }

    /// <summary>
    /// Puts <paramref name="failure"/> in the plot's place, or gives the plot back when it is null. Draw the chart first (with no rows
    /// for a failed read), so that its hover and its header let go of the earlier rows.
    /// </summary>
    private static void ShowChartsRead(string? failure, params ScottPlot.WPF.WpfPlot[] charts)
    {
        foreach (var chart in charts) ChartPanel.ShowUnwatched(chart, failure);
    }

    /// <summary>A run of the wait type picker's chart. Returns the failure, null when the chart is drawn or a newer run answers for it.</summary>
    private async Task<string?> UpdateWaitStatsChartFromPickerAsync()
    {
        string? failure = null;
        var draw = DrawWaitStatsFromPickerAsync();
        var gen = _waitStatsPickerGen; // the draw takes its number before its first await
        try
        {
            await draw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            failure = LogReadFailure("the wait stats", ex);
        }

        if (gen != _waitStatsPickerGen || ReadScope.IsCancelled) return null;
        if (failure is not null) EmptyWaitStatsChart(failure);
        SayPickerRead(failure, MainTabControl.SelectedIndex == WaitStatsTabIndex);
        return failure;
    }

    private void EmptyWaitStatsChart(string failure)
    {
        ClearChart(WaitStatsChart);
        ApplyTheme(WaitStatsChart);
        _waitStatsHover?.Clear();
        ShowChartsRead(failure, WaitStatsChart);
    }

    /// <summary><see cref="UpdateWaitStatsChartFromPickerAsync"/> for the memory clerks and their two summary figures.</summary>
    private async Task<string?> UpdateMemoryClerksChartFromPickerAsync()
    {
        string? failure = null;
        var draw = DrawMemoryClerksFromPickerAsync();
        var gen = _memoryClerksPickerGen;
        try
        {
            await draw;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            failure = LogReadFailure("the memory clerks", ex);
        }

        if (gen != _memoryClerksPickerGen || ReadScope.IsCancelled) return null;
        if (failure is not null) EmptyMemoryClerks(failure);
        else ShowChartsRead(null, MemoryClerksChart);
        SayPickerRead(failure, MainTabControl.SelectedIndex == MemoryTabIndex && MemorySubTabControl.SelectedIndex == MemoryClerksSubTabIndex);
        return failure;
    }

    private void EmptyMemoryClerks(string failure)
    {
        ClearChart(MemoryClerksChart);
        ApplyTheme(MemoryClerksChart);
        _memoryClerksHover?.Clear();
        MemoryClerksTotalText.Text = "--";
        MemoryClerksTopText.Text = "--";
        ShowChartsRead(failure, MemoryClerksChart);
    }

    /// <summary>The status line after a picker's run. A run that ends under another tab leaves that tab's line alone.</summary>
    private void SayPickerRead(string? failure, bool showing)
    {
        if (!showing) return;
        if (failure is null) ClearReadError();
        else ShowReadError(failure);
    }

    /// <summary>The Memory Pressure Events card without its bars. A server whose engine never collects them keeps the note that says so.</summary>
    private void EmptyMemoryPressureEvents(string failure, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        UpdateMemoryPressureEventsChart([], hoursBack, fromDate, toDate);
        MemoryPressureEventsWindowTruncatedBanner.Visibility = Visibility.Collapsed;
        BeginEmptyLoad(MemoryPressureEventsNoDataMessage); // a late verdict of an older load leaves this alone
        if (EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, "memory_pressure_events", _awsRdsKind, _sqlMajorVersion, _engineEdition) is null)
        {
            EmptyState.SetMessage(MemoryPressureEventsNoDataMessage, failure);
        }
    }
}
