/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Column maxima for the in-grid <see cref="PerformanceMonitor.Ui.BarChartCell"/>s on the Top Queries grid and the
/// read of the CPU-by-database bars, the viewer copy of Lite's <c>ServerTab.BarCells.cs</c>. Each bar fills to <c>value / max</c>.
/// Maxima are recomputed when the grid's ItemsSource changes (the <see cref="DataGridFilterManager{T}"/> re-assigns it on every
/// filter) via a DependencyPropertyDescriptor, watched only while the tab is loaded (#8566). Each load recomputes, so rows a
/// refresh set while the tab was switched away are counted when it is selected again.
/// </summary>
public partial class ViewerServerTab
{
    public static readonly DependencyProperty BarMaxExecutionsProperty = DependencyProperty.Register(
        nameof(BarMaxExecutions), typeof(double), typeof(ViewerServerTab), new PropertyMetadata(1.0));
    public double BarMaxExecutions
    {
        get => (double)GetValue(BarMaxExecutionsProperty);
        set => SetValue(BarMaxExecutionsProperty, value);
    }

    public static readonly DependencyProperty BarMaxTotalCpuProperty = DependencyProperty.Register(
        nameof(BarMaxTotalCpu), typeof(double), typeof(ViewerServerTab), new PropertyMetadata(1.0));
    public double BarMaxTotalCpu
    {
        get => (double)GetValue(BarMaxTotalCpuProperty);
        set => SetValue(BarMaxTotalCpuProperty, value);
    }

    public static readonly DependencyProperty BarMaxTotalElapsedProperty = DependencyProperty.Register(
        nameof(BarMaxTotalElapsed), typeof(double), typeof(ViewerServerTab), new PropertyMetadata(1.0));
    public double BarMaxTotalElapsed
    {
        get => (double)GetValue(BarMaxTotalElapsedProperty);
        set => SetValue(BarMaxTotalElapsedProperty, value);
    }

    public static readonly DependencyProperty BarMaxTotalReadsProperty = DependencyProperty.Register(
        nameof(BarMaxTotalReads), typeof(double), typeof(ViewerServerTab), new PropertyMetadata(1.0));
    public double BarMaxTotalReads
    {
        get => (double)GetValue(BarMaxTotalReadsProperty);
        set => SetValue(BarMaxTotalReadsProperty, value);
    }

    private LoadedValueWatch? _barCellMaxesWatch;

    private void SetupBarCellMaxes()
    {
        _barCellMaxesWatch = LoadedValueWatch.Attach(
            this, QueryStatsGrid, ItemsControl.ItemsSourceProperty, typeof(DataGrid), RecomputeBarCellMaxes, runAtLoad: true);
        QueryStatsByDbCards.Follow(QueryStatsGrid);
        _cpuByDatabase = QueryStatsByDbCards.ReadWhileOpen(QueryStatsByDbPanel,
            ex => ViewerLogger.Warn("CpuByDatabase", $"{_server.DisplayName}: Queries > Top Queries by Duration > CPU by database did not load: {ex.Message}"));
    }

    private void RecomputeBarCellMaxes()
    {
        var items = (QueryStatsGrid.ItemsSource as IEnumerable)?.OfType<ViewerQueryStatsRow>().ToList();
        if (items == null || items.Count == 0)
        {
            BarMaxExecutions = BarMaxTotalCpu = BarMaxTotalElapsed = BarMaxTotalReads = 1.0;
            return;
        }

        // Max(1,...) keeps the bar denominator positive even for an all-zero column.
        BarMaxExecutions = Math.Max(1.0, items.Max(i => (double)i.TotalExecutions));
        BarMaxTotalCpu = Math.Max(1.0, items.Max(i => i.TotalCpuMs));
        BarMaxTotalElapsed = Math.Max(1.0, items.Max(i => i.TotalElapsedMs));
        BarMaxTotalReads = Math.Max(1.0, items.Max(i => (double)(i.TotalLogicalReads ?? 0)));
    }

    private OpenPanelRead<IReadOnlyList<DatabaseCpu>>? _cpuByDatabase;

    /// <summary>
    /// #13956: the grid took the rows of this range and these filters, so an open "Show CPU by database" reads its bars for the same. A closed one
    /// reads when it is opened. The read ends with the load that asks for it.
    /// </summary>
    private void RenewCpuByDatabase(DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databases, QueryTagFilter tags)
    {
        var load = ViewerReadScope.Current;
        _ = _cpuByDatabase?.Renew(async stop =>
        {
            using var either = CancellationTokenSource.CreateLinkedTokenSource(stop, load);
            return await (QueriesReadsOverride?.TopQueriesCpuByDatabase?.Invoke(startUtc, endUtc)
                ?? _dataService.GetCpuByDatabaseAsync(_server.ServerId, startUtc, endUtc, databases, tags, either.Token));
        });
    }
}
