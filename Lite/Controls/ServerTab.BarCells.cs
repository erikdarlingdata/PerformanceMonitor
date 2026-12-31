/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls
{
    /// <summary>
    /// Column maxima for the in-grid <see cref="PerformanceMonitor.Ui.BarChartCell"/>s on the top-queries grid (mirror of
    /// Dashboard's QueryPerformanceContent.BarCells). Each bar fills to <c>value / max</c>, recomputed whenever the grid's
    /// ItemsSource changes via a DependencyPropertyDescriptor. The descriptor is watched only while the tab is loaded (#8566),
    /// and each load recomputes, so rows set while the tab was switched away are counted when it is selected again.
    /// </summary>
    public partial class ServerTab
    {
        public static readonly DependencyProperty BarMaxExecutionsProperty = DependencyProperty.Register(
            nameof(BarMaxExecutions), typeof(double), typeof(ServerTab), new PropertyMetadata(1.0));
        public double BarMaxExecutions
        {
            get => (double)GetValue(BarMaxExecutionsProperty);
            set => SetValue(BarMaxExecutionsProperty, value);
        }

        public static readonly DependencyProperty BarMaxTotalCpuProperty = DependencyProperty.Register(
            nameof(BarMaxTotalCpu), typeof(double), typeof(ServerTab), new PropertyMetadata(1.0));
        public double BarMaxTotalCpu
        {
            get => (double)GetValue(BarMaxTotalCpuProperty);
            set => SetValue(BarMaxTotalCpuProperty, value);
        }

        public static readonly DependencyProperty BarMaxTotalElapsedProperty = DependencyProperty.Register(
            nameof(BarMaxTotalElapsed), typeof(double), typeof(ServerTab), new PropertyMetadata(1.0));
        public double BarMaxTotalElapsed
        {
            get => (double)GetValue(BarMaxTotalElapsedProperty);
            set => SetValue(BarMaxTotalElapsedProperty, value);
        }

        public static readonly DependencyProperty BarMaxTotalReadsProperty = DependencyProperty.Register(
            nameof(BarMaxTotalReads), typeof(double), typeof(ServerTab), new PropertyMetadata(1.0));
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
                ex => AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] CPU by database did not load: {ex.Message}"));
        }

        private void RecomputeBarCellMaxes()
        {
            var items = (QueryStatsGrid.ItemsSource as IEnumerable)?.OfType<QueryStatsRow>().ToList();
            if (items == null || items.Count == 0)
            {
                BarMaxExecutions = BarMaxTotalCpu = BarMaxTotalElapsed = BarMaxTotalReads = 1.0;
                return;
            }

            // Max(1,...) keeps the bar denominator positive even for an all-zero column.
            BarMaxExecutions = Math.Max(1.0, items.Max(i => (double)i.TotalExecutions));
            BarMaxTotalCpu = Math.Max(1.0, items.Max(i => i.TotalCpuMs));
            BarMaxTotalElapsed = Math.Max(1.0, items.Max(i => i.TotalElapsedMs));
            BarMaxTotalReads = Math.Max(1.0, items.Max(i => (double)i.TotalLogicalReads));
        }

        private OpenPanelRead<IReadOnlyList<DatabaseCpu>>? _cpuByDatabase;

        /// <summary>
        /// #13956: the grid took the rows of this range and these filters, so an open "Show CPU by database" reads its bars for the same. A closed
        /// one reads when it is opened. <paramref name="choice"/> says which range and filters the bars are for.
        /// </summary>
        private void RenewCpuByDatabase(object choice, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databases, string? tag)
        {
            _ = _cpuByDatabase?.Renew(choice, async stop =>
            {
                IReadOnlyList<DatabaseCpu>? answer = null;
                await ReadWhileShownAsync(async () => answer = await StripReadAsync("CpuByDatabase", startUtc, () => Task.Run(async () =>
                    await _dataService.GetCpuByDatabaseForGridAsync(_serverId, startUtc, endUtc, ServerClock, databases, await QueryTagGrid.ScopeAsync(_dataService, _serverId, tag)))), stop);
                return answer ?? throw new OperationCanceledException();
            });
        }
    }
}
