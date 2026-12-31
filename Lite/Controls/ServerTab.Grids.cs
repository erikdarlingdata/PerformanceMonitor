/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Controls.Primitives;
using System.ComponentModel;
using System.Windows.Data;
using System.Windows.Threading;
using Microsoft.Data.SqlClient;
using Microsoft.Win32;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    private void BlockedProcessReportGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_blockingSlicerData == null || _blockingSlicerData.Count == 0) return;

        var col = e.Column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col))
        {
            if (e.Column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b)
                col = b.Path.Path;
        }
        var (metric, label) = col switch
        {
            "WaitTimeMs" => ("TotalCpu", "Total Wait (sec)"),
            "BlockingSpid" => ("TotalElapsed", "Distinct Blockers"),
            "BlockedSpid" => ("TotalReads", "Distinct Blocked"),
            "DatabaseName" => ("TotalLogicalReads", "Distinct Databases"),
            _ => ("Events", "Blocking Events"),
        };

        if (metric == _blockingSlicerMetric) return;
        _blockingSlicerMetric = metric;

        foreach (var bucket in _blockingSlicerData)
        {
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "TotalElapsed" => bucket.TotalElapsed,
                "TotalReads" => bucket.TotalReads,
                "TotalLogicalReads" => bucket.TotalLogicalReads,
                _ => bucket.SessionCount,
            };
        }

        BlockingSlicer.UpdateMetric(label);
    }

    // ── Grid → Slicer Overlay (#683) ──

    private (DateTime? fromDate, DateTime? toDate) GetCurrentViewDates()
    {
        var (_, fromUtc, toUtc) = GetCurrentWindowUtc();
        return (fromUtc, toUtc);
    }

    /// <summary>
    /// Projects the history rows' per-collection deltas to the overlay's points (#5449).
    /// Picks the metric field based on the current slicer sort metric.
    /// </summary>
    internal static List<(DateTime TimeUtc, double Value)> ComputeQueryOverlayPoints(
        List<QueryStatsHistoryRow> history, string slicerMetric)
    {
        Func<QueryStatsHistoryRow, long> selector = slicerMetric switch
        {
            "TotalCpu" or "AvgCpu" => h => h.DeltaCpuUs,
            "TotalReads" or "AvgReads" => h => h.DeltaLogicalReads,
            "TotalWrites" => h => h.DeltaLogicalWrites,
            "TotalPhysReads" => h => h.DeltaPhysicalReads,
            _ => h => h.DeltaElapsedUs, // TotalElapsed, AvgElapsed, default
        };
        bool isMicroseconds = slicerMetric is "TotalCpu" or "AvgCpu" or "TotalElapsed" or "AvgElapsed";

        /* #5449: the history rows carry each collection's own delta (delta_*), so a row's delta IS its point. It used to
           subtract the previous row's delta, which drew a point only where the work changed, dropped the first row, and
           read differently on a store that keeps the idle rows and one that does not. Zero deltas are not drawn. */
        var points = new List<(DateTime TimeUtc, double Value)>();
        foreach (var row in history)
        {
            var delta = selector(row);
            if (delta > 0)
                points.Add((row.CollectionTime, isMicroseconds ? delta / 1000.0 : delta));
        }
        return points;
    }

    internal static List<(DateTime TimeUtc, double Value)> ComputeProcOverlayPoints(
        List<ProcedureStatsHistoryRow> history, string slicerMetric)
    {
        Func<ProcedureStatsHistoryRow, long> selector = slicerMetric switch
        {
            "TotalCpu" or "AvgCpu" => h => h.DeltaCpuUs,
            "TotalReads" or "AvgReads" => h => h.DeltaLogicalReads,
            "TotalWrites" => h => h.DeltaLogicalWrites,
            "TotalPhysReads" => h => h.DeltaPhysicalReads,
            _ => h => h.DeltaElapsedUs,
        };
        bool isMicroseconds = slicerMetric is "TotalCpu" or "AvgCpu" or "TotalElapsed" or "AvgElapsed";

        /* #5449: the history rows carry each collection's own delta (delta_*), so a row's delta IS its point. It used to
           subtract the previous row's delta, which drew a point only where the work changed, dropped the first row, and
           read differently on a store that keeps the idle rows and one that does not. Zero deltas are not drawn. */
        var points = new List<(DateTime TimeUtc, double Value)>();
        foreach (var row in history)
        {
            var delta = selector(row);
            if (delta > 0)
                points.Add((row.CollectionTime, isMicroseconds ? delta / 1000.0 : delta));
        }
        return points;
    }

    private async void QueryStatsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (QueryStatsGrid.SelectedItem is not QueryStatsRow row || string.IsNullOrEmpty(row.QueryHash))
        {
            if (!_isRefreshing)
            {
                _loads.Claim(nameof(QueryStatsGrid_SelectionChanged));
                QueryStatsSlicer.ClearOverlay();
            }

            return;
        }

        var gen = _loads.Claim(nameof(QueryStatsGrid_SelectionChanged));
        /* A refresh selects the row again as it fills the grid, and nothing waits for this read (#13886). */
        await ReadWhileShownAsync(async () =>
        {
            try
            {
                var hoursBack = GetHoursBack();
                var (fromDate, toDate) = GetCurrentViewDates();
                var history = await StripReadAsync("QueryStatsOverlay", fromDate, () => Task.Run(() => _dataService.GetQueryStatsHistoryAsync(_serverId, row.DatabaseName, row.QueryHash, hoursBack, fromDate, toDate)));

                if (ReadScope.IsCancelled || _loads.Superseded(nameof(QueryStatsGrid_SelectionChanged), gen)) return;
                var points = ComputeQueryOverlayPoints(history, _queryStatsSlicerMetric);
                QueryStatsSlicer.SetOverlay(points, row.QueryHash);
            }
            catch { if (!ReadScope.IsCancelled && !_loads.Superseded(nameof(QueryStatsGrid_SelectionChanged), gen)) QueryStatsSlicer.ClearOverlay(); }
        }, ReadScope.Pass);
    }

    private async void ProcedureStatsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (ProcedureStatsGrid.SelectedItem is not ProcedureStatsRow row || string.IsNullOrEmpty(row.ObjectName))
        {
            if (!_isRefreshing)
            {
                _loads.Claim(nameof(ProcedureStatsGrid_SelectionChanged));
                ProcStatsSlicer.ClearOverlay();
            }

            return;
        }

        var gen = _loads.Claim(nameof(ProcedureStatsGrid_SelectionChanged));
        /* A refresh selects the row again as it fills the grid, and nothing waits for this read (#13886). */
        await ReadWhileShownAsync(async () =>
        {
            try
            {
                var hoursBack = GetHoursBack();
                var (fromDate, toDate) = GetCurrentViewDates();
                var history = await Task.Run(() => _dataService.GetProcedureStatsHistoryAsync(_serverId, row.DatabaseName, row.SchemaName, row.ObjectName, hoursBack, fromDate, toDate));

                if (ReadScope.IsCancelled || _loads.Superseded(nameof(ProcedureStatsGrid_SelectionChanged), gen)) return;
                var points = ComputeProcOverlayPoints(history, _procStatsSlicerMetric);
                var label = row.ObjectName.Length > 30 ? row.ObjectName[..30] + "..." : row.ObjectName;
                ProcStatsSlicer.SetOverlay(points, label);
            }
            catch { if (!ReadScope.IsCancelled && !_loads.Superseded(nameof(ProcedureStatsGrid_SelectionChanged), gen)) ProcStatsSlicer.ClearOverlay(); }
        }, ReadScope.Pass);
    }

    /// <summary>#13886: the token of the newest read of a selected Query Store row's line. Cancelled while a stopped or never started read owes the line.</summary>
    private CancellationToken _queryStoreLineRead;

    /// <summary>
    /// Binds the Query Store rows. A kept answer brings the same row objects, for which the grid raises no SelectionChanged, so a line
    /// that was stopped before it was drawn is read again here (#13886).
    /// </summary>
    private void BindQueryStoreRows(List<QueryStoreRow> rows)
    {
        var before = _queryStoreLineRead;
        _queryStoreFilterMgr!.UpdateData(rows);
        if (before.IsCancellationRequested && before == _queryStoreLineRead)
            QueryStoreGrid_SelectionChanged(QueryStoreGrid, null!);
    }

    private async void QueryStoreGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (QueryStoreGrid.SelectedItem is not QueryStoreRow row)
        {
            _queryStoreLineRead = default;
            if (!_isRefreshing)
            {
                _loads.Claim(nameof(QueryStoreGrid_SelectionChanged));
                QueryStoreSlicer.ClearOverlay();
            }

            return;
        }

        var gen = _loads.Claim(nameof(QueryStoreGrid_SelectionChanged));
        _queryStoreLineRead = new CancellationToken(canceled: true);
        /* Nothing waits for this read. After a stop, BindQueryStoreRows starts it again (#13886). */
        await ReadWhileShownAsync(async () =>
        {
            _queryStoreLineRead = ReadScope.Current;
            try
            {
                var hoursBack = GetHoursBack();
                var (fromDate, toDate) = GetCurrentViewDates();
                /* #1921: a dedicated overlay read rather than the history grid's. The grid's read is a raw
                   per-collection projection windowed on collection_time, which is right for a list of collection
                   events and wrong for a series drawn over the slicer bars — those are keyed on the interval
                   start since #1841, so plotting at collection_time put each point up to one Query Store interval
                   to the RIGHT of the bar describing the same work. The overlay read places AND windows on the
                   interval start, and dedups per interval, so both halves of "the overlay agrees with the bars"
                   hold. Plan-scoped in SQL now, so no client-side filtering. */
                var timeline = await StripReadAsync("QueryStoreOverlay", fromDate, () => Task.Run(() => _dataService.GetQueryStoreItemTimelineAsync(
                    _serverId, row.DatabaseName, row.QueryId, row.PlanId, hoursBack, fromDate, toDate)));

                // Query Store values are already per-interval averages, not cumulative
                Func<LocalDataService.QueryStoreItemTimelinePoint, double> selector = _queryStoreSlicerMetric switch
                {
                    "TotalCpu" or "AvgCpu" => p => p.CpuMs,
                    "TotalReads" or "AvgReads" => p => p.Reads,
                    "TotalPhysReads" => p => p.PhysicalReads,
                    _ => p => p.ElapsedMs,
                };

                var points = timeline
                    .Where(p => selector(p) > 0)
                    .Select(p => (p.PointTime, selector(p)))
                    .ToList();

                var qsLabel = !string.IsNullOrWhiteSpace(row.ModuleName)
                    ? row.ModuleName
                    : $"Query {row.QueryId} / Plan {row.PlanId}";
                /* A stopped read can still answer. Its line is owed to the next bind, with the range of then. */
                if (ReadScope.IsCancelled || _loads.Superseded(nameof(QueryStoreGrid_SelectionChanged), gen)) return;
                QueryStoreSlicer.SetOverlay(points, qsLabel);
                _queryStoreLineRead = default;
            }
            catch { if (!ReadScope.IsCancelled && !_loads.Superseded(nameof(QueryStoreGrid_SelectionChanged), gen)) QueryStoreSlicer.ClearOverlay(); }
        }, ReadScope.Pass);
    }

    private readonly Dictionary<DataGrid, (DateTime StartUtc, DateTime EndUtc)> _rowsRanges = [];

    /// <summary>Keeps the UTC range that a grid's rows were read with. Call it where the rows are bound.</summary>
    private void KeepRowsRange(DataGrid grid, DateTime startUtc, DateTime endUtc) => _rowsRanges[grid] = (startUtc, endUtc);

    /// <summary>#13523: the range a window opened from a row of this grid covers. The toolbar and the strip can have moved since the rows were read.</summary>
    internal (DateTime StartUtc, DateTime EndUtc) RowsRangeUtc(DataGrid grid)
    {
        if (_rowsRanges.TryGetValue(grid, out var range)) return range;
        var (hoursBack, fromUtc, toUtc) = GetCurrentWindowUtc();
        return LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromUtc, toUtc);
    }

    private void QueryStatsGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (QueryStatsGrid.SelectedItem is not QueryStatsRow item) return;
        if (string.IsNullOrEmpty(item.DatabaseName) || string.IsNullOrEmpty(item.QueryHash)) return;

        var connStr = LivePlanConnectionString(item.DatabaseName);
        var (fromUtc, toUtc) = RowsRangeUtc(QueryStatsGrid);
        var window = new Windows.QueryStatsHistoryWindow(_dataService, _serverId, _server.ServerName, item.DatabaseName, item.QueryHash, GetHoursBack(), item.QueryText, connStr, GetPickerZone, () => _serverClock, fromUtc, toUtc);
        window.Owner = Window.GetWindow(this);
        window.ShowDialog();
    }

    private void ProcedureStatsGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (ProcedureStatsGrid.SelectedItem is not ProcedureStatsRow item) return;
        if (string.IsNullOrEmpty(item.DatabaseName) || string.IsNullOrEmpty(item.ObjectName)) return;

        var connStr = LivePlanConnectionString(item.DatabaseName);
        var (fromUtc, toUtc) = RowsRangeUtc(ProcedureStatsGrid);
        var window = new Windows.ProcedureHistoryWindow(_dataService, _serverId, _server.ServerName, item.DatabaseName, item.SchemaName, item.ObjectName, GetHoursBack(), connStr, GetPickerZone, () => _serverClock, fromUtc, toUtc);
        window.Owner = Window.GetWindow(this);
        window.ShowDialog();
    }

    private void QueryStoreGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (QueryStoreGrid.SelectedItem is not QueryStoreRow item) return;
        if (string.IsNullOrEmpty(item.DatabaseName) || item.QueryId == 0) return;

        var connStr = LivePlanConnectionString(item.DatabaseName);
        var (fromUtc, toUtc) = RowsRangeUtc(QueryStoreGrid);
        var window = new Windows.QueryStoreHistoryWindow(_dataService, _serverId, _server.ServerName, item.DatabaseName, item.QueryId, item.PlanId, item.QueryText, GetHoursBack(), connStr, GetPickerZone, fromUtc, toUtc);
        window.Owner = Window.GetWindow(this);
        window.ShowDialog();
    }


    private void CollectionHealthGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        if (CollectionHealthGrid.SelectedItem is not CollectorHealthRow item) return;

        var window = new Windows.CollectionLogWindow(_dataService, _serverId, item.CollectorName, _serverClock);
        window.Owner = Window.GetWindow(this);
        window.ShowDialog();
    }

    private void QuerySnapshotsGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_activeQueriesSlicerData == null || _activeQueriesSlicerData.Count == 0) return;

        var col = e.Column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col))
        {
            // Fall back to binding path
            if (e.Column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b)
                col = b.Path.Path;
        }
        var (metric, label) = col switch
        {
            "CpuTimeMs" => ("TotalCpu", "Total CPU (ms)"),
            "TotalElapsedTimeMs" => ("TotalElapsed", "Total Elapsed (ms)"),
            "Reads" => ("TotalReads", "Total Reads"),
            "LogicalReads" => ("TotalLogicalReads", "Total Logical Reads"),
            "Writes" => ("TotalWrites", "Total Writes"),
            _ => ("Sessions", "Sessions"),
        };

        if (metric == _activeQueriesSlicerMetric) return;
        _activeQueriesSlicerMetric = metric;

        foreach (var bucket in _activeQueriesSlicerData)
        {
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "TotalElapsed" => bucket.TotalElapsed,
                "TotalReads" => bucket.TotalReads,
                "TotalLogicalReads" => bucket.TotalLogicalReads,
                "TotalWrites" => bucket.TotalWrites,
                _ => bucket.SessionCount,
            };
        }

        ActiveQueriesSlicer.UpdateMetric(label);
    }

    private void QueryStatsGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_queryStatsSlicerData == null || _queryStatsSlicerData.Count == 0) return;

        var col = e.Column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col) && e.Column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b)
            col = b.Path.Path;

        var (metric, label) = col switch
        {
            "TotalCpuMs" => ("TotalCpu", "Total CPU (ms)"),
            "AvgCpuMs" => ("AvgCpu", "Avg CPU (ms)"),
            "TotalElapsedMs" => ("TotalElapsed", "Total Duration (ms)"),
            "AvgElapsedMs" => ("AvgElapsed", "Avg Duration (ms)"),
            "TotalLogicalReads" => ("TotalReads", "Total Reads"),
            "AvgReads" => ("AvgReads", "Avg Reads"),
            "TotalLogicalWrites" => ("TotalWrites", "Total Writes"),
            "TotalPhysicalReads" => ("TotalPhysReads", "Total Physical Reads"),
            _ => ("TotalCpu", "Total CPU (ms)"),
        };

        if (metric == _queryStatsSlicerMetric) return;
        _queryStatsSlicerMetric = metric;

        foreach (var bucket in _queryStatsSlicerData)
        {
            var n = bucket.SessionCount > 0 ? bucket.SessionCount : 1;
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "AvgCpu" => bucket.TotalCpu / n,
                "TotalElapsed" => bucket.TotalElapsed,
                "AvgElapsed" => bucket.TotalElapsed / n,
                "TotalReads" => bucket.TotalReads,
                "AvgReads" => bucket.TotalReads / n,
                "TotalWrites" => bucket.TotalWrites,
                "TotalPhysReads" => bucket.TotalPhysicalReads,
                _ => bucket.TotalCpu,
            };
        }

        QueryStatsSlicer.UpdateMetric(label);

        // Re-compute overlay with new metric if a row is selected
        if (QueryStatsGrid.SelectedItem != null)
            QueryStatsGrid_SelectionChanged(QueryStatsGrid, null!);
    }

    private void QueryStoreGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_queryStoreSlicerData == null || _queryStoreSlicerData.Count == 0) return;

        var col = e.Column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col) && e.Column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b)
            col = b.Path.Path;

        var (metric, label) = col switch
        {
            "TotalCpuMs" => ("TotalCpu", "Total CPU (ms)"),
            "AvgCpuTimeMs" => ("AvgCpu", "Avg CPU (ms)"),
            "TotalDurationMs" => ("TotalElapsed", "Total Duration (ms)"),
            "AvgDurationMs" => ("AvgElapsed", "Avg Duration (ms)"),
            /* #3556: the plotted bucket values are execution-weighted slice TOTALS, so the old "Avg"
               labels under-claimed what the bars showed. Total labels, matching the physical arm below. */
            "AvgLogicalReads" => ("TotalReads", "Total Reads"),
            "AvgLogicalWrites" => ("TotalWrites", "Total Writes"),
            /* #3547: this arm mapped physical to the LOGICAL series while the reader dropped the physical
               column; #3530 populates TotalPhysicalReads, so the label and the series finally agree. */
            "AvgPhysicalReads" => ("TotalPhysReads", "Total Physical Reads"),
            "TotalExecutions" => ("Sessions", "Executions"),
            _ => ("TotalCpu", "Total CPU (ms)"),
        };

        if (metric == _queryStoreSlicerMetric) return;
        _queryStoreSlicerMetric = metric;

        foreach (var bucket in _queryStoreSlicerData)
        {
            var n = bucket.SessionCount > 0 ? bucket.SessionCount : 1;
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "AvgCpu" => bucket.TotalCpu / n,
                "TotalElapsed" => bucket.TotalElapsed,
                "AvgElapsed" => bucket.TotalElapsed / n,
                "TotalReads" => bucket.TotalReads,
                "TotalWrites" => bucket.TotalWrites,
                "TotalPhysReads" => bucket.TotalPhysicalReads,
                "Sessions" => bucket.SessionCount,
                _ => bucket.TotalCpu,
            };
        }

        QueryStoreSlicer.UpdateMetric(label);

        if (QueryStoreGrid.SelectedItem != null)
            QueryStoreGrid_SelectionChanged(QueryStoreGrid, null!);
    }

    private void ProcedureStatsGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_procStatsSlicerData == null || _procStatsSlicerData.Count == 0) return;

        var col = e.Column.SortMemberPath ?? "";
        if (string.IsNullOrEmpty(col) && e.Column is DataGridBoundColumn bc && bc.Binding is System.Windows.Data.Binding b)
            col = b.Path.Path;

        var (metric, label) = col switch
        {
            "TotalCpuMs" => ("TotalCpu", "Total CPU (ms)"),
            "AvgCpuMs" => ("AvgCpu", "Avg CPU (ms)"),
            "TotalElapsedMs" => ("TotalElapsed", "Total Duration (ms)"),
            "AvgElapsedMs" => ("AvgElapsed", "Avg Duration (ms)"),
            "TotalLogicalReads" or "AvgReads" => ("TotalReads", "Total Reads"),
            "TotalLogicalWrites" => ("TotalWrites", "Total Writes"),
            /* #3556: the #3547 bug one grid over — this arm mapped the physical sort to the LOGICAL
               series while the slicer reader dropped its SELECT's total_physical_reads column on the
               floor. The reader maps ordinal 6 now, so the label and the series agree here too. */
            "TotalPhysicalReads" => ("TotalPhysReads", "Total Physical Reads"),
            _ => ("TotalCpu", "Total CPU (ms)"),
        };

        if (metric == _procStatsSlicerMetric) return;
        _procStatsSlicerMetric = metric;

        foreach (var bucket in _procStatsSlicerData)
        {
            var n = bucket.SessionCount > 0 ? bucket.SessionCount : 1;
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "AvgCpu" => bucket.TotalCpu / n,
                "TotalElapsed" => bucket.TotalElapsed,
                "AvgElapsed" => bucket.TotalElapsed / n,
                "TotalReads" => bucket.TotalReads,
                "TotalWrites" => bucket.TotalWrites,
                "TotalPhysReads" => bucket.TotalPhysicalReads,
                _ => bucket.TotalCpu,
            };
        }

        ProcStatsSlicer.UpdateMetric(label);

        if (ProcedureStatsGrid.SelectedItem != null)
            ProcedureStatsGrid_SelectionChanged(ProcedureStatsGrid, null!);
    }

    private static void SetDefaultSortIfNone(DataGrid grid, string bindingPath, ListSortDirection direction)
    {
        if (grid.Items.SortDescriptions.Count > 0) return;

        grid.Items.SortDescriptions.Add(new SortDescription(bindingPath, direction));
        foreach (var column in grid.Columns)
        {
            if (column is DataGridBoundColumn bc &&
                bc.Binding is Binding b &&
                b.Path.Path == bindingPath)
            {
                column.SortDirection = direction;
                return;
            }
        }
    }
}
