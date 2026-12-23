/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>The Sweep Pressure and Heaviest Collectors grids, from the health rows the tab already read (#12805).</summary>
    internal void ShowSweepPressure(IReadOnlyList<CollectorHealthRow> health, bool readFailed = false)
    {
        if (readFailed || health.Count == 0)
        {
            SweepPressureStatsGrid.ItemsSource = null;
            HeaviestCollectorsGrid.ItemsSource = null;
            SweepPressureNoDataMessage.Text = readFailed ? SweepPressurePanel.Unreadable : SweepPressurePanel.NoLogRows;
            SweepPressureNoDataMessage.Visibility = Visibility.Visible;
            return;
        }

        var (pressure, heaviest) = LiteSweepPressure.From(health);
        SweepPressureStatsGrid.ItemsSource = SweepPressurePanel.StatRows(pressure);
        var rows = SweepPressurePanel.GridRows(heaviest);
        HeaviestCollectorsGrid.ItemsSource = rows;
        SweepPressureNoDataMessage.Text = SweepPressurePanel.NoTimings;
        SweepPressureNoDataMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>The one-row Alerting Reads grid. A column the web hides when empty is collapsed here.</summary>
    internal void ShowAlertingReads(AlertReadFailureCounter.Reading reading, ServerClock? clock)
    {
        var row = AlertingReadsRow.From(reading, clock);
        foreach (var (column, value) in new (DataGridColumn, string?)[]
        {
            (AlertReadColumn, row.Read), (AlertRanForColumn, row.RanFor), (AlertNewestColumn, row.Newest),
            (AlertFleetReadColumn, row.FleetRead), (AlertFleetRanForColumn, row.FleetRanFor), (AlertFleetNewestColumn, row.FleetNewest),
            (AlertServiceReadColumn, row.ServiceRead), (AlertServiceRanForColumn, row.ServiceRanFor), (AlertServiceNewestColumn, row.ServiceNewest),
        })
        {
            column.Visibility = string.IsNullOrEmpty(value) ? Visibility.Collapsed : Visibility.Visible;
        }

        AlertingReadsGrid.ItemsSource = new[] { row };
    }
}
