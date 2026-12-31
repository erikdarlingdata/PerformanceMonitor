/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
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
    internal void ShowSweepPressure(IReadOnlyList<CollectorHealthRow> health, bool readFailed = false, string? failure = null)
    {
        if (readFailed || health.All(r => r.NoRunInWindow))
        {
            SweepPressureStatsGrid.ItemsSource = null;
            HeaviestCollectorsGrid.ItemsSource = null;
            SweepPressureNoDataMessage.Text = readFailed ? failure ?? SweepPressurePanel.Unreadable : SweepPressurePanel.NoLogRows;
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

    /// <summary>The one-row Alerting Reads grid, from this process's counter.</summary>
    internal void ShowAlertingReads(AlertReadFailureCounter.Reading r, ServerClock? clock)
    {
        var figures = new AlertingReadsFigures(
            r.ServerReadFailures, r.ServerAlertPasses, r.InstanceReadFailures, r.LastFailureRead, r.LastFailureElapsedMs, r.LastFailureAtUtc,
            r.FleetReadFailures, r.FleetLastFailureRead, r.FleetLastFailureElapsedMs, r.FleetLastFailureAtUtc,
            r.InstanceLastFailureRead, r.InstanceLastFailureElapsedMs, r.InstanceLastFailureAtUtc,
            r.ServerRetriedReads, r.InstanceRetriedReads, r.CountingSinceUtc);
        AlertingReadsRow.Show(AlertingReadsGrid, AlertingReadsRow.From(figures, utc => CollectionHealthTime.Format(utc, clock)),
            TryFindResource("NumericCell") as Style);
    }
}
