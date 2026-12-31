/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    // Right-click "View Block Chain" on a blocked-process-report row.
    private async void ViewBlockChain_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is BlockedProcessReportRow row)
            await OpenBlockChainForRowAsync(row);
    }

    // Double-click a blocked-process-report row.
    private async void BlockedProcessReportGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && BlockedProcessReportGrid.SelectedItem is BlockedProcessReportRow row)
            await OpenBlockChainForRowAsync(row);
    }

    // Reconstruct around the clicked row's own event time (+/- this many minutes) rather than the slicer
    // selection, so double-clicking any visible row reliably captures that event's chain. Wide enough to
    // span a blocking episode's report re-fires; SessionKey + edge-precise selection guard against merging.
    private const int ChainWindowMinutes = 5;

    /// <summary>
    /// Opens the block-chain viewer scoped to the ONE chain the clicked session belongs to, rooted at its lead blocker.
    /// Fetch, reconstruct and tree-build run off the UI thread.
    /// </summary>
    private async Task OpenBlockChainForRowAsync(BlockedProcessReportRow row)
    {
        var spid = row.BlockedSpid;
        if (spid <= 0) return;
        var ecid = row.BlockedEcid;
        var monitorLoop = row.MonitorLoop;   // the clicked event's episode; scopes the reconstruction match

        try
        {
            // row.EventTime is read from the same event_time column the reconstruction query filters on, so
            // derive the window straight from it — NO clock conversion (converting a value that's already in
            // the column's clock would shift it the wrong way). Fall back to the slicer/tab range only when a
            // row has no event_time.
            DateTime start, end;
            if (row.EventTime.HasValue)
            {
                start = row.EventTime.Value.AddMinutes(-ChainWindowMinutes);
                end = row.EventTime.Value.AddMinutes(ChainWindowMinutes);
            }
            else
            {
                var startUtc = BlockingSlicer.SelectionStartUtc;
                var endUtc = BlockingSlicer.SelectionEndUtc;
                if (startUtc.HasValue && endUtc.HasValue)
                {
                    /* The slicer's selection is a pair of UTC instants and event_time is the Extended Events @timestamp,
                       also UTC (BlockedProcessReportCollector), so the pair is passed as it is (#4766). It used to go
                       through the process-wide server clock first and read a window shifted by that server's offset. */
                    start = startUtc.Value;
                    end = endUtc.Value;
                }
                else
                {
                    (start, end) = GetBlockingServerRange();
                }
            }

            // GetBlockingPairRowsAsync uses OpenConnectionAsync, which already takes the DuckDB read lock —
            // running it inside Task.Run keeps the lock acquire/release on a background thread (never the UI).
            var (model, pairRows) = await Task.Run(async () =>
            {
                var rows = await _dataService.GetBlockingPairRowsAsync(_serverId, start, end);
                var reconstruction = BlockingChainReconstructor.Reconstruct(
                    rows, maxDepth: 50, maxPairs: 5000, stepBudget: 100_000, scopeByMonitorLoop: true);
                return (BlockingChainViewerProjection.BuildModelForSession(
                    reconstruction, monitorLoop, spid, ecid,
                    t => ServerTimeHelper.ConvertForDisplay(t, ServerTimeHelper.CurrentDisplayMode),
                    BlockingChainReconstructor.ScopeOf(rows, row.DatabaseName)), rows.Count);
            });

            if (model == null)
            {
                var zone = GetPickerZone();
                var text = await Task.Run(() => _dataService.NoBlockChainTextAsync(_serverId, spid, pairRows, start, end, zone));
                /* A message box throws without an owner, and a closed tab has none (#13614). */
                var asker = Window.GetWindow(this);
                if (asker.IsGone())
                {
                    return;
                }

                MessageBox.Show(
                    asker,
                    text,
                    "No Block Chain",
                    MessageBoxButton.OK,
                    MessageBoxImage.Information);
                return;
            }

            var control = new BlockingChainControl();
            control.LoadModel(model, spid, ecid, BlockingChainViewerProjection.EmptyStateDetail);
            GraphViewerWindow.ShowGraph(
                Window.GetWindow(this),
                control,
                $"Block Chain: SPID {spid} on {_server.DisplayName}");
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            var owner = Window.GetWindow(this);
            if (owner.IsGone())
            {
                return;
            }

            MessageBox.Show(
                owner,
                $"Failed to build the blocking-chain view:\n\n{ex.Message}",
                "Block Chain Error",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
        }
    }

    /// <summary>
    /// The current Blocking-tab window as UTC instants (#4766), used when the slicer has no narrowed selection /
    /// no data. Mirrors LoadBlockingSlicerAsync's range computation.
    /// </summary>
    private (DateTime start, DateTime end) GetBlockingServerRange()
    {
        var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
        return PerformanceMonitor.Ui.TimeWindows.ChartAxis(hoursBack, fromDate, toDate, DateTime.UtcNow);
    }
}
