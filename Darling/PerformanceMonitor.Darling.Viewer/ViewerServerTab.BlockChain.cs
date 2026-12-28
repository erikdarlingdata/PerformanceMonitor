/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Blocked Process Reports block-chain viewer, copied from Lite's <c>ServerTab.BlockChain.cs</c> with the store on Postgres.
/// Fetch, reconstruct and tree-build run off the UI thread. The window comes from the clicked row's event_time with no clock
/// conversion (the reconstruction filters the same naive-UTC column). Reuses <see cref="BlockingChainControl"/>,
/// <see cref="GraphViewerWindow"/> and <see cref="BlockingChainReconstructor"/>, bridged by <see cref="BlockingChainViewerProjection"/>.
/// </summary>
public partial class ViewerServerTab
{
    // Right-click "View Block Chain" on a blocked-process-report row.
    private async void ViewBlockChain_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is ViewerBlockedProcessRow row)
            await OpenBlockChainForRowAsync(row);
    }

    // Double-click a blocked-process-report row.
    private async void BlockedProcessReportGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && BlockedProcessReportGrid.SelectedItem is ViewerBlockedProcessRow row)
            await OpenBlockChainForRowAsync(row);
    }

    // Reconstruct around the clicked row's own event time (+/- this many minutes) rather than the slicer
    // selection, so double-clicking any visible row reliably captures that event's chain. Wide enough to
    // span a blocking episode's report re-fires; SessionKey + edge-precise selection guard against merging.
    private const int ChainWindowMinutes = 5;

    /// <summary>
    /// Opens the block-chain viewer for the one chain the clicked session belongs to, rooted at its lead blocker with the
    /// clicked session highlighted. Fetch, reconstruct and tree-build run off the UI thread.
    /// </summary>
    private async Task OpenBlockChainForRowAsync(ViewerBlockedProcessRow row)
    {
        var spid = row.BlockedSpid;
        if (spid <= 0) return;
        var ecid = row.BlockedEcid;
        var monitorLoop = row.MonitorLoop;   // the clicked event's episode; scopes the reconstruction match

        try
        {
            // row.EventTime is read from the same event_time column the reconstruction query filters on, so
            // derive the window straight from it — NO clock conversion (the store is naive UTC and the pair-row
            // query filters on event_time). Fall back to the slicer selection / tab window only when a row has
            // no event_time. The slicer emits UTC, which the reads take directly.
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
                    start = startUtc.Value;
                    end = endUtc.Value;
                }
                else
                {
                    (start, end) = GetWindowUtc();
                }
            }

            var (model, pairRows) = await Task.Run(async () =>
            {
                var rows = await _dataService.GetBlockingPairRowsAsync(_server.ServerId, start, end);
                var reconstruction = BlockingChainReconstructor.Reconstruct(
                    rows, maxDepth: 50, maxPairs: 5000, stepBudget: 100_000, scopeByMonitorLoop: true);
                return (BlockingChainViewerProjection.BuildModelForSession(
                    reconstruction, monitorLoop, spid, ecid, ViewerTimeHelper.ForServerClockDisplay,
                    BlockingChainReconstructor.ScopeOf(rows, row.DatabaseName)), rows.Count);
            });

            if (model == null)
            {
                var text = await _dataService.NoBlockChainTextAsync(_server.ServerId, spid, pairRows, start, end, BannerTime);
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
        catch (Exception ex)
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
}
