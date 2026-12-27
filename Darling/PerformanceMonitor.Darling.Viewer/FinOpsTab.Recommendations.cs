/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using System.Windows;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// FinOps Recommendations sub-tab. Every check runs over the collected store
/// (<see cref="ViewerDataService.GetRecommendationsAsync"/>), no live SQL. The selected server's monthly budget
/// (<c>_server.MonthlyCostUsd</c>) drives the savings estimates, and 0 leaves the Est. Savings column blank.
/// </summary>
public partial class FinOpsTab
{
    private readonly FinOpsLoadSequence _finopsRecommendationsLoads = new();

    /// <summary>Reads the collected recommendations for this server and repaints the grid + count indicator.</summary>
    private async Task<bool> LoadFinOpsRecommendationsAsync() => await LoadFinOpsRecommendationsAsync(null);

    /// <summary>#8549: the read and the grid bind are booked on the load's clock by name.</summary>
    private async Task<bool> LoadFinOpsRecommendationsAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        /* #8115: while the read runs the sub-tab says so; empty headers under the caption are otherwise the same picture as no findings. */
        FinOpsRecommendationsCountIndicator.Text = FinOpsRecommendationsCountText.Loading;
        FinOpsRecommendationsNoCostNote.Visibility = server.MonthlyCostUsd > 0 || server.IsPostgres ? Visibility.Collapsed : Visibility.Visible;
        FinOpsRecommendationsNoDataMessage.Visibility = Visibility.Collapsed;
        return await _finopsRecommendationsLoads.RunAsync(
            () => ViewerServerTab.Timed(timer, "recommendations read", _dataService.GetRecommendationsViewAsync(server, cancellationToken: ViewerReadScope.Current)),
            view => ViewerServerTab.ClientStep(timer, "recommendations bind", () =>
            {
                /* #5558: databases this server holds only as an Availability Group secondary copy are left to the primary's findings. */
                FinOpsRecommendationsSecondaryNote.Text = view.Note ?? "";
                FinOpsRecommendationsSecondaryNote.Visibility = view.Note is null ? Visibility.Collapsed : Visibility.Visible;
                FinOpsRecommendationsDataGrid.Tag = view.NoEstimateText;
                _finopsRecommendationsFilterMgr!.UpdateData(view.Rows);
                PerformanceMonitor.Ui.EmptyState.SetMessage(FinOpsRecommendationsNoDataMessage, view.EmptyText);
                FinOpsRecommendationsNoDataMessage.Visibility = view.Rows.Count == 0 && view.EmptyText is not null ? Visibility.Visible : Visibility.Collapsed;
                FinOpsRecommendationsCountIndicator.Text = view.NotCollected || (view.ChecksFailed && view.Rows.Count == 0) ? "" : FinOpsRecommendationsCountText.For(view.Rows.Count);
                MarkShown(FinOpsRecommendationsDataGrid, server);
            }),
            () => IsPicked(server),
            () =>
            {
                /* The shell's status bar carries the error, and the count must not keep saying it is loading over the rows the
                   grid already shows. */
                FinOpsRecommendationsCountIndicator.Text = FinOpsRecommendationsCountText.Failed;
                ShowFailedRead(server, FinOpsRecommendationsDataGrid);
            });
    }

    /// <summary>Refresh button — re-runs the checks over the latest collected data with the shell's status-bar error surfacing.</summary>
    private async void FinOpsRefreshRecommendations_Click(object sender, RoutedEventArgs e)
        => await RunFinOpsLoad(LoadFinOpsRecommendationsAsync);
}
