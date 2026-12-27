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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries, Current Active Queries sub-tab: a LIVE snapshot of the monitored server, fetched through the service's
/// <c>fetch_active_queries</c> command (<see cref="ViewerDataService.RequestActiveQueriesLiveAsync"/>).
/// On-demand only: <c>LoadQueriesAsync</c> leaves it to the Refresh button. Enqueuing a command is a config write,
/// so a read-only seat is refused, with <see cref="ViewerReadOnlyException"/> as the backstop.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>
    /// #2400: names WHICH write is blocked. The write is an INSERT into config_command in the monitoring store,
    /// and the monitored server is only ever READ, by the service.
    /// </summary>
    private const string ReadOnlySeatMessage =
        "Read-only viewer: the live fetch queues a request for the service in the MONITORING STORE, which a "
        + "read-only seat can't write to. Nothing is sent to or written on the monitored server. Reconnect "
        + "with a read-write store profile to fetch live active queries.";

    /// <summary>Refresh button — fires the live fetch (never auto-fires; a live server hit is explicit).</summary>
    private async void RefreshCurrentActiveQueries_Click(object sender, RoutedEventArgs e)
        => await LoadCurrentActiveQueriesAsync();

    private async Task LoadCurrentActiveQueriesAsync()
    {
        /* A read-only seat cannot command the service (same rule as Pause / Snapshot / fetch_plan) — surface it
           rather than attempting an enqueue that would throw. */
        if (_dataService.IsReadOnly)
        {
            CurrentActiveQueriesStatus.Text = ReadOnlySeatMessage;
            return;
        }

        RefreshCurrentActiveQueriesButton.IsEnabled = false;
        CurrentActiveQueriesStatus.Text = "Fetching what is running on the server right now...";
        var timer = new ViewerLoadTimer();
        try
        {
            var result = await Timed(timer, "live active queries read", _dataService.RequestActiveQueriesLiveAsync(_server.ServerId));
            switch (result.Status)
            {
                case ActiveQueriesLiveStatus.Fetched:
                    /* #7573: follows the Active Queries page's Monitor statements switch (left out by default). */
                    var includeMonitor = ActiveQueriesIncludeMonitor;
                    var shown = ViewerDataService.LeaveOutMonitorRows(result.Rows, includeMonitor);
                    CurrentActiveQueriesGrid.ItemsSource = shown;
                    var stamp = ViewerTimeHelper.FormatForDisplay(DateTime.UtcNow, "yyyy-MM-dd HH:mm:ss");
                    var leftOut = !includeMonitor && shown.Count < result.Rows.Count ? " The monitor's own statements are left out." : "";
                    CurrentActiveQueriesStatus.Text = (shown.Count == 0
                        ? $"No user requests running as of {stamp}."
                        : $"{CountText.Plural(shown.Count, "running request")} as of {stamp}.") + (result.Message is null ? "" : " " + result.Message) + leftOut;
                    break;

                case ActiveQueriesLiveStatus.TimedOut:
                    CurrentActiveQueriesStatus.Text = result.Message
                        ?? "The service did not return the live active queries in time. Try again.";
                    break;

                case ActiveQueriesLiveStatus.Failed:
                    CurrentActiveQueriesStatus.Text = result.Message
                        ?? "The service could not read the live active queries.";
                    break;
            }
        }
        catch (ViewerReadOnlyException)
        {
            /* Grants changed under us between the IsReadOnly check and the enqueue. */
            CurrentActiveQueriesStatus.Text = ReadOnlySeatMessage;
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var text = ViewerRefreshFailure.Report($"{_server.DisplayName}: Current Active Queries", timer, ex);
            CurrentActiveQueriesStatus.Text = text;
            StatusChanged?.Invoke(text);
        }
        finally
        {
            RefreshCurrentActiveQueriesButton.IsEnabled = true;
        }
    }
}
