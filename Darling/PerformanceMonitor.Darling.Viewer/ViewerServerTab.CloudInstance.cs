/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#13241, #13242: the Cloud Instance sub-tab of Configuration Changes, what the Google Cloud or AWS APIs say about a SQL Server instance.</summary>
public partial class ViewerServerTab
{
    private bool IsSqlServerOnRds => !_server.IsPostgres && _server.AwsRdsKind != AwsRdsKind.None;

    /// <summary>Each of the three parts reads and fails on its own, so one refused read leaves the others with their rows.</summary>
    private async Task LoadCloudInstanceAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (!_server.IsCloudSql && !IsSqlServerOnRds)
        {
            if (CloudInstanceTab.IsSelected && CloudInstanceTab.Parent is TabControl tabs)
            {
                tabs.SelectedIndex = 0;
            }

            CloudInstanceTab.Visibility = Visibility.Collapsed;
            return;
        }

        CloudInstanceTab.Visibility = Visibility.Visible;
        await RunPgSectionsAsync(
        [
            CloudSection("instance events", CloudEventsNote, CloudEventsGrid, () => LoadCloudEventsAsync(startUtc, endUtc, timer)),
            CloudSection("instance signals", CloudSignalsNote, CloudSignalsGrid, () => LoadCloudSignalsAsync(startUtc, endUtc, timer)),
            CloudSection("instances and maintenance", CloudStateNote, CloudStateGrid, () => LoadCloudStateAsync(startUtc, endUtc, timer)),
        ]);
    }

    private PgSection CloudSection(string name, TextBlock note, DataGrid grid, Func<Task> load) =>
        new(load, failure =>
        {
            grid.ItemsSource = null;
            var text = ViewerRefreshFailure.Report($"{_server.DisplayName}: cloud {name}", null, 0, failure, hasRange: true);
            ShowNote(note, new PanelNoteText(text, null));
            _partialFailureText ??= text;
        });

    private async Task LoadCloudEventsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var page = await Timed(timer, "Cloud instance events read",
            _dataService.GetPgInstanceEventsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit, isSqlServer: true));
        ClientStep(timer, "Cloud instance events grid build", () => CloudEventsGrid.ItemsSource = PgDisplay.InstanceEventRows(page.Rows));

        var stopped = page.Rows.Count > 0 ? await CloudNotLookedAsync("instance_cloud_events", endUtc) : null;
        ShowNote(CloudEventsNote, stopped is not null
            ? new PanelNoteText($"Events after the last read are missing: {stopped}", $"Showing {page.Rows.Count} of {page.WindowTotal} events in the window, newest first.")
            : page.Rows.Count > 0
            ? new PanelNoteText($"Showing {page.Rows.Count} of {page.WindowTotal} events in the window, newest first.",
                IsSqlServerOnRds
                    ? "When is the time AWS stamped on the event. One restart sends two events, one before it and one after."
                    : "When is the time Google stamped on the event.")
            : GoogleResourceNameNote(_server, 0, events: true) ?? await CloudEmptyNoteAsync("instance_cloud_events",
                "No restart, failover or change was stored in this window.",
                IsSqlServerOnRds
                    ? "The RDS event list held none, or the collector has not read the window yet. It needs rds:DescribeEvents and rds:DescribeDBInstances."
                    : "The Google Cloud operations list held none, or the collector has not read the window yet. It needs roles/cloudsql.viewer on the project.",
                startUtc, endUtc));
    }

    private async Task LoadCloudSignalsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var signals = await Timed(timer, "Cloud instance signals read",
            _dataService.GetPgInstanceSignalsAsync(_server.ServerId, startUtc, endUtc, isSqlServer: true));
        var rows = PgDisplay.InstanceSignalRows(signals, endUtc);
        ClientStep(timer, "Cloud instance signals grid build", () => CloudSignalsGrid.ItemsSource = rows);

        ShowNote(CloudSignalsNote, rows.Count > 0
            ? new PanelNoteText($"{CountText.Plural(rows.Count, "signal")}, the newest reading of each metric in the window.",
                "Every row carries its own time and age. A metric that stopped publishing keeps its last reading.")
            : GoogleResourceNameNote(_server, 0, events: false) ?? await CloudEmptyNoteAsync("instance_cloud_metrics",
                IsSqlServerOnRds ? "No CloudWatch signal was stored in this window." : "No Google Cloud Monitoring signal was stored in this window.",
                IsSqlServerOnRds
                    ? "The collector reads CloudWatch and needs cloudwatch:GetMetricData and rds:DescribeDBInstances."
                    : "The collector reads Google Cloud Monitoring and needs roles/monitoring.viewer on the project.",
                startUtc, endUtc));
    }

    private async Task LoadCloudStateAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var snapshot = await Timed(timer, "Cloud instance state read",
            _dataService.GetPgInstanceClusterAsync(_server.ServerId, startUtc, endUtc, isSqlServer: true));
        var rows = snapshot is null ? new List<PgDisplay.InstanceClusterRow>() : PgDisplay.InstanceClusterRows(snapshot);
        ClientStep(timer, "Cloud instance state grid build", () => CloudStateGrid.ItemsSource = rows);

        if (snapshot is null || rows.Count == 0)
        {
            ShowNote(CloudStateNote, GoogleInstancesNameNote(_server, 0) ?? await CloudEmptyNoteAsync("instance_cloud_state",
                "No instance snapshot was stored in this window.",
                IsSqlServerOnRds
                    ? "The collector reads the instance and its maintenance from AWS and needs rds:DescribeDBInstances and rds:DescribePendingMaintenanceActions."
                    : "The collector reads the instances and their maintenance from Google Cloud and needs roles/cloudsql.viewer on the project.",
                startUtc, endUtc));
            return;
        }

        var notRead = snapshot.Maintenance.Count == 0 ? await PgMaintenanceNotReadAsync(snapshot.CollectionTimeUtc, timer, isSqlServer: true) : null;
        var members = CountText.Plural(snapshot.Members.Count, "instance");
        ShowNote(CloudStateNote, new PanelNoteText(
            $"Collected at {PgDisplay.Timestamp(snapshot.CollectionTimeUtc)}: "
            + (notRead is null ? $"{members} and {CountText.Plural(snapshot.Maintenance.Count, "maintenance action")}." : $"{members}, and {notRead}"),
            null));
    }

    /// <summary>An empty part's note: what AWS needs when the run at the end of the range could not ask it, then why the range was not watched when it was not,
    /// else the panel's own sentence. The hover names the role either way.</summary>
    private async Task<PanelNoteText> CloudEmptyNoteAsync(string collectorName, string ownText, string detail, DateTime startUtc, DateTime endUtc)
    {
        return new(await CloudNotLookedAsync(collectorName, endUtc) ?? await EmptyRangeNoteAsync(collectorName, startUtc, endUtc) ?? ownText, detail);
    }

    /// <summary>Why AWS was not asked at the end of the range, or null when it was. Always null off RDS.</summary>
    private async Task<string?> CloudNotLookedAsync(string collectorName, DateTime endUtc) =>
        IsSqlServerOnRds ? await _dataService.GetDidNotLookReasonAsync(_server.ServerId, collectorName, endUtc) : null;
}
