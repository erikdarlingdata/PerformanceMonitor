/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#13241: the Cloud Instance sub-tab of Configuration Changes, what the provider's APIs say about a SQL Server on Google Cloud SQL, Azure SQL (#13243) or Amazon RDS (#13242).</summary>
public partial class ViewerServerTab
{
    private bool IsSqlServerOnRds => !_server.IsPostgres && !_server.IsAzureSql && _server.AwsRdsKind != AwsRdsKind.None;

    /// <summary>Each of the three parts reads and fails on its own, so one refused read leaves the others with their rows.</summary>
    private async Task LoadCloudInstanceAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (!_server.IsCloudSql && !_server.IsAzureSql && !IsSqlServerOnRds)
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
        CloudEventsDataStartBanner.Visibility = Visibility.Collapsed;
        var page = await Timed(timer, "Cloud instance events read",
            _dataService.GetPgInstanceEventsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit, isSqlServer: true));
        ClientStep(timer, "Cloud instance events grid build", () => CloudEventsGrid.ItemsSource = PgDisplay.InstanceEventRows(page.Rows));

        /* #13345: rows say nothing about the time before the first read. An empty grid has its own sentence. */
        if (page.Rows.Count > 0)
        {
            await ShowEventDataStartAsync(CloudEventsDataStartBanner,
                Timed(timer, "Cloud instance events data start read", _dataService.GetCloudEventsDataStartAsync(_server.ServerId, isSqlServer: true, startUtc, endUtc)),
                "Cloud Instance Events", startUtc, page.Rows.Select(r => (DateTime?)r.EventTimeUtc), PgGridRowLimit);
        }

        var stopped = page.Rows.Count > 0 ? await CloudNoteOrNullAsync(_dataService.GetCloudEventsStoppedReasonAsync(_server, endUtc), "instance_cloud_events") : null;
        var partRead = page.Rows.Count > 0
            ? await _dataService.GetEventsPartReadNoteAsync(_server.ServerId, "instance_cloud_events", startUtc, endUtc, BannerTime) : null;
        var noId = page.Rows.Count > 0 ? null : AzureEventsIdNote(_server, 0) ?? GoogleResourceNameNote(_server, 0, events: true);
        var failedRun = noId is null ? await _dataService.GetEventsFailedRunAsync(_server.ServerId, "instance_cloud_events", startUtc, endUtc) : null;
        ShowNote(CloudEventsNote, WithFailedRun(stopped is null && partRead is not null
            ? new PanelNoteText(partRead, $"Showing {page.Rows.Count} of {page.WindowTotal} events in the window, newest first.")
            : stopped is not null
            ? new PanelNoteText($"Events after the last read are not here yet: {stopped}", (partRead is null ? "" : partRead + " ") + $"Showing {page.Rows.Count} of {page.WindowTotal} events in the window, newest first.")
            : page.Rows.Count > 0
            ? new PanelNoteText($"Showing {page.Rows.Count} of {page.WindowTotal} events in the window, newest first.",
                IsSqlServerOnRds
                    ? "When is the time AWS stamped on the event. One restart sends two events, one before it and one after."
                    : $"When is the time {(_server.IsAzureSql ? "Azure" : "Google")} stamped on the event.")
            : noId ?? await CloudEmptyNoteAsync("instance_cloud_events",
                "No restart, failover or change was stored in this window.",
                _server.IsAzureSql
                    ? "The Azure Activity Log held none, or the collector has not read the window yet. It needs the Monitoring Reader role on the server or instance."
                    : IsSqlServerOnRds
                    ? "The RDS event list held none, or the collector has not read the window yet. It needs rds:DescribeEvents and rds:DescribeDBInstances."
                    : "The Google Cloud operations list held none, or the collector has not read the window yet. It needs roles/cloudsql.viewer on the project.",
                startUtc, endUtc), failedRun, BannerTime));
    }

    private async Task LoadCloudSignalsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var signals = await Timed(timer, "Cloud instance signals read",
            _dataService.GetPgInstanceSignalsAsync(_server.ServerId, startUtc, endUtc, isSqlServer: true));
        var rows = PgDisplay.InstanceSignalRows(signals, endUtc);
        ClientStep(timer, "Cloud instance signals grid build", () => CloudSignalsGrid.ItemsSource = rows);

        var state = _server.IsAzureSql && rows.Count > 0
            ? await Timed(timer, "Cloud instance signals database list read",
                _dataService.GetPgInstanceClusterAsync(_server.ServerId, startUtc, endUtc, isSqlServer: true))
            : null;

        ShowNote(CloudSignalsNote, DarlingPgInstanceEventsReader.DatabasesWithoutSignals(signals, state) is { } without
            ? new PanelNoteText($"{CountText.Plural(rows.Count, "signal")}. {without} of {state!.Members.Count} databases have no figures in this window.",
                DarlingPgInstanceEventsReader.DatabaseTurnsNote)
            : rows.Count > 0
            ? new PanelNoteText($"{CountText.Plural(rows.Count, "signal")}, the newest reading of each metric in the window.",
                "Every row carries its own time and age. A metric that stopped publishing keeps its last reading.")
            : AzureResourceIdNote(_server, 0) ?? GoogleResourceNameNote(_server, 0, events: false) ?? await CloudEmptyNoteAsync("instance_cloud_metrics",
                $"No {(_server.IsAzureSql ? "Azure Monitor" : IsSqlServerOnRds ? "CloudWatch" : "Google Cloud Monitoring")} signal was stored in this window.",
                _server.IsAzureSql
                    ? "The collector reads Azure Monitor and needs the Monitoring Reader role on the server or instance."
                    : IsSqlServerOnRds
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
            ShowNote(CloudStateNote, AzureInstancesIdNote(_server, 0) ?? GoogleInstancesNameNote(_server, 0) ?? await CloudEmptyNoteAsync("instance_cloud_state",
                "No instance snapshot was stored in this window.",
                _server.IsAzureSql
                    ? "The collector reads the databases of the server, or the managed instance, from Azure and needs the Monitoring Reader role on it."
                    : IsSqlServerOnRds
                    ? "The collector reads the instance and its maintenance from AWS and needs rds:DescribeDBInstances and rds:DescribePendingMaintenanceActions."
                    : "The collector reads the instances and their maintenance from Google Cloud and needs roles/cloudsql.viewer on the project.",
                startUtc, endUtc));
            return;
        }

        /* Azure gives no maintenance list, so the note names only the members. */
        if (_server.IsAzureSql)
        {
            ShowNote(CloudStateNote, new PanelNoteText(
                $"Collected at {PgDisplay.Timestamp(snapshot.CollectionTimeUtc)}: {CountText.Plural(snapshot.Members.Count, "database or instance", "databases or instances")}.",
                "Darling reads no maintenance list from Azure."));
            return;
        }

        var notRead = snapshot.Maintenance.Count == 0 ? await PgMaintenanceNotReadAsync(snapshot.CollectionTimeUtc, endUtc, timer, isSqlServer: true) : null;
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
        IsSqlServerOnRds ? await CloudNoteOrNullAsync(_dataService.GetDidNotLookReasonAsync(_server.ServerId, collectorName, endUtc), collectorName) : null;

    /// <summary>A note from the collection log, or null when its read failed: the rows stay and the log has the failure.</summary>
    private static async Task<string?> CloudNoteOrNullAsync(Task<string?> read, string collectorName)
    {
        try
        {
            return await read;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Cloud Instance", $"{collectorName} last run read failed: {ex.Message}");
            return null;
        }
    }
}
