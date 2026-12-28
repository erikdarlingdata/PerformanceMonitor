/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Configuration Changes inner tab: server-config, database-config and trace-flag drift grids over the window, and the Cloud Instance sub-tab.
/// Config is captured on connect/restart, not on a timer, so the grids' EmptyHint shows the "needs >= 2 captures" state.
/// </summary>
public partial class ViewerServerTab : UserControl
{
    private async Task LoadConfigChangesAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        try
        {
            await LoadConfigChangeGridsAsync(startUtc, endUtc, timer);
        }
        finally
        {
            /* A failed drift read still leaves the cloud sub-tab with its own rows (#13241). */
            await LoadCloudInstanceAsync(startUtc, endUtc, timer);
        }
    }

    private async Task LoadConfigChangeGridsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        /* Six reads start together: the three change histories and the three data-start probes beside them (#4966). */
        using var readFanOut = ViewerReadFanOut.Of(6);

        /* #4966: each grid says where its snapshots start when the range reaches before it. Every history diffs the snapshots one
           collector writes, so each has its own probe (server_config, database_config, trace_flags), started beside its read. */
        /* #9112: every read is named on the load's clock, and the grid builds are one named client step. */
        var serverStartTask = Timed(timer, "Server Config Changes data start read", _dataService.GetServerConfigChangesDataStartAsync(_server.ServerId, startUtc, endUtc));
        var databaseStartTask = Timed(timer, "Database Config Changes data start read", _dataService.GetDatabaseConfigChangesDataStartAsync(_server.ServerId, startUtc, endUtc));
        var traceFlagStartTask = Timed(timer, "Trace Flag Changes data start read", _dataService.GetTraceFlagChangesDataStartAsync(_server.ServerId, startUtc, endUtc));

        var serverTask = Timed(timer, "Server Config Changes read", _dataService.GetServerConfigChangesAsync(_server.ServerId, startUtc, endUtc));
        var databaseTask = Timed(timer, "Database Config Changes read", _dataService.GetDatabaseConfigChangesAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        var traceFlagTask = Timed(timer, "Trace Flag Changes read", _dataService.GetTraceFlagChangesAsync(_server.ServerId, startUtc, endUtc));

        /* One probe per grid: each wraps the read so a failing read watches all three. */
        await LoadParts.SettleAsync(AwaitReadWatchingProbeAsync(
            AwaitReadWatchingProbeAsync(
                AwaitReadWatchingProbeAsync(Task.WhenAll(serverTask, databaseTask, traceFlagTask), serverStartTask, "Server Config Changes"),
                databaseStartTask, "Database Config Changes"),
            traceFlagStartTask, "Trace Flag Changes"));

        /* The three are done, and the not-collected notes below may read the store again. Release here so those reads are not
           priced against contention that has already finished. */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Config Changes");
        var serverChanges = parts.Answered(serverTask, "Server Config Changes read", ServerConfigChangesGrid, ServerConfigChangesTruncationBanner) ? serverTask.Result : null;
        var databaseChanges = parts.Answered(databaseTask, "Database Config Changes read", DatabaseConfigChangesGrid, DatabaseConfigChangesTruncationBanner) ? databaseTask.Result : null;
        var traceFlagChanges = parts.Answered(traceFlagTask, "Trace Flag Changes read", TraceFlagChangesGrid, TraceFlagChangesTruncationBanner) ? traceFlagTask.Result : null;

        ClientStep(timer, "Config Changes grid build", () =>
        {
            if (serverChanges is not null)
            {
                _serverConfigChangesFilterMgr!.UpdateData(serverChanges);
            }

            if (databaseChanges is not null)
            {
                _databaseConfigChangesFilterMgr!.UpdateData(databaseChanges);
            }

            if (traceFlagChanges is not null)
            {
                _traceFlagChangesFilterMgr!.UpdateData(traceFlagChanges);
            }
        });
        parts.Finish();

        /* An empty grid says why (#12948), keyed on the unfiltered count. #4966: a change's time is a snapshot's capture time, so the banner
           names the earlier of the probe's answer and the earliest change shown. No history is capped, so none passes a row cap. */
        if (serverChanges is not null)
        {
            await Timed(timer, "Server Config Changes engine gap read", ShowEmptyRangeAsync(ServerConfigChangesNoDataMessage, "server_config", serverChanges.Count, startUtc, endUtc));
            await ShowEventDataStartAsync(ServerConfigChangesTruncationBanner, serverStartTask, "Server Config Changes", startUtc, serverChanges.Select(r => (DateTime?)r.ChangeTime));
        }

        if (databaseChanges is not null)
        {
            await Timed(timer, "Database Config Changes engine gap read", ShowEmptyRangeAsync(DatabaseConfigChangesNoDataMessage, "database_config", databaseChanges.Count, startUtc, endUtc));
            await ShowEventDataStartAsync(DatabaseConfigChangesTruncationBanner, databaseStartTask, "Database Config Changes", startUtc, databaseChanges.Select(r => (DateTime?)r.ChangeTime));
        }

        if (traceFlagChanges is not null)
        {
            await Timed(timer, "Trace Flag Changes engine gap read", ShowEmptyRangeAsync(TraceFlagChangesNoDataMessage, "trace_flags", traceFlagChanges.Count, startUtc, endUtc));
            await ShowEventDataStartAsync(TraceFlagChangesTruncationBanner, traceFlagStartTask, "Trace Flag Changes", startUtc, traceFlagChanges.Select(r => (DateTime?)r.ChangeTime));
        }
    }
}
