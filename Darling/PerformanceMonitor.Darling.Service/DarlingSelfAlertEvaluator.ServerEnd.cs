/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitor.Darling.Service;

internal sealed partial class DarlingSelfAlertEvaluator
{
    /// <summary>The alerts about one server whose state <see cref="Forget"/> drops.</summary>
    private static readonly string[] s_endedWithServer =
    {
        "Collection Stopped", ServerUnreachableMetric, CaptureDownMetric, AgentDownMetric, AgentAlertSetupMetric,
        BackupOverdueMetric, LogBackupOverdueMetric, CheckDbOverdueMetric, IdentityCapacityMetric,
    };

    /// <summary>
    /// Closes the alerts about a server that left monitoring. The history says which are open and reached somebody, because
    /// <see cref="Forget"/> has dropped the state by then. An alert sent after <paramref name="leftAtUtc"/> belongs to a server that was
    /// added again, and stays open. While its alerts are off the close only goes to the history. <paramref name="onlyMetric"/> limits it to
    /// one alert.
    /// </summary>
    internal async Task EndServerAsync(int serverId, string serverName, DateTime leftAtUtc, CancellationToken cancellationToken, string? onlyMetric = null)
    {
        var key = Key(serverId);
        foreach (var metric in onlyMetric is null ? s_endedWithServer : [onlyMetric])
        {
            var titles = StateAlertResolutionTitles[metric];
            try
            {
                var standing = await _historyStore.GetReachedStandingAsync(key, metric, titles, _utcNow());
                if (standing.NewestOpen() is not { } open || open.FireAtUtc > leftAtUtc)
                {
                    continue;
                }

                var recordOnly = !_settings.AlertsEnabled || (metric == ServerUnreachableMetric && !_notifyConnectionChanges());
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, metric, titles[0],
                    $"{serverName}: this server is no longer monitored, so its open alert is closed")
                {
                    ServerRemoved = true,
                    ReachedNobody = recordOnly,
                    EndedLongAgo = recordOnly,
                }, cancellationToken);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                _logger?.LogError(ex, "Could not close the open {Metric} alert of {Server}, which left monitoring", metric, serverName);
            }
        }
    }
}
