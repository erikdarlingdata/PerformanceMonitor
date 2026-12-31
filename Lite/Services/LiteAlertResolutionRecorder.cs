/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The history row Lite writes when the shared engine reports an alert cleared (#6010). Darling writes the same row from
/// the same builder: the resolution title as the metric, <c>none</c> as the channel (not an undelivered alert), and a
/// <c>Resolves</c> member naming the firing metric, which the investigation sweep reads to journal <c>resolved</c>.
/// </summary>
internal static class LiteAlertResolutionRecorder
{
    public static Task RecordAsync(IAlertHistoryStore history, AlertResolution resolution) =>
        history.RecordAlertAsync(AlertResolutionRecords.BuildResolutionRecord(resolution));

    /// <summary>
    /// The engine's resolution callback: write the history row and the log line, then run <paramref name="showToast"/>, except for
    /// an incident whose alert reached nobody. A failed write never costs the toast. Clears that go out together show one toast,
    /// after the last row: the tray holds one balloon, so a second toast would replace the first at once.
    /// </summary>
    public static Func<AlertResolution, CancellationToken, Task> Callback(
        IAlertHistoryStore history, Func<AlertResolution, CancellationToken, Task> showToast) =>
        async (resolution, cancellationToken) =>
        {
            try
            {
                await RecordAsync(history, resolution);
            }
            catch (Exception ex)
            {
                AppLogger.Error("Alerts", $"Could not record the '{resolution.Title}' resolution row: {ex.Message}", ex);
            }

            AppLogger.Info("Alerts", AlertFiringLog.Resolved(
                resolution.ServerName, resolution.MetricName, resolution.Message));
            if (resolution.ReachedNobody)
            {
                return;
            }

            if (resolution.SentTogether is not { } together)
            {
                await showToast(resolution, cancellationToken);
            }
            else if ((together[^1].MetricName, together[^1].Subject) == (resolution.MetricName, resolution.Subject))
            {
                await showToast(Summarize(resolution, together), cancellationToken);
            }
        };

    private const int SummaryLines = 5;

    private static AlertResolution Summarize(AlertResolution last, IReadOnlyList<AlertResolution> together)
    {
        var serverPrefix = $"{last.ServerName}: ";
        var lines = together.Take(SummaryLines).Select(r => string.Create(CultureInfo.InvariantCulture,
            $"{(r.Message.StartsWith(serverPrefix, StringComparison.Ordinal) ? r.Message[serverPrefix.Length..] : r.Message)} (ended {r.EndedUtc:yyyy-MM-dd HH:mm} UTC)"))
            .ToList();
        if (together.Count > SummaryLines)
        {
            lines.Add($"and {together.Count - SummaryLines} more");
        }

        return new AlertResolution(
            last.ServerKey, last.ServerName, last.MetricName,
            $"{together.Count} alerts cleared on {last.ServerName}", string.Join("\n", lines));
    }
}
