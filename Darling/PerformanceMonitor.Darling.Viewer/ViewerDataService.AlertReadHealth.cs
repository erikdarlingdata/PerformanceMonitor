/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The alert read counts live in the service's memory, so the viewer asks for them with the <c>fetch_alert_read_health</c>
/// command (#12805). Enqueue is a config write, so a read-only seat throws <see cref="ViewerReadOnlyException"/>.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command type, which must match the service executor's case.</summary>
    public const string CommandFetchAlertReadHealth = "fetch_alert_read_health";

    internal const string AlertReadsNeedEditText = "Alerting reads need an account that can edit.";
    internal const string AlertReadsTimedOutText = "The service did not answer in time.";
    internal const string AlertReadsOlderServiceText = "This service version does not report alerting reads.";
    internal const string AlertReadsFailedText = "The alerting reads could not be read.";

    /// <summary>Asks the service for one server's counts, then deletes the command row.</summary>
    internal async Task<AlertReadHealthAnswer> RequestAlertReadHealthAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(CommandFetchAlertReadHealth, serverId, argsJson: null, RequestedBy(), cancellationToken);
        var result = await PollCommandResultAsync(commandId, DefaultCommandTimeout, cancellationToken);
        if (result is not null)
        {
            try
            {
                await DeleteCommandAsync(commandId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The service-side reaper removes the row; cleanup never hides the answer. */
            }
        }

        return ParseAlertReadHealthResult(result);
    }

    /// <summary>Maps a polled result to the counts, or to the sentence the panel shows instead (pure).</summary>
    internal static AlertReadHealthAnswer ParseAlertReadHealthResult(CommandResult? result)
    {
        if (result is null)
        {
            return new AlertReadHealthAnswer(null, AlertReadsTimedOutText);
        }

        if (result.Status != StatusSucceeded)
        {
            var older = result.ResultStatus == "unknown command_type"
                || ReadStringField(result.ResultJson, "error") == "unknown command_type";
            return new AlertReadHealthAnswer(null, older ? AlertReadsOlderServiceText : AlertReadsFailedText);
        }

        try
        {
            using var document = JsonDocument.Parse(result.ResultJson ?? "");
            var root = document.RootElement;
            long Count(string name) => root.GetProperty(name).GetInt64();
            long? Ms(string name) => root.GetProperty(name) is { ValueKind: JsonValueKind.Number } n ? n.GetInt64() : null;
            string? Text(string name) => root.GetProperty(name).GetString();
            DateTime? Instant(string name) => Text(name) is { } text
                ? DateTime.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal)
                : null;

            return new AlertReadHealthAnswer(new AlertingReadsFigures(
                Count("server_read_failures"), Count("server_alert_passes"), Count("instance_read_failures"),
                Text("last_failure_read"), Ms("last_failure_elapsed_ms"), Instant("last_failure_at"),
                Count("fleet_read_failures"), Text("fleet_last_failure_read"), Ms("fleet_last_failure_elapsed_ms"), Instant("fleet_last_failure_at"),
                Text("instance_last_failure_read"), Ms("instance_last_failure_elapsed_ms"), Instant("instance_last_failure_at"),
                Count("retried_reads"), Count("instance_retried_reads"), Instant("counting_since")!.Value), null);
        }
        catch (Exception ex) when (ex is JsonException or System.Collections.Generic.KeyNotFoundException or InvalidOperationException or FormatException)
        {
            return new AlertReadHealthAnswer(null, AlertReadsFailedText);
        }
    }
}

/// <summary>The counts, or the sentence shown in their place.</summary>
internal sealed record AlertReadHealthAnswer(AlertingReadsFigures? Figures, string? Message);
