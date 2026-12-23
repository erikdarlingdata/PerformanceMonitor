/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Daily Health Report is built in the service, so the viewer asks for a preview with the
/// <c>fetch_daily_health_report</c> command (#12805). The answer is the <c>get_daily_health_report</c> JSON.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command type, which must match the service executor's case.</summary>
    public const string CommandFetchDailyHealthReport = "fetch_daily_health_report";

    internal const string DailyReportBuildingText = "Building the preview...";
    internal const string DailyReportEmptyText = "The preview came back empty.";
    internal const string DailyReportNeedsEditText = "The preview needs an account that can edit.";
    internal const string DailyReportTimedOutText = "The service did not answer in time.";
    internal const string DailyReportOlderServiceText = "The service must be updated to preview the report.";
    internal const string DailyReportFailedPrefix = "Could not build the preview: ";

    private static readonly JsonSerializerOptions DailyReportIndented = new() { WriteIndented = true };

    /// <summary>Asks the service to build the report, then deletes the command row. Nothing is sent.</summary>
    internal async Task<DailyReportPreview> RequestDailyHealthReportAsync(CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(CommandFetchDailyHealthReport, targetServerId: null, argsJson: null, RequestedBy(), cancellationToken);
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

        return ParseDailyHealthReportResult(result);
    }

    /// <summary>Maps a polled result to the subject and text, or to one sentence (pure), as admin-daily-report.js does.</summary>
    internal static DailyReportPreview ParseDailyHealthReportResult(CommandResult? result)
    {
        static DailyReportPreview Only(string message) => new(message, null, null);

        if (result is null)
        {
            return Only(DailyReportTimedOutText);
        }

        if (result.Status != StatusSucceeded)
        {
            var older = result.ResultStatus == "unknown command_type"
                || ReadStringField(result.ResultJson, "error") == "unknown command_type";
            return Only(older ? DailyReportOlderServiceText
                : DailyReportFailedPrefix + (ReadStringField(result.ResultJson, "error") ?? result.ResultStatus));
        }

        try
        {
            using var document = JsonDocument.Parse(result.ResultJson ?? "");
            var root = document.RootElement;
            string? Text(string name) =>
                root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

            /* A status envelope (nothing yet, refused, failed) carries its own sentence. */
            if (Text("status_fault") is not null)
            {
                return Only(Text("message") is { Length: > 0 } said ? said : DailyReportEmptyText);
            }

            var subject = Text("subject");
            var text = Text("text");
            return new DailyReportPreview(null, subject,
                subject is null && text is null ? JsonSerializer.Serialize(root, DailyReportIndented) : text);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            return Only(DailyReportFailedPrefix + ex.Message);
        }
    }
}

/// <summary>The preview's subject and text, or the sentence shown in their place.</summary>
internal sealed record DailyReportPreview(string? Message, string? Subject, string? Text);
