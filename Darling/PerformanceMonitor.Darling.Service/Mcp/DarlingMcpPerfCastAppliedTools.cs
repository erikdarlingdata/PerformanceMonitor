/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10536: <c>record_perfcast_applied_change</c>, the user's statement "I applied this change at T" on one server. Nothing is inferred: the
/// row is what the call says. The hourly applied-change pass chooses its control set once and measures the change's effect in mean cores
/// used against it, and <c>get_change_watches</c> lists it.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPerfCastAppliedTools
{
    /// <summary>The consumer kinds a record may name: a query (by query hash), a procedure (by database.schema.name) or none.</summary>
    internal static readonly string[] ConsumerKinds = ["query", "procedure", "none"];

    /// <summary>The consumer kind of a change that names no consumer.</summary>
    internal const string KindNone = "none";

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "record_perfcast_applied_change"), Description(
        "Records that one change was applied on one server at a stated time, so PerfCast measures its effect: the server's mean cores used over the week after it, " +
        "against the week before, beside a control set of the store's other servers of the same engine and Azure SQL Database flag. Changes shared configuration. Returns the record." +
        "<<GUIDE>>" +
        "The record is the caller's statement, nothing is inferred. change_class is one of index, plan_force, query_change (a rewrite or a hint), config or other. " +
        "consumer_kind is query, procedure or none, and consumer_key is the key get_headroom_projection's ceilings section shows (a query hash, or database.schema.name for a procedure): " +
        "required unless the kind is none, and refused when it is none. applied_at is ISO-8601 UTC, not after now and at most 7 days before now, so the week after it is still open. " +
        "A note is one line of at most 500 characters with no control characters. " +
        "Recording the same change again (same server, class, consumer and applied_at) writes no second row and answers the first record's id, state and note (a different note is not stored, and the message says so), so a retry after a timeout is safe. " +
        "A new record falling inside a measured change's windows, on its server or on one of its controls, is counted: the next hourly pass returns that change to measuring and measures it again. " +
        "The service's hourly pass then chooses the control set once, from data before applied_at, and never changes it except to drop a member. get_change_watches lists the record under applied_changes " +
        "with its state: recorded (no control set yet), measuring (the after week is not complete, and no effect number is shown), measured (the effect in cores, its percent and an 80% band) " +
        "or unmeasured (with one reason, never a number). The effect never changes get_headroom_projection. " +
        "Writes only config.perfcast_applied_changes, one row. Answer: {status:\"recorded\"|\"unchanged\", applied_change}. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> RecordPerfCastAppliedChange(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The kind of change: index, plan_force, query_change, config or other.")] string change_class,
        [Description("What the change was aimed at: query, procedure or none.")] string consumer_kind,
        [Description("When the change was applied, ISO-8601 UTC (e.g. 2026-12-07T14:30:00Z). Not after now, at most 7 days before now.")] string applied_at,
        [Description("The consumer's key as the ceilings section shows it: a query hash, or database.schema.name for a procedure. Required unless consumer_kind is none.")] string? consumer_key = null,
        [Description("Optional: one line about the change, at most 500 characters.")] string? note = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        RecordAsync(postgres, server_name, change_class, consumer_kind, consumer_key, applied_at, note, DateTime.UtcNow, logger, cancellationToken);

    internal static async Task<string> RecordAsync(
        NpgsqlDataSource postgres, string server_name, string change_class, string consumer_kind, string? consumer_key, string applied_at, string? note,
        DateTime now, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var changeClass = change_class?.Trim() ?? "";
            if (!AppliedChangeRules.Classes.Contains(changeClass, StringComparer.Ordinal))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"change_class '{changeClass}' is not one of {string.Join(", ", AppliedChangeRules.Classes)}. Nothing was recorded.");
            }

            var kind = consumer_kind?.Trim() ?? "";
            if (!ConsumerKinds.Contains(kind, StringComparer.Ordinal))
            {
                return DarlingMcpAlertTools.Outcome("invalid", $"consumer_kind '{kind}' is not one of {string.Join(", ", ConsumerKinds)}. Nothing was recorded.");
            }

            var key = string.IsNullOrWhiteSpace(consumer_key) ? null : consumer_key.Trim();
            if (kind == KindNone && key is not null)
            {
                return DarlingMcpAlertTools.Outcome("invalid", "consumer_key is given but consumer_kind is none. Name the kind (query or procedure), or leave the key out. Nothing was recorded.");
            }

            if (kind != KindNone && key is null)
            {
                return DarlingMcpAlertTools.Outcome("invalid", $"consumer_key is required when consumer_kind is {kind}: the key the ceilings section shows. Nothing was recorded.");
            }

            if (key is not null && (key.Length > PerfCastAppliedChangeStore.MaxConsumerKeyLength || key.Any(char.IsControl)))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"consumer_key is at most {PerfCastAppliedChangeStore.MaxConsumerKeyLength} characters, with no control characters. Nothing was recorded.");
            }

            var nowUtc = PerfCastAppliedChangeStore.Utc(now);
            if (!TryParseUtc(applied_at, out var appliedAt))
            {
                return DarlingMcpAlertTools.Outcome("invalid", $"applied_at '{applied_at}' is not an ISO-8601 time (e.g. 2026-12-07T14:30:00Z). Nothing was recorded.");
            }

            if (appliedAt > nowUtc)
            {
                return DarlingMcpAlertTools.Outcome("invalid", "applied_at is after now. Record a change once it is applied. Nothing was recorded.");
            }

            if (appliedAt < nowUtc.AddDays(-AppliedChangeRules.BackdateDays))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"applied_at is more than {AppliedChangeRules.BackdateDays} days before now, so the week after it could already be closed. Nothing was recorded.");
            }

            var text = string.IsNullOrWhiteSpace(note) ? null : note.Trim();
            if (text is not null && (text.Length > PerfCastAppliedChangeStore.MaxNoteLength || text.Any(char.IsControl)))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"note is one line of at most {PerfCastAppliedChangeStore.MaxNoteLength} characters, with no control characters. Nothing was recorded.");
            }

            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            var by = DarlingMcpServerActionTools.ActorOf();
            var (row, inserted) = await PerfCastAppliedChangeStore.RecordAsync(
                postgres, resolved.ServerId, changeClass, kind, key, appliedAt, nowUtc, by, text, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (inserted)
            {
                logger?.LogInformation("MCP write record_perfcast_applied_change by {Identity}: {Server} {Class} {Kind}", ReadCaller.WriteIdentity(), resolved.DisplayName, changeClass, kind);
            }

            return JsonSerializer.Serialize(new
            {
                status = inserted ? "recorded" : "unchanged",
                server = resolved.DisplayName,
                applied_change = new
                {
                    applied_change_id = row.AppliedChangeId,
                    change_class = row.ChangeClass,
                    consumer_kind = row.ConsumerKind,
                    consumer_key = row.ConsumerKey,
                    applied_at = row.AppliedAt.ToString("o", CultureInfo.InvariantCulture),
                    recorded_at = row.RecordedAt.ToString("o", CultureInfo.InvariantCulture),
                    recorded_by = row.RecordedBy,
                    note = row.Note,
                    state = row.State,
                },
                message = inserted
                    ? "Recorded. The hourly pass chooses its control set and measures it once the week after applied_at is complete. get_change_watches lists it under applied_changes."
                    : "This change was already recorded: the first record is answered as it stands, and no second row was written." +
                      (string.Equals(text, row.Note, StringComparison.Ordinal) ? "" : " The note given here was not stored: the first record's note is kept."),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("record_perfcast_applied_change", ex);
        }
    }

    /// <summary>The ISO-8601 shapes <c>as_of</c> takes (<see cref="McpHelpers.ResolveAsOf"/>), so a date never reads two ways on two hosts.</summary>
    private static readonly string[] AppliedAtFormats = ["yyyy-MM-dd", "yyyy-MM-ddTHH:mmK", "yyyy-MM-ddTHH:mm:ssK", "yyyy-MM-ddTHH:mm:ss.FFFFFFFK"];

    /// <summary>An ISO-8601 time as UTC. A time with no offset is taken as UTC. A future time parses here and is refused by the caller.</summary>
    internal static bool TryParseUtc(string? value, out DateTime utc)
    {
        utc = default;
        if (string.IsNullOrWhiteSpace(value)
            || !DateTime.TryParseExact(value.Trim(), AppliedAtFormats, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var parsed))
        {
            return false;
        }

        utc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
        return true;
    }
}
