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
        "remove_perfcast_applied_change removes a record made by mistake. Writes only config.perfcast_applied_changes, one row. Answer: {status:\"recorded\"|\"unchanged\", applied_change}. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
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
            if (text is not null && !IsOneLine(text))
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

    /// <summary>The note rule, which a remove's reason shares: one line of at most <see cref="PerfCastAppliedChangeStore.MaxNoteLength"/>
    /// characters with no control characters. The Unicode line and paragraph separators (U+2028, U+2029) and the bidi controls (the
    /// embeddings and overrides U+202A to U+202E, the isolates U+2066 to U+2069 and the marks U+061C, U+200E and U+200F) count as control
    /// characters here, so a value written to the service log can neither break the line in a viewer nor show the line reversed. Every
    /// other format character is accepted (#11179): the zero-width joiner and non-joiner (U+200D, U+200C) that Persian text and emoji
    /// sequences need, the soft hyphen (U+00AD) and U+FEFF.</summary>
    internal static bool IsOneLine(string text) => text.Length <= PerfCastAppliedChangeStore.MaxNoteLength && !text.Any(static c =>
        char.IsControl(c) || c is '\u2028' or '\u2029' or '\u061C' or '\u200E' or '\u200F' or (>= '\u202A' and <= '\u202E') or (>= '\u2066' and <= '\u2069'));

    /// <summary>How many reopened ids a remove's answer lists. <c>reopened</c> counts them all.</summary>
    internal const int ReopenedIdsListed = 20;

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "remove_perfcast_applied_change"), Description(
        "Removes one applied-change record from one server, for a change recorded by mistake, and returns to measuring every other record whose measurement it may have changed. " +
        "Changes shared configuration. Returns the removed record." +
        "<<GUIDE>>" +
        "applied_change_id is the id get_change_watches lists under applied_changes. A record of any state can be removed. An id that is not on server_name removes nothing and answers unchanged. " +
        "reason is required: one line of at most 500 characters with no control characters, written to the service log beside the removed record. " +
        "In the same transaction, a record that was measured, or unmeasured at measurement for an overlapping change or too few controls, returns to measuring when the removed record " +
        "was on its server or one of its controls inside its windows. The next hourly pass measures it again against the control set it chose at start. " +
        "A control left out at start for the removed record stays out: a set is chosen once and never gains a member. A record unmeasured at start is never reopened. " +
        "A record whose week before began more than 396 days ago, or longer ago than server_properties' retention when that is shorter, keeps its answer: the pass reads the hourly CPU rollup (396 days) and each hour's CPU count from server_properties. " +
        "The removed record goes from the class counts at once. Recording the same change again writes a new row with a new id. Nothing changes get_headroom_projection. " +
        "Deletes one config.perfcast_applied_changes row and updates only state and measured_at on the reopened rows. " +
        "Answer: {status:\"removed\"|\"unchanged\", server, removed_by, reason, applied_change, reopened, reopened_ids (at most 20), message}. " +
        "Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> RemovePerfCastAppliedChange(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The record's id, as get_change_watches lists it under applied_changes.")] long applied_change_id,
        [Description("Why the record is removed: one line, at most 500 characters.")] string reason,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        RemoveAsync(postgres, server_name, applied_change_id, reason, logger, cancellationToken);

    internal static async Task<string> RemoveAsync(
        NpgsqlDataSource postgres, string server_name, long applied_change_id, string? reason, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            if (applied_change_id <= 0)
            {
                return DarlingMcpAlertTools.Outcome("invalid", "applied_change_id is the id get_change_watches lists under applied_changes, a number above 0. Nothing was removed.");
            }

            var why = string.IsNullOrWhiteSpace(reason) ? null : reason.Trim();
            if (why is null || !IsOneLine(why))
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"reason is required: one line of at most {PerfCastAppliedChangeStore.MaxNoteLength} characters, with no control characters. Nothing was removed.");
            }

            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            var (row, reopened) = await PerfCastAppliedChangeStore.RemoveAsync(
                postgres, resolved.ServerId, applied_change_id, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (row is null)
            {
                return DarlingMcpAlertTools.Outcome("unchanged",
                    $"No applied change {applied_change_id.ToString(CultureInfo.InvariantCulture)} is recorded on {resolved.DisplayName}. Nothing was removed: get_change_watches lists the server's ids.");
            }

            logger?.LogInformation(
                "MCP write remove_perfcast_applied_change by {Identity}: {Server} {Id} {Class} {Kind} {Key} applied {AppliedAt} recorded {RecordedAt} by {RecordedBy} state {State} measured {MeasuredAt} note {Note} reopened {Count}: {Reason}",
                ReadCaller.WriteIdentity(), resolved.DisplayName, row.AppliedChangeId, row.ChangeClass, row.ConsumerKind, row.ConsumerKey,
                row.AppliedAt.ToString("o", CultureInfo.InvariantCulture), row.RecordedAt.ToString("o", CultureInfo.InvariantCulture), row.RecordedBy,
                row.State, row.MeasuredAt?.ToString("o", CultureInfo.InvariantCulture), row.Note, reopened.Count, why);

            return JsonSerializer.Serialize(new
            {
                status = "removed",
                server = resolved.DisplayName,
                removed_by = DarlingMcpServerActionTools.ActorOf(),
                reason = why,
                applied_change = DarlingMcpAppliedChangesSection.Entry(row),
                reopened = reopened.Count,
                reopened_ids = reopened.Take(ReopenedIdsListed).ToArray(),
                message = RemoveMessage(reopened.Count),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("remove_perfcast_applied_change", ex);
        }
    }

    /// <summary>The remove's message: what was reopened, the accepted limit (a control left out at start for the removed record stays out),
    /// that the projection is unchanged, and that recording the same change again writes a new row.</summary>
    internal static string RemoveMessage(int reopened) =>
        "Removed." +
        (reopened == 0
            ? " No other record was reopened."
            : $" {reopened.ToString(CultureInfo.InvariantCulture)} other record{(reopened == 1 ? " was" : "s were")} returned to measuring, and the next hourly pass measures " +
              (reopened == 1 ? "it" : "them") + " again with this record gone.") +
        " A control a record's start left out for this record stays out of that record's set, since a set never gains a member." +
        " get_headroom_projection is unchanged. Recording the same change again writes a new row with a new id.";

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
