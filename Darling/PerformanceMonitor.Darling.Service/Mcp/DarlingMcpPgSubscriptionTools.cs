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
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12101: <c>get_pg_subscriptions</c>, the subscriber half of what <c>get_pg_replication_slots</c> and <c>get_pg_replication_stats</c>
/// show from the publisher, through <see cref="DarlingPgSubscriptionReader"/>. No subscriptions answers <c>empty</c>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgSubscriptionTools
{
    /// <summary>The most subscriptions one call lists.</summary>
    internal const int MaxListed = 200;

    private const string CollectorTable = "pg_subscription_stats";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_subscriptions"), Description(
        "State of each logical replication subscription: streaming, no_worker or disabled, lag in seconds, and the apply and sync errors in the window. <<GUIDE>> " +
        "The subscriber side of logical replication, from the pg_subscription_stats collector (every 5 minutes). state is streaming (an apply worker is running), no_worker (enabled, nothing applying, the case that makes the publisher's slot retain WAL) or disabled (turned off, often by disable_on_error or by hand). " +
        "lag_seconds is the time since the publisher last reported an end position, taken on the server's own clock: a healthy idle subscription stays near zero because keepalives keep it fresh, so a large value with a running worker means the connection is stalled. " +
        "apply_errors_in_window and sync_errors_in_window are the growth of the server's error counters between the window's first capture and its newest, and a counter reset counts the activity since the reset. A one-capture window counts 0. " +
        "Both are null with an error_counts_note on PostgreSQL 14 and older, which has no pg_stat_subscription_stats. sync_seq_errors_in_window is the same growth for the sequence synchronization worker, which PostgreSQL 19 added, and sync_errors_in_window is the table copy errors: sync_seq_errors_in_window is null below 19, never zero, and a null there is not a clean sequence sync. sync_workers is the table-sync workers running now, nonzero while a table is first copied. " +
        "The publisher's connection string is never read. A server with no subscriptions answers empty: that is the true answer there, not a missing collector. Status words: empty (no subscription on the server), unavailable (no capture in the window), precondition (the collector's latest run was refused or denied), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgSubscriptions(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 24). Error counts are summed over this window.")] int hours_back = 24,
        [Description("Limit to one subscription by name. Omit for all.")] string? subscription_name = null,
        [Description("Maximum subscriptions to list, stalled ones (no apply worker, or errors in the window) first. Default and most 200.")] int limit = MaxListed,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var stored = await DarlingPgSubscriptionReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, subscription_name, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "apply_errors_in_window and sync_errors_in_window cover only effective_start onward.",
                emptyAnswer: stored.Count == 0, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));

            if (stored.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (unmet is not null) return unmet;

                var which = string.IsNullOrEmpty(subscription_name) ? "" : $" named '{subscription_name}'";
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status(
                        "empty",
                        notice.QuietUnlessCut(
                            factual: $"No logical replication subscription{which} is stored for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". A server that is only a publisher, or has no logical replication, has none, and that is the expected answer there."),
                        notice.AsHints()), notice),
                    cancellationToken, start);
            }

            /* The subscriptions PG_SUBSCRIPTION_STALLED counts come first, as the Viewer's grid lists them, so a streaming subscription with rising errors outranks a healthy disabled one. */
            var ranked = stored
                .OrderByDescending(r => PgTargetSubscriptionStalledFinding.Decide([r]) is not null)
                .ThenByDescending(r => r.State == DarlingPgSubscriptionReader.StateNoWorker ? 2 : r.State == DarlingPgSubscriptionReader.StateDisabled ? 1 : 0)
                .ThenByDescending(r => r.ApplyErrorsInWindow ?? 0)
                .ThenByDescending(r => r.LagSeconds ?? -1)
                .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
                .ThenBy(r => r.SubscriptionName, StringComparer.Ordinal)
                .ToList();
            var listed = ranked.Take(limit).ToList();
            var errorsKnown = stored.Any(r => r.ApplyErrorsInWindow is not null);

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                summary = new
                {
                    subscriptions = stored.Count,
                    streaming = stored.Count(r => r.State == DarlingPgSubscriptionReader.StateStreaming),
                    no_worker = stored.Count(r => r.State == DarlingPgSubscriptionReader.StateNoWorker),
                    disabled = stored.Count(r => r.State == DarlingPgSubscriptionReader.StateDisabled),
                    apply_errors_in_window = errorsKnown ? stored.Sum(r => r.ApplyErrorsInWindow ?? 0) : (long?)null,
                },
                subscriptions_returned = listed.Count,
                truncated = listed.Count < ranked.Count,
                subscriptions = listed.Select(r => new
                {
                    subscription = r.SubscriptionName,
                    database = r.DatabaseName,
                    state = r.State,
                    enabled = r.Enabled,
                    apply_pid = r.ApplyPid,
                    sync_workers = r.SyncWorkerCount,
                    lag_seconds = r.LagSeconds is double l ? Math.Round(l, 3) : (double?)null,
                    latest_end_time = Format(r.LatestEndTime),
                    last_msg_receipt_time = Format(r.LastMsgReceiptTime),
                    received_lsn = r.ReceivedLsn,
                    latest_end_lsn = r.LatestEndLsn,
                    apply_errors_in_window = r.ApplyErrorsInWindow,
                    sync_errors_in_window = r.SyncErrorsInWindow,
                    sync_seq_errors_in_window = r.SyncSeqErrorsInWindow,
                    error_counts_note = r.ApplyErrorsInWindow is null ? "Error counts need PostgreSQL 15 (pg_stat_subscription_stats)." : null,
                    stats_reset = Format(r.StatsReset),
                    samples = r.Samples,
                    captured_at = Format(r.CapturedAt),
                }),
                note = "Times are UTC. no_worker is an enabled subscription with no running apply worker: the publisher's slot for it keeps retaining WAL until the subscription applies again or is dropped. " +
                       "Error counts are the server's cumulative counters differenced over the window, so a window with one capture counts 0.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_subscriptions", ex);
        }
    }
}
