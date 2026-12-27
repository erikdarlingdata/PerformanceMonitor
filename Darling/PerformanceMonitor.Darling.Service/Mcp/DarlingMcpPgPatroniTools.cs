/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The MCP read of a self-hosted server's Patroni cluster (#12875): the newest snapshot at or before <c>as_of</c> and the timeline history.</summary>
[McpServerToolType]
public sealed class DarlingMcpPgPatroniTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_patroni"), Description("Gets the Patroni cluster state of a self-hosted PostgreSQL server now, or at as_of: leader, members with role, state, timeline and lag, whether failover is paused, and the timeline history (promotions, newest first). stale is true when the snapshot is over 5 minutes older than that time, and last_error says why the newest read failed. A server with no Patroni address is not_collected. An address that is not Patroni, or belongs to another cluster, is a precondition. Aurora and RDS are not_collected. <<GUIDE>> Reads what Patroni's REST API reported, not a time window: the newest stored cluster snapshot at or before as_of (scope, patroni_version, paused, collected_at) with one entry per member in members (name, role, state, timeline, lag_bytes, receive_lag_bytes, replay_lag_bytes; null means Patroni did not know it, not zero). leader is the member whose role is leader, standby_leader or promoted, or null when none has it. promotions is the stored timeline history, highest timeline first: timeline, lsn, reason, event_time (UTC) and new_leader. promotions_truncated is true when older ones exist past limit. With as_of, promotions, last_error and history_error also end there. The cluster is read every minute and the history every 5 minutes. When the newest run did not succeed, last_error carries its text, which names an address by its place in the list (address 1) and never by host. history_error is the same for the newest history run, and while it is set promotions can be missing or old. last_error_read_failed or history_error_read_failed true means that run could not be read, so a null error there is not known to be none. promotions_read_failed true means the stored history could not be read, so an empty promotions is not known to be none. An older snapshot then still answers, with stale true once it is over 5 minutes older than as_of, or than now without one. With no snapshot, a run that did not answer is unavailable and a setup fault is a precondition.")]
    public static async Task<string> GetPgPatroni(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Maximum timeline history rows. Default 20, at most 200.")] int limit = 20,
        [Description("Read the cluster as it was at this time (ISO 8601, UTC). Omit for now.")] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        void LogUnreadRun(Exception ex) =>
            logger?.LogWarning(ex, "The newest Patroni run could not be read, so {Tool} answers without its error.", "get_pg_patroni");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        if (limit is < 1 or > 200)
        {
            return McpHelpers.Refusal("limit", $"limit '{limit}' is outside 1 to 200.");
        }

        var asOfError = McpHelpers.ResolveAsOf(as_of, out var windowEnd);
        if (asOfError != null) return asOfError;
        DateTime? endUtc = string.IsNullOrWhiteSpace(as_of) ? null : windowEnd;

        try
        {
            var gate = await DarlingEngineCapability.NotCollectedStatusAsync(
                postgres, resolved.ServerId, resolved.DisplayName, "pg_patroni_cluster", cancellationToken);

            if (gate is not null)
            {
                return gate;
            }

            if (!await DarlingPgPatroniReader.HasAddressAsync(postgres, resolved.ServerId, cancellationToken))
            {
                return McpHelpers.Status(
                    "not_collected",
                    $"No Patroni address is set for {resolved.DisplayName}. If it runs under Patroni, set patroni_urls with edit_server, "
                    + "or \"Patroni addresses\" in the server's settings.");
            }

            var snapshot = await DarlingPgPatroniReader.GetSnapshotAsync(postgres, resolved.ServerId, endUtc, cancellationToken);
            var (runRead, run) = await DarlingPgPatroniReader.NewestRunOrUnreadAsync(
                postgres, resolved.ServerId, DarlingPgPatroniReader.ClusterCollector, endUtc, LogUnreadRun, cancellationToken);
            var lastError = run?.Failure;

            if (snapshot is null)
            {
                if (!runRead)
                {
                    return McpHelpers.Status(
                        "unavailable",
                        $"No Patroni snapshot of {resolved.DisplayName} is stored, and the collector's state could not be read, so the reason is not known.");
                }

                if (run is null && endUtc is not null)
                {
                    return McpHelpers.Status(
                        "unavailable",
                        $"No Patroni snapshot of {resolved.DisplayName} is stored at or before {McpHelpers.FormatUtcInstant(windowEnd)}.");
                }

                if (run is null)
                {
                    return McpHelpers.Status(
                        "unavailable",
                        $"The Patroni addresses of {resolved.DisplayName} are set and nothing is collected yet.");
                }

                if (run.Value.Status == "PERMISSIONS")
                {
                    return McpHelpers.Status(CollectorRuntimePrecondition.StatusWord, lastError ?? "Patroni's address needs setup.");
                }

                return McpHelpers.Status(
                    "unavailable",
                    lastError ?? $"No Patroni snapshot is stored for {resolved.DisplayName} yet.");
            }

            var (historyRead, history) = await DarlingPgPatroniReader.HistoryOrUnreadAsync(
                postgres, resolved.ServerId, limit + 1, endUtc,
                ex => logger?.LogWarning(ex, "The Patroni promotion history could not be read, so {Tool} answers without it.", "get_pg_patroni"), cancellationToken);
            var (promotions, promotionsTruncated) = McpHelpers.BoundPage(history, limit);
            var (historyRunRead, historyRun) = await DarlingPgPatroniReader.NewestRunOrUnreadAsync(
                postgres, resolved.ServerId, DarlingPgPatroniReader.HistoryCollector, endUtc, LogUnreadRun, cancellationToken);
            var leader = snapshot.Members.FirstOrDefault(m => m.Role is "leader" or "standby_leader" or "promoted");

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                scope = snapshot.Scope,
                patroni_version = snapshot.PatroniVersion,
                leader = leader.Name,
                paused = snapshot.Paused,
                collected_at = McpHelpers.FormatUtcInstant(snapshot.CollectionTimeUtc),
                stale = windowEnd - snapshot.CollectionTimeUtc > DarlingPgPatroniReader.StaleAfter,
                last_error = lastError,
                last_error_read_failed = !runRead,
                history_error = historyRun?.Failure,
                history_error_read_failed = !historyRunRead,
                members = snapshot.Members.Select(m => new
                {
                    name = m.Name,
                    role = m.Role,
                    state = m.State,
                    timeline = m.Timeline,
                    lag_bytes = m.LagBytes,
                    receive_lag_bytes = m.ReceiveLagBytes,
                    replay_lag_bytes = m.ReplayLagBytes,
                }),
                promotions = promotions.Select(h => new
                {
                    timeline = h.Timeline,
                    lsn = h.Lsn,
                    reason = h.Reason,
                    event_time = h.EventTimeUtc is { } at ? McpHelpers.FormatUtcInstant(at) : null,
                    new_leader = h.NewLeader,
                }),
                promotions_truncated = promotionsTruncated,
                promotions_read_failed = !historyRead,
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_patroni", ex);
        }
    }
}
