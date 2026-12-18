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

/// <summary>
/// The MCP surface for the control-plane events of an Aurora or RDS PostgreSQL instance (#12056), paired with the
/// <c>pg_instance_events</c> collector. The twins on a SQL Server target are the service starts and the Availability Group failovers:
/// the answer to "did it restart" and "did it fail over" that no database connection can give.
///
/// <para><b>The engine question is asked first on an empty answer</b>, through the same <see cref="DarlingEngineCapability"/> the
/// collector's gate is read from, so a stock PostgreSQL target answers not_collected with the engine as the reason and never an empty
/// timeline. Next comes the collector's own stored precondition, which is where a role without <c>rds:DescribeEvents</c> is named. Only
/// then is an empty list the quiet answer.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgInstanceEventsTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_instance_events"), Description("Gets control-plane events of an Aurora or RDS PostgreSQL instance from AWS, newest first, in the window ending at as_of: failover, restart, parameter_change, maintenance, low_storage, other. Filter with event_kind. Stock PostgreSQL is not_collected, it has no control plane. An empty list is not a quiet instance when the role lacks rds:DescribeEvents: that shows as a precondition, not as empty. <<GUIDE>> Gets what the AWS control plane recorded about the instance or cluster, the events no database connection can see: a failover, a restart or reboot, a parameter group change, maintenance, low storage. Each row is one event with event_time (UTC, when AWS stamped it), source_type (db-instance or db-cluster), source_id, event_kind, categories (AWS's own category names) and message (AWS's text). event_kind is a closed vocabulary: failover, restart, parameter_change, maintenance, low_storage, other. An unknown kind is refused, not read as no events. Kinds come from AWS's categories, with the message deciding only restart, since availability also covers a start and a shutdown. total_events is the window's count under the kind filter, events_returned the limit-bounded page, truncated is observed. The collector reads AWS every 15 minutes and keeps a year. Only an Aurora or RDS target is read: a self-hosted or other stock PostgreSQL target is not_collected for good, with the engine as the reason, and nothing there can be started to change it. When the role has no rds:DescribeEvents the read answers precondition with the missing action, because nothing was read and a quiet list would be taken for a quiet instance.")]
    public static async Task<string> GetPgInstanceEvents(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("One event kind: failover, restart, parameter_change, maintenance, low_storage, other. Omit for every kind.")] string? event_kind = null,
        [Description("Maximum events to return. Default 50. The page is truncated when the window holds more; total_events is the window's count.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

        /* A closed vocabulary: a typo must not read as "no events of that kind", so it is the caller's mistake, said as one. */
        var kindFilter = string.IsNullOrWhiteSpace(event_kind) ? null : event_kind.Trim().ToLowerInvariant();
        if (kindFilter is not null && !PgInstanceEventsCollector.Kinds.Contains(kindFilter, StringComparer.Ordinal))
        {
            return McpHelpers.Refusal("event_kind",
                $"event_kind '{event_kind}' is not one this read classifies. Known kinds: " + string.Join(", ", PgInstanceEventsCollector.Kinds) + ".");
        }

        try
        {
            var windowStart = windowEnd.AddHours(-hours_back);
            /* limit + 1 so truncation is observed from the extra row, not inferred from the count reaching the cap. */
            var page = await DarlingPgInstanceEventsReader.GetEventsAsync(
                postgres, resolved.ServerId, windowStart, windowEnd, kindFilter, limit + 1, cancellationToken);

            if (page.Rows.Count == 0)
            {
                /* Capability first (a stock PostgreSQL target has no control plane), then what the collector's own last run recorded
                   (a refused DescribeEvents is stored as PERMISSIONS with the missing action), then the quiet answer. */
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_instance_events", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_instance_events", cancellationToken)
                    ?? await StockPostgresStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No control-plane event{(kindFilter is null ? string.Empty : $" of kind '{kindFilter}'")} was stored for "
                        + $"{resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. AWS recorded none, "
                        + "which is the healthy answer, or the collector has not read the window yet (get_collection_health shows its last run).",
                        (await DarlingMcpWindowNotice.ReadEventAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, "pg_instance_events", resolved.ServerName, windowStart, windowEnd, cancellationToken),
                            null, windowStart, windowEnd, "pg_instance_events", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken)).AsHints()),
                    cancellationToken, windowStart);
            }

            var truncated = page.Rows.Count > limit;
            var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows.ToList();

            /* The floor is the earlier of the coverage probe and the oldest event shown: the first run stores events from before itself. */
            var notice = await DarlingMcpWindowNotice.ReadEventAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "pg_instance_events", resolved.ServerName, windowStart, windowEnd, cancellationToken),
                rows.Min(r => r.EventTimeUtc), windowStart, windowEnd, "pg_instance_events", logger: logger, cancellationToken: cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                event_kind = kindFilter,
                events_returned = rows.Count,
                total_events = page.WindowTotal,
                truncated,
                order = "newest first",
                oldest_returned_at = McpHelpers.FormatUtcInstant(rows[^1].EventTimeUtc),
                newest_returned_at = McpHelpers.FormatUtcInstant(rows[0].EventTimeUtc),
                note = "event_time is when AWS stamped the event, not when the collector found it. event_kind comes from AWS's own "
                     + "category names, with the message deciding only restart. total_events is the window's count under the kind "
                     + "filter and events_returned is this page. A short list is not proof of a quiet instance unless the collector's "
                     + "last run succeeded: a role without rds:DescribeEvents answers precondition, not an empty list.",
                events = rows.Select(r => new
                {
                    event_time = McpHelpers.FormatUtcInstant(r.EventTimeUtc),
                    source_type = r.SourceType,
                    source_id = r.SourceId,
                    event_kind = r.EventKind,
                    categories = r.Categories,
                    message = r.Message,
                }),
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_instance_events", ex);
        }
    }

    /// <summary>
    /// The collector's own gate, <see cref="PgInstanceEventsCollector.AppliesTo"/>, is <c>IsAurora || IsAwsRds</c>. The store holds the first fact
    /// (the kind <c>aurora-postgres</c>) but not the second: a PostgreSQL target's <c>IsAwsRds</c> comes from its endpoint host at connect and is
    /// never stored (V225 is SQL Server only). So the kind axis alone cannot tell stock PostgreSQL from RDS, and what the store does hold is whether
    /// the collector ever ran: the worker dispatches it on an RDS endpoint and never otherwise, so a <c>postgres</c> target with no run of it on
    /// record is one the gate shut out. Answered as not collected, naming the engine, never as an empty timeline.
    /// </summary>
    private static async Task<string?> StockPostgresStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (!string.Equals(engineKind, MonitoredEngineKind.Postgres, StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }

            await using var command = postgres.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM collection_log WHERE server_id = $1 AND collector_name = 'pg_instance_events')");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            if ((bool)(await command.ExecuteScalarAsync(cancellationToken))!)
            {
                return null;
            }

            return McpHelpers.Status(
                "not_collected",
                $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, and the pg_instance_events collector has never run for it. "
                + "That collector reads the AWS control plane, which only an Aurora or Amazon RDS instance has, and the service sends it only to a "
                + "target whose connection host is an Aurora or RDS endpoint. So this server does not collect "
                + "the failover, restart, parameter-change and maintenance events AWS reports for an Aurora or RDS instance, and never will. "
                + "This is a permanent engine capability gap, not a collection outage: checking collection health or enabling a collector cannot change it, with one exception."
                + " The exception is an RDS instance reached through a custom DNS name or a proxy: monitor it by its own RDS endpoint.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }
}
