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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Shared = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpPgInstanceEventsTools;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP read of what a SQL Server's cloud provider reports (#13241): the twin of <see cref="DarlingMcpPgInstanceEventsTools"/>, over
/// <c>instance_cloud_events</c>, <c>instance_cloud_metrics</c> and <c>instance_cloud_state</c>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpInstanceEventsTools
{
    /// <summary>The names of the two providers that these collectors read, and of their sources (#13242).</summary>
    private sealed record Source(string Provider, string EventLog, string MetricSource, string Note)
    {
        public static readonly Source Google = new("Google Cloud", "the Google Cloud operations list", "Google Cloud Monitoring",
            "event_time is when the operation ended, and the message has its start. The Google Cloud operations list holds actions and "
            + "maintenance, not a crash: get_server_properties shows when SQL Server last started. Backups, exports, and user and database changes are left out. "
            + "It does not say what an update changed. total_events is the window's count under the kind filter and events_returned is this page. "
            + "A credential without the viewer role answers precondition, not an empty list.");

        public static readonly Source Aws = new("AWS", "the RDS event list", "CloudWatch",
            "event_time is when AWS stamped the event. One restart sends two restart events, one before it and one after. A parameter event names no parameter: "
            + "pending_reboot on cluster_members says whether a change waits for a restart. A change of storage or instance class is kind other. "
            + "total_events is the window's count under the kind filter and events_returned is this page.");
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_instance_events"), Description("Gets cloud events of a SQL Server on Amazon RDS or Cloud SQL, newest first, in the window ending at as_of: failover, restart, parameter_change, maintenance, low_storage, other. Filter with event_kind. instance_signals has the newest cloud metric values, cluster_members the instances and replicas, pending_maintenance the queued maintenance. Any other server is not_collected. Precondition names what is missing: AWS credentials or grants, or the Google resource name. On Cloud SQL a crash is not listed. <<GUIDE>> Gets what the RDS event list or the Google Cloud operations list recorded, the events no database connection can see. provider says which. Cloud SQL leaves out routine backups, exports, and user and database changes. For a PostgreSQL server use get_pg_instance_events. Each row is one event with event_time (UTC), source_type, source_id, event_kind, categories and message. An unknown event_kind is refused, not read as no events. total_events is the window's count under the kind filter, events_returned the limit-bounded page, truncated is observed. budget_truncated is true when the reply was cut to the response budget, and budget_note says how to read the rest. The collector reads every 15 minutes and keeps a year. When the answer has no event, events_status is the status word the events alone would have, with the reason in events_note, and null means a quiet, watched window. instance_signals is read from CloudWatch or Google Cloud Monitoring every 5 minutes: one entry per metric and source with value, unit, metric_time (UTC) and age_minutes against the window end. A metric with no entry is not zero. A stale age_minutes means the metric stopped publishing. signals_note says why the list is empty. cluster_members is the newest snapshot in the window, read every 15 minutes: member_id, role (instance or replica), instance_class (the size), storage_type, state, availability, observed_time and observed_age_minutes, and on RDS parameter_group_status and pending_reboot. cluster_note says why the list is empty. pending_maintenance is read in the same snapshot: source_id, action (maintenance-version is a newer version that is available), description, current_apply_date, auto_applied_after_date and opt_in_status. pending_maintenance_read_at (UTC) is the time of the newest snapshot when its run read the list, so an empty list with a time means nothing was queued then, and null means the list was not read or that is not known.")]
    public static Task<string> GetInstanceEvents(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("One event kind: failover, restart, parameter_change, maintenance, low_storage, other. Omit for every kind.")] string? event_kind = null,
        [Description("Maximum events to return. Default 50. The page is truncated when the window holds more; total_events is the window's count.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetInstanceEvents(postgres, server_name, hours_back, event_kind, limit, as_of, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>The same read under a caller's reply budget. The web passes null and keeps every row it asked for.</summary>
    internal static async Task<string> GetInstanceEvents(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        string? event_kind,
        int limit,
        string? as_of,
        ILogger? logger,
        int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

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
                postgres, resolved.ServerId, windowStart, windowEnd, kindFilter, limit + 1, isSqlServer: true, cancellationToken: cancellationToken);
            var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(
                postgres, resolved.ServerId, windowStart, windowEnd, isSqlServer: true, cancellationToken: cancellationToken);
            var cluster = await DarlingPgInstanceEventsReader.GetClusterAsync(
                postgres, resolved.ServerId, windowStart, windowEnd, isSqlServer: true, cancellationToken: cancellationToken);

            var facts = await DarlingEngineCapability.ReadServerEngineGateFactsAsync(postgres, resolved.ServerId, cancellationToken);
            var isAws = facts.Addresses?.IsAwsRds == true;
            var source = isAws ? Source.Aws : Source.Google;
            var nothingElse = signals.Count == 0 && cluster is null;
            string? eventsNote = null;
            string? eventsStatus = null;
            string? gateStatus = null;
            McpWindowNotice? emptyNotice = null;

            if (page.Rows.Count == 0)
            {
                gateStatus = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "instance_cloud_events", cancellationToken);
                if (gateStatus is not null && nothingElse)
                {
                    return gateStatus;
                }
            }

            var missingName = MissingName(resolved.DisplayName, facts.EngineKind, facts.Addresses);

            /* An RDS server needs no name. What it misses is in the note of each collector's newest run, so an answer with rows reads none. */
            Task<string?> MissingAsync(string collector) => isAws ? NotLookedAsync(postgres, resolved.ServerId, collector, cancellationToken) : Task.FromResult(missingName);
            var missingEvents = page.Rows.Count > 0 ? null : await MissingAsync("instance_cloud_events");
            var missingSignals = signals.Count > 0 ? null : await MissingAsync("instance_cloud_metrics");
            var missingCluster = cluster is not null ? null : await MissingAsync("instance_cloud_state");

            if (page.Rows.Count == 0)
            {
                gateStatus ??= (missingEvents is null ? null : McpHelpers.Status("precondition", missingEvents))
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "instance_cloud_events", cancellationToken)
                    ?? await Shared.FailedRunStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "instance_cloud_events", windowStart, windowEnd, source.Provider, source.EventLog, cancellationToken);
            }

            var signalsReason = signals.Count > 0 ? null
                : missingSignals ?? await SignalsReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, windowStart, windowEnd, logger, cancellationToken);
            var (clusterReason, clusterStatus) = cluster is not null ? (null, null)
                : missingCluster is not null ? (missingCluster, "precondition")
                : await ClusterReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, windowStart, windowEnd, logger, cancellationToken);
            var (pendingNote, pendingReadAt) = await Shared.PendingNoteAsync(
                postgres, resolved.ServerId, cluster, clusterReason, isGoogle: !isAws, logger, cancellationToken, isSqlServer: true);

            if (page.Rows.Count == 0)
            {
                if (gateStatus is not null)
                {
                    eventsNote = Shared.PreconditionMessage(gateStatus);
                    eventsStatus = Shared.StatusWord(gateStatus);
                }
                else if (!nothingElse)
                {
                    var verdict = await Shared.JudgeAsync(postgres, resolved.ServerId, "instance_cloud_events", windowStart, windowEnd, logger, cancellationToken);
                    eventsNote = verdict.Sentence;
                    eventsStatus = verdict.Sentence is null ? null : verdict.Kind == WatchKind.PartlyWatched ? "empty" : "unavailable";
                }
                else
                {
                    var read = await DarlingMcpWindowNotice.ReadEventAsync(
                        () => DarlingMcpWindowNotice.Probe(postgres, "instance_cloud_events", resolved.ServerName, windowStart, windowEnd, cancellationToken),
                        null, windowStart, windowEnd, "instance_cloud_events", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                        watched: DarlingMcpWindowNotice.WatchedByTable(postgres, "instance_cloud_events", resolved.ServerName, windowStart, windowEnd, logger, cancellationToken));
                    emptyNotice = read;
                    var own = McpHelpers.Status(
                        "empty",
                        read.QuietUnlessCut(
                            factual: $"No cloud event{(kindFilter is null ? string.Empty : $" of kind '{kindFilter}'")} was stored for "
                            + $"{resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: $". {char.ToUpperInvariant(source.EventLog[0])}{source.EventLog[1..]} recorded none, "
                            + "which is the healthy answer, or the collector has not read the window yet (get_collection_health shows its last run)."),
                        read.AsHints());
                    var answer = await DarlingServerOfflineNote.EmptyAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, windowEnd, own, cancellationToken, windowStart);
                    if ((signalsReason ?? clusterReason) is null)
                    {
                        return answer;
                    }

                    /* An offline server's answer replaces the events' own and is the reason for every list. */
                    eventsNote = Shared.PreconditionMessage(answer);
                    signalsReason = answer != McpHelpers.WatchedStatus(own) ? eventsNote : signalsReason;
                    eventsStatus = read.WindowState is null or "all_clear" ? null : Shared.StatusWord(answer);
                }
            }

            var truncated = page.Rows.Count > limit;
            var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows.ToList();

            /* The floor is the earlier of the coverage probe and the oldest event shown: the first run stores events from before itself. */
            var notice = emptyNotice ?? await DarlingMcpWindowNotice.ReadEventAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "instance_cloud_events", resolved.ServerName, windowStart, windowEnd, cancellationToken),
                rows.Count == 0 ? null : rows.Min(r => r.EventTimeUtc), windowStart, windowEnd, "instance_cloud_events", logger: logger, cancellationToken: cancellationToken);

            var payload = JsonSerializer.SerializeToNode(new
            {
                server = resolved.DisplayName,
                provider = source.Provider,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                event_kind = kindFilter,
                events_returned = rows.Count,
                total_events = page.WindowTotal,
                truncated,
                order = "newest first",
                oldest_returned_at = rows.Count == 0 ? null : McpHelpers.FormatEffectiveStart(rows[^1].EventTimeUtc),
                newest_returned_at = rows.Count == 0 ? null : McpHelpers.FormatEffectiveStart(rows[0].EventTimeUtc),
                note = source.Note,
                events_status = eventsStatus,
                events_note = eventsNote,
                events = Shared.EventRows(rows),
                instance_signals = Shared.SignalRows(signals, windowEnd),
                signals_note = Shared.SignalsNote(signals.Count, signalsReason, source.MetricSource),
                cluster_members = Shared.MemberRows(cluster, windowEnd, isGoogle: !isAws),
                cluster_status = clusterStatus,
                cluster_note = Shared.ClusterNote(cluster, clusterReason, isGoogle: !isAws),
                pending_maintenance = Shared.MaintenanceRows(cluster),
                pending_note = pendingNote,
                pending_maintenance_read_at = pendingReadAt is { } readAt ? McpHelpers.FormatUtcInstant(readAt) : null,
            }, McpHelpers.JsonOptions)!.AsObject();

            /* Google reports neither for a Cloud SQL instance. */
            foreach (var member in isAws ? [] : payload["cluster_members"]!.AsArray().OfType<JsonObject>())
            {
                member.Remove("parameter_group_status");
                member.Remove("pending_reboot");
            }

            var json = responseByteBudget is not int budget ? payload.ToJsonString(McpHelpers.JsonOptions) : McpResponseBudget.CapArray(
                payload, "events", "newest first", "events",
                _ => "Lower limit, set event_kind, or narrow hours_back, or move as_of back to the oldest_returned_at to read the older events.",
                budget, "budget_truncated", "budget_note",
                (kept, count) =>
                {
                    kept["events_returned"] = count;
                    kept["truncated"] = truncated || count < rows.Count;
                    kept["oldest_returned_at"] = count == 0 ? null : McpHelpers.FormatEffectiveStart(rows[count - 1].EventTimeUtc);
                });

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_instance_events", ex);
        }
    }

    /// <summary>The setting to fill in, for a server on Cloud SQL with no Google resource name. Null for any other server.</summary>
    private static string? MissingName(string serverName, string? engineKind, CollectorAddresses? addresses) =>
        addresses?.IsCloudSql == true && CollectorAddresses.MissingMessage(serverName, engineKind, "instance_cloud_events", addresses) is { } missing
            ? missing + " Set the Google resource name on the server's settings, or with edit_server."
            : null;

    /// <summary>What an RDS server needs before AWS can be asked, from the collector's newest run, or null when that run did look (#13242).</summary>
    private static async Task<string?> NotLookedAsync(NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(CollectorOutcomeStatements.LatestCollectorOutcomeSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter { Value = collectorName });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(1) ? CollectorHealthClassifier.DidNotLookReason(reader.GetString(1)) : null;
    }

    /// <summary>Why no metric is stored: the engine, the collector's own refusal, else what its range says. Null when it was read and watched.</summary>
    private static async Task<string?> SignalsReasonAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        Shared.PreconditionMessage(
            await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "instance_cloud_metrics", cancellationToken)
            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "instance_cloud_metrics", cancellationToken))
        ?? await Shared.UnwatchedSentenceAsync(postgres, serverId, "instance_cloud_metrics", windowStart, windowEnd, logger, cancellationToken);

    /// <summary>Why no snapshot is in the window. Purged rows come before the refusal, which can be newer than the window (#13143).</summary>
    private static async Task<(string? Reason, string? Status)> ClusterReasonAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken)
    {
        if (Shared.PreconditionMessage(await DarlingEngineCapability.NotCollectedStatusAsync(
                postgres, serverId, serverName, "instance_cloud_state", cancellationToken)) is { } engine)
        {
            return (engine, "not_collected");
        }

        var verdict = await Shared.JudgeAsync(postgres, serverId, "instance_cloud_state", windowStart, windowEnd, logger, cancellationToken);
        return (verdict.Kind == WatchKind.NotHeld
            ? verdict.Sentence
            : Shared.PreconditionMessage(await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "instance_cloud_state", cancellationToken))
                ?? verdict.Sentence, null);
    }
}
