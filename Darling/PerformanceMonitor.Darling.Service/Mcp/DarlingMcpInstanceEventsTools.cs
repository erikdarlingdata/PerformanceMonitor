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
    /// <summary>The names of the providers that these collectors read, of their sources, and what each list holds.</summary>
    private sealed record Source(string Provider, string EventLog, string MetricSource, string Note, string? ValueNote = null)
    {
        private const string Counts = "total_events is the window's count under the kind filter and events_returned is this page. ";

        public static readonly Source Google = new("Google Cloud", "the Google Cloud operations list", "Google Cloud Monitoring",
            "event_time is when the operation ended, and the message has its start. The Google Cloud operations list holds actions and "
            + "maintenance, not a crash: get_server_properties shows when SQL Server last started. Backups, exports, and user and database changes are left out. "
            + "It does not say what an update changed. " + Counts
            + "A credential without the viewer role answers precondition, not an empty list.");

        public static readonly Source Azure = new("Azure", "the Azure Activity Log", "Azure Monitor",
            "event_time is the time Azure stamped on the event. The Azure Activity Log holds actions and "
            + "maintenance, not a crash: get_server_properties shows when SQL Server last started. Events of the system databases are left out. "
            + "It does not say what an update changed. " + Counts
            + "A credential without the Monitoring Reader role answers precondition, not an empty list.",
            "A value is the average over its period, in the unit shown. The connection and firewall counts are totals for the minute instead.");

        public static readonly Source Aws = new("AWS", "the RDS event list", "CloudWatch",
            "event_time is when AWS stamped the event. One restart sends two restart events, one before it and one after. A parameter event names no parameter: "
            + "pending_reboot on cluster_members says whether a change waits for a restart. A change of storage or instance class is kind other. "
            + Counts.TrimEnd(),
            "A value is the average over its period, in the unit shown. The limit checks are the maximum, and the storage size and speed limits are settings.");
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_instance_events"), Description("Gets cloud events of a SQL Server on Amazon RDS, Azure SQL or Google Cloud SQL, newest first, in the window ending at as_of: failover, restart, parameter_change, maintenance, low_storage, other. Filter with event_kind. instance_signals has the newest cloud metric values, cluster_members the instances, replicas or databases, pending_maintenance the queued maintenance. Any other server is not_collected. Precondition names what is missing: AWS credentials or grants, the Azure resource id or the Google resource name. On Azure and Google a crash is not listed. <<GUIDE>> Gets what the RDS event list, the Azure Activity Log or the Google Cloud operations list recorded, the events no database connection can see. provider says which. Google leaves out routine backups, exports, and user and database changes. Azure leaves out events of the system databases. For a PostgreSQL server use get_pg_instance_events. Each row is one event with event_time (UTC: when the Google operation ended, or the time AWS or Azure stamped), source_type, source_id, event_kind, categories (on Azure and Google the operation name) and message. An unknown event_kind is refused, not read as no events. total_events is the window's count under the kind filter, events_returned the limit-bounded page, truncated is observed. budget_truncated is true when the reply was cut to the response budget, and budget_note says how to read the rest. The collector reads every 15 minutes and keeps a year. When the answer has no event, events_status is the status word the events alone would have, with the reason in events_note, and null means a quiet, watched window. failed_run_note names the newest failed run when no later run has read again or when only a part was watched. events_note also says over rows when the collector no longer reads the provider's list, or when a part of the events was not read (window_state partly_read when no event is shown). instance_signals is read from Azure Monitor or Google Cloud Monitoring every 5 minutes and from CloudWatch every 15: one entry per metric and source with value, unit, metric_time (UTC) and age_minutes against the window end. A metric with no entry is not zero. An age_minutes up to about 30 is normal on AWS, and a much higher one means the metric stopped publishing. signals_note says why the list is empty. cluster_members is the newest snapshot in the window, read every 15 minutes: member_id, role (instance or replica on AWS and Google, primary or secondary on Azure), instance_class (the size), storage_type, state, availability, observed_time and observed_age_minutes, and on RDS parameter_group_status and pending_reboot. cluster_note says why the list is empty, and cluster_status is precondition when a setting is missing or AWS was not asked. pending_maintenance is always empty on Azure. On AWS and Google it is read in the same snapshot: source_id, action (maintenance-version is a newer version that is available), description, current_apply_date, auto_applied_after_date and opt_in_status. pending_maintenance_read_at (UTC) is the time of the newest snapshot when its run read the list, so an empty list with a time means nothing was queued then, and null means the list was not read or that is not known. Set the resource id, the resource name or an AWS role on the server's settings, or with edit_server.")]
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
            var isAzure = facts.Addresses?.IsAzureSql == true;
            var isAws = !isAzure && facts.Addresses?.IsAwsRds == true;
            var source = isAzure ? Source.Azure : isAws ? Source.Aws : Source.Google;
            var eventLogStart = char.ToUpperInvariant(source.EventLog[0]) + source.EventLog[1..];

            var nothingElse = signals.Count == 0 && cluster is null;
            string? eventsNote = null;
            string? eventsStatus = null;
            string? gateStatus = null;
            string? failedNote = null;
            WatchVerdict? judged = null;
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

            /* An RDS server needs no name. What it misses is in the note of each collector's run. */
            Task<string?> MissingAsync(string collector) => isAws
                ? NoteOrNullAsync(CollectorOutcomeStatements.DidNotLookReasonAsync(
                    postgres, resolved.ServerId, collector, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken), collector, logger)
                : Task.FromResult(missingName);
            /* Rows do not say that reading has stopped, so the events ask it over rows too. */
            var missingEvents = page.Rows.Count == 0
                ? await MissingAsync("instance_cloud_events")
                : await NoteOrNullAsync(CollectorOutcomeStatements.StoppedReasonAsync(
                    postgres, resolved.ServerId, "instance_cloud_events", windowEnd, missingName, McpCommandDeadlines.ReadSeconds, cancellationToken), "instance_cloud_events", logger);
            var missingSignals = signals.Count > 0 ? null : await MissingAsync("instance_cloud_metrics");
            var missingCluster = cluster is not null ? null : await MissingAsync("instance_cloud_state");

            if (page.Rows.Count == 0)
            {
                gateStatus ??= (missingEvents is null ? null : McpHelpers.Status("precondition", missingEvents))
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "instance_cloud_events", (windowStart, windowEnd), cancellationToken);
                if (gateStatus is null)
                {
                    (gateStatus, failedNote, judged) = await Shared.FailedRunsAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "instance_cloud_events", windowStart, windowEnd, source.Provider, source.EventLog, logger, cancellationToken);
                }
            }

            var signalsReason = signals.Count > 0 ? null
                : missingSignals ?? await SignalsReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, windowStart, windowEnd, logger, cancellationToken);
            var (clusterReason, clusterStatus) = cluster is not null ? (null, null)
                : missingCluster is not null ? (missingCluster, "precondition")
                : await ClusterReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, windowStart, windowEnd, logger, cancellationToken);
            var (pendingNote, pendingReadAt) = isAzure && clusterReason is null
                ? ("Darling reads no maintenance list from Azure.", null)
                : await Shared.PendingNoteAsync(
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
                    var verdict = judged ?? await Shared.JudgeAsync(postgres, resolved.ServerId, "instance_cloud_events", windowStart, windowEnd, logger, cancellationToken);
                    eventsNote = Shared.WithFailure(verdict.Sentence, failedNote);
                    eventsStatus = verdict.Sentence is null ? null : verdict is { Kind: WatchKind.PartlyWatched, ReadInPart: false } ? "empty" : "unavailable";
                }
                else
                {
                    var read = await DarlingMcpWindowNotice.ReadEventAsync(
                        () => CloudDataStart.ProbeEventsAsync(postgres, isSqlServer: true, isAws, resolved.ServerId, resolved.ServerName, windowStart, windowEnd, cancellationToken),
                        null, windowStart, windowEnd, "instance_cloud_events", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                        watched: judged is not null ? () => Task.FromResult(judged) : DarlingMcpWindowNotice.WatchedByTable(postgres, "instance_cloud_events", resolved.ServerName, windowStart, windowEnd, logger, cancellationToken));
                    emptyNotice = read;
                    var own = McpHelpers.Status(
                        "empty",
                        read.QuietUnlessCut(
                            factual: $"No cloud event{(kindFilter is null ? string.Empty : $" of kind '{kindFilter}'")} was stored for "
                            + $"{resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: $". {eventLogStart} recorded none, "
                            + "which is the healthy answer, or the collector has not read the window yet (get_collection_health shows its last run).",
                            tail: failedNote is null ? string.Empty : " " + failedNote),
                        Shared.HintsWithFailure(read, failedNote));
                    var answer = await DarlingServerOfflineNote.EmptyAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, windowEnd, own, cancellationToken, windowStart);
                    if ((signalsReason ?? clusterReason) is null)
                    {
                        return answer;
                    }

                    /* An offline server's answer replaces the events' own and is the reason for every list. */
                    var offline = answer != McpHelpers.WatchedStatus(own);
                    eventsNote = failedNote is not null && !offline && read.WindowState == "all_clear" ? failedNote : Shared.PreconditionMessage(answer);
                    signalsReason = offline ? eventsNote : signalsReason;
                    failedNote = offline ? null : failedNote;
                    eventsStatus = read.WindowState is null or "all_clear" ? null : Shared.StatusWord(answer);
                }
            }
            else
            {
                eventsNote = Shared.WithFailure(
                    missingEvents is null ? null : "Events after the last read are not here yet: " + missingEvents,
                    await CollectorWatchReader.PartReadNoteAsync(
                        postgres, resolved.ServerId, "instance_cloud_events", windowStart, windowEnd,
                        onFailure: ex => logger?.LogWarning(ex, "Whether a read of {Collector} was cut could not be read.", "instance_cloud_events"), cancellationToken: cancellationToken));
                (_, failedNote, _) = await Shared.FailedRunsAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "instance_cloud_events", windowStart, windowEnd, source.Provider, source.EventLog, logger, cancellationToken, hasRows: true);
            }

            var truncated = page.Rows.Count > limit;
            var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows.ToList();

            /* The floor is the earlier of the coverage probe and the oldest event shown: the first run stores events from before itself. */
            var notice = emptyNotice ?? await DarlingMcpWindowNotice.ReadEventAsync(
                () => CloudDataStart.ProbeEventsAsync(postgres, isSqlServer: true, isAws, resolved.ServerId, resolved.ServerName, windowStart, windowEnd, cancellationToken),
                rows.Count == 0 ? null : rows.Min(r => r.EventTimeUtc), windowStart, windowEnd, "instance_cloud_events", logger: logger, cancellationToken: cancellationToken);

            var withoutSignals = isAzure && signals.Count > 0 ? DarlingPgInstanceEventsReader.DatabasesWithoutSignals(signals, cluster) : null;
            var turnsNote = withoutSignals is { } without
                ? $" {without} of {cluster!.Members.Count} databases have no figures in this window. {DarlingPgInstanceEventsReader.DatabaseTurnsNote}"
                : null;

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
                failed_run_note = failedNote,
                events = Shared.EventRows(rows),
                instance_signals = Shared.SignalRows(signals, windowEnd),
                signals_note = Shared.SignalsNote(signals.Count, signalsReason, source.MetricSource, source.ValueNote, everyMinutes: isAws ? 15 : 5) + turnsNote,
                cluster_members = Shared.MemberRows(cluster, windowEnd, isGoogle: !isAws),
                cluster_status = clusterStatus,
                cluster_note = isAzure && cluster is not null
                    ? "cluster_members is the newest snapshot in the window: each database of the server, or the managed instance, with its role, size, state and "
                      + "availability as Azure lists them. observed_time is when Azure was asked and observed_age_minutes is its age against the window end."
                    : Shared.ClusterNote(cluster, clusterReason, isGoogle: !isAws),
                pending_maintenance = Shared.MaintenanceRows(cluster),
                pending_note = pendingNote,
                pending_maintenance_read_at = pendingReadAt is { } readAt ? McpHelpers.FormatUtcInstant(readAt) : null,
            }, McpHelpers.JsonOptions)!.AsObject();

            /* Neither Google nor Azure reports these for a SQL Server. */
            foreach (var member in isAws ? [] : payload["cluster_members"]!.AsArray().OfType<JsonObject>())
            {
                member.Remove("parameter_group_status");
                member.Remove("pending_reboot");
            }

            if (responseByteBudget is int whole)
            {
                CapPerDatabase(payload, "instance_signals", "signals_note", "source_id", whole / 4);
                CapPerDatabase(payload, "cluster_members", "cluster_note", "member_id", whole / 4);
            }

            var json = responseByteBudget is not int budget ? payload.ToJsonString(McpHelpers.JsonOptions) : McpResponseBudget.CapArray(
                payload, "events", "newest first", "events",
                fit => McpResponseBudget.ReadOnRemedy(rows.Select(r => (DateTime?)r.EventTimeUtc).ToList(), fit, "oldest_returned_at", "events",
                    null,
                    new McpResponseBudget.ReadOnFilter("event_kind", i => rows[i].EventKind)),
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

    /// <summary>Holds a list that grows with the databases of a server to its part of the reply, so the events keep theirs. The note says what was left off.</summary>
    private static void CapPerDatabase(JsonObject payload, string arrayKey, string noteKey, string sortKey, int budgetBytes)
    {
        var rows = payload[arrayKey]!.AsArray().ToList();
        JsonArray First(int n) => new(rows.Take(n).Select(r => r?.DeepClone()).ToArray());
        var (kept, _) = McpResponseBudget.FitPrefix(rows.Count, n => First(n).ToJsonString(McpHelpers.JsonOptions), budgetBytes);
        if (kept == rows.Count)
        {
            return;
        }

        payload[arrayKey] = First(kept);
        payload[noteKey] = $"{payload[noteKey]?.GetValue<string>()} Only the first {kept} of {rows.Count} are here, sorted by {sortKey}, to leave room for "
            + "the events. A server entry with its database set answers for that database alone.";
    }

    /// <summary>The note of a read of the collection log, or null when that read failed: a failed note never costs the rows.</summary>
    private static async Task<string?> NoteOrNullAsync(Task<string?> read, string collector, ILogger? logger)
    {
        try
        {
            return await read;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The last run of {Collector} could not be read, so the answer goes out without its note.", collector);
            return null;
        }
    }

    /// <summary>The setting to fill in, for a server on Cloud SQL or Azure SQL without its resource name or id. Null for any other server.</summary>
    private static string? MissingName(string serverName, string? engineKind, CollectorAddresses? addresses) =>
        addresses is not null && (addresses.IsCloudSql == true || addresses.IsAzureSql)
        && CollectorAddresses.MissingMessage(serverName, engineKind, "instance_cloud_events", addresses) is { } missing
            ? $"{missing} Set the {(addresses.IsAzureSql ? "Azure resource id" : "Google resource name")} on the server's settings, or with edit_server."
            : null;

    /// <summary>Why no metric is stored: the engine, the collector's own refusal, else what its range says. Null when it was read and watched.</summary>
    private static async Task<string?> SignalsReasonAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        Shared.PreconditionMessage(
            await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "instance_cloud_metrics", cancellationToken)
            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "instance_cloud_metrics", (windowStart, windowEnd), cancellationToken))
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
        var unwatched = verdict.Sentence is null ? null
            : Shared.WithFailure(verdict.Sentence, await Shared.RefusedRunAsync(postgres, serverId, "instance_cloud_state", windowStart, windowEnd, logger, cancellationToken));
        return (verdict.Kind == WatchKind.NotHeld
            ? verdict.Sentence
            : Shared.PreconditionMessage(await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "instance_cloud_state", (windowStart, windowEnd), cancellationToken))
                ?? unwatched, null);
    }
}
