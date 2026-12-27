/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for the control-plane events of an Aurora, RDS or Azure PostgreSQL server (#12056), from the <c>pg_instance_events</c> collector: the
/// PostgreSQL twin of service starts and Availability Group failovers.
/// <para>On an empty answer the engine is asked first through <see cref="DarlingEngineCapability"/>, so a stock PostgreSQL target answers not_collected
/// and never an empty timeline. The collector's stored precondition (a role without <c>rds:DescribeEvents</c>) is next. Only then is an empty list quiet.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgInstanceEventsTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_instance_events"), Description("Gets control-plane events of an Aurora, RDS, Azure or Google PostgreSQL server, newest first, in the window ending at as_of: failover, restart, parameter_change, maintenance, low_storage, other. Filter with event_kind. instance_signals carries the newest cloud metric value (storage, replica lag, capacity, I/O). cluster_members lists each instance, its role and pending_reboot. Stock PostgreSQL is not_collected. A role that lacks the provider's read permission shows as a precondition, not as empty. <<GUIDE>> Gets what AWS, the Azure Activity Log or the Google Cloud operations list recorded, the events no database connection can see. Azure holds actions on the server, not a platform restart or a crash (pg_postmaster_start_time shows those). Google holds operations, not a crash, and no routine backup or export. Each row is one event with event_time (UTC), source_type (db-instance, db-cluster, flexible-server, horizondb-cluster, cloudsql-instance, alloydb-instance or alloydb-cluster), source_id, event_kind, categories (AWS's names, or the Azure or Google operation) and message. event_kind is a closed vocabulary: failover, restart, parameter_change, maintenance, low_storage, other. An unknown kind is refused, not read as no events. Kinds come from AWS's categories, with the message deciding restart, since availability also covers a start and a shutdown, and deciding an event AWS sent with no category. total_events is the window's count under the kind filter, events_returned the limit-bounded page, truncated is observed. budget_truncated is true when the reply was cut to the response budget, and budget_note says how many events were left out and how to read them. The collector reads every 15 minutes and keeps a year. A self-hosted target, an Azure one with no azure_resource_id, or a Google one with no google_resource_name, is not_collected. When the role has no rds:DescribeEvents the read answers precondition with the missing action, because nothing was read and a quiet list would be taken for a quiet instance. When the answer carries other lists and no event, events_status is the status word the events alone would have, with the reason in events_note, and null means a quiet, watched window. events_note also says over rows when a part of the events was not read (window_state partly_read when no event is shown). failed_run_note names the newest failed run when no later run has read again or when only a part was watched. instance_signals is a sibling of events for the same window, read from CloudWatch, Azure Monitor or Google Cloud Monitoring by its own collector every 5 minutes: one entry per metric and source with value, unit, metric_time (UTC) and age_minutes against the window end. The metrics are FreeLocalStorage (Aurora) and FreeStorageSpace (RDS) in bytes, ServerlessDatabaseCapacity in ACUs, AuroraReplicaLag in milliseconds and ReplicaLag in seconds, and the Aurora cluster volume VolumeReadIOPs and VolumeWriteIOPs as billed I/O counts per period. Azure metrics keep their Azure names, such as storage_free. A metric the engine does not publish has no entry, which is not zero. Low free storage fails sorts and temp files, the twin of tempdb full. A stale age_minutes means the metric stopped publishing. signals_note says why the list is empty, and a role without cloudwatch:GetMetricData is named there as a precondition while the events still read. cluster_members is the newest cluster snapshot in the window from its own collector every 15 minutes: one entry per instance with member_id, role (writer or reader for an Aurora cluster, instance or replica for an instance), parameter_group_status (AWS's text), pending_reboot (true when a parameter change waits for a reboot, null on Google), instance_class (the size), storage_type, state and availability (Google's text, null on AWS), observed_time (when the provider was asked, on AWS up to an hour before the snapshot) and observed_age_minutes. cluster_note says why the list is empty, and cluster_status is not_collected on Azure, and on Google without a resource name. pending_maintenance is the maintenance the provider has queued (on Google also action maintenance-version, a newer version that is available), read in the same snapshot: source_id, action, description, current_apply_date, auto_applied_after_date (UTC) and opt_in_status. A role without rds:DescribePendingMaintenanceActions is named in pending_note as a precondition, and an empty list there is then not 'nothing queued'. pending_maintenance_read_at (UTC) is the time of the newest snapshot when its run read the list, so an empty list with a time means nothing was queued then, and null means the list was not read or that is not known.")]
    public static Task<string> GetPgInstanceEvents(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("One event kind: failover, restart, parameter_change, maintenance, low_storage, other. Omit for every kind.")] string? event_kind = null,
        [Description("Maximum events to return. Default 50. The page is truncated when the window holds more; total_events is the window's count.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgInstanceEvents(postgres, server_name, hours_back, event_kind, limit, as_of, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>The same read under a caller's reply budget. The web passes null and keeps every row it asked for.</summary>
    internal static async Task<string> GetPgInstanceEvents(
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
                postgres, resolved.ServerId, windowStart, windowEnd, kindFilter, limit + 1, cancellationToken: cancellationToken);

            /* #12056: the newest CloudWatch datapoint per signal in the same window, a sibling field of the events. */
            var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(postgres, resolved.ServerId, windowStart, windowEnd, cancellationToken: cancellationToken);

            /* #12056: the newest cluster snapshot in the window, another sibling field. */
            var cluster = await DarlingPgInstanceEventsReader.GetClusterAsync(postgres, resolved.ServerId, windowStart, windowEnd, cancellationToken: cancellationToken);

            string? eventsNote = null;
            string? eventsStatus = null;
            string? gateStatus = null;
            string? failedNote = null;
            WatchVerdict? judged = null;
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, resolved.ServerId, cancellationToken);
            var isAzure = MonitoredEngineKind.IsAzurePostgres(engineKind);
            var isGoogle = MonitoredEngineKind.IsGooglePostgres(engineKind);
            var (provider, log) = isAzure ? ("Azure", "the Azure Activity Log") : isGoogle ? ("Google Cloud", "the Google Cloud operations list") : ("AWS", "AWS");
            var isAws = !isAzure && !isGoogle;
            var nothingElse = signals.Count == 0 && cluster is null;
            McpWindowNotice? emptyNotice = null;

            if (page.Rows.Count == 0)
            {
                /* Capability first (a stock PostgreSQL target has no control plane), then what the collector's own last run recorded
                   (a refused DescribeEvents is stored as PERMISSIONS with the missing action), then runs that failed in a window no read covered, then the quiet answer. */
                var missingId = await DarlingPgRdsOnlyStatus.AzureResourceIdMissingAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, cancellationToken, "restarts and changes are not read from the Azure Activity Log")
                    ?? await DarlingPgRdsOnlyStatus.GoogleResourceNameMissingAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, cancellationToken, "restarts, failovers and changes are not read from the Google Cloud operations list");
                gateStatus = (missingId is null ? null : McpHelpers.Status("not_collected", missingId))
                    ?? await DarlingEngineCapability.NotCollectedStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_instance_events", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_instance_events", (windowStart, windowEnd), cancellationToken)
                    ?? await StockPostgresStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, cancellationToken);
                if (gateStatus is null)
                {
                    (gateStatus, failedNote, judged) = await FailedRunsAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_instance_events", windowStart, windowEnd, provider, log, logger, cancellationToken);
                }

                /* Asked before the other collectors, so a target with no control plane costs none of their reads (#13135).
                   An Azure or Google server's answer goes on, so it says why each list is empty. */
                if (gateStatus is not null && nothingElse && isAws)
                {
                    return gateStatus;
                }
            }

            var signalsReason = signals.Count > 0 ? null : await SignalsReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, windowStart, windowEnd, logger, cancellationToken);
            var (clusterReason, clusterStatus) = cluster is not null
                ? (null, null)
                : await ClusterReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, windowStart, windowEnd, logger, cancellationToken);
            var (pendingNote, pendingReadAt) = await PendingNoteAsync(postgres, resolved.ServerId, cluster, clusterReason, isGoogle, logger, cancellationToken);

            if (page.Rows.Count == 0)
            {
                /* #12056: a quiet or refused event list beside stored signals is still an answer, its reason in events_note.
                   #13135: with nothing stored, the short answer speaks for all lists only where the other two were read and watched too.
                   events_status is the status word the events alone would answer with, null when the list is a true quiet one. */
                if (gateStatus is not null)
                {
                    eventsNote = PreconditionMessage(gateStatus);
                    eventsStatus = StatusWord(gateStatus);
                }
                else if (!nothingElse)
                {
                    var verdict = judged ?? await JudgeAsync(postgres, resolved.ServerId, "pg_instance_events", windowStart, windowEnd, logger, cancellationToken);
                    eventsNote = WithFailure(verdict.Sentence, failedNote);
                    eventsStatus = verdict.Sentence is null ? null : verdict is { Kind: WatchKind.PartlyWatched, ReadInPart: false } ? "empty" : "unavailable";
                }
                else
                {
                    var read = await DarlingMcpWindowNotice.ReadEventAsync(
                        () => CloudDataStart.ProbeEventsAsync(postgres, isSqlServer: false, isAws, resolved.ServerId, resolved.ServerName, windowStart, windowEnd, cancellationToken),
                        null, windowStart, windowEnd, "pg_instance_events", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
                        watched: judged is not null ? () => Task.FromResult(judged) : DarlingMcpWindowNotice.WatchedByTable(postgres, "pg_instance_events", resolved.ServerName, windowStart, windowEnd, logger, cancellationToken));
                    emptyNotice = read;
                    var own = McpHelpers.Status(
                        "empty",
                        read.QuietUnlessCut(
                            factual: $"No control-plane event{(kindFilter is null ? string.Empty : $" of kind '{kindFilter}'")} was stored for "
                            + $"{resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: $". {char.ToUpperInvariant(log[0])}{log[1..]} recorded none, "
                            + "which is the healthy answer, or the collector has not read the window yet (get_collection_health shows its last run).",
                            tail: failedNote is null ? string.Empty : " " + failedNote),
                        HintsWithFailure(read, failedNote));
                    var answer = await DarlingServerOfflineNote.EmptyAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, windowEnd, own, cancellationToken, windowStart);
                    /* An offline server's answer replaces the events' own and is the reason for every list. */
                    var offline = answer != McpHelpers.WatchedStatus(own);
                    /* Only the full answer has the cluster_status of an Azure or Google server. */
                    if ((offline && isAws) || (signalsReason ?? clusterReason) is null)
                    {
                        return answer;
                    }

                    eventsNote = failedNote is not null && !offline && read.WindowState == "all_clear" ? failedNote : PreconditionMessage(answer);
                    signalsReason = offline ? eventsNote : signalsReason;
                    failedNote = offline ? null : failedNote;
                    eventsStatus = read.WindowState is null or "all_clear" ? null : StatusWord(answer);
                }
            }
            else
            {
                eventsNote = await CollectorWatchReader.PartReadNoteAsync(
                    postgres, resolved.ServerId, "pg_instance_events", windowStart, windowEnd,
                    onFailure: ex => logger?.LogWarning(ex, "Whether a read of {Collector} was cut could not be read.", "pg_instance_events"), cancellationToken: cancellationToken);
            }

            var truncated = page.Rows.Count > limit;
            var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows.ToList();

            /* The floor is the earlier of the coverage probe and the oldest event shown: the first run stores events from before itself. */
            var notice = emptyNotice ?? await DarlingMcpWindowNotice.ReadEventAsync(
                () => CloudDataStart.ProbeEventsAsync(postgres, isSqlServer: false, isAws, resolved.ServerId, resolved.ServerName, windowStart, windowEnd, cancellationToken),
                rows.Count == 0 ? null : rows.Min(r => r.EventTimeUtc), windowStart, windowEnd, "pg_instance_events", logger: logger, cancellationToken: cancellationToken);

            var payload = JsonSerializer.SerializeToNode(new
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
                oldest_returned_at = rows.Count == 0 ? null : McpHelpers.FormatEffectiveStart(rows[^1].EventTimeUtc),
                newest_returned_at = rows.Count == 0 ? null : McpHelpers.FormatEffectiveStart(rows[0].EventTimeUtc),
                note = isAzure
                    ? "event_time is when Azure stamped the event, up to 2 minutes before it can be read. The Azure Activity Log holds actions on the "
                     + "server, not a restart by the platform or a crash: pg_postmaster_start_time shows those. total_events is the window's count "
                     + "under the kind filter and events_returned is this page. A credential without the Monitoring Reader role answers precondition, not an empty list."
                    : isGoogle
                    ? "event_time is when the operation ended, and the message has its start. The Google Cloud operations list holds actions and maintenance, "
                     + "not a crash: pg_postmaster_start_time shows those. Backups, exports, and user and database changes are left out. Google does not say what an "
                     + "update changed, and AlloyDB's list does not say whether an operation succeeded. total_events is the window's count under the kind filter "
                     + "and events_returned is this page. A credential without the viewer role answers precondition, not an empty list."
                    : "event_time is when AWS stamped the event, not when the collector found it. event_kind comes from AWS's own "
                     + "category names, with the message deciding restart and an event AWS sent with no category. total_events is the window's count under the kind "
                     + "filter and events_returned is this page. A short list is not proof of a quiet instance unless the collector's "
                     + "last run succeeded: a role without rds:DescribeEvents answers precondition, not an empty list.",
                events_status = eventsStatus,
                events_note = eventsNote,
                failed_run_note = failedNote,
                events = EventRows(rows),
                instance_signals = SignalRows(signals, windowEnd),
                signals_note = SignalsNote(signals.Count, signalsReason, isAzure ? "Azure Monitor" : isGoogle ? "Google Cloud Monitoring" : "CloudWatch"),
                cluster_members = MemberRows(cluster, windowEnd, isGoogle),
                cluster_status = clusterStatus,
                cluster_note = ClusterNote(cluster, clusterReason, isGoogle),
                pending_maintenance = MaintenanceRows(cluster),
                pending_note = pendingNote,
                pending_maintenance_read_at = pendingReadAt is { } readAt ? McpHelpers.FormatUtcInstant(readAt) : null,
            }, McpHelpers.JsonOptions)!.AsObject();

            /* A message is AWS's own text and has no length bound, so a page of 50 can pass the response budget. Past it the page ends at the last
               whole event that fits, newest first, and says so under budget_truncated and budget_note (truncated stays the limit cut). */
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
            return McpHelpers.FormatError("get_pg_instance_events", ex);
        }
    }

    /// <summary>The <c>events</c> rows, the same for a PostgreSQL and a SQL Server (#13241).</summary>
    internal static IEnumerable<object> EventRows(IEnumerable<DarlingPgInstanceEventsReader.PgInstanceEventRow> rows) =>
        rows.Select(r => new
        {
            event_time = McpHelpers.FormatUtcInstant(r.EventTimeUtc),
            source_type = r.SourceType,
            source_id = r.SourceId,
            event_kind = r.EventKind,
            categories = r.Categories,
            message = r.Message,
        });

    /// <summary>The <c>instance_signals</c> rows, each with its age against the window end.</summary>
    internal static IEnumerable<object> SignalRows(IEnumerable<DarlingPgInstanceEventsReader.PgInstanceSignalRow> signals, DateTime windowEnd) =>
        signals.Select(g => new
        {
            source_id = g.SourceId,
            metric = g.MetricName,
            value = g.Value,
            unit = g.Unit,
            metric_time = McpHelpers.FormatUtcInstant(g.MetricTimeUtc),
            age_minutes = (int)Math.Max(0, (windowEnd - g.MetricTimeUtc).TotalMinutes),
        });

    /// <summary>The <c>cluster_members</c> rows.</summary>
    internal static IEnumerable<object> MemberRows(DarlingPgInstanceEventsReader.PgInstanceClusterSnapshot? cluster, DateTime windowEnd, bool isGoogle) =>
        (cluster?.Members ?? []).Select(m => new
        {
            member_id = m.MemberId,
            role = m.Role,
            parameter_group_status = m.ParameterGroupStatus,
            pending_reboot = isGoogle ? (bool?)null : IsPendingReboot(m.ParameterGroupStatus),
            instance_class = m.InstanceClass,
            storage_type = m.StorageType,
            state = m.State,
            availability = m.Availability,
            observed_time = m.ObservedUtc is { } observed ? McpHelpers.FormatUtcInstant(observed) : null,
            observed_age_minutes = m.ObservedUtc is { } seen ? (int?)Math.Max(0, (windowEnd - seen).TotalMinutes) : null,
        });

    /// <summary>The <c>pending_maintenance</c> rows.</summary>
    internal static IEnumerable<object> MaintenanceRows(DarlingPgInstanceEventsReader.PgInstanceClusterSnapshot? cluster) =>
        (cluster?.Maintenance ?? []).Select(a => new
        {
            source_id = a.ItemId,
            action = a.Action,
            description = Truncate(a.Description, MaxMaintenanceDescriptionChars),
            current_apply_date = a.CurrentApplyDateUtc is { } apply ? McpHelpers.FormatUtcInstant(apply) : null,
            auto_applied_after_date = a.AutoAppliedAfterDateUtc is { } after ? McpHelpers.FormatUtcInstant(after) : null,
            opt_in_status = a.OptInStatus,
        });

    /// <summary>
    /// What the window's failed runs say about an empty list (#12056, #13326), so that a failed run does not read as 'AWS recorded none'. <c>Verdict</c> is
    /// <see cref="CollectorWatchReader"/>'s, the one the Viewer shows, or null when no run failed. <c>Status</c> is the <c>unavailable</c> answer when no read covered
    /// any of the window. <c>Failure</c> is the newest failure, to stand beside any other verdict. It is null only when the window was covered and a good run came after
    /// the failure. An error is named by its class, never by AWS's text.
    /// </summary>
    internal static async Task<(string? Status, string? Failure, WatchVerdict? Verdict)> FailedRunsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, DateTime windowStart, DateTime windowEnd, string provider, string log,
        ILogger? logger, CancellationToken cancellationToken)
    {
        string status;
        string? storedMessage;
        DateTime observed;
        bool anyGood, goodAfter;

        try
        {
            await using var command = postgres.CreateCommand($"""
                SELECT status, error_message, collection_time, any_good,
                       EXISTS (
                           SELECT 1
                           FROM collection_log
                           WHERE server_id = $1 AND collector_name = $4 AND collection_time > runs.collection_time AND {CollectorWatchRules.GoodRunPredicateSql}
                       )
                FROM (
                    SELECT status, error_message, collection_time, log_id, {CollectorWatchRules.GoodRunPredicateSql} AS good,
                           bool_or({CollectorWatchRules.GoodRunPredicateSql}) OVER () AS any_good
                    FROM collection_log
                    WHERE server_id = $1 AND collector_name = $4 AND collection_time > $2 AND collection_time <= $3
                ) AS runs
                WHERE NOT good
                ORDER BY collection_time DESC, log_id DESC
                LIMIT 1
                """);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddTimestamp(command, windowStart);
            DarlingMcpReadParameters.AddTimestamp(command, windowEnd);
            command.Parameters.Add(new NpgsqlParameter { Value = collectorName });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);

            if (!await reader.ReadAsync(cancellationToken))
            {
                return (null, null, null);
            }

            status = reader.IsDBNull(0) ? string.Empty : reader.GetString(0);
            storedMessage = reader.IsDBNull(1) ? null : reader.GetString(1);
            observed = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
            anyGood = !reader.IsDBNull(3) && reader.GetBoolean(3);
            goodAfter = reader.GetBoolean(4);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The failed runs of {Collector} could not be read.", collectorName);
            return (null, null, null);
        }

        /* A refusal and a run that did not look store a sentence that says what to grant or set. */
        var notLooked = CollectorHealthClassifier.DidNotLookReason(storedMessage);
        var reason = notLooked ?? (status == CollectorRuntimePrecondition.DegradedStatus && !string.IsNullOrWhiteSpace(storedMessage) ? storedMessage : null);
        var ended = notLooked is not null
            ? $"read nothing at {McpHelpers.FormatUtcInstant(observed)}"
            : $"ended as {(status.Length == 0 ? "an unknown status" : status)} at {McpHelpers.FormatUtcInstant(observed)}"
                + (reason is null ? $" (error class {RdsControlPlaneUnavailableException.ClassOfStoredMessage(storedMessage)})" : string.Empty);
        var why = reason ?? "get_collection_log names the failure.";

        var verdict = await JudgeAsync(postgres, serverId, collectorName, windowStart, windowEnd, logger, cancellationToken);

        /* The judge allows a gap at the window's end, so a covered window can end in failures that no read has made up for yet. */
        if (verdict.IsAllClear && goodAfter)
        {
            return (null, null, verdict);
        }

        /* These have a sentence of their own, so the failure goes beside it. */
        if (anyGood || verdict.Kind is WatchKind.AllClear or WatchKind.PartlyWatched or WatchKind.NotHeld)
        {
            return (null, $"The newest failed run of the {collectorName} collector in this window {ended}. {why}", verdict);
        }

        return (McpHelpers.Status(
            "unavailable",
            $"The newest run of the {collectorName} collector for {serverName} in this window {ended}, and no run in the window read {log}. "
            + $"An empty list here is NOT '{provider} recorded none'. {why}"), null, verdict);
    }

    /// <summary>
    /// #13345: a snapshot read never looks back, so the window's own newest run gives the refusal, also after later runs read well. Null when that run read,
    /// when the window has no run, or when the log could not be read.
    /// </summary>
    internal static async Task<string?> RefusedRunAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand("""
                SELECT status, error_message
                FROM collection_log
                WHERE server_id = $1 AND collector_name = $4 AND collection_time > $2 AND collection_time <= $3
                ORDER BY collection_time DESC, log_id DESC
                LIMIT 1
                """);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddTimestamp(command, windowStart);
            DarlingMcpReadParameters.AddTimestamp(command, windowEnd);
            command.Parameters.Add(new NpgsqlParameter { Value = collectorName });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(1))
            {
                return null;
            }

            var note = reader.GetString(1);
            var reason = CollectorHealthClassifier.DidNotLookReason(note)
                ?? (reader.GetString(0) == CollectorRuntimePrecondition.DegradedStatus && !string.IsNullOrWhiteSpace(note) ? note : null);
            return reason is null ? null : "The last run in this range read nothing: " + reason;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The runs of {Collector} in the window could not be read.", collectorName);
            return null;
        }
    }

    /// <summary>The verdict's sentence, then the newest failure (#13326). Null when both are.</summary>
    internal static string? WithFailure(string? sentence, string? failure) =>
        sentence is null || failure is null ? sentence ?? failure : $"{sentence} {failure}";

    /// <summary>An empty answer's hints with <c>failed_run_note</c>, which the web page shows beside its quiet sentence (#13326).</summary>
    internal static object? HintsWithFailure(McpWindowNotice notice, string? failure)
    {
        /* The page shows range_line as it is. Its own short text for `unavailable` says that nothing was collected, which is not so here. */
        var partRead = notice.WindowState == "partly_read" ? notice.WatchSentence : null;
        if (failure is null && partRead is null)
        {
            return notice.AsHints();
        }

        var hints = new Dictionary<string, object?>();
        notice.AddTo(hints);
        if (partRead is not null) hints["range_line"] = partRead;
        if (failure is not null) hints["failed_run_note"] = failure;
        return hints;
    }

    /// <summary>AWS's parameter group status for a member that waits for a reboot (#12056). Matched on the stored text, so the flag is as fresh as the status.</summary>
    internal static bool IsPendingReboot(string? parameterGroupStatus)
        => parameterGroupStatus is not null && parameterGroupStatus.Contains("pending-reboot", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Says why <c>cluster_members</c> is empty, or how old it is (#12056). The cluster shape has its own collector, so its engine answer and
    /// its stored precondition are asked under its own name.
    /// </summary>
    internal static string ClusterNote(DarlingPgInstanceEventsReader.PgInstanceClusterSnapshot? cluster, string? reason, bool isGoogle)
    {
        if (cluster is not null && isGoogle)
        {
            return "cluster_members is the newest snapshot in the window: each instance with its role, size, state and availability as Google Cloud lists them. "
                + "observed_time is when Google was asked and observed_age_minutes is its age against the window end.";
        }

        if (cluster is not null)
        {
            return "cluster_members is the newest cluster snapshot in the window: each instance with its role and AWS's parameter group status. "
                + "pending_reboot is true when that status says a parameter change waits for a reboot. The shape comes from an AWS answer the collector "
                + "keeps for up to an hour, so observed_time is when AWS was asked and observed_age_minutes is its age against the window end.";
        }

        return reason
            ?? "No cluster snapshot was stored in the window. The collector reads it every 15 minutes (get_collection_health shows its last run).";
    }

    /// <summary>A maintenance description is AWS's own sentence and short in practice. The cap keeps one odd row from outgrowing the payload.</summary>
    private const int MaxMaintenanceDescriptionChars = 500;

    internal static string Truncate(string text, int max) => text.Length <= max ? text : text[..max] + "...";

    /// <summary>
    /// Says what <c>pending_maintenance</c> holds, or why it cannot be trusted (#12056). The members are stored even when the maintenance call fails, so
    /// an empty list counts as 'nothing is queued' only when the run that stored this snapshot succeeded (#13143). <c>ReadAt</c> is the snapshot's time when its run read the list, else null (#13208).
    /// </summary>
    internal static async Task<(string Note, DateTime? ReadAt)> PendingNoteAsync(
        NpgsqlDataSource postgres, int serverId, DarlingPgInstanceEventsReader.PgInstanceClusterSnapshot? cluster, string? reason, bool isGoogle, ILogger? logger,
        CancellationToken cancellationToken, bool isSqlServer = false)
    {
        if (cluster is null)
        {
            return (reason ?? "No cluster snapshot was stored in the window, so no maintenance list was read. The collector reads it every 15 minutes (get_collection_health shows its last run).", null);
        }

        if (cluster.Maintenance.Count > 0)
        {
            return (isGoogle
                ? "pending_maintenance holds what Google Cloud lists in the newest snapshot: scheduled-maintenance starts at current_apply_date, and maintenance-version is a newer version that is available and has no date."
                : "pending_maintenance holds the actions AWS has queued in the newest snapshot: current_apply_date is when one applies now, auto_applied_after_date is the date after which AWS applies it unasked, opt_in_status is AWS's text. An action AWS has finished is absent.", cluster.CollectionTimeUtc);
        }

        DarlingPgInstanceEventsReader.PgInstanceClusterRun? run;
        try
        {
            run = await DarlingPgInstanceEventsReader.GetClusterRunAsync(postgres, serverId, cluster.CollectionTimeUtc, isSqlServer: isSqlServer, cancellationToken: cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The run that stored the cluster snapshot could not be read.");
            run = null;
        }

        if (run is null)
        {
            return ("It is not known whether pending_maintenance was read: no finished run is on record for this snapshot.", null);
        }

        if (run.ReadMaintenance)
        {
            return ((isGoogle ? "Google Cloud" : "AWS") + " reported no pending maintenance action in the newest snapshot, which is the quiet answer.", cluster.CollectionTimeUtc);
        }

        if (CollectorHealthClassifier.DidNotLookReason(run.ErrorMessage) is { } notLooked)
        {
            return ("pending_maintenance is NOT read. " + notLooked, null);
        }

        /* A refusal's stored text names the IAM action to grant. Any other failure is named by its class, never by AWS's text. */
        return ($"pending_maintenance is NOT read: the run that stored this snapshot ended as {run.Status} at {McpHelpers.FormatUtcInstant(run.LoggedUtc)}"
            + (run.Status == CollectorRuntimePrecondition.DegradedStatus
                ? ". " + run.ErrorMessage
                : $" (error class {RdsControlPlaneUnavailableException.ClassOfStoredMessage(run.ErrorMessage)}). An empty list here is not 'nothing is queued'."), null);
    }

    /// <summary>Why no cluster snapshot is in the window: the engine, then rows the store no longer holds, then the newest run's refusal, then what the
    /// range says, with status <c>not_collected</c> for the engine. Null when it was read and watched. Purged rows come before the refusal, which can be newer than the window (#13143).</summary>
    private static async Task<(string? Reason, string? Status)> ClusterReasonAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken)
    {
        if ((await DarlingPgRdsOnlyStatus.GoogleResourceNameMissingAsync(
                postgres, serverId, serverName, cancellationToken, "instances and maintenance are not read from Google Cloud")
            ?? PreconditionMessage(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "pg_instance_cluster", cancellationToken))) is { } engine)
        {
            return (engine, "not_collected");
        }

        var verdict = await JudgeAsync(postgres, serverId, "pg_instance_cluster", windowStart, windowEnd, logger, cancellationToken);
        var unwatched = verdict.Sentence is null ? null
            : WithFailure(verdict.Sentence, await RefusedRunAsync(postgres, serverId, "pg_instance_cluster", windowStart, windowEnd, logger, cancellationToken));
        return (verdict.Kind == WatchKind.NotHeld
            ? verdict.Sentence
            : PreconditionMessage(await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "pg_instance_cluster", (windowStart, windowEnd), cancellationToken))
                ?? unwatched, null);
    }

    /// <summary>Why a range with no row is no quiet answer (not watched, every run failed, rows purged), or null when it was watched and is still held (#13135).</summary>
    internal static async Task<string?> UnwatchedSentenceAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        (await JudgeAsync(postgres, serverId, collectorName, windowStart, windowEnd, logger, cancellationToken)).Sentence;

    internal static Task<WatchVerdict> JudgeAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        CollectorWatchReader.JudgeAsync(postgres, serverId, null, collectorName, windowStart, windowEnd,
            onFailure: ex => logger?.LogWarning(ex, "The watched range of {Collector} could not be read.", collectorName), cancellationToken: cancellationToken);

    /// <summary>Why no signal is stored: an Azure or Google server with no resource name, the collector's own refusal, else what its range says. Null when it was read and watched.</summary>
    private static async Task<string?> SignalsReasonAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowStart, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        await DarlingPgRdsOnlyStatus.AzureResourceIdMissingAsync(postgres, serverId, serverName, cancellationToken)
            ?? await DarlingPgRdsOnlyStatus.GoogleResourceNameMissingAsync(postgres, serverId, serverName, cancellationToken)
            ?? await SignalsPreconditionAsync(postgres, serverId, serverName, (windowStart, windowEnd), cancellationToken)
            ?? await UnwatchedSentenceAsync(postgres, serverId, "pg_instance_metrics", windowStart, windowEnd, logger, cancellationToken);

    internal static string SignalsNote(int signalCount, string? reason, string source, string? valueNote = null, int everyMinutes = 5)
    {
        if (signalCount > 0)
        {
            return $"instance_signals holds the newest {source} datapoint per metric in the window, with its own metric_time and age_minutes. "
                + "A metric the engine does not publish has no entry. " + (valueNote ?? "A value is the average over its period, in the unit shown.");
        }

        return reason
            ?? $"No {source} signal datapoint was stored in the window. The collector reads {source} every {everyMinutes} minutes (get_collection_health shows its last run).";
    }

    /// <summary>The message of the signals collector's own engine answer or stored precondition (a refused <c>cloudwatch:GetMetricData</c>), or null when neither applies.</summary>
    private static async Task<string?> SignalsPreconditionAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, (DateTime StartUtc, DateTime EndUtc) range, CancellationToken cancellationToken)
        /* The same two questions as the events, asked of the signals collector: the engine first (a target the collector's gate shuts out),
           then what its own last run recorded (a refused cloudwatch:GetMetricData). The collector names stay literals: the wiring census
           reads them from the call. */
        => PreconditionMessage(
            await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "pg_instance_metrics", cancellationToken)
            ?? await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "pg_instance_metrics", range, cancellationToken));

    internal static string? StatusWord(string answer)
    {
        using var document = JsonDocument.Parse(answer);

        return document.RootElement.TryGetProperty("status", out var status) ? status.GetString() : null;
    }

    internal static string? PreconditionMessage(string? precondition)
    {
        if (precondition is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(precondition);

        return document.RootElement.TryGetProperty("message", out var message) && message.GetString() is { Length: > 0 } text ? text : null;
    }

    /// <summary>The store holds <c>aurora-postgres</c> but not <c>IsAwsRds</c>, the other half of
    /// <see cref="PgInstanceEventsCollector.AppliesTo"/>. A <c>postgres</c> target with no run on record is one the gate shut
    /// out. The look ends at the window end and is bounded to <see cref="DarlingWorker.WatermarkFloorLookback"/>, a keyed
    /// probe (<c>idx_collection_log_watermark</c>). The text says "in the last two days", never "never".</summary>
    private static Task<string?> StockPostgresStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, CancellationToken cancellationToken) =>
        DarlingPgRdsOnlyStatus.StatusAsync(
            postgres, serverId, serverName, windowEnd, "pg_instance_events",
            "That collector reads the cloud provider's own event list, which a self-hosted server does not have",
            "the failover, restart, parameter-change and maintenance events a cloud provider reports", cancellationToken);
}
