/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;


/// <summary>
/// The store operations of Level 1 investigations (#5632). Times are UTC <c>timestamptz</c> parameters from the injected clock,
/// never <c>now()</c>.
/// <para>Open or join is one transaction under an advisory lock on server and family. An alert joins only inside
/// <see cref="InvestigationRules.GroupingWindow"/> and <see cref="InvestigationRules.GroupingWindowCap"/> (reported ones
/// quietly, #6778). <c>pg_advisory_xact_lock(5632, route_id)</c> covers the route count and INSERT, so two families cannot
/// both pass the limit. Joins never count toward a limit.</para>
/// <para>Claim is one conditional UPDATE with <c>RETURNING</c>, so two agents cannot both win. Submit accepts the current
/// claim's report while claimed or expired under that claim. List writes nothing, so the SELECT-only web role can serve it.
/// The sweep only expires. A release keeps its claim counted.</para>
/// </summary>
public sealed partial class InvestigationRequestStore : IInvestigationRequestStore, IInvestigationNoteStore
{
    /// <summary>Optional mandatory server IDs for request and report reads.</summary>
    public IReadOnlyList<int>? ReadServerIds { get; init; }

    /// <summary>The first key of the route lock, <c>pg_advisory_xact_lock(5632, route_id)</c>.</summary>
    public const int RouteLockKey = 5632;


    /* #6919: an unregistered external name arrives with server_id 0, so server_id and family alone would join every such alert. For
       server_id 0 the lock text also carries the label ($3) and the external source ($4), the same two values FindJoinSql adds to the
       join key. A registered server keeps the text it always had. */
    internal const string GroupLockSql =
        "SELECT pg_advisory_xact_lock(hashtextextended('investigation:' || $1::text || ':' || $2"
        + " || CASE WHEN $1::int = 0 THEN ':' || $3 || ':' || $4 ELSE '' END, 5632))";

    /* #6919: the source of an External:<source>:<key> metric. A source name matches [a-z][a-z0-9_]{1,30}
       (ck_external_alert_source_name), so it holds no colon and the second colon-separated part is the whole source. Any other metric
       at server_id 0 has no source and reads as empty, so those alerts keep grouping by label and family alone. */
    internal static string ExternalSourceSql(string metric) =>
        $"CASE WHEN {metric} LIKE 'External:%' THEN split_part({metric}, ':', 2) ELSE '' END";

    /// <summary>The source part of an <c>External:&lt;source&gt;:&lt;key&gt;</c> metric name, or empty for any other metric (#6919).</summary>
    internal static string ExternalSourceOf(string metricName)
    {
        const string prefix = "External:";
        if (!metricName.StartsWith(prefix, StringComparison.Ordinal))
        {
            return string.Empty;
        }

        var colon = metricName.IndexOf(':', prefix.Length);
        return colon < 0 ? metricName[prefix.Length..] : metricName[prefix.Length..colon];
    }

    internal const string RouteLockSql = "SELECT pg_advisory_xact_lock($1, $2)";

    /* #5918: a practice request is never joined (a live alert must open its own request) and never counts against a route's limits. */
    /// <summary>The grouping window and its cap as interval literals, built from <see cref="InvestigationRules"/> so the SQL never
    /// holds a second copy of either number (#5632).</summary>
    private static readonly string GroupingWindowSql = string.Create(CultureInfo.InvariantCulture,
        $"interval '{(int)InvestigationRules.GroupingWindow.TotalMinutes} minutes'");
    private static readonly string GroupingWindowCapSql = string.Create(CultureInfo.InvariantCulture,
        $"interval '{(int)InvestigationRules.GroupingWindowCap.TotalMinutes} minutes'");

    /* #14635: whether request r counts as resolved. An alert that joins after the mark makes the request live again. */
    internal const string RequestResolvedPredicate = @"EXISTS (SELECT 1 FROM config.investigation_journal AS j
               WHERE j.request_id = r.request_id AND j.event = 'resolved' AND j.event_time > r.last_alert_at)";

    /* #5632: the window slides. The request's window_until is its latest alert + 30 minutes, held to its first alert + 4 hours, and each
       join moves it (JoinSql), so the alert-time test ($4 <= window_until) is the whole sliding bound. The wall-clock test stays on the
       open time, on the wall clock ($3 is now), and is widened to the 4-hour cap: comparing an alert time with now would refuse every
       alert stamped more than 30 minutes before it reached the store (a late or replayed alert). */
    internal static readonly string FindJoinSql = @"
SELECT r.request_id,
       r.max_severity,
       EXISTS (SELECT 1 FROM config.investigation_request_alerts AS a
               WHERE a.request_id = r.request_id AND a.metric_name = $5) AS has_metric,
       " + RequestResolvedPredicate + @" AS resolved
FROM config.investigation_requests AS r
WHERE r.server_id = $1
  AND r.family = $2
  AND ($1 <> 0 OR r.server_name = $7 AND " + ExternalSourceSql("r.first_metric") + @" = $8)
  AND r.practice_of IS NULL
  AND r.force_check_of IS NULL
  AND r.trigger_kind = 'alert'
  AND (r.state IN ('open', 'claimed') AND r.expires_at > $3
       OR r.state = 'reported'
          AND EXISTS (SELECT 1 FROM config.investigation_request_alerts AS a2 WHERE a2.request_id = r.request_id AND a2.metric_name = $5)
          AND (CASE WHEN $6 = 'critical' THEN 1 ELSE 0 END) <= (CASE WHEN r.max_severity = 'critical' THEN 1 ELSE 0 END)
          AND NOT " + RequestResolvedPredicate + @")
  AND r.opened_at >= $3 - " + GroupingWindowCapSql + @"
  AND $4 <= r.window_until
ORDER BY r.opened_at DESC
LIMIT 1";

    /// <summary>
    /// The level an alert stamps (#5912): the route's level, except 1 for an alert of a custom rule an agent last wrote
    /// (<c>updated_by</c> <c>agent:&lt;id&gt;</c>), so an agent cannot open its own Level 2 window. Custom rule alerts are named
    /// <c>Custom:&lt;rule id&gt;</c>. <c>{metric}</c> and <c>{level}</c> are the statement's parameter numbers.
    /// </summary>
    internal static string StampLevelSql(int metric, int level) => $@"CASE WHEN EXISTS (
        SELECT 1 FROM config.custom_alert_rules AS c
        WHERE 'Custom:' || c.id::text = ${metric}
          AND c.updated_by LIKE 'agent:%') THEN 1 ELSE ${level}::smallint END";

    /// <summary>A join lowers the request to the joining alert's level (#5912): the lowest level among its routes wins.</summary>
    internal static readonly string JoinSql = @"
UPDATE config.investigation_requests
SET alert_count = alert_count + 1,
    last_alert_at = greatest(last_alert_at, $2),
    window_until = greatest(window_until, least(greatest(last_alert_at, $2) + " + GroupingWindowSql + @", first_alert_at + " + GroupingWindowCapSql + @")),
    autonomy_level = least(autonomy_level, " + StampLevelSql(3, 4) + @"),
    max_severity = $5
WHERE request_id = $1";

    /* #9485: an alert that joins a held request after the window's tail has ended is new evidence from outside the window, so it releases the
       hold. $1 request, $2 the joining alert's time, $3 now (the store's clock, written once and never moved: the guard is hold_released_at IS NULL).
       Returns the window's id when it released one, and no row for a request that is not held, is already released, or joined inside the tail. A cleared window releases at cleared_at, not at the end of its tail. */
    internal static readonly string ReleaseHoldSql = @"
UPDATE config.investigation_requests AS r
SET hold_released_at = $3
FROM config.investigation_change_windows AS w
WHERE r.request_id = $1
  AND r.held_window_id = w.window_id
  AND r.hold_released_at IS NULL
  AND $2 > least(w.ends_at + " + InvestigationChangeWindows.TailIntervalSql + @", coalesce(w.cleared_at, 'infinity'::timestamptz))
RETURNING w.window_id";

    /* #9485: the close summary. A window is closed when its tail has ended (ends_at + tail), or at cleared_at when that is earlier. One journal
       row per window, written once (the once key, and summarized_at, which this statement sets in the same step). The row belongs to no request.
       The counts cover every request the window held, released ones included, by family and by server name. $1 is now. */
    internal static readonly string CloseWindowsSql = @"
WITH due AS (
    SELECT w.window_id, w.reason
    FROM config.investigation_change_windows AS w
    WHERE w.summarized_at IS NULL
      AND least(coalesce(w.cleared_at, 'infinity'::timestamptz), w.ends_at + " + InvestigationChangeWindows.TailIntervalSql + @") <= $1
    FOR UPDATE OF w
),
held AS (
    SELECT d.window_id, r.family, r.server_name, r.hold_released_at
    FROM due AS d
    JOIN config.investigation_requests AS r ON r.held_window_id = d.window_id
),
journaled AS (
    INSERT INTO config.investigation_journal (event_time, request_id, route_id, server_id, event, actor, reason, detail, once_key)
    SELECT $1, NULL, NULL, NULL, '" + InvestigationEvents.ChangeWindowClosed + @"', 'service', NULL,
           jsonb_build_object(
               'window_id', d.window_id,
               'reason', d.reason,
               'held', (SELECT count(*) FROM held AS h WHERE h.window_id = d.window_id),
               'released', (SELECT count(h.hold_released_at) FROM held AS h WHERE h.window_id = d.window_id),
               'by_family', coalesce((SELECT jsonb_object_agg(f.family, f.n)
                                      FROM (SELECT h.family, count(*) AS n FROM held AS h WHERE h.window_id = d.window_id GROUP BY h.family) AS f), '{}'::jsonb),
               'by_server', coalesce((SELECT jsonb_object_agg(v.server_name, v.n)
                                      FROM (SELECT h.server_name, count(*) AS n FROM held AS h WHERE h.window_id = d.window_id GROUP BY h.server_name) AS v), '{}'::jsonb)),
           '" + InvestigationEvents.ChangeWindowClosed + @":' || d.window_id::text
    FROM due AS d
    ON CONFLICT (once_key) WHERE once_key IS NOT NULL DO NOTHING
    RETURNING once_key
)
UPDATE config.investigation_change_windows AS w
SET summarized_at = $1
FROM due AS d
WHERE w.window_id = d.window_id";

    /// <inheritdoc/>
    public string? PendingRestoreMessage() => null;

    /* Which requests count toward a route's limits, for the limit's own count and the use an operator reads. A chat request (#7659) is counted
       apart, by ChatCountsSql, so a busy thread cannot block the route's alerts. A request that is still held by a
       change window (#9485) is left out, so one window cannot use up a route's limit and make a real request after the tail read limit_reached. A
       released request counts, and so does a held one an agent has claimed (claim_count above 0): a claim ignores the hold, so an agent that
       lists held=only could otherwise claim more than the route allows. A follow-up (#14655) is left out: a report asked for it, no alert did. */
    private const string CountsTowardRouteLimitSql = @"practice_of IS NULL
  AND force_check_of IS NULL
  AND follow_up_of IS NULL
  AND trigger_kind <> 'chat'
  AND (held_window_id IS NULL OR hold_released_at IS NOT NULL OR claim_count > 0)";

    internal const string CountRouteSql = @"
SELECT count(*) FILTER (WHERE opened_at > $2 - interval '1 hour'),
       count(*)
FROM config.investigation_requests
WHERE route_id = $1
  AND " + CountsTowardRouteLimitSql + @"
  AND opened_at > $2 - interval '1 day'";

    /* #8578: server_name is the registry's display name for server_id when the server is registered, else the name the caller passed. An alert
       carries the display name or the host name and an analysis finding the storage name (host[:database][:RO]), so one server opened its requests
       under two names. server_id 0 (an external source) has no registry row and keeps the caller's label, which is also its join key (FindJoinSql). */
    internal static readonly string OpenSql = @"
INSERT INTO config.investigation_requests
    (request_id, route_id, server_id, server_name, family, first_metric, first_dedup_key, story_path_hash,
     first_alert_at, last_alert_at, window_until, opened_at, expires_at, lease_minutes, autonomy_level, max_severity, trigger_kind, held_window_id)
VALUES ($1, $2, $3, COALESCE((SELECT COALESCE(sv.display_name, sv.server_name) FROM collect.servers AS sv WHERE sv.server_id = $3), $4), $5, $6, $7, $8, $9, $9, $9 + " + GroupingWindowSql + @", $10, $10 + make_interval(mins => $11), $12,
         " + StampLevelSql(6, 13) + ", $14, $15, COALESCE(" + InvestigationChangeWindows.HeldWindowIdSql("$10", "$3") + @", $16::bigint))
RETURNING held_window_id";

    internal const string AlertRowsSql = @"
INSERT INTO config.investigation_request_alerts
    (request_id, alert_time, server_id, metric_name, dedup_key, current_value, threshold_value, muted, detail_text, context_json, severity)
SELECT $1, $2, $3, $4, k, $6, $7, $8, $9, $10, $11
FROM unnest($5::text[]) AS k";

    internal const string JournalSql = @"
INSERT INTO config.investigation_journal (event_time, request_id, route_id, server_id, event, actor, reason, detail, once_key)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
ON CONFLICT (once_key) WHERE once_key IS NOT NULL DO NOTHING";

    internal const string AgentJournalCountSql = @"
SELECT count(*)
FROM config.investigation_journal
WHERE request_id = $1
  AND actor LIKE 'agent:%'";

    internal const string ClaimSql = @"
UPDATE config.investigation_requests
SET state = 'claimed',
    claimed_by = $2,
    claim_id = $3,
    claimed_at = $4,
    lease_until = $4 + make_interval(mins => lease_minutes),
    claim_count = claim_count + 1
WHERE request_id = $1
  AND (state = 'open' OR (state = 'claimed' AND lease_until < $4))
  AND claim_count < 3
  AND expires_at > $4
RETURNING lease_until, claim_count, server_id";

    /* #6576: the agent that already holds the live lease claims again (it lost its claim_id): the live claim_id comes back and the
       lease renews the way RenewSql renews it. No new claim, so claim_count does not move. $1 request, $2 agent, $3 now. */
    internal const string ReclaimSql = @"
UPDATE config.investigation_requests
SET lease_until = least($3 + make_interval(mins => lease_minutes), expires_at)
WHERE request_id = $1
  AND claimed_by = $2
  AND state = 'claimed'
  AND lease_until >= $3
  AND expires_at > $3
RETURNING claim_id, lease_until, claim_count";

    internal const string ClaimWhySql = @"
SELECT state, lease_until, claim_count, expires_at, server_id
FROM config.investigation_requests
WHERE request_id = $1";

    internal const string SubmitLockSql = @"
SELECT state, claim_id, server_id, first_metric, first_dedup_key, story_path_hash, route_id
FROM config.investigation_requests
WHERE request_id = $1
FOR UPDATE";

    /* #6008: the pending follow-ups of a route: reported requests that set follow_up_at and whose follow-up has not opened. $1 route. */
    internal const string PendingFollowUpsSql = @"
SELECT count(*)
FROM config.investigation_requests AS r
WHERE r.route_id = $1
  AND r.state = 'reported'
  AND r.practice_of IS NULL
  AND r.follow_up_at IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM config.investigation_requests AS f WHERE f.follow_up_of = r.request_id)";

    /* #6008: written only when the report set a time, so a store whose mcp role has no grant on the column still takes every other report. */
    internal const string SetFollowUpSql = @"
UPDATE config.investigation_requests SET follow_up_at = $2 WHERE request_id = $1";

    /* #6009: a deploy condition sits beside the time, written only when the report set one, for the same grant reason. */
    internal const string SetFollowUpConditionSql = @"
UPDATE config.investigation_requests SET follow_up_condition = $2 WHERE request_id = $1";

    /// <summary>
    /// #6009: how far back the due read looks in <c>collect.procedure_stats</c> for a changed module, in minutes. The read runs
    /// every sweep (60 s) per request with a condition and no index covers the module names, so it stays a short window. The
    /// collector stamps a watched module's <c>modify_date</c> on every collection while the follow-up is pending, so two
    /// collection intervals miss nothing, and a service that was down sees the change on the next pass.
    /// </summary>
    internal const string DeployReadWindowMinutes = "30";

    /// <summary>#6009: how far before a module's change the counts' "before" side reaches, and how far back the due read looks
    /// for the exact name before it takes a match by letter case (#13608).</summary>
    internal const string DeployCountsBeforeHours = "24";

    /* #6008: the reported requests whose follow-up is due and not yet opened, oldest first. $1 now.
       #6009: a request that names a module (follow_up_condition = 'module:db.schema.object') is also due when a collection of the last
       DeployReadWindowMinutes carries a modify_date for that module later than the report: a module's modify_date is the time it was last
       altered, so a later one means a deploy since the report, and no baseline is needed. Column 2 is that date (the newest), NULL for a
       request with no condition or no change; the time rule keeps its own end for a deploy that never comes.
       #13608: one module is chosen per request, before its date is looked at. The three names spelled exactly win, else the names that match
       without regard to case, the newest change first. An idle module has no row, so a match by case also needs the exact name to have none
       in DeployCountsBeforeHours (its full name serves idx_procedure_stats_server_db_name_time). Columns 3 to 5 go to DeployCountsSql. */
    internal const string DueFollowUpsSql = @"
SELECT r.request_id, d.changed_to, d.database_name, d.schema_name, d.object_name
FROM config.investigation_requests AS r
LEFT JOIN LATERAL (
    SELECT p.database_name, p.schema_name, p.object_name, max(p.module_modify_date) AS changed_to,
           (p.database_name = split_part(substr(r.follow_up_condition, 8), '.', 1)
            AND p.schema_name = split_part(substr(r.follow_up_condition, 8), '.', 2)
            AND p.object_name = split_part(substr(r.follow_up_condition, 8), '.', 3)) AS is_exact
    FROM collect.procedure_stats AS p
    WHERE p.server_id = r.server_id
      AND p.collection_time >= ($1 AT TIME ZONE 'UTC') - INTERVAL '" + DeployReadWindowMinutes + @" minutes'
      AND lower(p.database_name) = lower(split_part(substr(r.follow_up_condition, 8), '.', 1))
      AND lower(p.schema_name) = lower(split_part(substr(r.follow_up_condition, 8), '.', 2))
      AND lower(p.object_name) = lower(split_part(substr(r.follow_up_condition, 8), '.', 3))
    GROUP BY p.database_name, p.schema_name, p.object_name
    ORDER BY is_exact DESC, max(p.module_modify_date) DESC NULLS LAST, p.database_name COLLATE ""C"", p.schema_name COLLATE ""C"", p.object_name COLLATE ""C""
    LIMIT 1
) AS d ON r.follow_up_condition IS NOT NULL AND d.changed_to > (r.reported_at AT TIME ZONE 'UTC')
  AND (d.is_exact OR (
    SELECT true
    FROM collect.procedure_stats AS e
    WHERE e.server_id = r.server_id
      AND e.collection_time >= ($1 AT TIME ZONE 'UTC') - INTERVAL '" + DeployCountsBeforeHours + @" hours'
      AND e.database_name = split_part(substr(r.follow_up_condition, 8), '.', 1)
      AND e.schema_name = split_part(substr(r.follow_up_condition, 8), '.', 2)
      AND e.object_name = split_part(substr(r.follow_up_condition, 8), '.', 3)
      AND " + DurationTrendRouting.ProcedureFullNameSql + @" = split_part(substr(r.follow_up_condition, 8), '.', 2) || '.' || split_part(substr(r.follow_up_condition, 8), '.', 3)
    LIMIT 1) IS NULL)
WHERE r.state = 'reported'
  AND r.practice_of IS NULL
  AND r.follow_up_at IS NOT NULL
  AND (r.follow_up_at <= $1 OR d.changed_to IS NOT NULL)
  AND NOT EXISTS (SELECT 1 FROM config.investigation_requests AS f WHERE f.follow_up_of = r.request_id)
ORDER BY r.follow_up_at, r.request_id
LIMIT 50";

    /* #14636: held while a fallback mark is written, so a report is stored before it or after it. $1 the request. */
    internal const string LockUnreportedSql = @"
SELECT 1 FROM config.investigation_requests WHERE request_id = $1 AND state <> 'reported' FOR UPDATE";

    /* #13646: held while one follow-up opens. OpenFollowUpSql runs after it, so its check sees what a pass that held the lock before wrote:
       two passes never open one twice. $1 the request. */
    internal const string LockFollowUpSql = @"
SELECT 1 FROM config.investigation_requests WHERE request_id = $1 FOR UPDATE SKIP LOCKED";

    /* #6009: the module's procedure stats around its change ($2, the new modify_date), split by collection_time against it: the 24 hours
       before it and from it up to now ($3). Per side: how many collections, executions, and the CPU and elapsed time those executions
       took (microseconds), and the newest modify_date a row of that side carries (NULL when none does). Runs once per wake and reads a
       bounded span. $1 the request, $2 the change, $3 now, $4 to $6 the stored names DueFollowUpsSql chose (#13608). */
    internal const string DeployCountsSql = @"
SELECT (p.collection_time >= ($2 AT TIME ZONE 'UTC')) AS after_change, count(*), COALESCE(sum(p.delta_execution_count), 0)::bigint,
       COALESCE(sum(p.delta_worker_time), 0)::bigint, COALESCE(sum(p.delta_elapsed_time), 0)::bigint, max(p.module_modify_date)
FROM config.investigation_requests AS r
JOIN collect.procedure_stats AS p ON p.server_id = r.server_id
WHERE r.request_id = $1
  AND p.database_name = $4
  AND p.schema_name = $5
  AND p.object_name = $6
  AND p.collection_time >= ($2 AT TIME ZONE 'UTC') - INTERVAL '" + DeployCountsBeforeHours + @" hours'
  AND p.collection_time <= ($3 AT TIME ZONE 'UTC')
GROUP BY 1";

    /* #6008: the follow-up request copies its source's route, server, family, metric, story path, alert times, life and level, and
       names the source in follow_up_of, as a practice request names its case in practice_of. $1 new id, $2 source, $3 now. */
    internal const string OpenFollowUpSql = @"
INSERT INTO config.investigation_requests
    (request_id, route_id, server_id, server_name, family, first_metric, story_path_hash, first_alert_at, last_alert_at,
     window_until, opened_at, expires_at, lease_minutes, autonomy_level, alert_count, max_severity, follow_up_of, trigger_kind, chat_thread_of)
SELECT $1, r.route_id, r.server_id, r.server_name, r.family, r.first_metric, r.story_path_hash, r.first_alert_at, r.last_alert_at,
       r.window_until, $3, $3 + (r.expires_at - r.opened_at), r.lease_minutes, r.autonomy_level, r.alert_count, r.max_severity, r.request_id,
       " + ChatKindCopySql + @"
FROM config.investigation_requests AS r
WHERE r.request_id = $2
  AND r.state = 'reported'
  AND NOT EXISTS (SELECT 1 FROM config.investigation_requests AS f WHERE f.follow_up_of = r.request_id)
RETURNING route_id, server_id";

    /* #7659: a follow-up and a force check copy trigger_kind and the thread link only from a chat request; any other source opens an alert
       request, as before. The askers are copied after the insert (CopyAskersSql), and an alert request has none. */
    internal const string ChatKindCopySql = @"CASE WHEN r.trigger_kind = 'chat' THEN 'chat' ELSE 'alert' END,
       CASE WHEN r.trigger_kind = 'chat' THEN r.chat_thread_of END";

    /* #6008: the source's alert rows, without the dedup key, so the brief's alerts section reads what the source's read. $1 new, $2 source. */
    internal const string CopyFollowUpAlertsSql = @"
INSERT INTO config.investigation_request_alerts
    (request_id, alert_time, server_id, metric_name, dedup_key, current_value, threshold_value, muted, detail_text, context_json, severity)
SELECT $1, alert_time, server_id, metric_name, NULL, current_value, threshold_value, muted, detail_text, context_json, severity
FROM config.investigation_request_alerts
WHERE request_id = $2";

    internal const string ReportInsertSql = @"
INSERT INTO config.investigation_reports
    (request_id, report_format, agent_id, claim_id, submitted_at, verdict, root_cause, root_cause_found, summary, evidence,
     server_id, metric_name, dedup_key, story_path_hash, family_of, queries_run)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12, $13, $14, $15, $16::jsonb)";

    /* #6004: a report's family_of must name a request; the tool checks it with this before the submit. */
    internal const string RequestExistsSql = @"
SELECT 1 FROM config.investigation_requests WHERE request_id = $1";

    internal const string ReportedSql = @"
UPDATE config.investigation_requests
SET state = 'reported', reported_at = $2, lease_until = NULL
WHERE request_id = $1";

    internal const string SetBriefSql = @"
UPDATE config.investigation_requests
SET brief_format = $3, brief = $4::jsonb
WHERE request_id = $1 AND claim_id = $2 AND state = 'claimed'";

    internal const string ReleaseSql = @"
UPDATE config.investigation_requests
SET state = 'open', claimed_by = NULL, claim_id = NULL, claimed_at = NULL, lease_until = NULL
WHERE request_id = $1 AND claim_id = $2 AND state = 'claimed'";

    /* #5999: the one definition of the registry names an investigation request answers with: the display name falls back to the
       registry's server name and then to the name the request was opened with (so it is never null: that column is NOT NULL), and
       the instance name is the registry's server name, null once the server has left the registry. <paramref name="requests"/> is
       the alias of config.investigation_requests and <paramref name="registry"/> the alias of the LEFT JOINed collect.servers. The
       three reads here and the brief reader alias this text, so the list, the reports, the long-poll and the brief cannot disagree
       about the fallback. Read as the last two ordinals of each statement. */
    public static string RegistryNamesSelect(string requests, string registry) =>
        $"COALESCE({registry}.display_name, {registry}.server_name, {requests}.server_name) AS registry_display_name, "
        + $"{registry}.server_name AS registry_instance_name";

    /* #6551: a change-watch request's alert detail (the text its first alert row carries), NULL for every other request. A
       change-watch request has no row in the alert history, so this is what lets the list and the wait answer triage it before a
       claim. <paramref name="requests"/> is the alias of config.investigation_requests. */
    internal static string ChangeWatchDetailSelect(string requests) =>
        $"CASE WHEN {requests}.trigger_kind = '{InvestigationTriggerKinds.ChangeWatch}' THEN "
        + $"(SELECT a.detail_text FROM config.investigation_request_alerts AS a WHERE a.request_id = {requests}.request_id "
        + "ORDER BY a.alert_time, a.dedup_key LIMIT 1) END AS change_watch_detail";

    /* #9485: which journal rows of a request a reader may hand out. A request that was never held delivers as always. A held request
       delivers nothing while it is held, and once released delivers its hold_released row and every row journaled after it. The rows
       journaled while it was held (its opened and joined rows, and the joined row of the late join that released it) stay back, so a
       released request reaches the route once, as hold_released. The release row is found by its once key (unique index), and rows
       compare by journal_id, which only grows, so a row journaled at the release's own timestamp is ordered correctly. `j` is the
       journal row and `r` its request. */
    internal const string DeliverableAfterReleaseSql = @"(r.held_window_id IS NULL
       OR (r.hold_released_at IS NOT NULL
           AND j.journal_id >= (SELECT h.journal_id FROM config.investigation_journal AS h
                                WHERE h.once_key = 'hold_released:' || r.request_id::text)))";

    /* #5822, #6003: the long-poll's catch-up read. Every request event (InvestigationEvents.Kinds, $4) journaled after $1 on the
       routes in $2 (all routes when NULL), oldest first, whatever the request's state now: it answers what happened, and the
       claim decides what is still claimable. An open is its request's "opened" row. */
    internal static readonly string OpenedSinceSql = $@"
SELECT r.request_id, r.route_id, r.server_name, r.family, r.opened_at,
       {RegistryNamesSelect("r", "sv")},
       j.event_id, j.event, j.event_time, j.detail::text, r.practice_of,
       {ChangeWatchDetailSelect("r")}
FROM config.investigation_journal AS j
JOIN config.investigation_requests AS r ON r.request_id = j.request_id
LEFT JOIN collect.servers AS sv ON sv.server_id = r.server_id
WHERE j.event_time > $1
  AND j.event = ANY ($4)
  AND ($2::integer[] IS NULL OR r.route_id = ANY ($2))
  AND {DeliverableAfterReleaseSql}
ORDER BY j.event_time, j.event_id
LIMIT $3";

    /* #6003: the events not yet delivered to their agent route, journaled after $1, oldest first. An event counts as delivered
       once its delivery mark (once key delivered:<event_id>) exists, so a replay of the same event id is never sent again. */
    internal const string PendingDeliverySql = @"
SELECT j.journal_id, j.event_id, j.event, j.event_time, r.request_id, r.route_id, r.server_id, r.server_name, r.family,
       j.reason, j.detail::text, r.practice_of
FROM config.investigation_journal AS j
JOIN config.investigation_requests AS r ON r.request_id = j.request_id
WHERE j.event_time > $1
  AND j.event = ANY ($2)
  AND " + DeliverableAfterReleaseSql + @"
  AND NOT EXISTS (SELECT 1 FROM config.investigation_journal AS d
                  WHERE d.once_key = 'delivered:' || j.event_id::text)
ORDER BY j.journal_id
LIMIT $3";

    /* #6003, D8: requests that expired with no agent holding them, or that ran out of claims, journaled after $1, whose fallback has not been
       sent. An expired request still takes the report of its last claim, and a reported one needs no fallback. */
    internal const string UnclaimedExpiriesSql = @"
SELECT r.request_id, r.route_id, r.server_id, r.server_name, r.family, r.first_metric, r.opened_at, j.event_time, j.event
FROM config.investigation_journal AS j
JOIN config.investigation_requests AS r ON r.request_id = j.request_id
WHERE j.event IN ('expired', 'claims_exhausted')
  AND j.event_time > $1
  AND r.state <> 'reported'
  AND r.practice_of IS NULL
  AND (r.held_window_id IS NULL OR r.hold_released_at IS NOT NULL)
  AND (j.event = 'claims_exhausted' OR COALESCE((j.detail ->> 'unclaimed')::boolean, false))
  AND NOT EXISTS (SELECT 1 FROM config.investigation_journal AS f
                  WHERE f.once_key = 'fallback:' || r.request_id::text)
ORDER BY j.journal_id
LIMIT $2";

    /* The live requests the resolved sweep looks at (#6003). $1 is now. */
    private const string ResolvablePredicate = @"
    r.state IN ('open', 'claimed', 'reported')
    AND r.practice_of IS NULL
    AND r.trigger_kind <> 'chat'
    AND r.opened_at > $1 - interval '2 days'
    AND NOT " + RequestResolvedPredicate;

    /* The resolution rows since each server's first linked alert, oldest request included: a follow-up copies alerts that can be
       weeks old, so the bound is never a fixed window. The second bound on h.alert_time saves the per-row work on older rows.
       Server id 0 is every unregistered server, so there the name decides too. C# reads context_json, whatever its escaping. */
    internal const string ResolveClearsSql = @"
WITH s AS (SELECT r.server_id, CASE WHEN r.server_id = 0 THEN r.server_name END AS server_name,
                  min(a.alert_time) AT TIME ZONE 'UTC' AS first_alert
           FROM config.investigation_requests AS r
           JOIN config.investigation_request_alerts AS a ON a.request_id = r.request_id
           WHERE " + ResolvablePredicate + @"
           GROUP BY 1, 2)
SELECT s.server_id, s.server_name, h.alert_time, h.context_json
FROM s
JOIN config.config_alert_log AS h
  ON h.server_id = s.server_id
 AND (s.server_id <> 0 OR h.server_name = s.server_name)
 AND h.alert_time > s.first_alert
 AND h.alert_time > (SELECT min(first_alert) FROM s)
 AND strpos(h.context_json, 'Resolves') > 0";

    /* The linked alerts of the requests on the servers that had a clear ($2), each with its newest time. A context that names no
       subject decides nothing, so those alerts come back as one row per metric. */
    internal const string ResolveFiresSql = @"
SELECT r.request_id, r.server_id, CASE WHEN r.server_id = 0 THEN r.server_name END AS server_name, a.metric_name,
       max(a.alert_time) AT TIME ZONE 'UTC' AS last_alert,
       CASE WHEN strpos(a.context_json, 'FiredSubject') > 0 THEN a.context_json END AS fired_context
FROM config.investigation_requests AS r
JOIN config.investigation_request_alerts AS a ON a.request_id = r.request_id
WHERE r.server_id = ANY($2)
  AND " + ResolvablePredicate + @"
GROUP BY 1, 2, 3, 4, 6";

    /* The group of each request in $1, as GroupLockSql names it, in one fixed order so that two sweeps never wait on each other. */
    internal static readonly string ResolveGroupsSql = @"
SELECT DISTINCT r.server_id, r.family, CASE WHEN r.server_id = 0 THEN r.server_name ELSE '' END AS server_name,
       CASE WHEN r.server_id = 0 THEN " + ExternalSourceSql("r.first_metric") + @" ELSE '' END AS external_source
FROM config.investigation_requests AS r
WHERE r.request_id = ANY($1)
ORDER BY 1, 2, 3, 4";

    /* Journals resolved once per clear: the first row's key is resolved:<request_id>, a later row's adds its number. The state is
       checked again: the candidates were read a moment ago. */
    internal const string ResolveInsertSql = @"
INSERT INTO config.investigation_journal (event_time, request_id, route_id, server_id, event, actor, once_key)
SELECT $1, r.request_id, r.route_id, r.server_id, 'resolved', 'service',
       'resolved:' || r.request_id::text
       || (SELECT CASE WHEN count(*) = 0 THEN '' ELSE ':' || (count(*) + 1)::text END
           FROM config.investigation_journal AS e
           WHERE e.request_id = r.request_id AND e.event = 'resolved')
FROM config.investigation_requests AS r
WHERE r.request_id = ANY($2)
  AND r.state IN ('open', 'claimed', 'reported')
  AND r.practice_of IS NULL
  AND NOT " + RequestResolvedPredicate + @"
ON CONFLICT (once_key) WHERE once_key IS NOT NULL DO NOTHING";

    internal static readonly string ListSql = $@"
SELECT request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, alert_count,
       effective_state, opened_at, expires_at, claimed_by, lease_until, claim_count, reported_at, practice_of,
       registry_display_name, registry_instance_name, change_watch_detail,
       hold_window_id, hold_reason, hold_ends_at, hold_released
FROM (
    SELECT r.*,
           CASE
               WHEN r.state IN ('open', 'claimed') AND r.expires_at <= $1 THEN 'expired'
               WHEN r.state = 'claimed' AND r.lease_until < $1 AND r.claim_count >= 3 THEN 'expired'
               WHEN r.state = 'open' AND r.claim_count >= 3 THEN 'expired'
               WHEN r.state = 'claimed' AND r.lease_until < $1 THEN 'open'
               ELSE r.state
           END AS effective_state,
           {RegistryNamesSelect("r", "sv")},
           {ChangeWatchDetailSelect("r")},
           r.held_window_id AS hold_window_id, w.reason AS hold_reason, w.ends_at AS hold_ends_at, r.hold_released_at AS hold_released
    FROM config.investigation_requests AS r
    LEFT JOIN collect.servers AS sv ON sv.server_id = r.server_id
    LEFT JOIN config.investigation_change_windows AS w ON w.window_id = r.held_window_id
    WHERE ($3::integer IS NULL OR r.server_id = $3)
      AND ($4::text IS NULL OR r.family = $4)
      AND ($6::integer[] IS NULL OR r.server_id = ANY($6))
      AND ($8::uuid[] IS NULL OR r.request_id = ANY($8))
      AND ($7::text IS NULL
           OR ($7 = '{InvestigationChangeWindows.HeldOnly}' AND r.held_window_id IS NOT NULL AND r.hold_released_at IS NULL)
           OR ($7 = '{InvestigationChangeWindows.HeldExclude}' AND (r.held_window_id IS NULL OR r.hold_released_at IS NOT NULL)))
) AS s
WHERE ($2::text IS NULL OR s.effective_state = $2)
ORDER BY s.opened_at DESC, s.request_id
LIMIT $5";

    /* #5632 Phase A, L6: a claim made with the caller's own claim id renews its lease, capped at the request's expiry. */
    internal const string RenewSql = @"
UPDATE config.investigation_requests
SET lease_until = least($3 + make_interval(mins => lease_minutes), expires_at)
WHERE request_id = $1
  AND claim_id = $2
  AND state = 'claimed'
  AND lease_until >= $3
  AND expires_at > $3
RETURNING lease_until";

    internal const string ClaimHolderSql = @"
SELECT claimed_by
FROM config.investigation_requests
WHERE request_id = $1
  AND claim_id = $2";

    /* get_notification_routes: each route's use, the requests that count toward its limits in the last hour and day. */
    internal const string RouteUseSql = @"
SELECT route_id,
       count(*) FILTER (WHERE opened_at > $1 - interval '1 hour'),
       count(*)
FROM config.investigation_requests
WHERE opened_at > $1 - interval '1 day'
  AND " + CountsTowardRouteLimitSql + @"
GROUP BY route_id";

    internal const string RefusalServerSql = @"
SELECT server_id
FROM config.investigation_requests
WHERE request_id = $1";

    /* The note an agent proposes with its report: pending until a person approves it. It carries the request's server,
       story path and first alert, so an approved note reaches the next brief of the same story. */
    internal const string ProposedNoteSql = @"
INSERT INTO config.investigation_notes (server_id, story_path_hash, dedup_key, metric_name, note_text, author, source_request_id)
SELECT r.server_id, r.story_path_hash, r.first_dedup_key, r.first_metric, $2, $3, r.request_id
FROM config.investigation_requests AS r
WHERE r.request_id = $1";

    /* #5903: the pending notes for the approve screen, with the request that proposed each (server name, family). A note past
       its expires_at is not listed: the brief read drops it (state = 'approved' AND expires_at > now), so an approval of it
       would do nothing. $1 the limit, $2 now. */
    internal const string PendingNotesSql = @"
SELECT n.note_id, n.server_id, r.server_name, n.metric_name, r.family, n.story_path_hash, n.note_text, n.author,
       n.source_request_id, n.created_at, n.expires_at
FROM config.investigation_notes AS n
LEFT JOIN config.investigation_requests AS r ON r.request_id = n.source_request_id
WHERE n.state = 'pending' AND n.expires_at > $2
ORDER BY n.created_at, n.note_id
LIMIT $1";

    /* #5903: a decision lands only on a pending note, so a second click or a second viewer changes nothing. An expired
       note is never approved: no brief would carry it. $1 note, $2 the new state, $3 who. The time is the store's clock (now()),
       returned for the journal row. */
    internal const string DecideNoteSql = @"
UPDATE config.investigation_notes
SET state = $2, decided_by = $3, decided_at = now()
WHERE note_id = $1 AND state = 'pending' AND ($2 <> 'approved' OR expires_at > now())
RETURNING source_request_id, server_id, decided_at";

    internal static string ReportsRequestsSql => ReportsRequestsSelect + @"
WHERE ($2::uuid IS NULL OR r.request_id = $2)
  AND ($3::integer IS NULL OR r.server_id = $3)
  AND ($2::uuid IS NOT NULL OR r.opened_at >= $4)
  AND ($6::integer[] IS NULL OR r.server_id = ANY($6))
ORDER BY r.opened_at DESC, r.request_id
LIMIT $5";

    /// <summary>The request columns <see cref="ReportsRequestRow"/> reads, shared by the report read and the feedback export (#6236).
    /// $1 is now, as the state is computed.</summary>
    internal static readonly string ReportsRequestsSelect = $@"
SELECT r.request_id, r.route_id, r.server_id, r.server_name, r.family, r.first_metric, r.first_alert_at, r.last_alert_at,
       r.alert_count,
       CASE
           WHEN r.state IN ('open', 'claimed') AND r.expires_at <= $1 THEN 'expired'
           WHEN r.state = 'claimed' AND r.lease_until < $1 AND r.claim_count >= 3 THEN 'expired'
           WHEN r.state = 'open' AND r.claim_count >= 3 THEN 'expired'
           WHEN r.state = 'claimed' AND r.lease_until < $1 THEN 'open'
           ELSE r.state
       END AS effective_state,
       r.opened_at, r.expires_at, r.claimed_by, r.lease_until, r.claim_count, r.reported_at, r.brief::text, r.practice_of,
       {RegistryNamesSelect("r", "sv")},
       r.held_window_id, w.reason, w.ends_at, r.hold_released_at
FROM config.investigation_requests AS r
LEFT JOIN collect.servers AS sv ON sv.server_id = r.server_id
LEFT JOIN config.investigation_change_windows AS w ON w.window_id = r.held_window_id";

    /* #5918: the one definition of "a LIVE practice request": a practice request that reads open or claimed (the computed state,
       as ListSql computes it), so a submitted, released-to-expiry or expired practice is not live. It returns
       (request_id, practice_of, opened_at). <paramref name="nowParameter"/> is the positional parameter that holds now ($1).
       The hider (LivePracticeReplaysSql), the brief reader's earlier reports and links, and the practice store's "already live"
       check all alias this text, so they cannot disagree about what is live. */
    public static string LivePracticeRequestsSql(string nowParameter) => $@"
SELECT s.request_id, s.practice_of, s.opened_at
FROM (
    SELECT r.request_id, r.practice_of, r.opened_at,
           CASE
               WHEN r.state IN ('open', 'claimed') AND r.expires_at <= {nowParameter} THEN 'expired'
               WHEN r.state = 'claimed' AND r.lease_until < {nowParameter} AND r.claim_count >= 3 THEN 'expired'
               WHEN r.state = 'open' AND r.claim_count >= 3 THEN 'expired'
               WHEN r.state = 'claimed' AND r.lease_until < {nowParameter} THEN 'open'
               ELSE r.state
           END AS effective_state
    FROM config.investigation_requests AS r
    WHERE r.practice_of IS NOT NULL
) AS s
WHERE s.effective_state IN ('open', 'claimed')";

    /* #5918: the cases a LIVE practice request replays. $1 now. */
    internal static readonly string LivePracticeReplaysSql =
        "SELECT DISTINCT lp.practice_of FROM (" + LivePracticeRequestsSql("$1") + ") AS lp";

    internal const string ReportsSql = @"
SELECT request_id, report_format, agent_id, submitted_at, verdict, root_cause, root_cause_found, summary, evidence::text,
       family_of, queries_run::text
FROM config.investigation_reports
WHERE request_id = ANY($1)
ORDER BY submitted_at DESC";

    /* #5914: a report's links are its request's link_recorded journal rows, read whole (at most MaxLinks per request), so
       the journal page's limit never drops one. ReportsJournalSql excludes the event for the same reason: these rows are
       served in full here, and leaving them in the capped newest-first page would spend it twice on one fact (a link sorts
       above its own reported row, so 100 reported requests with two links each would fill a 200-row page with links alone). */
    internal const string ReportLinksSql = @"
SELECT request_id, detail::text
FROM config.investigation_journal
WHERE request_id = ANY($1)
  AND event = 'link_recorded'
ORDER BY journal_id";

    internal const string ReportsJournalSql = @"
SELECT event_time, request_id, server_id, event, actor, reason, detail::text
FROM config.investigation_journal
WHERE request_id = ANY($1)
  AND event <> 'link_recorded'
ORDER BY event_time DESC, journal_id DESC
LIMIT $2";

    internal const string SweepLapsedSql = @"
INSERT INTO config.investigation_journal (event_time, request_id, server_id, event, actor, reason, once_key)
SELECT $1, r.request_id, r.server_id, 'lease_expired', 'service', r.claimed_by, 'lease_expired:' || r.claim_id::text
FROM config.investigation_requests AS r
WHERE r.state = 'claimed' AND r.lease_until < $1
ON CONFLICT (once_key) WHERE once_key IS NOT NULL DO NOTHING";

    /* #6003: the row names the request's route, and its detail says whether an agent held the request when it expired
       (unclaimed), which is what sends the D8 fallback. A claimed request whose lease lapsed counts as unclaimed: the lapse
       is journaled but leaves the state claimed, and a reported request is never due, so no agent was working on it. */
    internal const string SweepExpireSql = @"
WITH due AS (
    SELECT request_id, state = 'open' OR (state = 'claimed' AND lease_until < $1) AS unclaimed
    FROM config.investigation_requests
    WHERE (state IN ('open', 'claimed') AND expires_at <= $1)
       OR (state = 'claimed' AND lease_until < $1 AND claim_count >= 3)
       OR (state = 'open' AND claim_count >= 3)
    FOR UPDATE
),
expired AS (
    UPDATE config.investigation_requests AS r
    SET state = 'expired'
    FROM due AS d
    WHERE r.request_id = d.request_id
    RETURNING r.request_id, r.route_id, r.server_id, r.expires_at > $1 AS exhausted, d.unclaimed
)
INSERT INTO config.investigation_journal (event_time, request_id, route_id, server_id, event, actor, detail, once_key)
SELECT $1, e.request_id, e.route_id, e.server_id, CASE WHEN e.exhausted THEN 'claims_exhausted' ELSE 'expired' END, 'service',
       jsonb_build_object('unclaimed', e.unclaimed), 'expired:' || e.request_id::text
FROM expired AS e
ON CONFLICT (once_key) WHERE once_key IS NOT NULL DO NOTHING";

    private readonly NpgsqlDataSource _dataSource;
    private readonly NpgsqlDataSource? _agentActionSource;
    private readonly int _commandTimeoutSeconds;
    private readonly Func<DateTime> _utcNow;

    /// <summary>The data source <see cref="RunAgentActionAsync"/> runs on: the store owner's, when the caller gave one. The journal rows an agent
    /// action writes (<see cref="AgentActionEvents"/>) are the owner's alone, so the whole change, its checks and its rows, runs on that login. The
    /// gate's asker kind read (<see cref="AskersHoldKindSql"/>) and the agent's message (<see cref="PostAgentMessageAsync"/>) run on it too: the asker
    /// table and the <see cref="AgentMessage"/> row are the owner's, which the mcp login neither reads nor writes.</summary>
    private NpgsqlDataSource AgentActionSource => _agentActionSource ?? _dataSource;

    /// <summary>
    /// <paramref name="dataSource"/> needs write access to the investigation tables: owner for open, join and sweep, owner or
    /// <c>mcp</c> for claim and submit. <paramref name="agentActionSource"/> is the owner's source for
    /// <see cref="RunAgentActionAsync"/>, because the journal's trigger keeps the <c>mcp</c> login from writing agent action rows
    /// (#6569). Null uses <paramref name="dataSource"/>.
    /// </summary>
    public InvestigationRequestStore(NpgsqlDataSource dataSource, int commandTimeoutSeconds, Func<DateTime>? utcNow = null,
        NpgsqlDataSource? agentActionSource = null)
    {
        _dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
        _agentActionSource = agentActionSource;
        _commandTimeoutSeconds = commandTimeoutSeconds;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    private DateTime Now() => DateTime.SpecifyKind(_utcNow(), DateTimeKind.Utc);

    /// <summary>
    /// Opens a request for <paramref name="alert"/>, joins it to one of the same server and family, or refuses at the route's limit,
    /// in one transaction. See the class remarks for the locks.
    /// </summary>
    /// <remarks>
    /// <para>A join needs the alert inside the sliding <c>window_until</c> (see <c>FindJoinSql</c>). A dedup key never decides a
    /// join: the send path's key falls back to <c>{server}:{metric}</c>, which would join every later alert of that metric.</para>
    /// <para>A closed request is final. A reported one takes only a quiet join (<see cref="InvestigationEvents.QuietJoin"/>,
    /// delivered by no reader, no state or report change): same metric, severity not above <c>max_severity</c>, no <c>resolved</c>
    /// journal row (#6003). The send path's cooldown cannot decide this, because the join runs before the throttle (#5821).</para>
    /// </remarks>
    public async Task<InvestigationOpenResult> OpenOrJoinAsync(InvestigationAlert alert, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(alert);
        var now = Now();
        var alertTime = DateTime.SpecifyKind(alert.AlertTimeUtc, DateTimeKind.Utc);
        var keys = alert.DedupKeys.Where(k => !string.IsNullOrEmpty(k)).Distinct(StringComparer.Ordinal).ToArray();

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await ExecAsync(connection, transaction, GroupLockSql, cancellationToken,
            P(alert.ServerId), P(alert.Family), P(alert.ServerName), P(ExternalSourceOf(alert.MetricName)));

        var severity = AlertSeverityWord(alert.Severity);
        Guid? joinId = null;
        string? maxSeverity = null;
        var newMetric = false;
        var wasResolved = false;
        /* #6234: a change-watch request is its own incident; it joins nothing, and FindJoinSql never finds one. */
        if (string.Equals(alert.TriggerKind, InvestigationTriggerKinds.Alert, StringComparison.Ordinal))
        {
            await using var find = Command(connection, transaction, FindJoinSql,
                P(alert.ServerId), P(alert.Family), P(now), P(alertTime), P(alert.MetricName), P(severity),
                P(alert.ServerName), P(ExternalSourceOf(alert.MetricName)));
            await using var found = await find.ExecuteReaderAsync(cancellationToken);
            if (await found.ReadAsync(cancellationToken))
            {
                joinId = found.GetGuid(0);
                maxSeverity = found.IsDBNull(1) ? null : found.GetString(1);
                newMetric = !found.GetBoolean(2);
                wasResolved = found.GetBoolean(3);
            }
        }

        if (joinId is Guid join)
        {
            /* #6003, D6: a join is an event only when it brings a new metric or a higher severity, or when it follows a resolved mark; any other join is
               journaled as a quiet join, which neither reader delivers. */
            var evented = InvestigationEvents.JoinIsEvent(newMetric, maxSeverity, severity, wasResolved);
            var newMax = InvestigationEvents.SeverityRank(severity) > InvestigationEvents.SeverityRank(maxSeverity)
                ? severity
                : maxSeverity ?? severity;
            await ExecAsync(connection, transaction, JoinSql, cancellationToken, P(join), P(alertTime), P(alert.MetricName),
                P((short)alert.AutonomyLevel), P(newMax));
            await InsertAlertRowsAsync(connection, transaction, join, alert, alertTime, keys, cancellationToken);
            await JournalAsync(connection, transaction, now, join, alert.RouteId, alert.ServerId,
                evented ? InvestigationEvents.Joined : InvestigationEvents.QuietJoin, "service",
                alert.MetricName, evented ? JoinDetail(newMetric, severity) : null, null, cancellationToken);
            /* #9485: a join after the window's tail releases the hold. Only an alert request is ever joined (FindJoinSql), so a held
               change-watch request, which joins nothing, stays held until it expires or is claimed. */
            long? releasedWindow = null;
            await using (var release = Command(connection, transaction, ReleaseHoldSql, P(join), P(alertTime), P(now)))
            {
                if (await release.ExecuteScalarAsync(cancellationToken) is long windowId)
                {
                    releasedWindow = windowId;
                }
            }

            if (releasedWindow is long releasedFrom)
            {
                await JournalAsync(connection, transaction, now, join, alert.RouteId, alert.ServerId, InvestigationEvents.HoldReleased, "service",
                    alert.MetricName, HoldReleasedDetail(releasedFrom, alert.MetricName, alertTime), InvestigationEvents.HoldReleasedOnceKey(join),
                    cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            return new InvestigationOpenResult(InvestigationOpenOutcome.Joined, join) { Evented = evented || releasedWindow is not null };
        }

        await ExecAsync(connection, transaction, RouteLockSql, cancellationToken, P(RouteLockKey), P(alert.RouteId));

        long lastHour, lastDay;
        await using (var count = Command(connection, transaction, CountRouteSql, P(alert.RouteId), P(now)))
        await using (var reader = await count.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);
            lastHour = reader.GetInt64(0);
            lastDay = reader.GetInt64(1);
        }

        if (lastHour >= alert.MaxPerHour || lastDay >= alert.MaxPerDay)
        {
            var which = lastHour >= alert.MaxPerHour ? "hourly" : "daily";
            var detail = string.Create(CultureInfo.InvariantCulture,
                $"{{\"limit\":\"{which}\",\"last_hour\":{lastHour},\"last_day\":{lastDay},\"max_per_hour\":{alert.MaxPerHour},\"max_per_day\":{alert.MaxPerDay}}}");
            var onceKey = string.Create(CultureInfo.InvariantCulture, $"limit_reached:{alert.RouteId}:{now:yyyy-MM-ddTHH}");
            await JournalAsync(connection, transaction, now, null, alert.RouteId, alert.ServerId, "limit_reached", "service",
                which, detail, onceKey, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return new InvestigationOpenResult(InvestigationOpenOutcome.LimitReached, null);
        }

        var requestId = Guid.NewGuid();
        bool held;
        await using (var open = Command(connection, transaction, OpenSql,
            P(requestId), P(alert.RouteId), P(alert.ServerId), P(alert.ServerName), P(alert.Family), P(alert.MetricName),
            PNullable(keys.FirstOrDefault()), PNullable(alert.StoryPathHash), P(alertTime), P(now), P(alert.ExpiryMinutes),
            P(alert.LeaseMinutes), P((short)alert.AutonomyLevel), P(severity), P(alert.TriggerKind),
            new NpgsqlParameter<long?> { TypedValue = alert.HeldWindowId, NpgsqlDbType = NpgsqlDbType.Bigint }))
        {
            /* #9485: the INSERT says which window held the request, so the caller knows not to wake the long-poll for it. */
            held = await open.ExecuteScalarAsync(cancellationToken) is long;
        }
        await InsertAlertRowsAsync(connection, transaction, requestId, alert, alertTime, keys, cancellationToken);
        await JournalAsync(connection, transaction, now, requestId, alert.RouteId, alert.ServerId, "opened", "service",
            alert.MetricName, null, null, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new InvestigationOpenResult(InvestigationOpenOutcome.Opened, requestId) { Evented = true, Held = held };
    }

    /// <summary>The stored severity word: critical, or warning for anything else (null included).</summary>
    private static string AlertSeverityWord(string? severity) =>
        string.Equals(severity, InvestigationEvents.Critical, StringComparison.Ordinal) ? InvestigationEvents.Critical : InvestigationEvents.Warning;

    /// <summary>#9485: what a <c>hold_released</c> event names: the window that held the request, and the joining alert's metric and time.</summary>
    private static string HoldReleasedDetail(long windowId, string metric, DateTime alertTime) =>
        new JsonObject
        {
            ["window_id"] = windowId,
            ["metric"] = metric,
            ["alert_time"] = alertTime.ToString("O", CultureInfo.InvariantCulture),
        }.ToJsonString();

    /// <summary>What a <c>joined</c> event says it brought: a new metric, a higher severity, or both.</summary>
    private static string JoinDetail(bool newMetric, string severity) =>
        "{\"new_metric\":" + (newMetric ? "true" : "false") + ",\"severity\":\"" + severity + "\"}";

    /// <summary>
    /// Claims <paramref name="requestId"/> for <paramref name="agentId"/> with one conditional UPDATE. A refusal is journaled once
    /// per request and reason (an unknown id once per hour). An invalid agent id or a full agent journal is refused first.
    /// The <c>claimed</c> row's reason is null: the claim id is a lease identity and lives only in <c>once_key</c>, which no reader
    /// returns (#5632).
    /// </summary>
    public Task<InvestigationClaimResult> ClaimAsync(Guid requestId, string agentId, CancellationToken cancellationToken = default) =>
        ClaimAsync(requestId, agentId, allowReclaim: false, cancellationToken);

    /// <summary>The claim, with <paramref name="allowReclaim"/> (#6576, #6586 review): true only when <paramref name="agentId"/> is bound to the caller's named agent token (#6542),
    /// so the same agent id holding the live lease gets its claim id back. An agent id on the legacy token is free text, and claimed_by is
    /// published by list_investigation_requests, so there the same call answers already_claimed.</summary>
    public async Task<InvestigationClaimResult> ClaimAsync(Guid requestId, string agentId, bool allowReclaim, CancellationToken cancellationToken = default)
    {
        if (!InvestigationRules.IsValidAgentId(agentId))
        {
            await RecordRefusalAsync(requestId, InvestigationRules.InvalidAgentId, "claim", "agent_id_invalid", null, cancellationToken);
            return new InvestigationClaimResult(InvestigationClaimOutcome.AgentIdInvalid, null, null, 0, "agent_id_invalid");
        }

        var now = Now();
        var claimId = Guid.NewGuid();
        var actor = "agent:" + agentId;

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        /* #6576: before the journal cap, like a renewal: it writes no journal row. The same agent id that holds the live lease gets
           its claim id back; any other agent id falls through to the claim below and is refused as before. */
        if (allowReclaim)
        {
            await using (var reclaim = Command(connection, transaction, ReclaimSql, P(requestId), P(agentId), P(now)))
            await using (var reader = await reclaim.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
                {
                    var heldClaim = reader.GetGuid(0);
                    var heldLease = DateTime.SpecifyKind(reader.GetFieldValue<DateTime>(1), DateTimeKind.Utc);
                    var heldCount = reader.GetInt32(2);
                    await reader.DisposeAsync();
                    await transaction.CommitAsync(cancellationToken);
                    return new InvestigationClaimResult(InvestigationClaimOutcome.Reclaimed, heldClaim, heldLease, heldCount, null);
                }
            }
        }

        if (await JournalCappedAsync(connection, transaction, now, requestId, actor, "claim", cancellationToken))
        {
            await transaction.CommitAsync(cancellationToken);
            return new InvestigationClaimResult(InvestigationClaimOutcome.JournalCapped, null, null, 0, "journal_capped");
        }

        await using (var claim = Command(connection, transaction, ClaimSql, P(requestId), P(agentId), P(claimId), P(now)))
        await using (var reader = await claim.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                var leaseUntil = reader.GetFieldValue<DateTime>(0);
                var claimCount = reader.GetInt32(1);
                var serverId = reader.GetInt32(2);
                await reader.DisposeAsync();
                await JournalAsync(connection, transaction, now, requestId, null, serverId, "claimed", actor,
                    null, null, "claimed:" + claimId.ToString(), cancellationToken);
                await transaction.CommitAsync(cancellationToken);
                return new InvestigationClaimResult(InvestigationClaimOutcome.Claimed, claimId, leaseUntil, claimCount, null);
            }
        }

        InvestigationClaimOutcome outcome;
        string reason;
        int count = 0;
        int? server = null;
        await using (var why = Command(connection, transaction, ClaimWhySql, P(requestId)))
        await using (var reader = await why.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                outcome = InvestigationClaimOutcome.NotFound;
                reason = "not_found";
            }
            else
            {
                var state = reader.GetString(0);
                DateTime? leaseUntil = reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTime>(1);
                count = reader.GetInt32(2);
                var expiresAt = reader.GetFieldValue<DateTime>(3);
                server = reader.GetInt32(4);
                (outcome, reason) = state switch
                {
                    "claimed" when leaseUntil >= now && expiresAt > now => (InvestigationClaimOutcome.AlreadyClaimed, "already_claimed"),
                    "reported" => (InvestigationClaimOutcome.NotOpen, "reported"),
                    "closed" => (InvestigationClaimOutcome.NotOpen, "closed"),
                    _ when expiresAt <= now || state == "expired" => (InvestigationClaimOutcome.NotOpen, "expired"),
                    _ when count >= InvestigationRules.MaxClaims => (InvestigationClaimOutcome.NotOpen, "claim_limit"),
                    _ => (InvestigationClaimOutcome.NotOpen, state),
                };
            }
        }

        /* A refusal for an unknown id names no request row, so no request's cap bounds it: it is journaled once per hour
           (#5632 review round 1, L3), not once per guessed id. */
        var onceKey = outcome == InvestigationClaimOutcome.NotFound
            ? string.Create(CultureInfo.InvariantCulture, $"refused:claim:not_found:{now:yyyy-MM-ddTHH}")
            : "refused:claim:" + requestId.ToString() + ":" + reason;
        await JournalAsync(connection, transaction, now, outcome == InvestigationClaimOutcome.NotFound ? null : requestId, null, server,
            "refused", actor, "claim:" + reason, null, onceKey, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new InvestigationClaimResult(outcome, null, null, count, reason);
    }

    /// <summary>
    /// Stores the brief composed for the current claim. False when <paramref name="claimId"/> no longer holds the request.
    /// </summary>
    public async Task<bool> SetBriefAsync(Guid requestId, Guid claimId, short briefFormat, string briefJson, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(briefJson);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, SetBriefSql, P(requestId), P(claimId), P(briefFormat), P(briefJson));
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>
    /// Returns a request whose claim could not be served (the brief failed to compose) to <c>open</c>. The claim stays counted
    /// (#5632), so a brief that keeps failing cannot claim and release forever: after the third claim the UPDATE refuses and the
    /// sweep expires the request, journaling <c>claims_exhausted</c> once. False when <paramref name="claimId"/> does not hold
    /// the request.
    /// </summary>
    public async Task<bool> ReleaseAsync(Guid requestId, Guid claimId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, ReleaseSql, P(requestId), P(claimId));
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    /// <summary>
    /// Accepts the current claim's report while the request is claimed (lease live or lapsed) or expired under that claim, until a
    /// newer claim supersedes it. A refusal is journaled once per request and reason, never per claim id, so guessed claim ids
    /// cannot fill the agent journal (#5632). An invalid agent id or a full agent journal is refused first.
    /// </summary>
    public async Task<InvestigationSubmitOutcome> SubmitAsync(InvestigationReportSubmission report, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(report);
        if (!InvestigationRules.IsValidAgentId(report.AgentId))
        {
            await RecordRefusalAsync(report.RequestId, InvestigationRules.InvalidAgentId, "submit", "agent_id_invalid", null, cancellationToken);
            return InvestigationSubmitOutcome.AgentIdInvalid;
        }

        /* #5914: the tool layer's link rule again, before any write. */
        InvestigationReportLinks.ThrowIfInvalid(report.Links, nameof(report));
        /* #6004: and the queries_run caps, never clamped. */
        InvestigationReportFields.ThrowIfInvalid(report.QueriesRunJson, nameof(report));
        var now = Now();

        var actor = "agent:" + report.AgentId;

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        string? state = null;
        Guid? currentClaim = null;
        int serverId = 0;
        string? metric = null, dedupKey = null, story = null;
        var routeId = 0;
        await using (var command = Command(connection, transaction, SubmitLockSql, P(report.RequestId)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                state = reader.GetString(0);
                currentClaim = reader.IsDBNull(1) ? null : reader.GetGuid(1);
                serverId = reader.GetInt32(2);
                metric = reader.GetString(3);
                dedupKey = reader.IsDBNull(4) ? null : reader.GetString(4);
                story = reader.IsDBNull(5) ? null : reader.GetString(5);
                routeId = reader.GetInt32(6);
            }
        }

        /* After the row lock, so concurrent submits on one request count in turn. */
        if (state is not null
            && await JournalCappedAsync(connection, transaction, now, report.RequestId, actor, "submit", cancellationToken))
        {
            await transaction.CommitAsync(cancellationToken);
            return InvestigationSubmitOutcome.JournalCapped;
        }

        var outcome = state switch
        {
            null => InvestigationSubmitOutcome.NotFound,
            "reported" => InvestigationSubmitOutcome.AlreadyReported,
            "closed" => InvestigationSubmitOutcome.NotOpen,
            _ when currentClaim != report.ClaimId => InvestigationSubmitOutcome.LeaseLost,
            "claimed" or "expired" => InvestigationSubmitOutcome.Reported,
            _ => InvestigationSubmitOutcome.LeaseLost,
        };

        if (outcome != InvestigationSubmitOutcome.Reported)
        {
            var reason = outcome switch
            {
                InvestigationSubmitOutcome.NotFound => "not_found",
                InvestigationSubmitOutcome.AlreadyReported => "already_reported",
                InvestigationSubmitOutcome.NotOpen => "closed",
                _ => "lease_lost",
            };
            /* An unknown id: once per hour, as for a claim. A known request's refusals are bounded by its agent cap. */
            var onceKey = state is null
                ? string.Create(CultureInfo.InvariantCulture, $"refused:submit:not_found:{now:yyyy-MM-ddTHH}")
                : "refused:submit:" + report.RequestId.ToString() + ":" + reason;
            await JournalAsync(connection, transaction, now, state is null ? null : report.RequestId, null, state is null ? null : serverId,
                "refused", actor, "submit:" + reason, null, onceKey, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return outcome;
        }

        /* #6008: a follow-up time over the route's pending cap refuses the whole report, before anything is written. The route lock
           makes concurrent submits on one route count in turn. */
        if (report.FollowUpAtUtc is not null)
        {
            await ExecAsync(connection, transaction, RouteLockSql, cancellationToken, P(RouteLockKey), P(routeId));
            long pending;
            await using (var count = Command(connection, transaction, PendingFollowUpsSql, P(routeId)))
            {
                pending = (long)(await count.ExecuteScalarAsync(cancellationToken))!;
            }

            if (pending >= InvestigationReportFields.MaxPendingFollowUpsPerRoute)
            {
                return InvestigationSubmitOutcome.FollowUpLimit;
            }
        }

        await ExecAsync(connection, transaction, ReportInsertSql, cancellationToken,
            P(report.RequestId), P(report.ReportFormat), P(report.AgentId), P(report.ClaimId), P(now), P(report.Verdict),
            P(report.RootCause), P(report.RootCauseFound), PNullable(report.Summary), P(report.EvidenceJson), P(serverId),
            PNullable(metric), PNullable(dedupKey), PNullable(story), new NpgsqlParameter<Guid?> { TypedValue = report.FamilyOf, NpgsqlDbType = NpgsqlDbType.Uuid }, PNullable(report.QueriesRunJson));
        if (!string.IsNullOrWhiteSpace(report.ProposedNote))
        {
            await ExecAsync(connection, transaction, ProposedNoteSql, cancellationToken,
                P(report.RequestId), P(report.ProposedNote), P(actor));
        }

        await ExecAsync(connection, transaction, ReportedSql, cancellationToken, P(report.RequestId), P(now));
        if (report.FollowUpAtUtc is { } followUpAt)
        {
            await ExecAsync(connection, transaction, SetFollowUpSql, cancellationToken, P(report.RequestId), P(followUpAt));
            if (report.FollowUpCondition is { } condition)
            {
                await ExecAsync(connection, transaction, SetFollowUpConditionSql, cancellationToken, P(report.RequestId), P(condition));
            }
        }

        await JournalAsync(connection, transaction, now, report.RequestId, null, serverId, "reported", actor,
            report.Verdict, null, null, cancellationToken);
        /* #5914: each link is a link_recorded row under the agent's actor, once per request and URL (the once-key). A
           report is stored once per request, so a request holds at most MaxLinks of them. */
        foreach (var link in InvestigationReportLinks.Distinct(report.Links ?? []))
        {
            await JournalAsync(connection, transaction, now, report.RequestId, null, serverId, InvestigationReportLinks.JournalEvent,
                actor, link.Kind, InvestigationReportLinks.DetailJson(link), InvestigationReportLinks.OnceKey(report.RequestId, link.Url),
                cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return InvestigationSubmitOutcome.Reported;
    }

    /// <summary>True when a request with <paramref name="requestId"/> exists (#6004: what a report's <c>family_of</c> must
    /// name). Writes nothing.</summary>
    /// <inheritdoc />
    public async Task<bool> RequestExistsAsync(Guid requestId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, RequestExistsSql, P(requestId));
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// Renews the lease of <paramref name="claimId"/> on <paramref name="requestId"/> (#5632): only while that claim holds the
    /// request with a live lease, by the route's lease length, never past the request's expiry. Otherwise (lapsed lease, newer
    /// claim, reported or expired request) the caller claims afresh.
    /// </summary>
    public async Task<InvestigationRenewResult> RenewAsync(Guid requestId, Guid claimId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, RenewSql, P(requestId), P(claimId), P(Now()));
        var lease = await command.ExecuteScalarAsync(cancellationToken);
        return lease is DateTime until
            ? new InvestigationRenewResult(true, DateTime.SpecifyKind(until, DateTimeKind.Utc))
            : new InvestigationRenewResult(false, null);
    }

    /// <summary>The agent that holds <paramref name="claimId"/> on <paramref name="requestId"/>, or null when that claim
    /// does not hold it (the submit then answers lease_lost or not_found from the store). Writes nothing.</summary>
    public async Task<string?> ClaimHolderAsync(Guid requestId, Guid claimId, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, ClaimHolderSql, P(requestId), P(claimId));
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>Each route's requests that count toward its limits in the last hour and the last day, by route id; a route with none is
    /// absent. Writes nothing.</summary>
    public async Task<IReadOnlyDictionary<int, (int LastHour, int LastDay)>> RouteUseAsync(CancellationToken cancellationToken = default)
    {
        var use = new Dictionary<int, (int LastHour, int LastDay)>();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, RouteUseSql, P(Now()));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            use[reader.GetInt32(0)] = ((int)reader.GetInt64(1), (int)reader.GetInt64(2));
        }

        return use;
    }

    /// <summary>
    /// #6596: journals an alert on an agent route that opened no request because its story is recurring at this hour
    /// (<see cref="InvestigationEvents.RecurringSkipped"/>). The row has no request id and names the route, server, metric (as
    /// the reason) and story path hash, once per route, server, metric and alert hour.
    /// </summary>
    public async Task RecordRecurringSkipAsync(InvestigationAlert alert, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(alert);
        var alertTime = DateTime.SpecifyKind(alert.AlertTimeUtc, DateTimeKind.Utc);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await JournalAsync(connection, transaction, Now(), null, alert.RouteId, alert.ServerId, InvestigationEvents.RecurringSkipped,
            "service", alert.MetricName, InvestigationEvents.RecurringSkippedDetail(alert.StoryPathHash, alertTime),
            InvestigationEvents.RecurringSkippedOnceKey(alert.RouteId, alert.ServerId, alert.MetricName, alertTime), cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>
    /// Journals a refusal the tool layer decided (an invalid report, an action proposal at Level 1, an unsupported format) once
    /// per request, operation and reason (#5632). An unknown request id is journaled once per hour per reason. An agent id
    /// <see cref="InvestigationRules.IsValidAgentId"/> refuses is journaled as <see cref="InvestigationRules.InvalidAgentId"/>.
    /// </summary>
    public async Task RecordRefusalAsync(Guid requestId, string agentId, string operation, string reason, string? detailJson,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(operation);
        ArgumentException.ThrowIfNullOrEmpty(reason);
        if (!InvestigationRules.IsValidAgentId(agentId))
        {
            agentId = InvestigationRules.InvalidAgentId;
        }

        var now = Now();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        int? serverId = null;
        await using (var command = Command(connection, transaction, RefusalServerSql, P(requestId)))
        {
            if (await command.ExecuteScalarAsync(cancellationToken) is int server)
            {
                serverId = server;
            }
        }

        var onceKey = serverId is null
            ? string.Create(CultureInfo.InvariantCulture, $"refused:{operation}:not_found:{reason}:{now:yyyy-MM-ddTHH}")
            : "refused:" + operation + ":" + requestId.ToString() + ":" + reason;
        await JournalAsync(connection, transaction, now, serverId is null ? null : requestId, null, serverId, "refused",
            "agent:" + agentId, operation + ":" + reason, detailJson, onceKey, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>
    /// One request by id with its stored brief (#5821, the generic webhook's <c>{{investigation_json}}</c>), the state computed
    /// as <see cref="ListAsync"/> computes it. Null when no request has that id. The request half of
    /// <see cref="ReadReportsAsync"/>, without its reports and journal.
    /// </summary>
    public async Task<(InvestigationRequestRow Row, string? Brief)?> ReadRequestAsync(Guid requestId,
        CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, ReportsRequestsSql,
            P(Now()), new NpgsqlParameter<Guid?> { TypedValue = requestId, NpgsqlDbType = NpgsqlDbType.Uuid },
            new NpgsqlParameter<int?> { TypedValue = null, NpgsqlDbType = NpgsqlDbType.Integer }, P(DateTime.MinValue), P(1), ReadServerScopeParameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return (ReportsRequestRow(reader), reader.IsDBNull(16) ? null : reader.GetString(16));
    }

    private static InvestigationRequestRow ReportsRequestRow(NpgsqlDataReader reader) => new(
        reader.GetGuid(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetString(3), reader.GetString(4),
        reader.GetString(5), reader.GetFieldValue<DateTime>(6), reader.GetFieldValue<DateTime>(7), reader.GetInt32(8),
        reader.GetString(9), reader.GetFieldValue<DateTime>(10), reader.GetFieldValue<DateTime>(11),
        reader.IsDBNull(12) ? null : reader.GetString(12),
        reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTime>(13),
        reader.GetInt32(14),
        reader.IsDBNull(15) ? null : reader.GetFieldValue<DateTime>(15),
        reader.IsDBNull(17) ? null : reader.GetGuid(17),
        reader.GetString(18),
        reader.IsDBNull(19) ? null : reader.GetString(19),
        HeldBy: ReadHold(reader, 20));

    /// <summary>#9485: the hold columns that follow the registry names (window id, its reason and end, the release time), or null when the request was never held.</summary>
    private static InvestigationRequestHold? ReadHold(NpgsqlDataReader reader, int firstOrdinal) =>
        reader.IsDBNull(firstOrdinal)
            ? null
            : new InvestigationRequestHold(
                reader.GetInt64(firstOrdinal),
                reader.IsDBNull(firstOrdinal + 1) ? string.Empty : reader.GetString(firstOrdinal + 1),
                reader.IsDBNull(firstOrdinal + 2) ? default : reader.GetFieldValue<DateTime>(firstOrdinal + 2),
                reader.IsDBNull(firstOrdinal + 3) ? null : reader.GetFieldValue<DateTime>(firstOrdinal + 3));

    /// <summary>
    /// Reads requests with reports and journal (<c>get_investigation_reports</c>): one by id with its brief, or those opened since
    /// <paramref name="sinceUtc"/>. State is computed as in <see cref="ListAsync"/>. Each page reads one row past its limit, so
    /// truncation is reported (#5834).
    /// </summary>
    public async Task<InvestigationReportsRead> ReadReportsAsync(Guid? requestId, int? serverId, DateTime sinceUtc, int limit,
        int journalLimit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(journalLimit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        var requests = new List<InvestigationRequestRow>();
        string? brief = null;
        await using (var command = Command(connection, null, ReportsRequestsSql,
            P(Now()), new NpgsqlParameter<Guid?> { TypedValue = requestId, NpgsqlDbType = NpgsqlDbType.Uuid },
            new NpgsqlParameter<int?> { TypedValue = serverId, NpgsqlDbType = NpgsqlDbType.Integer }, P(sinceUtc), P(limit + 1), ReadServerScopeParameter()))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                requests.Add(ReportsRequestRow(reader));
                if (requestId is not null && !reader.IsDBNull(16))
                {
                    brief = reader.GetString(16);
                }
            }
        }

        var requestsTruncated = requests.Count > limit;
        if (requestsTruncated)
        {
            requests.RemoveRange(limit, requests.Count - limit);
        }

        var ids = requests.Select(r => r.RequestId).ToArray();
        var reports = new List<InvestigationReportRow>();
        var journal = new List<InvestigationJournalRow>();
        if (ids.Length == 0)
        {
            /* #5913: this store keeps feedback, so even an empty read says so (no family_counts key would read as "a store that keeps none"). */
            return new InvestigationReportsRead(requests, reports, journal, brief, requestsTruncated, false, [], requestId is null ? [] : null, EvidenceByBasis: true);
        }

        reports.AddRange(await ReadReportsForAsync(connection, ids, cancellationToken));

        await using (var command = Command(connection, null, ReportsJournalSql, P(ids), P(journalLimit + 1)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                journal.Add(new InvestigationJournalRow(
                    reader.GetFieldValue<DateTime>(0), reader.IsDBNull(1) ? null : reader.GetGuid(1),
                    reader.IsDBNull(2) ? null : reader.GetInt32(2), reader.GetString(3), reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetString(6)));
            }
        }

        var journalTruncated = journal.Count > journalLimit;
        if (journalTruncated)
        {
            journal.RemoveRange(journalLimit, journal.Count - journalLimit);
        }

        /* #5913: the people's feedback on these reports, and (for a window, not one request) the false-positive counts per family
           over the same window and server. The V191 table is SELECT-able by every role that reads these tables. */
        var feedbackStore = new InvestigationFeedbackStore(_dataSource, _commandTimeoutSeconds) { ReadServerIds = ReadServerIds };
        var feedback = await feedbackStore.ReadAsync(connection, ids, cancellationToken);
        var familyCounts = requestId is null ? await feedbackStore.FamilyCountsAsync(connection, sinceUtc, serverId, cancellationToken) : null;
        return new InvestigationReportsRead(requests, reports, journal, brief, requestsTruncated, journalTruncated, feedback, familyCounts, EvidenceByBasis: true);
    }

    /// <summary>The reports of the requests in <paramref name="ids"/> with their links (#5914), as the report read and the feedback
    /// export (#6236) serve them.</summary>
    private async Task<List<InvestigationReportRow>> ReadReportsForAsync(NpgsqlConnection connection, Guid[] ids, CancellationToken cancellationToken)
    {
        var reports = new List<InvestigationReportRow>();
        await using (var command = Command(connection, null, ReportsSql, P(ids)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                reports.Add(new InvestigationReportRow(
                    reader.GetGuid(0), reader.GetInt16(1), reader.GetString(2), reader.GetFieldValue<DateTime>(3), reader.GetString(4),
                    reader.GetString(5), reader.GetBoolean(6), reader.IsDBNull(7) ? null : reader.GetString(7), reader.GetString(8),
                    FamilyOf: reader.IsDBNull(9) ? null : reader.GetGuid(9), QueriesRunJson: reader.IsDBNull(10) ? null : reader.GetString(10)));
            }
        }

        var links = new Dictionary<Guid, List<InvestigationReportLink>>();
        await using (var command = Command(connection, null, ReportLinksSql, P(ids)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                if (InvestigationReportLinks.FromDetail(reader.IsDBNull(1) ? null : reader.GetString(1)) is not { } link)
                    continue;
                var id = reader.GetGuid(0);
                if (!links.TryGetValue(id, out var list))
                    links[id] = list = [];
                list.Add(link);
            }
        }

        if (links.Count > 0)
        {
            for (var i = 0; i < reports.Count; i++)
            {
                if (links.TryGetValue(reports[i].RequestId, out var list))
                    reports[i] = reports[i] with { Links = list };
            }
        }

        /* #10245: the agent's dated corrections, one read for every report here. A report with none keeps a null list. */
        if (reports.Count > 0)
        {
            var corrections = await ReadCorrectionsAsync(connection, ids, cancellationToken);
            if (corrections.Count > 0)
            {
                for (var i = 0; i < reports.Count; i++)
                {
                    if (corrections.TryGetValue(reports[i].RequestId, out var list))
                        reports[i] = reports[i] with { Corrections = list };
                }
            }
        }

        return reports;
    }

    /// <summary>
    /// The ids of the cases a live practice request replays (#5918): practice requests that read open or claimed now. The
    /// investigations arm's report read leaves their reports and feedback out while this answers them. Writes nothing.
    /// </summary>
    public async Task<IReadOnlySet<Guid>> LivePracticeReplaysAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, LivePracticeReplaysSql, P(Now()));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var ids = new HashSet<Guid>();
        while (await reader.ReadAsync(cancellationToken))
            ids.Add(reader.GetGuid(0));
        return ids;
    }

    /// <summary>
    /// Lists requests newest first, with the state computed from the lease and the expiry (a lapsed lease reads <c>open</c>, or
    /// <c>expired</c> after three claims, and a request past its expiry reads <c>expired</c>). Every filter is optional.
    /// </summary>
    public Task<IReadOnlyList<InvestigationRequestRow>> ListAsync(
        string? state, int? serverId, string? family, int limit, CancellationToken cancellationToken = default) =>
        ListAsync(state, serverId, family, limit, null, cancellationToken);

    /// <summary>
    /// <see cref="ListAsync(string?, int?, string?, int, CancellationToken)"/> with the planned change window filter (#9485):
    /// <paramref name="held"/> is <see cref="InvestigationChangeWindows.HeldOnly"/> (only requests a window is holding),
    /// <see cref="InvestigationChangeWindows.HeldExclude"/> (everything else, a released hold included) or null (both). Each row
    /// carries <see cref="InvestigationRequestRow.HeldBy"/>.
    /// </summary>
    public Task<IReadOnlyList<InvestigationRequestRow>> ListAsync(
        string? state, int? serverId, string? family, int limit, string? held, CancellationToken cancellationToken = default) =>
        ListCoreAsync(state, serverId, family, limit, held, null, cancellationToken);

    /// <summary>
    /// #9259: the rows <see cref="ListAsync(string?, int?, string?, int, string?, CancellationToken)"/> would answer for these
    /// <paramref name="requestIds"/>, in the list's own shape and state computation. An id the reader may not see, or one on
    /// another server than <paramref name="serverId"/>, is left out. Newest first.
    /// </summary>
    public Task<IReadOnlyList<InvestigationRequestRow>> ListByIdsAsync(
        IReadOnlyCollection<Guid> requestIds, int? serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requestIds);
        return requestIds.Count == 0
            ? Task.FromResult<IReadOnlyList<InvestigationRequestRow>>([])
            : ListCoreAsync(null, serverId, null, requestIds.Count, null, requestIds, cancellationToken);
    }

    private async Task<IReadOnlyList<InvestigationRequestRow>> ListCoreAsync(
        string? state, int? serverId, string? family, int limit, string? held, IReadOnlyCollection<Guid>? requestIds, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, ListSql,
            P(Now()), PNullable(state), new NpgsqlParameter<int?> { TypedValue = serverId, NpgsqlDbType = NpgsqlDbType.Integer },
            PNullable(family), P(limit), ReadServerScopeParameter(), PNullable(held),
            new NpgsqlParameter<Guid[]?> { TypedValue = requestIds is { Count: > 0 } ? requestIds.ToArray() : null, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<InvestigationRequestRow>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new InvestigationRequestRow(
                reader.GetGuid(0),
                reader.GetInt32(1),
                reader.GetInt32(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetString(5),
                reader.GetFieldValue<DateTime>(6),
                reader.GetFieldValue<DateTime>(7),
                reader.GetInt32(8),
                reader.GetString(9),
                reader.GetFieldValue<DateTime>(10),
                reader.GetFieldValue<DateTime>(11),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTime>(13),
                reader.GetInt32(14),
                reader.IsDBNull(15) ? null : reader.GetFieldValue<DateTime>(15),
                reader.IsDBNull(16) ? null : reader.GetGuid(16),
                reader.GetString(17),
                reader.IsDBNull(18) ? null : reader.GetString(18),
                reader.IsDBNull(19) ? null : reader.GetString(19),
                HeldBy: ReadHold(reader, 20)));
        }

        return rows;
    }

    /// <summary>
    /// The requests opened after <paramref name="sinceUtc"/> on <paramref name="routeIds"/> (every route when null or empty),
    /// oldest first, at most <paramref name="limit"/> (#5822, the long-poll's catch-up read). Writes nothing.
    /// </summary>
    public async Task<IReadOnlyList<InvestigationOpenedRow>> OpenedSinceAsync(
        DateTime sinceUtc, IReadOnlyCollection<int>? routeIds, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, OpenedSinceSql,
            P(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Utc)),
            new NpgsqlParameter<int[]?>
            {
                TypedValue = routeIds is { Count: > 0 } ? routeIds.ToArray() : null,
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer,
            },
            P(limit),
            new NpgsqlParameter<string[]> { TypedValue = InvestigationEvents.Kinds.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<InvestigationOpenedRow>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new InvestigationOpenedRow(
                reader.GetGuid(0),
                reader.GetInt32(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetFieldValue<DateTime>(4),
                reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6))
            {
                EventId = reader.GetGuid(7),
                Event = reader.GetString(8),
                EventTimeUtc = reader.GetFieldValue<DateTime>(9),
                /* #6003 review: only the members the event's kind lists leave the store. */
                DetailJson = InvestigationEvents.PublicDetail(reader.GetString(8), reader.IsDBNull(10) ? null : reader.GetString(10),
                    reader.IsDBNull(11) ? null : reader.GetGuid(11)),
                DetailText = reader.IsDBNull(12) ? null : reader.GetString(12),
            });
        }

        return rows;
    }

    /// <summary>
    /// #6003: up to <paramref name="limit"/> request events journaled after <paramref name="sinceUtc"/> that have no delivery
    /// mark yet, oldest first, for the signed POST to the agent route.
    /// </summary>
    public async Task<IReadOnlyList<InvestigationEventRow>> PendingDeliveriesAsync(
        DateTime sinceUtc, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, PendingDeliverySql,
            P(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Utc)),
            new NpgsqlParameter<string[]> { TypedValue = InvestigationEvents.Kinds.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text },
            P(limit));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<InvestigationEventRow>();
        while (await reader.ReadAsync(cancellationToken))
        {
            /* #6003 review: the signed POST carries only the reason and the detail members the event's kind lists. */
            var kind = reader.GetString(2);
            rows.Add(new InvestigationEventRow(
                reader.GetInt64(0), reader.GetGuid(1), kind, reader.GetFieldValue<DateTime>(3),
                reader.GetGuid(4), reader.GetInt32(5), reader.GetInt32(6), reader.GetString(7), reader.GetString(8),
                InvestigationEvents.PublicReason(kind, reader.IsDBNull(9) ? null : reader.GetString(9)),
                InvestigationEvents.PublicDetail(kind, reader.IsDBNull(10) ? null : reader.GetString(10),
                    reader.IsDBNull(11) ? null : reader.GetGuid(11))));
        }

        return rows;
    }

    /// <summary>
    /// #6003: writes <paramref name="row"/>'s delivery mark (once key <see cref="InvestigationEvents.DeliveredOnceKey"/>) and
    /// answers whether THIS call wrote it. The caller sends only on true, so an event id is delivered at most once.
    /// <paramref name="outcome"/> is null for a send about to be made, else why none is.
    /// </summary>
    public Task<bool> MarkDeliveredAsync(InvestigationEventRow row, string? outcome, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(row);
        return MarkOnceAsync(row.RequestId, row.RouteId, row.ServerId, InvestigationEvents.Delivered,
            outcome is null ? row.Event : row.Event + ": " + outcome, InvestigationEvents.DeliveredOnceKey(row.EventId),
            cancellationToken);
    }

    /// <summary>#6003, D8: up to <paramref name="limit"/> requests that expired unclaimed or ran out of claims after <paramref name="sinceUtc"/>
    /// and have no fallback yet, oldest first.</summary>
    public async Task<IReadOnlyList<InvestigationUnclaimedExpiry>> UnclaimedExpiriesAsync(
        DateTime sinceUtc, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, UnclaimedExpiriesSql,
            P(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Utc)), P(limit));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<InvestigationUnclaimedExpiry>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new InvestigationUnclaimedExpiry(
                reader.GetGuid(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetString(3), reader.GetString(4),
                reader.GetString(5), reader.GetFieldValue<DateTime>(6), reader.GetFieldValue<DateTime>(7),
                reader.GetString(8)));
        }

        return rows;
    }

    /// <summary>
    /// #6003, D8: writes the request's fallback mark naming <paramref name="target"/> and answers whether THIS call wrote it;
    /// the caller sends only on true, so a fallback goes out at most once per request. False too when a report came after
    /// <see cref="UnclaimedExpiriesAsync"/> listed the request: the sends before this one can take minutes.
    /// </summary>
    public Task<bool> MarkFallbackAsync(InvestigationUnclaimedExpiry expiry, string target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(expiry);
        return MarkOnceAsync(expiry.RequestId, expiry.RouteId, expiry.ServerId, InvestigationEvents.FallbackSent, target,
            InvestigationEvents.FallbackOnceKey(expiry.RequestId), cancellationToken, unlessReported: true);
    }

    private async Task<bool> MarkOnceAsync(Guid requestId, int routeId, int serverId, string journalEvent, string reason,
        string onceKey, CancellationToken cancellationToken, bool unlessReported = false)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (unlessReported)
        {
            await using var check = Command(connection, transaction, LockUnreportedSql, P(requestId));
            if (await check.ExecuteScalarAsync(cancellationToken) is null)
            {
                return false;
            }
        }

        var written = await JournalAsync(connection, transaction, Now(), requestId, routeId, serverId, journalEvent, "service",
            reason, null, onceKey, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return written > 0;
    }

    /// <summary>
    /// The expiry sweep: journals lapsed leases and expires requests past expiry or out of claims. It never reopens a lease.
    /// Then the resolved journal (#6003), the follow-ups (#6008), the action proposals (#7109), the change windows' close summaries
    /// (#9485) and the plan-force checks (#5632). Each step has its own connection and transaction, and one that fails is in
    /// <see cref="InvestigationSweepResult.Failures"/> while the others run (#13433). A store that cannot be reached ends the sweep.
    /// </summary>
    public async Task<InvestigationSweepResult> SweepAsync(CancellationToken cancellationToken = default)
    {
        var now = Now();
        var failures = new List<InvestigationSweepFailure>();
        var (lapsed, expired) = await SweepStepAsync("the request expiry", failures, async (connection, transaction) =>
            (await ExecAsync(connection, transaction, SweepLapsedSql, cancellationToken, P(now)),
             await ExecAsync(connection, transaction, SweepExpireSql, cancellationToken, P(now))), cancellationToken);
        var resolved = await SweepStepAsync("the resolved journal", failures,
            (connection, transaction) => SweepResolvedAsync(connection, transaction, now, cancellationToken), cancellationToken);
        var followUps = await SweepFollowUpsAsync(failures, now, cancellationToken);
        /* #7109: after the resolved journal, so an alert that resolved this pass voids its pending kill in the same pass. */
        var proposals = await SweepStepAsync("the action proposals", failures,
            (connection, transaction) => SweepProposalsAsync(connection, transaction, now, cancellationToken), cancellationToken);
        var windowsClosed = await SweepStepAsync("the change window summaries", failures,
            (connection, transaction) => ExecAsync(connection, transaction, CloseWindowsSql, cancellationToken, P(now)), cancellationToken);
        /* #13433: last, because their reads of the Query Store rows are the slow part of the sweep. */
        var forceChecks = await SweepForceChecksAsync(failures, now, cancellationToken);
        return new InvestigationSweepResult(lapsed, expired)
        {
            Resolved = resolved, FollowUps = followUps + forceChecks, Proposals = proposals, ChangeWindowsClosed = windowsClosed, Failures = failures,
        };
    }

    /// <summary>
    /// One step of the sweep in a transaction of its own (#13433). A failure is added to <paramref name="failures"/> and answers the
    /// default. A connection that cannot be opened is thrown, with the failures before it, and so is a cancelled <paramref name="cancellationToken"/>.
    /// </summary>
    private async Task<T?> SweepStepAsync<T>(string step, List<InvestigationSweepFailure> failures,
        Func<NpgsqlConnection, NpgsqlTransaction, Task<T>> work, CancellationToken cancellationToken)
    {
        NpgsqlConnection opened;
        try
        {
            opened = await _dataSource.OpenConnectionAsync(cancellationToken);
        }
        catch (Exception ex) when (failures.Count > 0 && !cancellationToken.IsCancellationRequested)
        {
            throw new AggregateException(string.Join(", ", failures.Select(f => f.Step)) + " failed, then the store could not be reached",
                failures.Select(f => f.Error).Append(ex));
        }

        await using var connection = opened;
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            var result = await work(connection, transaction);
            await transaction.CommitAsync(cancellationToken);
            return result;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            failures.Add(new InvestigationSweepFailure(step, ex));
            return default;
        }
    }

    /// <summary>
    /// The <c>deploy_follow_up</c> evidence section of a follow-up a deploy opened (#6009): the module by its stored names, the change's date, and
    /// the procedure-stats counts for the 24 hours before it and from it to now (collections, executions, average CPU and
    /// elapsed milliseconds per execution). A ready section, frozen as every evidence section is. Each side carries the newest
    /// <c>modify_date</c> its rows hold, null when none holds one.
    /// </summary>
    private async Task WriteDeployEvidenceAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid followUpId, Guid earlier,
        DateTime changedAt, (string Database, string Schema, string Name) module, DateTime now, CancellationToken cancellationToken)
    {
        var sides = new Dictionary<bool, (long Collections, long Executions, long Cpu, long Elapsed, DateTime? ModifyDate)>();
        await using (var counts = Command(connection, transaction, DeployCountsSql, P(earlier), P(changedAt), P(now),
            P(module.Database), P(module.Schema), P(module.Name)))
        await using (var reader = await counts.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                sides[reader.GetBoolean(0)] = (reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4),
                    reader.IsDBNull(5) ? null : reader.GetDateTime(5));
            }
        }

        static JsonObject Side(bool after, IReadOnlyDictionary<bool, (long Collections, long Executions, long Cpu, long Elapsed, DateTime? ModifyDate)> sides)
        {
            sides.TryGetValue(after, out var s);
            return new JsonObject
            {
                ["modify_date"] = s.ModifyDate?.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["collections"] = s.Collections,
                ["executions"] = s.Executions,
                ["avg_cpu_ms"] = s.Executions > 0 ? Math.Round(s.Cpu / 1000.0 / s.Executions, 3) : null,
                ["avg_duration_ms"] = s.Executions > 0 ? Math.Round(s.Elapsed / 1000.0 / s.Executions, 3) : null,
            };
        }

        var content = new JsonObject
        {
            ["module"] = $"{module.Database}.{module.Schema}.{module.Name}",
            ["changed_at"] = changedAt.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
            ["before"] = Side(false, sides),
            ["after"] = Side(true, sides),
        };
        await ExecAsync(connection, transaction, EvidenceUpsertSql, cancellationToken,
            P(followUpId), P(DeployEvidenceSection), P("ready"), P(content.ToJsonString()), P(now));
    }

    /// <summary>The evidence section a deploy follow-up carries (#6009).</summary>
    public const string DeployEvidenceSection = "deploy_follow_up";

    /// <summary>
    /// The follow-up sweep (#6008): for each reported request whose <c>follow_up_at</c> has come and that has no follow-up yet,
    /// opens a new request that names it in <c>follow_up_of</c> and journals one <c>follow_up</c> event for the new request,
    /// once per earlier request. It runs as the store owner because the journal's trigger refuses event rows from every other
    /// role. Each follow-up opens in a transaction of its own (#13646): one that fails is named in <paramref name="failures"/>, stays due and
    /// holds back no other (<see cref="InvestigationSweepBackoff"/>). Returns the follow-ups opened.
    /// </summary>
    private async Task<int> SweepFollowUpsAsync(List<InvestigationSweepFailure> failures, DateTime now, CancellationToken cancellationToken)
    {
        var due = await SweepStepAsync("the list of follow-ups", failures,
            (connection, transaction) => DueFollowUpsAsync(connection, transaction, now, cancellationToken), cancellationToken);
        if (due is null)
        {
            return 0;
        }

        var opened = 0;
        var started = Stopwatch.GetTimestamp();
        var first = true;
        foreach (var (earlier, changedTo, module) in _followUpBackoff.Take(due, d => d.Id))
        {
            if (!first && Stopwatch.GetElapsedTime(started) >= FollowUpsStartWithin)
            {
                break;
            }

            first = false;
            var failed = failures.Count;
            opened += await SweepStepAsync($"the follow-up of request {earlier:D}", failures,
                (connection, transaction) => OpenFollowUpAsync(connection, transaction, earlier, changedTo, module, now, cancellationToken), cancellationToken);
            _followUpBackoff.Record(earlier, failures.Count > failed);
        }

        return opened;
    }

    private readonly InvestigationSweepBackoff _followUpBackoff = new();

    /// <summary>How long into its follow-ups a sweep still starts another one (#13646). The rest stay due for the next pass.</summary>
    internal TimeSpan FollowUpsStartWithin { get; init; } = TimeSpan.FromSeconds(15);

    private async Task<List<(Guid Id, DateTime? ChangedTo, (string Database, string Schema, string Name) Module)>> DueFollowUpsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime now, CancellationToken cancellationToken)
    {
        var due = new List<(Guid Id, DateTime? ChangedTo, (string Database, string Schema, string Name) Module)>();
        await using (var candidates = Command(connection, transaction, DueFollowUpsSql, P(now)))
        await using (var reader = await candidates.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                due.Add(reader.IsDBNull(1)
                    ? (reader.GetGuid(0), null, default)
                    : (reader.GetGuid(0), reader.GetDateTime(1), (reader.GetString(2), reader.GetString(3), reader.GetString(4))));
            }
        }

        return due;
    }

    /// <summary>Opens the follow-up of one request. Returns 1, or 0 when another pass holds it or opened it first.</summary>
    private async Task<int> OpenFollowUpAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid earlier, DateTime? changedTo,
        (string Database, string Schema, string Name) module, DateTime now, CancellationToken cancellationToken)
    {
        await using (var hold = Command(connection, transaction, LockFollowUpSql, P(earlier)))
        {
            if (await hold.ExecuteScalarAsync(cancellationToken) is null)
            {
                return 0;
            }
        }

        /* #6009: opened by a deploy when the module's modify_date moved, whatever the time says; the time ending is the rest. */
        var deployed = changedTo is not null;
        var followUpId = Guid.NewGuid();
        int routeId, serverId;
        await using (var insert = Command(connection, transaction, OpenFollowUpSql, P(followUpId), P(earlier), P(now)))
        await using (var returned = await insert.ExecuteReaderAsync(cancellationToken))
        {
            if (!await returned.ReadAsync(cancellationToken))
            {
                return 0;
            }

            routeId = returned.GetInt32(0);
            serverId = returned.GetInt32(1);
        }

        await ExecAsync(connection, transaction, CopyFollowUpAlertsSql, cancellationToken, P(followUpId), P(earlier));
        await ExecAsync(connection, transaction, CopyAskersSql, cancellationToken, P(followUpId), P(earlier));
        if (deployed)
        {
            await WriteDeployEvidenceAsync(connection, transaction, followUpId, earlier, changedTo!.Value, module, now, cancellationToken);
        }

        await JournalAsync(connection, transaction, now, followUpId, routeId, serverId, InvestigationEvents.FollowUp, "service",
            null, "{\"follow_up_of\":\"" + earlier.ToString("D") + "\",\"trigger\":\"" + (deployed ? "deploy" : "time") + "\"}", InvestigationEvents.FollowUpOnceKey(earlier), cancellationToken);

        return 1;
    }

    /// <summary>
    /// The resolved sweep (#6003, #14635): journals <c>resolved</c> for every live request whose linked alerts all have a later clear
    /// (<see cref="InvestigationResolution"/>). The clears are read first, so an alert that lands between the reads keeps its request
    /// live. The alerts are read again under the group locks that <see cref="OpenOrJoinAsync"/> takes, so a join either is seen here or
    /// sees the mark. Returns the journal rows written.
    /// </summary>
    private async Task<int> SweepResolvedAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime now,
        CancellationToken cancellationToken)
    {
        var clears = new List<InvestigationResolution.Clear>();
        await using (var read = Command(connection, transaction, ResolveClearsSql, P(now)))
        await using (var reader = await read.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                clears.Add(new(reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDateTime(2), reader.GetString(3)));
            }
        }

        if (clears.Count == 0)
        {
            return 0;
        }

        var servers = clears.Select(clear => clear.ServerId).Distinct().ToArray();
        var candidates = InvestigationResolution.Resolved(
            await ResolveFiresAsync(connection, transaction, now, servers, cancellationToken), clears);
        if (candidates.Length == 0)
        {
            return 0;
        }

        var groups = new List<(int ServerId, string Family, string ServerName, string ExternalSource)>();
        await using (var read = Command(connection, transaction, ResolveGroupsSql, Ids(candidates)))
        await using (var reader = await read.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                groups.Add((reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetString(3)));
            }
        }

        foreach (var group in groups)
        {
            await ExecAsync(connection, transaction, GroupLockSql, cancellationToken,
                P(group.ServerId), P(group.Family), P(group.ServerName), P(group.ExternalSource));
        }

        /* A statement after the locks: under READ COMMITTED it sees every join that committed before them. Only the candidates are locked. */
        var resolved = InvestigationResolution.Resolved(
            await ResolveFiresAsync(connection, transaction, now, servers, cancellationToken), clears).Intersect(candidates).ToArray();
        return resolved.Length == 0 ? 0
            : await ExecAsync(connection, transaction, ResolveInsertSql, cancellationToken, P(now), Ids(resolved));

        static NpgsqlParameter Ids(Guid[] ids) =>
            new NpgsqlParameter<Guid[]> { TypedValue = ids, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid };
    }

    private async Task<List<InvestigationResolution.Fire>> ResolveFiresAsync(NpgsqlConnection connection, NpgsqlTransaction transaction,
        DateTime now, int[] servers, CancellationToken cancellationToken)
    {
        var fires = new List<InvestigationResolution.Fire>();
        await using var read = Command(connection, transaction, ResolveFiresSql, P(now),
            new NpgsqlParameter<int[]> { TypedValue = servers, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer });
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            fires.Add(new(reader.GetGuid(0), reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetString(3),
                reader.GetDateTime(4), reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return fires;
    }

    private Task<int> InsertAlertRowsAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, Guid requestId,
        InvestigationAlert alert, DateTime alertTime, string[] keys, CancellationToken cancellationToken)
    {
        /* A row per incident dedup key; an alert with no key still gets its one row. */
        var rowKeys = keys.Length == 0 ? new string?[] { null } : keys.Cast<string?>().ToArray();
        var facts = alert.Facts;
        return ExecAsync(connection, transaction, AlertRowsSql, cancellationToken,
            P(requestId), P(alertTime), P(alert.ServerId), P(alert.MetricName),
            new NpgsqlParameter<string?[]> { TypedValue = rowKeys, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text },
            /* #5821: the history row's values, so a brief composed before that row exists still reads them. */
            new NpgsqlParameter<double?> { TypedValue = facts?.CurrentValue, NpgsqlDbType = NpgsqlDbType.Double },
            new NpgsqlParameter<double?> { TypedValue = facts?.ThresholdValue, NpgsqlDbType = NpgsqlDbType.Double },
            new NpgsqlParameter<bool?> { TypedValue = facts?.Muted, NpgsqlDbType = NpgsqlDbType.Boolean },
            new NpgsqlParameter<string?> { TypedValue = DerivedStoreScrub.Text(facts?.DetailText), NpgsqlDbType = NpgsqlDbType.Text },
            new NpgsqlParameter<string?> { TypedValue = DerivedStoreScrub.Json(facts?.ContextJson), NpgsqlDbType = NpgsqlDbType.Text },
            /* #6928: the tier this alert arrived at, so the agent-action gate resolves its route at that tier. */
            new NpgsqlParameter<string?> { TypedValue = AlertSeverityWord(alert.Severity), NpgsqlDbType = NpgsqlDbType.Text });
    }

    /// <summary>
    /// True when <paramref name="requestId"/> already holds <see cref="InvestigationRules.MaxAgentJournalRows"/> agent-written
    /// rows, and then journals <c>journal_capped</c> once per request. A count, not a lock: concurrent claims can pass it
    /// together, so the cap is exceeded by at most the calls in flight, each still journaled once by its own key.
    /// </summary>
    private async Task<bool> JournalCappedAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime now,
        Guid requestId, string actor, string operation, CancellationToken cancellationToken)
    {
        long rows;
        await using (var count = Command(connection, transaction, AgentJournalCountSql, P(requestId)))
        {
            rows = (long)(await count.ExecuteScalarAsync(cancellationToken))!;
        }

        if (rows < InvestigationRules.MaxAgentJournalRows)
        {
            return false;
        }

        await JournalAsync(connection, transaction, now, requestId, null, null, "journal_capped", actor, operation,
            null, "journal_capped:" + requestId.ToString(), cancellationToken);
        return true;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<PendingInvestigationNote>> ListPendingNotesAsync(int limit = 200, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = Command(connection, null, PendingNotesSql, P(Math.Clamp(limit, 1, 1000)), P(Now()));
        var rows = new List<PendingInvestigationNote>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PendingInvestigationNote(
                reader.GetInt64(0),
                reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.GetString(6),
                reader.GetString(7),
                reader.IsDBNull(8) ? null : reader.GetGuid(8),
                DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc)));
        }

        return rows;
    }

    /// <inheritdoc />
    public Task<bool> ApproveNoteAsync(long noteId, string decidedBy, CancellationToken cancellationToken = default) =>
        DecideNoteAsync(noteId, true, decidedBy, cancellationToken);

    /// <inheritdoc />
    public Task<bool> RejectNoteAsync(long noteId, string decidedBy, CancellationToken cancellationToken = default) =>
        DecideNoteAsync(noteId, false, decidedBy, cancellationToken);

    /* The one decide statement of Darling's note decisions (#5903): the desktop Viewer, the web routes and the tests all come
       through here, so there is one statement, one clock and one decided_by rule. The update and its journal row share one
       transaction: a decision is never stamped without its audit row. */
    /// <summary>Approves (<paramref name="approve"/>) or rejects a pending note. False when the note is gone or already decided,
    /// or when an approval comes after the note expired.
    /// Throws <see cref="ArgumentException"/> when <paramref name="decidedBy"/> is not a <c>person:&lt;login&gt;</c> actor
    /// (<see cref="InvestigationPersonWrites.ValidateActor"/>, the guard close and note hold), so no caller approves a note as an agent.
    /// The decision time is the store's clock (<c>now()</c>), as the person close and note use, not the caller's.</summary>
    public async Task<bool> DecideNoteAsync(long noteId, bool approve, string decidedBy, CancellationToken cancellationToken = default)
    {
        if (InvestigationPersonWrites.ValidateActor(decidedBy) is { } refusal)
        {
            throw new ArgumentException(refusal, nameof(decidedBy));
        }

        var state = approve ? "approved" : "rejected";
        var journalEvent = approve ? "note_approved" : "note_rejected";
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        Guid? sourceRequest;
        int? serverId;
        DateTime now;
        await using (var command = Command(connection, transaction, DecideNoteSql, P(noteId), P(state), P(decidedBy)))
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return false;
            }

            sourceRequest = reader.IsDBNull(0) ? null : reader.GetGuid(0);
            serverId = reader.IsDBNull(1) ? null : reader.GetInt32(1);
            now = reader.GetFieldValue<DateTime>(2);
        }

        await JournalAsync(connection, transaction, now, sourceRequest, null, serverId, journalEvent, decidedBy,
            "note " + noteId.ToString(CultureInfo.InvariantCulture), null, null, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return true;
    }

    private Task<int> JournalAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime now, Guid? requestId,
        int? routeId, int? serverId, string journalEvent, string actor, string? reason, string? detailJson, string? onceKey,
        CancellationToken cancellationToken) =>
        ExecAsync(connection, transaction, JournalSql, cancellationToken,
            P(now),
            new NpgsqlParameter<Guid?> { TypedValue = requestId, NpgsqlDbType = NpgsqlDbType.Uuid },
            new NpgsqlParameter<int?> { TypedValue = routeId, NpgsqlDbType = NpgsqlDbType.Integer },
            new NpgsqlParameter<int?> { TypedValue = serverId, NpgsqlDbType = NpgsqlDbType.Integer },
            P(journalEvent), P(actor), PNullable(reason), PNullable(detailJson), PNullable(onceKey));

    private NpgsqlParameter ReadServerScopeParameter() =>
        new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = (object?)ReadServerIds?.ToArray() ?? DBNull.Value };

    private NpgsqlCommand Command(NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, params NpgsqlParameter[] parameters)
    {
        var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.AddRange(parameters);
        return command;
    }

    private async Task<int> ExecAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql,
        CancellationToken cancellationToken, params NpgsqlParameter[] parameters)
    {
        await using var command = Command(connection, transaction, sql, parameters);
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static NpgsqlParameter<T> P<T>(T value) => new NpgsqlParameter<T> { TypedValue = value };

    private static NpgsqlParameter<DateTime> P(DateTime value) =>
        new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Utc), NpgsqlDbType = NpgsqlDbType.TimestampTz };

    private static NpgsqlParameter<string?> PNullable(string? value) =>
        new NpgsqlParameter<string?> { TypedValue = value, NpgsqlDbType = NpgsqlDbType.Text };
}
