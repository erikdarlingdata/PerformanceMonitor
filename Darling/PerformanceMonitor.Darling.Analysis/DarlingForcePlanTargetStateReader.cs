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
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The Postgres read behind <c>FactRemediation.BuildStructuredRemediation</c>'s state-taking overload (#3652). It is Lite's
/// <c>ForcePlanTargetStateReader</c> with the same CTEs and column order: a Lite.Tests parity test holds the texts equal but
/// for view names and casts, so both SKUs reach the same verdicts. Mechanism remarks are on the Lite twin.
/// <para>Both halves are bounded by <c>server_id = $1 AND collection_time &gt; $2</c>, $2 from the service clock, never <c>now() - interval</c> (see
/// <c>DarlingAlertReadAdapter.ForcePlanFailuresSql</c>). <c>target_queries</c> is an inner JOIN, not EXISTS, so the planner
/// MAY seek <c>idx_query_store_stats_server_db_query_plan_time</c> per target. A column the chosen index lacks changes the
/// plan silently (#3573). The recommendation half seeks <c>idx_plan_correction_server_db_query_time</c> (V280,
/// <c>recommendation_name IS NOT NULL</c>) newest first, because <c>plan_correction</c> grows very fast. The enablement probe
/// reads <c>idx_plan_correction_time</c>.</para>
/// <para>The enablement half stops at one row per target database (#8570): a LATERAL probe over the last hour of the
/// lookback, then one numbered pass for only the databases not found. MATERIALIZED so the join reads both branches once.</para>
/// <para>Every <c>VALUES</c> row casts its parameters (<c>$n::text, $n::bigint, $n::bigint</c>), because Postgres types an
/// untyped one <c>unknown</c>. DuckDB infers, so Lite omits them.</para>
/// <para>#13012: <c>query_store_stats</c> gets a row only for a plan that ran, so its forced state is as old as the plan's last run.
/// <see cref="ForcedPlanCaptureSql"/> then reads the newest <c>query_store_forced_plans</c> capture, which lists every forced plan of a
/// database, run or not, and <see cref="WithCapture"/> puts the newer of the two in the state. Darling only: Lite does not run that collector.</para>
/// </summary>
public static class DarlingForcePlanTargetStateReader
{
    /// <summary>$1 server_id, $2 lookback start (naive UTC), $3.. the targets, three per row.</summary>
    public const string SqlTemplate = @"
WITH targets(database_name, query_id, plan_id) AS (
    VALUES {0}
),
target_queries AS (
    SELECT DISTINCT database_name, query_id FROM targets
),
per_collection AS (
    SELECT
        qs.database_name,
        qs.query_id,
        qs.plan_id,
        qs.collection_time,
        MAX(CASE WHEN qs.is_forced_plan THEN 1 ELSE 0 END) AS forced,
        MAX(COALESCE(qs.plan_forcing_type, '')) AS forcing_type,
        MAX(COALESCE(qs.force_failure_count, 0)) AS failures,
        MAX(COALESCE(qs.last_force_failure_reason, '')) AS reason
    FROM target_queries AS tq
    JOIN query_store_stats AS qs
      ON  qs.server_id = $1
      AND qs.database_name = tq.database_name
      AND qs.query_id = tq.query_id
      AND qs.collection_time > $2
    GROUP BY qs.database_name, qs.query_id, qs.plan_id, qs.collection_time
),
plan_latest AS (
    SELECT
        pc.*,
        ROW_NUMBER() OVER (PARTITION BY pc.database_name, pc.query_id, pc.plan_id ORDER BY pc.collection_time DESC) AS rn
    FROM per_collection AS pc
),
other_forced AS (
    SELECT
        pl.database_name,
        pl.query_id,
        pl.plan_id,
        pl.forcing_type,
        pl.collection_time,
        ROW_NUMBER() OVER (PARTITION BY pl.database_name, pl.query_id ORDER BY pl.collection_time DESC) AS rn
    FROM plan_latest AS pl
    WHERE pl.rn = 1
    AND   pl.forced = 1
),
apc_latest AS (
    SELECT
        p.database_name,
        p.query_id,
        p.recommendation_state,
        p.recommendation_state_reason,
        p.regressed_plan_id,
        p.last_good_plan_id,
        p.last_good_plan_forcing_type,
        p.last_good_plan_is_forced,
        p.last_good_plan_force_failure_reason,
        p.execute_action_initiated_by,
        p.collection_time,
        ROW_NUMBER() OVER (PARTITION BY p.database_name, p.query_id ORDER BY p.collection_time DESC, p.score DESC) AS rn
    FROM target_queries AS tq
    JOIN plan_correction AS p
      ON  p.server_id = $1
      AND p.database_name = tq.database_name
      AND p.query_id = tq.query_id
      AND p.collection_time > $2
    WHERE p.recommendation_name IS NOT NULL
),
enablement_recent AS (
    SELECT
        td.database_name,
        er.force_last_good_plan_actual_state,
        er.collection_time
    FROM (SELECT DISTINCT database_name FROM targets) AS td
    CROSS JOIN LATERAL (
        SELECT
            e.force_last_good_plan_actual_state,
            e.collection_time
        FROM plan_correction AS e
        WHERE e.server_id = $1
        AND   e.database_name = td.database_name
        AND   e.collection_time > $2 + INTERVAL '23 hours'
        ORDER BY e.collection_time DESC
        LIMIT 1
    ) AS er
),
enablement_missing AS (
    SELECT database_name FROM targets
    EXCEPT
    SELECT database_name FROM enablement_recent
),
enablement AS MATERIALIZED (
    SELECT database_name, force_last_good_plan_actual_state, collection_time FROM enablement_recent
    UNION ALL
    SELECT
        el.database_name,
        el.force_last_good_plan_actual_state,
        el.collection_time
    FROM (
        SELECT
            e.database_name,
            e.force_last_good_plan_actual_state,
            e.collection_time,
            ROW_NUMBER() OVER (PARTITION BY e.database_name ORDER BY e.collection_time DESC) AS rn
        FROM plan_correction AS e
        WHERE e.server_id = $1
        AND   e.collection_time > $2
        AND   e.database_name IN (SELECT database_name FROM enablement_missing)
    ) AS el
    WHERE el.rn = 1
)
SELECT
    t.database_name,
    t.query_id,
    t.plan_id,
    tp.forced,
    tp.forcing_type,
    tp.failures,
    tp.reason,
    tp.collection_time AS plan_observed_at,
    op.plan_id AS other_forced_plan_id,
    op.forcing_type AS other_forced_plan_forcing_type,
    op.collection_time AS other_forced_plan_observed_at,
    a.recommendation_state,
    a.recommendation_state_reason,
    a.regressed_plan_id,
    a.last_good_plan_id,
    a.last_good_plan_forcing_type,
    a.last_good_plan_is_forced,
    a.last_good_plan_force_failure_reason,
    a.execute_action_initiated_by,
    a.collection_time AS apc_observed_at,
    en.force_last_good_plan_actual_state,
    en.collection_time AS enablement_observed_at
FROM targets AS t
LEFT JOIN plan_latest AS tp
  ON  tp.database_name = t.database_name
  AND tp.query_id = t.query_id
  AND tp.plan_id = t.plan_id
  AND tp.rn = 1
LEFT JOIN other_forced AS op
  ON  op.database_name = t.database_name
  AND op.query_id = t.query_id
  AND op.plan_id <> t.plan_id
  AND op.rn = 1
LEFT JOIN apc_latest AS a
  ON  a.database_name = t.database_name
  AND a.query_id = t.query_id
  AND a.rn = 1
LEFT JOIN enablement AS en
  ON  en.database_name = t.database_name
ORDER BY t.database_name, t.query_id, t.plan_id";

    /// <summary>
    /// $1 server_id, $2 lookback start, $3 and $4 the target queries (database names and query ids, pairwise), $5 the newest
    /// <c>collection_time</c> to read (infinity for "now"). Per target database that has a capture: its newest marker row (<c>plan_id</c>
    /// NULL) with the capture's time and its number of forced plans, then that capture's forced plans of the target queries.
    /// <c>is_forced_since</c> is a plan's newest <c>query_store_stats</c> row after the capture, NULL when it has none. MATERIALIZED so the newest
    /// marker is found once per database, not once per forced-plan row of the lookback.
    /// </summary>
    public const string ForcedPlanCaptureSql = @"
WITH target_queries AS (
    SELECT DISTINCT t.database_name, t.query_id
    FROM unnest($3::text[], $4::bigint[]) AS t(database_name, query_id)
),
captures AS MATERIALIZED (
    SELECT d.database_name, m.captured_at
    FROM (SELECT DISTINCT database_name FROM target_queries) AS d
    CROSS JOIN LATERAL (
        SELECT MAX(q.collection_time) AS captured_at
        FROM query_store_forced_plans AS q
        WHERE q.server_id = $1
        AND   q.database_name = d.database_name
        AND   q.plan_id IS NULL
        AND   q.collection_time > $2
        AND   q.collection_time <= $5
    ) AS m
    WHERE m.captured_at IS NOT NULL
),
capture_rows AS (
    SELECT
        c.database_name,
        c.captured_at,
        COUNT(f.plan_id) OVER (PARTITION BY c.database_name) AS forced_plans,
        f.query_id,
        f.plan_id,
        f.plan_forcing_type,
        f.force_failure_count,
        f.last_force_failure_reason
    FROM captures AS c
    JOIN query_store_forced_plans AS f
      ON  f.server_id = $1
      AND f.database_name = c.database_name
      AND f.collection_time = c.captured_at
      AND f.collection_time > $2
      AND f.collection_time <= $5
)
SELECT
    r.database_name,
    r.captured_at,
    r.forced_plans,
    r.query_id,
    r.plan_id,
    r.plan_forcing_type,
    r.force_failure_count,
    r.last_force_failure_reason,
    since.is_forced_plan AS is_forced_since
FROM capture_rows AS r
LEFT JOIN LATERAL (
    SELECT s.is_forced_plan
    FROM query_store_stats AS s
    WHERE s.server_id = $1
    AND   s.database_name = r.database_name
    AND   s.query_id = r.query_id
    AND   s.plan_id = r.plan_id
    AND   s.collection_time > r.captured_at
    AND   s.collection_time > $2
    AND   s.collection_time <= $5
    ORDER BY s.collection_time DESC
    LIMIT 1
) AS since ON TRUE
WHERE r.plan_id IS NULL
OR    EXISTS (SELECT 1 FROM target_queries AS t WHERE t.database_name = r.database_name AND t.query_id = r.query_id)";

    /// <summary>The typed <c>VALUES</c> row for target <paramref name="index"/> (0-based).</summary>
    public static string ValuesRow(int index) =>
        $"(${3 + index * 3}::text, ${4 + index * 3}::bigint, ${5 + index * 3}::bigint)";

    /// <summary>The complete statement. With <paramref name="withEnd"/> each scan also stops at the end (#13009), the parameter after the last
    /// target. Without it the text has no upper bound, so a caller whose clock is behind the service's still reads the newest row.</summary>
    public static string BuildSql(int targetCount, bool withEnd = false)
    {
        if (targetCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(targetCount), "at least one target is required");
        }

        var rows = new StringBuilder();
        for (var i = 0; i < targetCount; i++)
        {
            if (i > 0) rows.Append(", ");
            rows.Append(ValuesRow(i));
        }

        var template = withEnd
            ? Regex.Replace(SqlTemplate, @"(\w+\.collection_time) > \$2", $"$1 <= $${3 + targetCount * 3} AND $1 > $$2")
            : SqlTemplate;
        return template.Replace("{0}", rows.ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// The state for every distinct target across <paramref name="findings"/>' remediations, or null with the reason when the read failed.
    /// The MCP tools put the reason on every target's <c>state_note</c> and never fail the finding read over its enrichment.
    /// <paramref name="nowUtc"/> is the service clock (the one that stamped <c>collection_time</c>), exposed so a rig test can pin the
    /// window edge. <paramref name="endUtc"/> is for a caller asked about a past instant: no row collected after it is read (#13009).
    /// </summary>
    public static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> TryReadAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<AnalysisFinding> findings, int commandTimeoutSeconds,
        DateTime? nowUtc = null,
        /* Before cancellationToken so that stays the last parameter (CA1068). DI-resolved like postgres in
           an MCP tool method (no [Description] there); null is the accepted degraded state for a caller
           with no host logger behind it, same as get_sweep_reports's logger seat (#3473 review, #4316). */
        ILogger? logger = null,
        DateTime? endUtc = null,
        CancellationToken cancellationToken = default)
    {
        var (states, reason, _) = await TryReadWithFailureAsync(postgres, serverId, findings, commandTimeoutSeconds, nowUtc, endUtc, logger, keepStatesWhenEnded: false, cancellationToken);
        return (states, reason);
    }

    /// <summary><see cref="TryReadAsync"/> and the exception a failed read ended with (null when it did not fail), so a caller can tell why it failed.
    /// States beside a failure mean that only the capture read failed.</summary>
    private static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason, Exception? Failure)> TryReadWithFailureAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<AnalysisFinding> findings, int commandTimeoutSeconds,
        DateTime? nowUtc, DateTime? endUtc, ILogger? logger, bool keepStatesWhenEnded, CancellationToken cancellationToken)
    {
        var targets = new List<ForcePlanTarget>();
        foreach (var finding in findings)
        {
            if (finding.Remediation?.Targets is { Count: > 0 } ts)
                targets.AddRange(ts);
        }

        if (targets.Count == 0)
            return (new Dictionary<ForcePlanTargetKey, ForcePlanTargetState>(ForcePlanTargetKey.Comparer), null, null);

        try
        {
            var (states, captureFailure) = await ReadBothAsync(postgres, serverId, targets, nowUtc ?? DateTime.UtcNow, commandTimeoutSeconds, endUtc, logger, keepStatesWhenEnded, cancellationToken);
            return (states, null, captureFailure);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // #4316: the failure goes to the service log once, at Warning, with the full exception. The reason a caller sees carries only the
            // type and (for a Postgres fault) the SQLSTATE, since ex.Message in a payload would reach whoever can call analyze_server or
            // get_analysis_findings.
            logger?.LogWarning(ex, "The forcing and automatic-plan-correction state read failed for server {ServerId}.", serverId);

            return (null, $"the forcing and automatic-plan-correction state read failed ({CollectionFailure.Describe(ex, CollectionFailureOutcome.Error)}); eligible reflects only the finding's own evidence. Check get_plan_corrections and sys.query_store_plan before forcing.", ex);
        }
    }

    /// <summary>
    /// What <see cref="TryReadByAsync"/> says when the pass's last instant ended its read. Worded like the failed read's
    /// reason, so each target's <c>state_note</c> reads the same way for both.
    /// </summary>
    public const string LeftOutForTimeReason =
        "the forcing and automatic-plan-correction state read was left out for time (this call's last instant ended it); eligible reflects only the finding's own evidence";

    /// <summary>
    /// #10446: <see cref="TryReadAsync"/> for an on-demand pass's reply, which runs after the drill-downs and so ends at the pass's last
    /// instant (<paramref name="passEnd"/>). The third element is true when that instant ended the read: the reason is then
    /// <see cref="LeftOutForTimeReason"/>, and the caller names the read in the reply's <c>reads_left_out</c>. The states are null, or
    /// what the first statement read when the instant ended the capture read (#13012). A read that failed for another reason keeps
    /// <see cref="TryReadAsync"/>'s answer.
    /// </summary>
    public static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason, bool LeftOutForTime)> TryReadByAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<AnalysisFinding> findings, int commandTimeoutSeconds,
        CancellationToken passEnd, ILogger? logger = null)
    {
        try
        {
            var (states, reason, failure) = await TryReadWithFailureAsync(postgres, serverId, findings, commandTimeoutSeconds, null, null, logger, keepStatesWhenEnded: true, passEnd);
            /* A read is left out for time only when the instant ended it. One that failed for its own reason just before the
               instant fired keeps its failed reason, so the reply does not say time ended a read that a fault ended. */
            return passEnd.IsCancellationRequested && IsCancellation(failure)
                ? (states, LeftOutForTimeReason, true)
                : (states, reason, false);
        }
        catch (OperationCanceledException) when (passEnd.IsCancellationRequested)
        {
            return (null, LeftOutForTimeReason, true);
        }
    }

    /// <summary>
    /// Whether a failed read's exception is the token's own <see cref="OperationCanceledException"/>. Npgsql reports a statement it
    /// cancels for a token as that exception, with the server's 57014 inside. A bare 57014 (a server statement_timeout, or a
    /// pg_cancel_backend from another session) is a fault of its own, so the read keeps its failed reason (#10446).
    /// </summary>
    private static bool IsCancellation(Exception? failure) =>
        failure is OperationCanceledException;

    /// <summary>Runs both statements. Distinct targets only (a finding can carry one key twice across replicas, #1882). A failed capture
    /// read does not throw: every state then carries <see cref="ForcePlanTargetState.ForcedPlansCaptureFailure"/>.</summary>
    /// <param name="commandTimeoutSeconds">The deadline regime of the CALLER, so it is required: the MCP tools pass
    /// <c>McpCommandDeadlines.ReadSeconds</c>, the Viewer its interactive read deadline, the force-plan bot (#3654)
    /// <c>ServiceCommandDeadlines.PostAnalysisForcePlanSeconds</c> (a timeout there journals <c>state_unavailable</c> and forces nothing),
    /// and the worker's notification read (#8542) <c>ServiceCommandDeadlines.NotificationForcePlanStateSeconds</c> (a timeout sends the
    /// message with its not-checked line).</param>
    /// <param name="endUtc">The newest <c>collection_time</c> to read, for a past instant. Null reads the newest row there is.</param>
    public static async Task<IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        int commandTimeoutSeconds, DateTime? endUtc = null, ILogger? logger = null, CancellationToken cancellationToken = default) =>
        (await ReadBothAsync(postgres, serverId, targets, nowUtc, commandTimeoutSeconds, endUtc, logger, keepStatesWhenEnded: false, cancellationToken)).States;

    /// <summary>The state from <see cref="SqlTemplate"/>, then the newest forced-plan capture over it. The two share one deadline.</summary>
    private static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState> States, Exception? CaptureFailure)> ReadBothAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        int commandTimeoutSeconds, DateTime? endUtc, ILogger? logger, bool keepStatesWhenEnded, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        var states = await ReadStatsStatesAsync(postgres, serverId, targets, nowUtc, commandTimeoutSeconds, endUtc, cancellationToken);
        if (states.Count == 0)
        {
            return (states, null);
        }

        try
        {
            var secondsLeft = commandTimeoutSeconds <= 0 ? commandTimeoutSeconds : Math.Max(1, commandTimeoutSeconds - (int)clock.Elapsed.TotalSeconds);
            var captures = await ReadCapturesAsync(postgres, serverId, states.Keys, nowUtc, secondsLeft, endUtc, cancellationToken);
            foreach (var key in states.Keys.ToList())
            {
                if (captures.TryGetValue(key.Database, out var capture))
                {
                    states[key] = WithCapture(key, states[key], capture);
                }
            }

            return (states, null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested && !keepStatesWhenEnded)
        {
            throw;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            /* A store from before V195, read by a newer Viewer, has no captures. */
            return (states, null);
        }
        catch (Exception ex)
        {
            var ended = ex is OperationCanceledException && cancellationToken.IsCancellationRequested;
            if (!ended)
            {
                logger?.LogWarning(ex, "The forced-plan capture read failed for server {ServerId}, so the forced state is as old as each plan's last run.", serverId);
            }

            var failure = ended ? "left out for time" : CollectionFailure.Describe(ex, CollectionFailureOutcome.Error);
            foreach (var key in states.Keys.ToList())
            {
                states[key] = states[key] with { ForcedPlansCaptureFailure = failure };
            }

            return (states, ex);
        }
    }

    /// <summary>One forced plan of a capture. <paramref name="RemovedSince"/>: a stats row newer than the capture says it is not forced any more.</summary>
    private sealed record CapturedForce(long QueryId, long PlanId, string? ForcingType, long? FailureCount, string? FailureReason, bool RemovedSince);

    /// <summary>A database's newest capture: its time, whether it stopped at the collector's row cap, and the forced plans of the target queries.</summary>
    private sealed record ForcedPlanCapture(DateTime CapturedAtUtc, bool IsCut, List<CapturedForce> Forces);

    private static async Task<Dictionary<string, ForcedPlanCapture>> ReadCapturesAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<ForcePlanTargetKey> keys, DateTime nowUtc, int commandTimeoutSeconds, DateTime? endUtc, CancellationToken cancellationToken)
    {
        var queries = keys.Select(k => (k.Database, k.QueryId)).Distinct().ToList();
        await using var command = postgres.CreateCommand(ForcedPlanCaptureSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(nowUtc - ForcePlanTargetState.Lookback, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(queries.Select(q => q.Database).ToArray());
        command.Parameters.AddWithValue(queries.Select(q => q.QueryId).ToArray());
        /* Npgsql sends DateTime.MaxValue as infinity: no upper bound, like the first statement without an end. */
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, endUtc is { } end ? DateTime.SpecifyKind(end, DateTimeKind.Unspecified) : DateTime.MaxValue);

        var captures = new Dictionary<string, ForcedPlanCapture>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var database = reader.GetString(0);
            if (!captures.TryGetValue(database, out var capture))
            {
                capture = new ForcedPlanCapture(
                    DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                    reader.GetInt64(2) >= QueryStoreForcedPlansCollector.MaxRowsPerDatabase,
                    new List<CapturedForce>());
                captures.Add(database, capture);
            }

            if (!reader.IsDBNull(3) && !reader.IsDBNull(4))
            {
                capture.Forces.Add(new CapturedForce(
                    reader.GetInt64(3), reader.GetInt64(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    reader.IsDBNull(6) ? null : reader.GetInt64(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    RemovedSince: !reader.IsDBNull(8) && !reader.GetBoolean(8)));
            }
        }

        return captures;
    }

    /// <summary>
    /// The stats state with the newest forced-plan capture of the database over it (#13012). The newer observation decides for this plan and
    /// for the query's other forced plan: a stats row counts only when it is newer than the capture. SQL Server keeps one forced plan per
    /// query, so when both are forced at different times the later force replaced the earlier one. A plan that a cut capture does not list
    /// keeps its stats answer.
    /// </summary>
    private static ForcePlanTargetState WithCapture(ForcePlanTargetKey key, ForcePlanTargetState stats, ForcedPlanCapture capture)
    {
        var at = capture.CapturedAtUtc;
        var state = stats with { ForcedPlansCapturedAtUtc = at, ForcedPlansCaptureIsCut = capture.IsCut };
        var forces = capture.Forces.Where(f => f.QueryId == key.QueryId).ToList();

        if (!(stats.PlanObservedAtUtc > at))
        {
            if (forces.Find(f => f.PlanId == key.PlanId) is { } own)
            {
                /* A new force starts the engine's failure count at 0, so the capture's own count replaces an older one. */
                state = state with
                {
                    PlanIsForced = true,
                    PlanForcingType = own.ForcingType,
                    ForceFailureCount = own.FailureCount,
                    LastForceFailureReason = own.FailureReason,
                    PlanObservedAtUtc = at,
                };
            }
            else if (!capture.IsCut)
            {
                /* The failure count stays: removing a force does not clear it, and only the stats row can say it. */
                state = state with
                {
                    PlanIsForced = false,
                    PlanForcingType = null,
                    PlanObservedAtUtc = at,
                    ForceFailureObservedAtUtc = stats.PlanObservedAtUtc,
                };
            }
        }

        if (!(stats.OtherForcedPlanObservedAtUtc > at))
        {
            var other = forces.Where(f => f.PlanId != key.PlanId && !f.RemovedSince).MinBy(f => f.PlanId);
            if (other is not null || !capture.IsCut)
            {
                state = state with
                {
                    OtherForcedPlanId = other?.PlanId,
                    OtherForcedPlanForcingType = other?.ForcingType,
                    OtherForcedPlanObservedAtUtc = other is null ? null : at,
                };
            }
        }

        if (state.PlanIsForced == true && state.OtherForcedPlanObservedAtUtc is { } otherAt && state.PlanObservedAtUtc is { } planAt && otherAt != planAt)
        {
            state = otherAt > planAt
                ? state with { PlanIsForced = false, PlanForcingType = null, PlanObservedAtUtc = otherAt, ForceFailureObservedAtUtc = planAt }
                : state with { OtherForcedPlanId = null, OtherForcedPlanForcingType = null, OtherForcedPlanObservedAtUtc = null };
        }

        return state;
    }

    private static async Task<Dictionary<ForcePlanTargetKey, ForcePlanTargetState>> ReadStatsStatesAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        int commandTimeoutSeconds, DateTime? endUtc, CancellationToken cancellationToken)
    {
        var result = new Dictionary<ForcePlanTargetKey, ForcePlanTargetState>(ForcePlanTargetKey.Comparer);
        var keys = targets.Select(ForcePlanTargetKey.Of).Distinct(ForcePlanTargetKey.Comparer).ToList();
        if (keys.Count == 0)
        {
            return result;
        }

        await using var command = postgres.CreateCommand(BuildSql(keys.Count, endUtc is not null));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - ForcePlanTargetState.Lookback, DateTimeKind.Unspecified));
        foreach (var key in keys)
        {
            command.Parameters.AddWithValue(key.Database);
            command.Parameters.AddWithValue(key.QueryId);
            command.Parameters.AddWithValue(key.PlanId);
        }

        if (endUtc is { } end)
        {
            command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var key = new ForcePlanTargetKey(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetInt64(1),
                reader.GetInt64(2));

            result[key] = new ForcePlanTargetState(
                PlanIsForced: reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture) == 1,
                PlanForcingType: NullIfEmpty(reader, 4),
                ForceFailureCount: reader.IsDBNull(5) ? null : Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture),
                LastForceFailureReason: NullIfEmpty(reader, 6),
                PlanObservedAtUtc: reader.IsDBNull(7) ? null : Utc(reader.GetDateTime(7)),
                OtherForcedPlanId: reader.IsDBNull(8) ? null : reader.GetInt64(8),
                OtherForcedPlanForcingType: NullIfEmpty(reader, 9),
                OtherForcedPlanObservedAtUtc: reader.IsDBNull(10) ? null : Utc(reader.GetDateTime(10)),
                ApcState: NullIfEmpty(reader, 11),
                ApcStateReason: NullIfEmpty(reader, 12),
                ApcRegressedPlanId: reader.IsDBNull(13) ? null : reader.GetInt64(13),
                ApcLastGoodPlanId: reader.IsDBNull(14) ? null : reader.GetInt64(14),
                ApcLastGoodPlanForcingType: NullIfEmpty(reader, 15),
                ApcLastGoodPlanIsForced: reader.IsDBNull(16) ? null : reader.GetBoolean(16),
                ApcLastGoodPlanForceFailureReason: NullIfEmpty(reader, 17),
                ApcExecuteActionInitiatedBy: NullIfEmpty(reader, 18),
                ApcObservedAtUtc: reader.IsDBNull(19) ? null : Utc(reader.GetDateTime(19)),
                ForceLastGoodPlanActualState: NullIfEmpty(reader, 20),
                EnablementObservedAtUtc: reader.IsDBNull(21) ? null : Utc(reader.GetDateTime(21)));
        }

        return result;

        static string? NullIfEmpty(NpgsqlDataReader r, int ordinal)
        {
            if (r.IsDBNull(ordinal)) return null;
            var s = r.GetString(ordinal);
            return string.IsNullOrEmpty(s) ? null : s;
        }

        /* A naive-UTC timestamp read back Kind-Unspecified, stamped Utc because that is what it is. */
        static DateTime Utc(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Utc);
    }
}
