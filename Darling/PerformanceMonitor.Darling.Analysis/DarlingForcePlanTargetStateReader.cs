/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The Postgres read behind <c>FactRemediation.BuildStructuredRemediation</c>'s state-taking overload
/// (#3652) — Lite's <c>ForcePlanTargetStateReader</c> ported, kept shape-for-shape with it the way
/// <c>DarlingPlanCorrectionReader</c> twins the Viewer's plan-correction reads: same CTEs, same
/// column list in the same order, so the Lite.Tests parity pin can hold the two texts equal but for the
/// view names and the parameter casts, and the two SKUs cannot reach different verdicts from the same
/// facts. The mechanism remarks live on the Lite twin; what is Darling-specific is here.
///
/// <para><b>Access path.</b> Both halves are bounded by <c>server_id = $1 AND collection_time &gt; $2</c>
/// with $2 the service clock minus <see cref="ForcePlanTargetState.Lookback"/> (BOUND, never
/// <c>now() - interval</c> — <c>DarlingAlertReadAdapter.ForcePlanFailuresSql</c>'s remarks measure why).
/// <c>query_store_stats</c> is a hypertable; the distinct target queries are an inner JOIN
/// (<c>target_queries</c>) rather than an EXISTS filter so the planner MAY drive from them and seek
/// <c>idx_query_store_stats_server_db_query_plan_time</c> (<c>server_id, database_name, query_id, plan_id,
/// collection_time DESC</c>) on its leading columns per target. Stated as "may" on purpose: on the seeded
/// rig (seven rows, no statistics worth the name) both forms planned as an index scan on
/// <c>(server_id, collection_time &gt; $2)</c> with the targets as a join filter — one server's day, then the
/// filter — which is a row-count decision the rig cannot settle. The production EXPLAIN is the instrument
/// that can (the #3573 lesson: reference a column the chosen index lacks and nothing fails, the plan just
/// changes shape silently); until it has run, the cost ceiling is one server's day of
/// <c>query_store_stats</c> hashed on (database, query, plan, collection_time), once per tool call, only
/// when the result carries force-plan targets.
/// <c>plan_correction</c> is not small on a large store: it holds one row per open recommendation per capture, which is millions of rows
/// in the uncompressed day or two. The recommendation half reads it through <c>idx_plan_correction_server_db_query_time</c> (V280, <c>server_id,
/// database_name, query_id, collection_time DESC</c> where <c>recommendation_name IS NOT NULL</c>), so it seeks each target query's rows
/// newest first and never reads the server's whole day. The enablement half's per-database probe reads <c>idx_plan_correction_time</c>.</para>
///
/// <para><b>The enablement half stops at one row per target database (#8570).</b> It used to number every
/// <c>plan_correction</c> row of the server's whole lookback by database and keep the first, which hashed and
/// sorted a day of captures to return one row per database, and then joined only the target databases. Now a
/// LATERAL probe per distinct target database walks <c>idx_plan_correction_time</c> newest first through the last
/// hour of the lookback and stops at that database's first row. A database with no row in that hour (a slow
/// collector schedule, or none at all) goes to ONE numbered pass over the lookback for just those databases, which
/// is the old cost and not N walks of the whole window, and which does not run when every database was found.
/// MATERIALIZED so the join to the targets reads the two branches once, not once per target row. The
/// answer is the same as before. The recommendation half had no index that led on (server, database, query) until V280, and read the server's lookback.</para>
///
/// <para><b>The VALUES rows carry casts.</b> Postgres types a <c>VALUES</c> column from its first row and
/// an untyped parameter there is <c>unknown</c>, so every row spells <c>$n::text, $n::bigint, $n::bigint</c>;
/// DuckDB infers from the bound value and the Lite twin omits them. That, and the view names, are the
/// whole of the difference.</para>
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

    /// <summary>The typed <c>VALUES</c> row for target <paramref name="index"/> (0-based).</summary>
    public static string ValuesRow(int index) =>
        $"(${3 + index * 3}::text, ${4 + index * 3}::bigint, ${5 + index * 3}::bigint)";

    public static string BuildSql(int targetCount)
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

        return SqlTemplate.Replace("{0}", rows.ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// The state for every distinct target across <paramref name="findings"/>' remediations, or null with
    /// the reason when the read failed — the MCP tools put the reason on every target's <c>state_note</c>
    /// and never fail the finding read over its enrichment. <paramref name="nowUtc"/> is the service clock
    /// (the same clock that stamped <c>collection_time</c>), exposed so a rig test can pin the window edge.
    /// </summary>
    public static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> TryReadAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<AnalysisFinding> findings, int commandTimeoutSeconds,
        DateTime? nowUtc = null,
        /* Before cancellationToken so that stays the last parameter (CA1068). DI-resolved like postgres in
           an MCP tool method (no [Description] there); null is the accepted degraded state for a caller
           with no host logger behind it, same as get_sweep_reports's logger seat (#3473 review, #4316). */
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (states, reason, _) = await TryReadWithFailureAsync(postgres, serverId, findings, commandTimeoutSeconds, nowUtc, logger, cancellationToken);
        return (states, reason);
    }

    /// <summary><see cref="TryReadAsync"/> and the exception a failed read ended with (null when it did not fail), so a caller can tell why it failed.</summary>
    private static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason, Exception? Failure)> TryReadWithFailureAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<AnalysisFinding> findings, int commandTimeoutSeconds,
        DateTime? nowUtc, ILogger? logger, CancellationToken cancellationToken)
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
            return (await ReadAsync(postgres, serverId, targets, nowUtc ?? DateTime.UtcNow, commandTimeoutSeconds, cancellationToken), null, null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* #4316: nothing logged this failure before this line — the read degraded silently into
               UnavailableReason and the only trace of WHY was ex.Message riding along in that reason, which
               a payload then exposed to whoever could reach analyze_server or get_analysis_findings. Now the
               full exception goes to the service log once, at Warning, and the reason a caller sees carries
               only the type and (for a Postgres fault) the SQLSTATE. */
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
    /// #10446: <see cref="TryReadAsync"/> for an on-demand pass's reply, which runs after the drill-downs and so ends at the
    /// pass's last instant (<paramref name="passEnd"/>). The third element is true when that instant ended the read: the
    /// states are then null and the reason is <see cref="LeftOutForTimeReason"/>, and the caller names the read in the
    /// reply's <c>reads_left_out</c>. A read that failed for another reason keeps <see cref="TryReadAsync"/>'s answer.
    /// </summary>
    public static async Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason, bool LeftOutForTime)> TryReadByAsync(
        NpgsqlDataSource postgres, int serverId, IEnumerable<AnalysisFinding> findings, int commandTimeoutSeconds,
        CancellationToken passEnd, ILogger? logger = null)
    {
        try
        {
            var (states, reason, failure) = await TryReadWithFailureAsync(postgres, serverId, findings, commandTimeoutSeconds, null, logger, passEnd);
            /* A read is left out for time only when the instant ended it. One that failed for its own reason just before the
               instant fired keeps its failed reason, so the reply does not say time ended a read that a fault ended. */
            return states is null && passEnd.IsCancellationRequested && IsCancellation(failure)
                ? (null, LeftOutForTimeReason, true)
                : (states, reason, false);
        }
        catch (OperationCanceledException) when (passEnd.IsCancellationRequested)
        {
            return (null, LeftOutForTimeReason, true);
        }
    }

    /// <summary>
    /// Whether a failed read's exception is the token's own <see cref="OperationCanceledException"/>. Npgsql reports a statement it
    /// cancels for a token as that exception, with the server's 57014 inside it. A bare 57014 (a server statement_timeout, or a
    /// pg_cancel_backend from another session) is a fault of its own, so the read keeps its failed reason (#10446 review).
    /// </summary>
    private static bool IsCancellation(Exception? failure) =>
        failure is OperationCanceledException;

    /// <summary>Runs the statement. Distinct targets only (a finding can carry one key twice across
    /// replicas, #1882).</summary>
    /// <param name="commandTimeoutSeconds">The deadline regime of the CALLER, not of this file, so it is
    /// required: the MCP tools pass <c>McpCommandDeadlines.ReadSeconds</c>, the Viewer passes its
    /// interactive read deadline, and the force-plan bot (#3654) passes its own
    /// <c>ServiceCommandDeadlines.PostAnalysisForcePlanSeconds</c>, because the same statement issued from a
    /// post-analysis hook holding a sweep permit is bounded by the pass it rides on, not by an agent's
    /// patience. A timeout there is not a fault the bot recovers from — it journals
    /// <c>state_unavailable</c> and forces nothing. The worker's notification read (#8542) is awaited
    /// inside the same passes and passes <c>ServiceCommandDeadlines.NotificationForcePlanStateSeconds</c>;
    /// a timeout there sends the message with its not-checked line.</param>
    public static async Task<IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<ForcePlanTargetKey, ForcePlanTargetState>(ForcePlanTargetKey.Comparer);
        var keys = targets.Select(ForcePlanTargetKey.Of).Distinct(ForcePlanTargetKey.Comparer).ToList();
        if (keys.Count == 0)
        {
            return result;
        }

        await using var command = postgres.CreateCommand(BuildSql(keys.Count));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - ForcePlanTargetState.Lookback, DateTimeKind.Unspecified));
        foreach (var key in keys)
        {
            command.Parameters.AddWithValue(key.Database);
            command.Parameters.AddWithValue(key.QueryId);
            command.Parameters.AddWithValue(key.PlanId);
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
