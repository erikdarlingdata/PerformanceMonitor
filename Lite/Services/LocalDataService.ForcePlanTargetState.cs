/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The DuckDB read behind <c>FactRemediation.BuildStructuredRemediation</c>'s state-taking overload (#3652): what the two
/// forcing-aware collectors last saw per (database, query_id, plan_id) target. Darling's <c>DarlingForcePlanTargetStateReader</c>
/// is the Postgres twin, and Lite.Tests pins the texts equal but for view names and parameter casts.
/// <para>One row per requested target (LEFT JOINs from <c>VALUES</c>), so null halves tell "no snapshot" from "unforced".
/// Halves: the target plan's newest <c>query_store_stats</c> row (MAX per plan and collection_time, as forcing columns repeat
/// across intervals, as in <see cref="LocalDataService.ForcePlanFailuresSql"/>), the newest other forced plan of the query
/// (SQL Server keeps one), the newest <c>plan_correction</c> recommendation row (<c>recommendation_name IS NOT NULL</c>
/// drops enablement rows), and the newest FORCE_LAST_GOOD_PLAN enablement row in the lookback (#4770).</para>
/// <para><c>$2</c> is bound, not <c>now() - INTERVAL</c>: <c>collection_time</c> is naive UTC, <c>now()</c> is
/// TIMESTAMP WITH TIME ZONE, and mixing them resolves in the host's session zone.</para>
/// <para>#14469: a <c>query_store_stats</c> row exists only for a plan that ran, so <see cref="ForcedPlanCaptureSql"/> then reads the newest
/// <c>query_store_forced_plans</c> capture, and <see cref="ForcedPlanStateCapture.Over"/> puts the newer of the two in the state.</para>
/// </summary>
public static class ForcePlanTargetStateReader
{
    /// <summary>
    /// The statement's fixed head; <see cref="BuildSql"/> splices the <c>VALUES</c> rows in. $1 server_id,
    /// $2 lookback start (naive UTC); $3.. the targets, three per row.
    /// </summary>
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
    JOIN v_query_store_stats AS qs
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
        ROW_NUMBER() OVER (PARTITION BY p.database_name, p.query_id ORDER BY p.collection_time DESC, p.score DESC NULLS LAST) AS rn
    FROM target_queries AS tq
    JOIN v_plan_correction AS p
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
        FROM v_plan_correction AS e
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
        FROM v_plan_correction AS e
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
    /// Per target database: its newest capture's marker row (<c>plan_id</c> NULL), then that capture's forced plans of the target queries.
    /// <c>is_forced_since</c> is a plan's newest <c>query_store_stats</c> row after the capture. $1 server_id, $2 lookback start
    /// (naive UTC), $3.. the (database, query id) pairs.
    /// </summary>
    public const string ForcedPlanCaptureSql = @"
WITH target_queries(database_name, query_id) AS (
    VALUES {0}
),
captures AS MATERIALIZED (
    SELECT
        q.database_name,
        MAX(q.collection_time) AS captured_at
    FROM v_query_store_forced_plans AS q
    WHERE q.server_id = $1
    AND   q.plan_id IS NULL
    AND   q.collection_time > $2
    AND   q.database_name IN (SELECT database_name FROM target_queries)
    GROUP BY q.database_name
),
capture_rows AS MATERIALIZED (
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
    JOIN v_query_store_forced_plans AS f
      ON  f.database_name = c.database_name
      AND f.collection_time = c.captured_at
    WHERE f.server_id = $1
    AND   f.collection_time > $2
),
since AS (
    SELECT
        s.database_name,
        s.query_id,
        s.plan_id,
        arg_max(s.is_forced_plan, s.collection_time) AS is_forced_plan
    FROM v_query_store_stats AS s
    JOIN captures AS c
      ON  c.database_name = s.database_name
      AND s.collection_time > c.captured_at
    WHERE s.server_id = $1
    AND   s.collection_time > $2
    AND   EXISTS (SELECT 1 FROM target_queries AS t WHERE t.database_name = s.database_name AND t.query_id = s.query_id)
    GROUP BY s.database_name, s.query_id, s.plan_id
)
SELECT
    r.database_name,
    r.captured_at,
    CAST(r.forced_plans AS BIGINT) AS forced_plans,
    r.query_id,
    r.plan_id,
    r.plan_forcing_type,
    CAST(r.force_failure_count AS BIGINT) AS force_failure_count,
    r.last_force_failure_reason,
    since.is_forced_plan AS is_forced_since
FROM capture_rows AS r
LEFT JOIN since
  ON  since.database_name = r.database_name
  AND since.query_id = r.query_id
  AND since.plan_id = r.plan_id
WHERE r.plan_id IS NULL
OR    EXISTS (SELECT 1 FROM target_queries AS t WHERE t.database_name = r.database_name AND t.query_id = r.query_id)";

    /// <summary>The <c>VALUES</c> row for target <paramref name="index"/> (0-based): parameters $3, $4, $5
    /// for the first, $6, $7, $8 for the second, and so on. DuckDB infers the column types from the bound
    /// values; Darling's twin adds <c>::text</c> / <c>::bigint</c> casts because Postgres will not.</summary>
    public static string ValuesRow(int index) =>
        $"(${3 + index * 3}, ${4 + index * 3}, ${5 + index * 3})";

    /// <summary>The complete statement for <paramref name="targetCount"/> targets.</summary>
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
    /// Runs the statement through a command the caller created on its own open connection. Targets are distinct because a
    /// finding can carry the same key twice across replicas (#1882). <paramref name="nowUtc"/> lets a test pin the window edge.
    /// </summary>
    public static Task<IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>> ReadAsync(
        DuckDBCommand command, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        CancellationToken cancellationToken = default) =>
        ReadAsync(command, serverId, targets, nowUtc, table => "v_" + table, cancellationToken);

    /// <summary>The archived tables the two statements read, all over the same lookback on <c>collection_time</c>.</summary>
    internal static readonly string[] ArchivedTables = ["query_store_stats", "plan_correction", "query_store_forced_plans"];

    /// <summary>The same read for a caller that planned its archive reads first (#7256), with the read lock held: each table
    /// whose archive holds nothing in the lookback is read as the hot table.</summary>
    internal static Task<IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>> ReadAsync(
        DuckDBCommand command, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        PerformanceMonitorLite.Database.ArchiveReadPlan plan, CancellationToken cancellationToken) =>
        ReadAsync(command, serverId, targets, nowUtc, plan.SourceFor, cancellationToken);

    /// <summary>The same read over the relation <paramref name="relationFor"/> names for each of <see cref="ArchivedTables"/>:
    /// its <c>v_</c> view or its hot table (#7256, from the analysis service's read).</summary>
    internal static async Task<IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>> ReadAsync(
        DuckDBCommand command, int serverId, IReadOnlyList<ForcePlanTarget> targets, DateTime nowUtc,
        Func<string, string> relationFor, CancellationToken cancellationToken)
    {
        var result = new Dictionary<ForcePlanTargetKey, ForcePlanTargetState>(ForcePlanTargetKey.Comparer);
        var keys = targets.Select(ForcePlanTargetKey.Of).Distinct(ForcePlanTargetKey.Comparer).ToList();
        if (keys.Count == 0)
        {
            return result;
        }

        command.CommandText = LocalDataService.SwapViews(BuildSql(keys.Count), ArchivedTables, relationFor);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = nowUtc - ForcePlanTargetState.Lookback });
        foreach (var key in keys)
        {
            command.Parameters.Add(new DuckDBParameter { Value = key.Database });
            command.Parameters.Add(new DuckDBParameter { Value = key.QueryId });
            command.Parameters.Add(new DuckDBParameter { Value = key.PlanId });
        }

        using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = new ForcePlanTargetKey(
                    reader.IsDBNull(0) ? "" : reader.GetString(0),
                    Convert.ToInt64(reader.GetValue(1)),
                    Convert.ToInt64(reader.GetValue(2)));

                result[key] = new ForcePlanTargetState(
                    PlanIsForced: reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)) == 1,
                    PlanForcingType: NullIfEmpty(reader, 4),
                    ForceFailureCount: reader.IsDBNull(5) ? null : Convert.ToInt64(reader.GetValue(5)),
                    LastForceFailureReason: NullIfEmpty(reader, 6),
                    PlanObservedAtUtc: reader.IsDBNull(7) ? null : Utc(reader.GetDateTime(7)),
                    OtherForcedPlanId: reader.IsDBNull(8) ? null : Convert.ToInt64(reader.GetValue(8)),
                    OtherForcedPlanForcingType: NullIfEmpty(reader, 9),
                    OtherForcedPlanObservedAtUtc: reader.IsDBNull(10) ? null : Utc(reader.GetDateTime(10)),
                    ApcState: NullIfEmpty(reader, 11),
                    ApcStateReason: NullIfEmpty(reader, 12),
                    ApcRegressedPlanId: reader.IsDBNull(13) ? null : Convert.ToInt64(reader.GetValue(13)),
                    ApcLastGoodPlanId: reader.IsDBNull(14) ? null : Convert.ToInt64(reader.GetValue(14)),
                    ApcLastGoodPlanForcingType: NullIfEmpty(reader, 15),
                    ApcLastGoodPlanIsForced: reader.IsDBNull(16) ? null : Convert.ToBoolean(reader.GetValue(16)),
                    ApcLastGoodPlanForceFailureReason: NullIfEmpty(reader, 17),
                    ApcExecuteActionInitiatedBy: NullIfEmpty(reader, 18),
                    ApcObservedAtUtc: reader.IsDBNull(19) ? null : Utc(reader.GetDateTime(19)),
                    ForceLastGoodPlanActualState: NullIfEmpty(reader, 20),
                    EnablementObservedAtUtc: reader.IsDBNull(21) ? null : Utc(reader.GetDateTime(21)));
            }
        }

        try
        {
            var captures = await ReadCapturesAsync((DuckDBConnection)command.Connection!, serverId, keys, nowUtc, relationFor, cancellationToken);
            foreach (var key in result.Keys.ToList())
            {
                if (captures.TryGetValue(key.Database, out var capture))
                {
                    result[key] = capture.Over(key, result[key]);
                }
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            AppLogger.Warn("ForcePlanTargetState", $"The forced-plan capture read failed for server {serverId}, so the forced state is as old as each plan's last run: {ex.Message}");
            foreach (var key in result.Keys.ToList())
            {
                result[key] = result[key] with { ForcedPlansCaptureFailure = ex.GetType().Name };
            }
        }

        return result;
    }

    private static async Task<Dictionary<string, ForcedPlanStateCapture>> ReadCapturesAsync(
        DuckDBConnection connection, int serverId, IReadOnlyList<ForcePlanTargetKey> keys, DateTime nowUtc,
        Func<string, string> relationFor, CancellationToken cancellationToken)
    {
        var queries = keys.Select(k => (k.Database, k.QueryId)).Distinct().ToList();
        var rows = string.Join(", ", queries.Select((_, i) => $"(${3 + i * 2}, ${4 + i * 2})"));
        using var command = connection.CreateCommand();
        command.CommandText = LocalDataService.SwapViews(
            ForcedPlanCaptureSql.Replace("{0}", rows, StringComparison.Ordinal), ArchivedTables, relationFor);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = nowUtc - ForcePlanTargetState.Lookback });
        foreach (var (database, queryId) in queries)
        {
            command.Parameters.Add(new DuckDBParameter { Value = database });
            command.Parameters.Add(new DuckDBParameter { Value = queryId });
        }

        var captures = new Dictionary<string, ForcedPlanStateCapture>(StringComparer.Ordinal);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var database = reader.GetString(0);
            if (!captures.TryGetValue(database, out var capture))
            {
                capture = new ForcedPlanStateCapture(
                    Utc(reader.GetDateTime(1)),
                    reader.GetInt64(2) >= QueryStoreForcedPlansCollector.MaxRowsPerDatabase,
                    []);
                captures.Add(database, capture);
            }

            if (!reader.IsDBNull(3) && !reader.IsDBNull(4))
            {
                capture.Forces.Add(new CapturedForce(
                    Convert.ToInt64(reader.GetValue(3)), Convert.ToInt64(reader.GetValue(4)),
                    NullIfEmpty(reader, 5),
                    reader.IsDBNull(6) ? null : reader.GetInt64(6),
                    NullIfEmpty(reader, 7),
                    RemovedSince: !reader.IsDBNull(8) && !reader.GetBoolean(8)));
            }
        }

        return captures;
    }

    private static string? NullIfEmpty(System.Data.Common.DbDataReader r, int ordinal)
    {
        if (r.IsDBNull(ordinal)) return null;
        var s = r.GetString(ordinal);
        return string.IsNullOrEmpty(s) ? null : s;
    }

    /* A naive-UTC TIMESTAMP read back Kind-Unspecified, stamped Utc because that is what it is. */
    private static DateTime Utc(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Utc);
}
