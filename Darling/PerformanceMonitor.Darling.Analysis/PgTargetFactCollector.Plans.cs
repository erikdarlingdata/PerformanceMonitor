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
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>How many flipped statements the plan reads return. A page size, not a threshold: each key emits one fact
    /// and counts the rest.</summary>
    internal const int PlanFlipCandidateCount = 50;

    /// <summary>How far before the window's start the state reads look. Readiness, extensions, column stats and predicate
    /// stats are hourly or daily STATE, so a short window may hold no row. A daily collector may miss one run.</summary>
    internal const int PlanStateLookbackDays = 2;

    /// <summary>Cap on captured plans the Seq-Scan read walks, newest first. Each carries a whole <c>plan_json</c>, so this
    /// bounds bytes too. Truncation only lowers a figure the advice calls a lower bound.</summary>
    internal const int SeqScanCaptureRowCap = 2_000;

    /// <summary>Captured plans that MAY hold a Seq Scan, newest first. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window
    /// (naive UTC), <c>$4</c> row cap. Orphans (<c>query_id = 0</c>) join no statement. The <c>LIKE</c> is only a
    /// prefilter: <see cref="WalkSeqScans"/> decides.</summary>
    public const string PgTargetSeqScanCapturesSql = @"
SELECT query_id,
       plan_json
FROM pg_plan_capture
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   query_id IS NOT NULL
AND   query_id <> 0
AND   plan_json IS NOT NULL
AND   plan_source = 'auto_explain'
AND   plan_json LIKE '%Seq Scan%'
ORDER BY collection_time DESC
LIMIT $4";

    /// <summary>
    /// The predicate and size witnesses for every (statement, relation) pair, in one round trip. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> state lookback days, <c>$5</c>/<c>$6</c> parallel statement-id and
    /// relation arrays (<c>unnest</c> in lockstep). Predicate counters are cumulative, so the newest row is used, not a
    /// delta. <c>predicate_columns</c> is the only source of a column to index. Size is the predicate's relation, else the
    /// largest of that name (<c>relations_named</c> says how many share it).
    /// </summary>
    public const string PgTargetSeqScanWitnessSql = @"
WITH " + PgCurrentCapture.TableBloatLookbackCte + @",
candidates AS (
    SELECT DISTINCT query_id, table_name
    FROM (SELECT unnest($5::bigint[]) AS query_id, unnest($6::text[]) AS table_name) AS pairs
),
newest AS (
    SELECT DISTINCT ON (p.query_id, p.database_name, p.schema_name, p.table_name, p.column_name)
           p.query_id,
           p.database_name,
           p.schema_name,
           p.table_name,
           p.column_name,
           p.rows_evaluated,
           p.rows_filtered,
           p.rows_filtered::double precision / p.rows_evaluated AS selectivity,
           p.sample_rate,
           p.worst_estimate_error_ratio
    FROM pg_predicate_stats AS p
    JOIN candidates AS c
      ON c.query_id = p.query_id
     AND c.table_name = p.table_name
    WHERE p.server_id = $1
    AND   p.collection_time <= $3
    AND   p.collection_time >= $2 - make_interval(days => $4)
    AND   p.column_name IS NOT NULL
    AND   p.rows_evaluated > 0
    ORDER BY p.query_id, p.database_name, p.schema_name, p.table_name, p.column_name, p.collection_time DESC
),
per_relation AS (
    SELECT query_id,
           database_name,
           schema_name,
           table_name,
           MAX(selectivity)                                                        AS selectivity,
           (array_agg(rows_evaluated ORDER BY selectivity DESC, column_name))[1]   AS rows_evaluated,
           (array_agg(rows_filtered  ORDER BY selectivity DESC, column_name))[1]   AS rows_filtered,
           MIN(sample_rate)                                                        AS sample_rate,
           MAX(worst_estimate_error_ratio)                                         AS worst_estimate_error_ratio,
           string_agg(column_name, ', ' ORDER BY selectivity DESC, column_name)    AS predicate_columns,
           array_agg(column_name::text ORDER BY selectivity DESC, column_name)     AS predicate_column_names,
           COUNT(*)                                                                AS predicate_column_count
    FROM newest
    GROUP BY query_id, database_name, schema_name, table_name
),
witness AS (
    SELECT DISTINCT ON (query_id, table_name) *
    FROM per_relation
    ORDER BY query_id, table_name, selectivity DESC, database_name, schema_name
),
heaps AS (
    SELECT DISTINCT ON (b.database_name, b.schema_name, b.table_name)
           b.database_name,
           b.schema_name,
           b.table_name,
           b.heap_bytes
    FROM pg_table_bloat_stats AS b
    JOIN candidates AS c
      ON c.table_name = b.table_name
    WHERE b.server_id = $1
    AND   b.collection_time <= $3
    AND   b.collection_time >= $2 - make_interval(days => $4)
    AND   b.heap_bytes IS NOT NULL
    /* A dropped table must not lend its size to a same-named one (#12636). */
    AND   b.collection_time > " + PgCurrentCapture.CutSql + @"
    ORDER BY b.database_name, b.schema_name, b.table_name, b.collection_time DESC
),
sizes AS (
    SELECT table_name,
           MAX(heap_bytes) AS heap_bytes,
           COUNT(*)        AS relations_named
    FROM heaps
    GROUP BY table_name
)
SELECT c.query_id,
       c.table_name,
       w.database_name,
       w.schema_name,
       w.selectivity,
       w.rows_evaluated,
       w.rows_filtered,
       w.sample_rate,
       w.worst_estimate_error_ratio,
       w.predicate_columns,
       COALESCE(h.heap_bytes, z.heap_bytes) AS heap_bytes,
       CASE WHEN h.heap_bytes IS NOT NULL THEN 1 ELSE z.relations_named END AS relations_named,
       w.predicate_column_names
FROM candidates AS c
LEFT JOIN witness AS w
  ON w.query_id = c.query_id
 AND w.table_name = c.table_name
LEFT JOIN heaps AS h
  ON h.table_name = c.table_name
 AND h.database_name = w.database_name
 AND h.schema_name = w.schema_name
LEFT JOIN sizes AS z
  ON z.table_name = c.table_name
ORDER BY c.query_id, c.table_name";

    /// <summary>One row: whether <c>auto_explain</c> is loaded, and <c>pg_qualstats</c>' state (installed in ANY database
    /// counts). NULL means no recent collector row: unknown, never off. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window
    /// (naive UTC), <c>$4</c> lookback days.</summary>
    public const string PgTargetPlanTrackednessSql = @"
WITH readiness AS (
    SELECT is_satisfied
    FROM pg_plan_capture_readiness
    WHERE server_id = $1
    AND   collection_time <= $3
    AND   collection_time >= $2 - make_interval(days => $4)
    AND   facet = 'library_loaded'
    ORDER BY collection_time DESC
    LIMIT 1
),
qualstats AS (
    SELECT state
    FROM pg_extension_availability
    WHERE server_id = $1
    AND   collection_time <= $3
    AND   collection_time >= $2 - make_interval(days => $4)
    AND   extension_name = 'pg_qualstats'
    ORDER BY (state IN ('installed', 'outdated')) DESC, collection_time DESC
    LIMIT 1
)
SELECT (SELECT is_satisfied FROM readiness) AS auto_explain_loaded,
       (SELECT state FROM qualstats)        AS pg_qualstats_state";

    /// <summary>
    /// Statements with two or more plan shapes (<c>plan_hash</c>, #5114), with stored statement deltas split at the flip
    /// (<c>PG_PLAN_REGRESSION</c>). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> row cap,
    /// <c>$5</c>/<c>$6</c>/<c>$7</c> the scorer's bars. The order mirrors <see cref="PickRegression"/>'s tiers, so the cap
    /// cannot drop the winner (#4760). "Before" ends where the SECOND hash first appears and "after" starts where the LAST
    /// does, so middle plans count toward neither. A non-hex hash gives NULL, not a cast error. Orphans
    /// (<c>query_id = 0</c>, no <c>%Q</c>) are dropped.
    /// </summary>
    public const string PgTargetPlanFlipSql = @"
WITH captures AS (
    SELECT query_id,
           plan_hash,
           MIN(collection_time) AS first_seen,
           COUNT(*)             AS captures,
           MAX(node_count)      AS node_count,
           MIN(top_node_type)   AS top_node_type,
           CASE WHEN plan_hash ~ '^[0-9A-Fa-f]{12}'
                THEN ('x' || left(plan_hash, 12))::bit(48)::bigint
           END                  AS hash_prefix
    FROM pg_plan_capture
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   query_id IS NOT NULL
    AND   query_id <> 0
    AND   plan_hash IS NOT NULL
    AND   plan_source = 'auto_explain'
    GROUP BY query_id, plan_hash
),
ordered AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY query_id ORDER BY first_seen, plan_hash) AS rn,
           COUNT(*)     OVER (PARTITION BY query_id)                                AS hash_count
    FROM captures
),
flipped AS (
    SELECT f.query_id,
           f.hash_count,
           f.hash_prefix   AS hash_before,
           l.hash_prefix   AS hash_after,
           f.top_node_type AS top_node_before,
           l.top_node_type AS top_node_after,
           f.node_count    AS nodes_before,
           l.node_count    AS nodes_after,
           n.first_seen    AS first_flip_time,
           l.first_seen    AS flip_time
    FROM ordered AS f
    JOIN ordered AS n
      ON n.query_id = f.query_id
     AND n.rn = 2
    JOIN ordered AS l
      ON l.query_id = f.query_id
     AND l.rn = f.hash_count
    WHERE f.rn = 1
    AND   f.hash_count >= 2
),
sides AS (
    SELECT fl.query_id,
           SUM(s.delta_calls)              FILTER (WHERE s.collection_time <  fl.first_flip_time) AS calls_before,
           SUM(s.delta_total_exec_time_ms) FILTER (WHERE s.collection_time <  fl.first_flip_time) AS ms_before,
           SUM(s.delta_calls)              FILTER (WHERE s.collection_time >= fl.flip_time)       AS calls_after,
           SUM(s.delta_total_exec_time_ms) FILTER (WHERE s.collection_time >= fl.flip_time)       AS ms_after
    FROM flipped AS fl
    JOIN pg_statement_stats AS s
      ON s.queryid = fl.query_id
    WHERE s.server_id = $1
    AND   s.collection_time >= $2
    AND   s.collection_time <= $3
    GROUP BY fl.query_id
),
measured AS (
    SELECT fl.query_id,
           fl.hash_count,
           fl.hash_before,
           fl.hash_after,
           fl.flip_time,
           fl.first_flip_time,
           (fl.top_node_before IS DISTINCT FROM fl.top_node_after) AS top_node_changed,
           fl.nodes_before,
           fl.nodes_after,
           CAST(COALESCE(sd.calls_before, 0) AS bigint) AS calls_before,
           CAST(COALESCE(sd.ms_before, 0) AS bigint)    AS ms_before,
           CAST(COALESCE(sd.calls_after, 0) AS bigint)  AS calls_after,
           CAST(COALESCE(sd.ms_after, 0) AS bigint)     AS ms_after
    FROM flipped AS fl
    LEFT JOIN sides AS sd
      ON sd.query_id = fl.query_id
),
means AS (
    SELECT m.*,
           CASE WHEN m.calls_before > 0 THEN CAST(m.ms_before AS double precision) / m.calls_before END AS mean_before,
           CASE WHEN m.calls_after  > 0 THEN CAST(m.ms_after  AS double precision) / m.calls_after  END AS mean_after
    FROM measured AS m
),
ratios AS (
    SELECT s.*,
           CASE WHEN s.mean_before > 0 AND s.mean_after IS NOT NULL THEN s.mean_after / s.mean_before END AS ratio
    FROM means AS s
)
SELECT r.query_id,
       r.hash_count,
       r.hash_before,
       r.hash_after,
       r.flip_time,
       r.first_flip_time,
       r.top_node_changed,
       r.nodes_before,
       r.nodes_after,
       r.calls_before,
       r.ms_before,
       r.calls_after,
       r.ms_after,
       COUNT(*) OVER () AS flipped_statements
FROM ratios AS r
ORDER BY CASE
             WHEN r.calls_before >= $5 AND r.calls_after >= $5 AND r.ratio IS NOT NULL
                  AND r.mean_after - r.mean_before >= $6 AND r.ratio >= $7 THEN 0
             WHEN r.calls_before >= $5 AND r.calls_after >= $5 AND r.ratio IS NOT NULL THEN 1
             ELSE 2
         END,
         r.ratio DESC NULLS LAST,
         r.query_id
LIMIT $4";

    /// <summary>#12273: <see cref="PgTargetPlanFlipSql"/> pinned to one <c>$8</c> query id, derived by adding one predicate so
    /// the two cannot drift. The pin precedes aggregation, so the cap and count describe that statement.</summary>
    internal static readonly string PgTargetPlanFlipPinnedSql =
        PgTargetPlanFlipSql.Replace("AND   query_id <> 0", "AND   query_id <> 0\n    AND   query_id = $8", StringComparison.Ordinal);


    /// <summary>
    /// Statements with at least <c>$6</c> plan shapes and their most skewed predicate column
    /// (<c>PG_PARAMETER_SENSITIVITY</c>). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> lookback
    /// days, <c>$5</c> row cap, <c>$7</c> skew bar. Predicates join column stats by NAME per database, since OIDs mean
    /// nothing outside it. A column with no stats row is unknown, never skewed. No predicate row gives
    /// <c>predicate_columns = 0</c>: <c>pg_qualstats</c> is absent, or never sampled the statement.
    /// </summary>
    public const string PgTargetPlanSensitivitySql = @"
WITH hashes AS (
    SELECT query_id,
           COUNT(DISTINCT plan_hash) AS hash_count
    FROM pg_plan_capture
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   query_id IS NOT NULL
    AND   query_id <> 0
    AND   plan_hash IS NOT NULL
    AND   plan_source = 'auto_explain'
    GROUP BY query_id
    HAVING COUNT(DISTINCT plan_hash) >= $6
),
predicates AS (
    SELECT p.query_id,
           p.database_name,
           p.schema_name,
           p.table_name,
           p.column_name,
           MAX(p.worst_estimate_error_ratio) AS worst_estimate_error_ratio
    FROM pg_predicate_stats AS p
    JOIN hashes AS h
      ON h.query_id = p.query_id
    WHERE p.server_id = $1
    AND   p.collection_time <= $3
    AND   p.collection_time >= $2 - make_interval(days => $4)
    AND   p.column_name IS NOT NULL
    GROUP BY p.query_id, p.database_name, p.schema_name, p.table_name, p.column_name
),
columns AS (
    SELECT DISTINCT ON (database_name, schema_name, table_name, column_name)
           database_name,
           schema_name,
           table_name,
           column_name,
           top_value_frequency,
           n_distinct
    FROM pg_column_stats
    WHERE server_id = $1
    AND   collection_time <= $3
    AND   collection_time >= $2 - make_interval(days => $4)
    AND   column_name IS NOT NULL
    ORDER BY database_name, schema_name, table_name, column_name, collection_time DESC
),
joined AS (
    SELECT pr.query_id,
           pr.database_name,
           pr.worst_estimate_error_ratio,
           c.top_value_frequency,
           c.n_distinct
    FROM predicates AS pr
    LEFT JOIN columns AS c
      ON c.database_name = pr.database_name
     AND c.schema_name   = pr.schema_name
     AND c.table_name    = pr.table_name
     AND c.column_name   = pr.column_name
),
picked AS (
    SELECT DISTINCT ON (h.query_id)
           h.query_id,
           h.hash_count,
           COUNT(j.query_id) OVER (PARTITION BY h.query_id)                                            AS predicate_columns,
           COUNT(j.query_id) FILTER (WHERE j.top_value_frequency >= $7) OVER (PARTITION BY h.query_id) AS skewed_columns,
           j.database_name,
           j.top_value_frequency,
           j.n_distinct,
           j.worst_estimate_error_ratio
    FROM hashes AS h
    LEFT JOIN joined AS j
      ON j.query_id = h.query_id
    ORDER BY h.query_id, j.top_value_frequency DESC NULLS LAST
)
SELECT query_id,
       hash_count,
       predicate_columns,
       skewed_columns,
       database_name,
       top_value_frequency,
       n_distinct,
       worst_estimate_error_ratio
FROM picked
ORDER BY (top_value_frequency IS NULL), top_value_frequency DESC, hash_count DESC, query_id
LIMIT $5";

    /// <summary>
    /// <c>PG_PLAN_REGRESSION</c>, <c>PG_PARAMETER_SENSITIVITY</c> and <c>PG_SEQ_SCAN_ADVISORY</c> from captured plans, and
    /// <c>PG_TABLE_SCANS</c> from the table counters: one fact per key, the worst of the window.
    /// 64-bit query ids travel in <c>ObjectName</c> because <c>Fact.Metadata</c> is doubles-only.
    /// Plans are walked in C#: a <c>::jsonb</c> cast would fail the whole read on one malformed row.
    /// <para>A missing capture means "not slow enough to log", never "no plan". Only <c>auto_explain</c> KNOWN off is
    /// <c>unavailable</c>, and unknown is silence. No observed window, no fact (#3538).</para>
    /// </summary>
    private async partial Task CollectPlanFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0)
            return;

        await ReadTableScansAsync(context, facts);

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            var (autoExplainLoaded, qualstatsState) = await ReadPlanTrackednessAsync(context, connection);
            var flips = await ReadPlanFlipsAsync(context, connection);

            /* The regression: the worst flip that cleared the bars, else the worst flip with enough calls to be
               compared (graded 0, shown), else — when the library is KNOWN off — the unavailable shape. */
            var regression = PickRegression(flips);
            if (regression is { } pick)
            {
                facts.Add(RegressionFact(context, pick, flips.Count == 0 ? 0 : flips[0].FlippedStatements));
            }
            else if (flips.Count == 0 && autoExplainLoaded == false)
            {
                facts.Add(new Fact
                {
                    Source = PgTargetSources.PlansSource,
                    Key = PgTargetFactKeys.PlanRegression,
                    Value = 0,
                    ServerId = context.ServerId,
                    Metadata =
                    {
                        [PgTargetScorer.PlanUnavailableKey] = 1,
                        [PgTargetScorer.PlanReasonAutoExplainOffKey] = 1,
                        /* 1, not 0: no bar was chosen for this fact — nothing is graded off the unavailable shape — so
                           there is no unmeasured number for the flag to disclose (the write family's rule). */
                        ["threshold_lineage"] = 1,
                    },
                });
            }

            /* The sensitivity: read only when something flipped — a statement with one plan has no variance to explain. */
            if (flips.Count > 0)
            {
                var sensitivity = await ReadPlanSensitivityAsync(context, connection);
                var qualstatsAbsent = qualstatsState is "absent" or "available";
                if (PickSensitivity(sensitivity, qualstatsAbsent, context.ServerId) is { } fact)
                    facts.Add(fact);
            }

            /* lane 30: Seq-Scan read — PG_SEQ_SCAN_ADVISORY from plan_json Seq Scan nodes beside pg_predicate_stats and
               pg_table_bloat_stats, on this connection, after the two facts above. Evidence first; the advice names an
               index only where the predicate columns are pg_qualstats' own and every gate holds. */
            var captures = await ReadSeqScanCapturesAsync(context, connection);
            var nodes = AggregateSeqScans(captures);
            if (nodes.Count == 0)
            {
                if (autoExplainLoaded == false)
                    facts.Add(SeqScanUnavailableFact(context));
            }
            else
            {
                var witnesses = await ReadSeqScanWitnessesAsync(context, connection, nodes);
                var qualstatsAbsent = qualstatsState is "absent" or "available";
                facts.Add(SeqScanFact(context, PickSeqScans(nodes, witnesses, context.ObservedDurationMs / 3_600_000.0), qualstatsAbsent));
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_plan_capture arrived in V99, pg_predicate_stats in V98, pg_column_stats in V91, the readiness table in
               V87; a store without any of them raises 42P01 here, which the reporter classifies quiet. Degrades to "no
               facts" so one unavailable input cannot cost this server its other facts, and WHY is reported, not
               assumed (#2826). An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>One captured plan the Seq-Scan prefilter admitted, as <see cref="PgTargetSeqScanCapturesSql"/> returns it.</summary>
    internal sealed record SeqScanCaptureRow(long QueryId, string PlanJson);

    /// <summary>One Seq Scan node with a Filter, as <see cref="WalkSeqScans"/> reads it off a plan: the relation, the
    /// planner's estimate and — when <c>auto_explain.log_analyze</c> was on — the rows kept and the rows the filter
    /// removed. Null where the plan carried no such field; never 0.</summary>
    internal sealed record SeqScanNode(string RelationName, double? PlanRows, double? ActualRows, double? RowsRemovedByFilter);

    /// <summary>One (statement, relation) pair aggregated over the window's captures: how many plans held the node,
    /// and the summed kept / removed rows over the captures that carried them (the share is
    /// <c>removed / (kept + removed)</c>, null when none did).</summary>
    internal sealed record SeqScanAggregate(long QueryId, string RelationName, int Captures, double? PlanRows, double KeptRows, double RemovedRows, int AnalyzedCaptures)
    {
        public double? RowsRemovedShare => AnalyzedCaptures > 0 && KeptRows + RemovedRows > 0 ? RemovedRows / (KeptRows + RemovedRows) : null;
    }

    /// <summary>The two witnesses for one pair, as <see cref="PgTargetSeqScanWitnessSql"/> returns them. Every column
    /// but the pair's identity is null when its source had no row.</summary>
    internal sealed record SeqScanWitnessRow(
        long QueryId, string TableName, string? DatabaseName, string? SchemaName, double? Selectivity, long? RowsEvaluated, long? RowsFiltered,
        double? SampleRate, double? WorstEstimateErrorRatio, string? PredicateColumns, long? HeapBytes, long? RelationsNamed,
        IReadOnlyList<string>? PredicateColumnNames = null);

    /// <summary>One ranked pair, ready for the fact: the aggregate, its witnesses, and the rate over observed hours.</summary>
    internal sealed record SeqScanPair(SeqScanAggregate Scan, SeqScanWitnessRow? Witness, double CapturesPerHour)
    {
        /// <summary>The rank key: scans per hour × the share of rows the filter removed — the plan's own share where
        /// the captures carried Actual Rows, else the qualstats selectivity (the same quantity, measured by the other
        /// instrument), else 0 (a pair with neither ranks last, and is still shown).</summary>
        public double RankScore => CapturesPerHour * (Scan.RowsRemovedShare ?? Witness?.Selectivity ?? 0);

        /// <summary>The relation as the fact names it: <c>schema.table</c> when the predicate witness knows the schema.</summary>
        public string QualifiedRelation => string.IsNullOrEmpty(Witness?.SchemaName) ? Scan.RelationName : Witness!.SchemaName + "." + Scan.RelationName;
    }

    /// <summary>Every Seq Scan with a <c>Relation Name</c> and <c>Filter</c> in one <c>auto_explain</c> plan, at any depth,
    /// array roots included. A plan that does not parse, or a node with no Filter (nothing to index), is skipped. Pure.</summary>
    internal static List<SeqScanNode> WalkSeqScans(string planJson)
    {
        /* #12275: the walk rides the shared PostgreSQL plan model. The numbers stay as the plan wrote them (per loop), so the fact
           reads what it always read; the model's nesting limit is higher than the old default, so a plan deeper than about 32
           levels now reads where it was skipped. */
        var nodes = new List<SeqScanNode>();
        var plan = PgPlanParser.Parse(planJson);
        if (plan == null)
            return nodes;

        foreach (var node in plan.Root.Descendants())
        {
            if (string.Equals(node.NodeType, "Seq Scan", StringComparison.Ordinal)
                && !string.IsNullOrEmpty(node.RelationName)
                && node.HasFilter)
            {
                nodes.Add(new SeqScanNode(node.RelationName, node.PlanRows, node.ActualRows, node.RowsRemovedByFilter));
            }
        }

        return nodes;
    }

    /// <summary>The window's captures collapsed to (statement, relation) pairs: one capture counts once per relation
    /// it scans sequentially (a plan scanning the same relation at two nodes is one capture of that pair, its rows
    /// summed), kept / removed rows summed over the captures that carried Actual Rows. Pure.</summary>
    internal static List<SeqScanAggregate> AggregateSeqScans(IReadOnlyList<SeqScanCaptureRow> captures)
    {
        var byPair = new Dictionary<(long, string), (int Captures, double? PlanRows, double Kept, double Removed, int Analyzed)>();
        foreach (var capture in captures)
        {
            /* One capture, one relation, one entry: the nodes scanning the same relation in one plan are summed here,
               then the capture counts once for the pair. */
            var perRelation = new Dictionary<string, (double? PlanRows, double Kept, double Removed, bool Analyzed)>(StringComparer.Ordinal);
            foreach (var node in WalkSeqScans(capture.PlanJson))
            {
                perRelation.TryGetValue(node.RelationName, out var soFar);
                var analyzed = node.ActualRows is { } kept && node.RowsRemovedByFilter is { } removed;
                perRelation[node.RelationName] = (
                    node.PlanRows is { } planRows ? Math.Max(soFar.PlanRows ?? 0, planRows) : soFar.PlanRows,
                    soFar.Kept + (analyzed ? node.ActualRows!.Value : 0),
                    soFar.Removed + (analyzed ? node.RowsRemovedByFilter!.Value : 0),
                    soFar.Analyzed || analyzed);
            }

            foreach (var (relation, rows) in perRelation)
            {
                byPair.TryGetValue((capture.QueryId, relation), out var agg);
                byPair[(capture.QueryId, relation)] = (
                    agg.Captures + 1,
                    rows.PlanRows is { } planRows ? Math.Max(agg.PlanRows ?? 0, planRows) : agg.PlanRows,
                    agg.Kept + rows.Kept,
                    agg.Removed + rows.Removed,
                    agg.Analyzed + (rows.Analyzed ? 1 : 0));
            }
        }

        return byPair
            .Select(kv => new SeqScanAggregate(kv.Key.Item1, kv.Key.Item2, kv.Value.Captures, kv.Value.PlanRows, kv.Value.Kept, kv.Value.Removed, kv.Value.Analyzed))
            .OrderBy(a => a.QueryId).ThenBy(a => a.RelationName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>The pairs ranked by <see cref="SeqScanPair.RankScore"/> (ties: more captures, then the smaller id, then
    /// the name — a stable order for the fact), each with its witness row when one exists, the rate over
    /// <paramref name="observedHours"/>. Pure; the caller takes the top <see cref="PgTargetScorer.SeqScanCarriedPairs"/>.</summary>
    internal static List<SeqScanPair> PickSeqScans(IReadOnlyList<SeqScanAggregate> scans, IReadOnlyList<SeqScanWitnessRow> witnesses, double observedHours)
    {
        var byPair = witnesses.ToDictionary(w => (w.QueryId, w.TableName), w => w);
        return scans
            .Select(s => new SeqScanPair(s, byPair.GetValueOrDefault((s.QueryId, s.RelationName)), observedHours > 0 ? s.Captures / observedHours : 0))
            .OrderByDescending(p => p.RankScore)
            .ThenByDescending(p => p.Scan.Captures)
            .ThenBy(p => p.Scan.QueryId)
            .ThenBy(p => p.Scan.RelationName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>The <c>PG_SEQ_SCAN_ADVISORY</c> fact. <see cref="Fact.ObjectName"/> is the top relation and predicate columns
    /// (<c>schema.table (col1, col2)</c>, which the advice splits). Per-pair figures take a <c>_N</c> suffix. With
    /// <c>pg_qualstats</c> absent the fact is <c>unavailable</c> and keeps the plan evidence.</summary>
    internal static Fact SeqScanFact(AnalysisContext context, IReadOnlyList<SeqScanPair> ranked, bool qualstatsAbsent)
    {
        var top = ranked[0];
        var carried = Math.Min(ranked.Count, PgTargetScorer.SeqScanCarriedPairs);
        var fact = new Fact
        {
            Source = PgTargetSources.PlansSource,
            Key = PgTargetFactKeys.SeqScanAdvisory,
            Value = top.RankScore,
            ServerId = context.ServerId,
            ObjectName = string.IsNullOrEmpty(top.Witness?.PredicateColumns) ? top.QualifiedRelation : top.QualifiedRelation + " (" + top.Witness!.PredicateColumns + ")",
            Relation = new PgRelationName(
                top.Witness?.SchemaName, top.Scan.RelationName,
                top.Witness?.PredicateColumnNames is { Count: > 0 } names ? string.Join(", ", names.Select(PgCommandName.Quote)) : null),
            DatabaseName = top.Witness?.DatabaseName,
            Metadata =
            {
                [PgTargetScorer.SeqScanPairsKey] = carried,
                [PgTargetScorer.SeqScanCandidatePairsKey] = ranked.Count,
                ["observed_hours"] = context.ObservedDurationMs / 3_600_000.0,
            },
        };

        for (var rank = 1; rank <= carried; rank++)
        {
            var pair = ranked[rank - 1];
            var (hi, lo) = PgTargetScorer.SeqScanSplitQueryId(pair.Scan.QueryId);
            Set(PgTargetScorer.SeqScanQueryIdHiKey, hi);
            Set(PgTargetScorer.SeqScanQueryIdLoKey, lo);
            Set(PgTargetScorer.SeqScanCapturesKey, pair.Scan.Captures);
            Set(PgTargetScorer.SeqScanCapturesPerHourKey, pair.CapturesPerHour);
            Set("analyzed_captures", pair.Scan.AnalyzedCaptures);
            /* Absent rather than zero, throughout: a plan without Actual Rows did not remove 0 rows, a relation the bloat
               collector never sampled is not 0 bytes, a predicate pg_qualstats never saw is not 0 % selective. */
            if (pair.Scan.PlanRows is { } planRows) Set("plan_rows", planRows);
            if (pair.Scan.RowsRemovedShare is { } share)
            {
                Set(PgTargetScorer.SeqScanRowsRemovedShareKey, share);
                Set("actual_rows", pair.Scan.KeptRows);
                Set("rows_removed_by_filter", pair.Scan.RemovedRows);
            }
            if (pair.Witness is { } w)
            {
                if (w.HeapBytes is { } heap) Set(PgTargetScorer.SeqScanHeapBytesKey, heap);
                if (w.RelationsNamed is { } named) Set("relations_named", named);
                if (!qualstatsAbsent && w.Selectivity is { } selectivity)
                {
                    Set(PgTargetScorer.SeqScanSelectivityKey, selectivity);
                    if (w.RowsEvaluated is { } evaluated) Set("rows_evaluated", evaluated);
                    if (w.RowsFiltered is { } filtered) Set("rows_filtered", filtered);
                    if (w.SampleRate is { } rate) Set("sample_rate", rate);
                    if (w.WorstEstimateErrorRatio is { } error) Set(PgTargetScorer.SeqScanEstimateErrorKey, error);
                }
            }

            void Set(string key, double value) => fact.Metadata[PgTargetScorer.SeqScanPairKey(key, rank)] = value;
        }

        if (qualstatsAbsent)
        {
            fact.Value = 0;
            fact.Metadata[PgTargetScorer.PlanUnavailableKey] = 1;
            fact.Metadata[PgTargetScorer.PlanReasonQualstatsAbsentKey] = 1;
            /* 1, not 0: nothing is graded off the unavailable shape (the write family's rule). */
            fact.Metadata["threshold_lineage"] = 1;
        }

        return fact;
    }

    /// <summary>The Seq-Scan fact's <c>unavailable</c> shape when the library is KNOWN off and no node was found — the
    /// regression's twin, on this key.</summary>
    private static Fact SeqScanUnavailableFact(AnalysisContext context) => new()
    {
        Source = PgTargetSources.PlansSource,
        Key = PgTargetFactKeys.SeqScanAdvisory,
        Value = 0,
        ServerId = context.ServerId,
        Metadata =
        {
            [PgTargetScorer.PlanUnavailableKey] = 1,
            [PgTargetScorer.PlanReasonAutoExplainOffKey] = 1,
            /* 1, not 0: nothing is graded off the unavailable shape (the write family's rule). */
            ["threshold_lineage"] = 1,
        },
    };

    /// <summary>One flipped statement, as <see cref="PgTargetPlanFlipSql"/> returns it.</summary>
    internal sealed record PlanFlipRow(
        long QueryId, long HashCount, long? HashBefore, long? HashAfter, DateTime FlipTime, DateTime FirstFlipTime, bool TopNodeChanged,
        long? NodesBefore, long? NodesAfter, long CallsBefore, long MsBefore, long CallsAfter, long MsAfter, long FlippedStatements)
    {
        /// <summary>The per-call means, absent (null) over no calls — a mean over no calls is not 0 ms.</summary>
        public double? MeanBefore => CallsBefore > 0 ? (double)MsBefore / CallsBefore : null;
        public double? MeanAfter => CallsAfter > 0 ? (double)MsAfter / CallsAfter : null;
        public double? Ratio => MeanBefore is { } b && b > 0 && MeanAfter is { } a ? a / b : null;
    }

    /// <summary>One multi-plan statement, as <see cref="PgTargetPlanSensitivitySql"/> returns it.</summary>
    internal sealed record PlanSensitivityRow(
        long QueryId, long HashCount, long PredicateColumns, long SkewedColumns, string? DatabaseName,
        double? TopValueFrequency, double? NDistinct, double? WorstEstimateErrorRatio);

    /// <summary>The largest-ratio flip clearing every <see cref="PgTargetScorer"/> bar, else the largest-ratio one with
    /// enough calls on both sides (graded 0, still shown), else null. Pure.</summary>
    internal static PlanFlipRow? PickRegression(IReadOnlyList<PlanFlipRow> flips)
    {
        PlanFlipRow? cleared = null;
        PlanFlipRow? comparable = null;
        foreach (var flip in flips)
        {
            if (flip.CallsBefore < PgTargetScorer.PlanRegressionMinCallsPerSide || flip.CallsAfter < PgTargetScorer.PlanRegressionMinCallsPerSide)
                continue;
            if (flip.Ratio is not { } ratio || flip.MeanBefore is not { } before || flip.MeanAfter is not { } after)
                continue;

            if (comparable is null || ratio > comparable.Ratio)
                comparable = flip;

            if (after - before >= PgTargetScorer.PlanRegressionMinDeltaMs && ratio >= PgTargetScorer.PlanRegressionRatioConcerning
                && (cleared is null || ratio > cleared.Ratio))
                cleared = flip;
        }

        return cleared ?? comparable;
    }

    /// <summary>The first skewed statement (rows arrive most-skewed first). Else, if no statement has any predicate row, one
    /// <c>unavailable</c> fact on the most-flipped one, with the reason from <paramref name="qualstatsAbsent"/>. Else null.</summary>
    internal static Fact? PickSensitivity(IReadOnlyList<PlanSensitivityRow> rows, bool qualstatsAbsent, int serverId)
    {
        if (rows.Count == 0)
            return null;

        PlanSensitivityRow? mostFlipped = null;
        var anyPredicate = false;
        foreach (var row in rows)
        {
            anyPredicate |= row.PredicateColumns > 0;
            if (mostFlipped is null || row.HashCount > mostFlipped.HashCount)
                mostFlipped = row;

            if (row.SkewedColumns > 0 && row.TopValueFrequency is { } frequency && frequency >= PgTargetScorer.ParameterSensitivitySkewFrequency)
            {
                var fact = new Fact
                {
                    Source = PgTargetSources.PlansSource,
                    Key = PgTargetFactKeys.ParameterSensitivity,
                    Value = frequency,
                    ServerId = serverId,
                    ObjectName = row.QueryId.ToString(CultureInfo.InvariantCulture),
                    DatabaseName = row.DatabaseName,
                    Metadata =
                    {
                        [PgTargetScorer.PlanHashCountKey] = row.HashCount,
                        [PgTargetScorer.PlanTopValueFrequencyKey] = frequency,
                        ["predicate_columns"] = row.PredicateColumns,
                        ["skewed_columns"] = row.SkewedColumns,
                        ["sensitive_statements"] = rows.Count,
                    },
                };
                if (row.NDistinct is { } n) fact.Metadata["n_distinct"] = n;
                if (row.WorstEstimateErrorRatio is { } e) fact.Metadata["worst_estimate_error_ratio"] = e;
                return fact;
            }
        }

        if (anyPredicate)
            return null;

        return new Fact
        {
            Source = PgTargetSources.PlansSource,
            Key = PgTargetFactKeys.ParameterSensitivity,
            Value = 0,
            ServerId = serverId,
            ObjectName = mostFlipped!.QueryId.ToString(CultureInfo.InvariantCulture),
            Metadata =
            {
                [PgTargetScorer.PlanHashCountKey] = mostFlipped.HashCount,
                [PgTargetScorer.PlanUnavailableKey] = 1,
                [qualstatsAbsent ? PgTargetScorer.PlanReasonQualstatsAbsentKey : PgTargetScorer.PlanReasonNoPredicateSampledKey] = 1,
                ["sensitive_statements"] = rows.Count,
                /* 1, not 0: nothing is graded off the unavailable shape (the write family's rule). */
                ["threshold_lineage"] = 1,
            },
        };
    }

    /// <summary>The <c>PG_PLAN_REGRESSION</c> fact: <see cref="Fact.Value"/> is after over before, <see cref="Fact.ObjectName"/>
    /// the <c>query_id</c>. <see cref="Fact.DatabaseName"/> stays null: the statement rolls up across databases.</summary>
    private static Fact RegressionFact(AnalysisContext context, PlanFlipRow flip, long flippedStatements)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.PlansSource,
            Key = PgTargetFactKeys.PlanRegression,
            Value = flip.Ratio ?? 0,
            ServerId = context.ServerId,
            ObjectName = flip.QueryId.ToString(CultureInfo.InvariantCulture),
            Metadata =
            {
                [PgTargetScorer.PlanMeanMsBeforeKey] = flip.MeanBefore ?? 0,
                [PgTargetScorer.PlanMeanMsAfterKey] = flip.MeanAfter ?? 0,
                ["mean_ms_delta"] = (flip.MeanAfter ?? 0) - (flip.MeanBefore ?? 0),
                [PgTargetScorer.PlanCallsBeforeKey] = flip.CallsBefore,
                [PgTargetScorer.PlanCallsAfterKey] = flip.CallsAfter,
                [PgTargetScorer.PlanHashCountKey] = flip.HashCount,
                ["top_node_changed"] = flip.TopNodeChanged ? 1 : 0,
                ["flip_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(flip.FlipTime)).TotalSeconds),
                ["first_flip_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(flip.FirstFlipTime)).TotalSeconds),
                ["flipped_statements"] = flippedStatements,
            },
        };

        /* Absent rather than zero: a hash the cast could not read is not hash 0; a node count the capture did not
           carry is not 0 nodes. */
        if (flip.HashBefore is { } hb) fact.Metadata["plan_hash_before_prefix"] = hb;
        if (flip.HashAfter is { } ha) fact.Metadata["plan_hash_after_prefix"] = ha;
        if (flip.NodesBefore is { } nb && flip.NodesAfter is { } na)
        {
            fact.Metadata["nodes_before"] = nb;
            fact.Metadata["nodes_after"] = na;
            fact.Metadata["node_count_delta"] = na - nb;
        }

        return fact;
    }

    private async Task<(bool? AutoExplainLoaded, string? QualstatsState)> ReadPlanTrackednessAsync(AnalysisContext context, NpgsqlConnection connection)
    {
        using var cmd = new NpgsqlCommand(PgTargetPlanTrackednessSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(PlanStateLookbackDays);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return (null, null);
        return (
            reader.IsDBNull(0) ? null : reader.GetBoolean(0),
            reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    private async Task<List<PlanFlipRow>> ReadPlanFlipsAsync(AnalysisContext context, NpgsqlConnection connection)
    {
        using var cmd = new NpgsqlCommand(PgTargetPlanFlipSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(PlanFlipCandidateCount);
        /* The order of the kept rows follows PickRegression's tiers, with the scorer's own bars (#4760). */
        cmd.Parameters.AddWithValue(PgTargetScorer.PlanRegressionMinCallsPerSide);
        cmd.Parameters.AddWithValue(PgTargetScorer.PlanRegressionMinDeltaMs);
        cmd.Parameters.AddWithValue(PgTargetScorer.PlanRegressionRatioConcerning);

        var rows = new List<PlanFlipRow>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(MapPlanFlip(reader));
        }

        return rows;
    }

    private static PlanFlipRow MapPlanFlip(NpgsqlDataReader reader) => new(
        QueryId: ToInt64(reader.GetValue(0)),
        HashCount: ToInt64(reader.GetValue(1)),
        HashBefore: reader.IsDBNull(2) ? null : ToInt64(reader.GetValue(2)),
        HashAfter: reader.IsDBNull(3) ? null : ToInt64(reader.GetValue(3)),
        FlipTime: reader.GetDateTime(4),
        FirstFlipTime: reader.GetDateTime(5),
        TopNodeChanged: !reader.IsDBNull(6) && reader.GetBoolean(6),
        NodesBefore: reader.IsDBNull(7) ? null : ToInt64(reader.GetValue(7)),
        NodesAfter: reader.IsDBNull(8) ? null : ToInt64(reader.GetValue(8)),
        CallsBefore: ToInt64(reader.GetValue(9)),
        MsBefore: ToInt64(reader.GetValue(10)),
        CallsAfter: ToInt64(reader.GetValue(11)),
        MsAfter: ToInt64(reader.GetValue(12)),
        FlippedStatements: ToInt64(reader.GetValue(13)));

    /// <summary>
    /// #12273: the plan flip of ONE statement over the window, or null when it was captured under fewer than two plan shapes. The same split and
    /// the same means <see cref="ReadPlanFlipsAsync"/> reads for the PG_PLAN_REGRESSION fact, pinned through <see cref="PgTargetPlanFlipPinnedSql"/>.
    /// </summary>
    internal static async Task<PlanFlipRow?> ReadPlanFlipForQueryAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, long queryId, System.Threading.CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(PgTargetPlanFlipPinnedSql);
        command.CommandTimeout = FactCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(AsNaive(startUtc));
        command.Parameters.AddWithValue(AsNaive(endUtc));
        command.Parameters.AddWithValue(PlanFlipCandidateCount);
        command.Parameters.AddWithValue(PgTargetScorer.PlanRegressionMinCallsPerSide);
        command.Parameters.AddWithValue(PgTargetScorer.PlanRegressionMinDeltaMs);
        command.Parameters.AddWithValue(PgTargetScorer.PlanRegressionRatioConcerning);
        command.Parameters.AddWithValue(queryId);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? MapPlanFlip(reader) : null;
    }

    private async Task<List<PlanSensitivityRow>> ReadPlanSensitivityAsync(AnalysisContext context, NpgsqlConnection connection)
    {
        using var cmd = new NpgsqlCommand(PgTargetPlanSensitivitySql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(PlanStateLookbackDays);
        cmd.Parameters.AddWithValue(PlanFlipCandidateCount);
        cmd.Parameters.AddWithValue((long)PgTargetScorer.ParameterSensitivityMinHashes);
        cmd.Parameters.AddWithValue(PgTargetScorer.ParameterSensitivitySkewFrequency);

        var rows = new List<PlanSensitivityRow>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(new PlanSensitivityRow(
                QueryId: ToInt64(reader.GetValue(0)),
                HashCount: ToInt64(reader.GetValue(1)),
                PredicateColumns: reader.IsDBNull(2) ? 0 : ToInt64(reader.GetValue(2)),
                SkewedColumns: reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                DatabaseName: reader.IsDBNull(4) ? null : reader.GetString(4),
                TopValueFrequency: reader.IsDBNull(5) ? null : Convert.ToDouble(reader.GetValue(5)),
                NDistinct: reader.IsDBNull(6) ? null : Convert.ToDouble(reader.GetValue(6)),
                WorstEstimateErrorRatio: reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7))));
        }

        return rows;
    }

    private async Task<List<SeqScanCaptureRow>> ReadSeqScanCapturesAsync(AnalysisContext context, NpgsqlConnection connection)
    {
        using var cmd = new NpgsqlCommand(PgTargetSeqScanCapturesSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(SeqScanCaptureRowCap);

        var rows = new List<SeqScanCaptureRow>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
            rows.Add(new SeqScanCaptureRow(ToInt64(reader.GetValue(0)), reader.GetString(1)));

        return rows;
    }

    private async Task<List<SeqScanWitnessRow>> ReadSeqScanWitnessesAsync(AnalysisContext context, NpgsqlConnection connection, IReadOnlyList<SeqScanAggregate> scans)
    {
        using var cmd = new NpgsqlCommand(PgTargetSeqScanWitnessSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(PlanStateLookbackDays);
        cmd.Parameters.AddWithValue(scans.Select(s => s.QueryId).ToArray());
        cmd.Parameters.AddWithValue(scans.Select(s => s.RelationName).ToArray());

        var rows = new List<SeqScanWitnessRow>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(new SeqScanWitnessRow(
                QueryId: ToInt64(reader.GetValue(0)),
                TableName: reader.GetString(1),
                DatabaseName: reader.IsDBNull(2) ? null : reader.GetString(2),
                SchemaName: reader.IsDBNull(3) ? null : reader.GetString(3),
                Selectivity: reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4)),
                RowsEvaluated: reader.IsDBNull(5) ? null : ToInt64(reader.GetValue(5)),
                RowsFiltered: reader.IsDBNull(6) ? null : ToInt64(reader.GetValue(6)),
                SampleRate: reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
                WorstEstimateErrorRatio: reader.IsDBNull(8) ? null : Convert.ToDouble(reader.GetValue(8)),
                PredicateColumns: reader.IsDBNull(9) ? null : reader.GetString(9),
                HeapBytes: reader.IsDBNull(10) ? null : ToInt64(reader.GetValue(10)),
                RelationsNamed: reader.IsDBNull(11) ? null : ToInt64(reader.GetValue(11)),
                PredicateColumnNames: reader.IsDBNull(12) ? null : reader.GetFieldValue<string[]>(12)));
        }

        return rows;
    }

    /// <summary>
    /// How often each large table was read whole: rows its sequential scans read / its live rows, per hour between its first and last
    /// sample. <c>seq_scan</c> caps the reads, because <c>live_tuples</c> is an estimate and one scan reads the table at most once. A step to
    /// another node of a cluster (<see cref="PostmasterRestart.OtherNodeSql"/>) counts neither reads nor hours.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> heap floor bytes, <c>$5</c> full reads an hour, <c>$6</c> bytes an hour,
    /// <c>$7</c> tables returned.
    /// </summary>
    public const string PgTargetTableScansSql = @"
WITH " + PgCurrentCapture.TableBloatCte + @",
node_changes AS MATERIALIZED (
    /* The extra day finds the sample before the window. */
    SELECT previous_sample, changed_by
    FROM (
        SELECT
            collection_time AS changed_by,
            LAG(collection_time) OVER series AS previous_sample,
            " + PostmasterRestart.OtherNodeSql + @" AS other_node
        FROM pg_write_stats
        WHERE server_id = $1
        AND   collection_time >= $2::timestamp - interval '1 day'
        AND   collection_time <= $3
        AND   postmaster_start_time IS NOT NULL
        WINDOW series AS (ORDER BY collection_time)
    ) AS samples
    WHERE other_node
),
sampled AS (
    SELECT
        database_name, schema_name, table_name, collection_time, heap_bytes, live_tuples,
        LAG(collection_time) OVER series AS previous_time,
        seq_tup_read - LAG(seq_tup_read) OVER series AS c_seq_tup_read,
        seq_scan     - LAG(seq_scan)     OVER series AS c_seq_scan,
        idx_scan     - LAG(idx_scan)     OVER series AS c_idx_scan,
        LEAD(collection_time) OVER series IS NULL AS is_newest
    FROM pg_table_bloat_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   seq_tup_read IS NOT NULL
    WINDOW series AS (PARTITION BY database_name, schema_name, table_name ORDER BY collection_time)
),
steps AS (
    SELECT
        s.*,
        previous_time IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM node_changes AS n WHERE s.collection_time > n.previous_sample AND s.previous_time < n.changed_by) AS counts
    FROM sampled AS s
),
per_table AS (
    SELECT
        database_name, schema_name, table_name,
        COUNT(*) AS samples,
        EXTRACT(EPOCH FROM SUM(collection_time - previous_time) FILTER (WHERE counts))::double precision / 3600.0 AS observed_hours,
        MAX(heap_bytes)  FILTER (WHERE is_newest) AS heap_bytes,
        MAX(live_tuples) FILTER (WHERE is_newest) AS live_tuples,
        /* A CASE, because GREATEST ignores NULL. */
        SUM(CASE WHEN c_seq_tup_read < 0 THEN 0 ELSE c_seq_tup_read END) FILTER (WHERE counts)::double precision AS rows_read,
        SUM(CASE WHEN c_seq_scan < 0 THEN 0 ELSE c_seq_scan END) FILTER (WHERE counts)::double precision AS seq_scans,
        SUM(CASE WHEN c_idx_scan < 0 THEN 0 ELSE c_idx_scan END) FILTER (WHERE counts)::double precision AS idx_scans
    FROM steps
    GROUP BY database_name, schema_name, table_name
    /* Only tables the newest run still found (#12636). */
    HAVING MAX(collection_time) > " + PgCurrentCapture.CutSql + @"
    AND    COUNT(*) FILTER (WHERE counts) > 0
),
read_whole AS (
    SELECT p.*, LEAST(p.rows_read / p.live_tuples, p.seq_scans) AS full_reads
    FROM per_table AS p
    WHERE p.heap_bytes >= $4
    AND   p.live_tuples > 0
    AND   p.rows_read > 0
),
rated AS (
    SELECT
        r.*,
        r.full_reads / r.observed_hours AS reads_per_hour,
        r.full_reads / r.observed_hours * r.heap_bytes AS scan_bytes_per_hour
    FROM read_whole AS r
),
judged AS (
    SELECT
        r.*,
        (r.reads_per_hour >= $5 AND r.scan_bytes_per_hour >= $6) AS over_bars
    FROM rated AS r
)
SELECT
    database_name,
    schema_name,
    table_name,
    samples,
    observed_hours,
    heap_bytes,
    live_tuples,
    idx_scans,
    full_reads,
    reads_per_hour,
    COUNT(*) FILTER (WHERE over_bars) OVER () AS tables_clearing,
    scan_bytes_per_hour,
    rows_read
FROM judged
ORDER BY over_bars DESC, scan_bytes_per_hour DESC, database_name, schema_name, table_name
LIMIT $7";

    /// <summary><c>PG_TABLE_SCANS</c> (#14430): one fact for the window, its subject the first table of the read. No table with two
    /// samples, counters and live rows gives no fact.</summary>
    private async Task ReadTableScansAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetTableScansSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PgTargetScorer.SeqScanLargeRelationBytes);
            cmd.Parameters.AddWithValue(PgTargetScorer.TableScansMinReadsPerHour);
            cmd.Parameters.AddWithValue(PgTargetScorer.TableScansConcerningBytesPerHour);
            cmd.Parameters.AddWithValue(PgTargetScorer.TableScansCarriedTables);

            Fact? fact = null;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var schema = reader.IsDBNull(1) ? null : reader.GetString(1);
                var table = reader.IsDBNull(2) ? null : reader.GetString(2);
                var relation = PgRelationName.From(schema, table);
                var bytesPerHour = reader.GetDouble(11);
                var figures = new Dictionary<string, double>(StringComparer.Ordinal)
                {
                    [PgTargetScorer.TableScansReadsPerHourKey] = reader.GetDouble(9),
                    [PgTargetScorer.TableScansBytesPerHourKey] = bytesPerHour,
                    [PgTargetScorer.TableScansReadsKey] = reader.GetDouble(8),
                    [PgTargetScorer.TableScansHeapBytesKey] = ToInt64(reader.GetValue(5)),
                    [PgTargetScorer.TableScansLiveRowsKey] = ToInt64(reader.GetValue(6)),
                    [PgTargetScorer.TableScansRowsReadKey] = reader.GetDouble(12),
                    [PgTargetScorer.TableScansObservedHoursKey] = reader.GetDouble(4),
                    [PgTargetScorer.TableScansSamplesKey] = ToInt64(reader.GetValue(3)),
                };
                if (!reader.IsDBNull(7))
                    figures[PgTargetScorer.TableScansIndexScansKey] = reader.GetDouble(7);

                if (fact is null)
                {
                    fact = new Fact
                    {
                        Source = PgTargetSources.PlansSource,
                        Key = PgTargetFactKeys.TableScans,
                        Value = bytesPerHour,
                        ServerId = context.ServerId,
                        DatabaseName = databaseName,
                        ObjectName = TableObjectName(schema, table),
                        Relation = relation,
                        Metadata = { [PgTargetScorer.TableScansTablesClearingKey] = ToInt64(reader.GetValue(10)) },
                    };
                    foreach (var (key, value) in figures)
                        fact.Metadata[key] = value;
                }

                fact.Ranked.Add(new RankedObject(TableObjectName(schema, table), databaseName, bytesPerHour, figures, relation));
            }

            if (fact is not null)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
