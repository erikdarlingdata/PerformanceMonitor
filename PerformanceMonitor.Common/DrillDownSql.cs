/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The BAD_ACTOR detail read behind <c>analyze_server</c>, written once for both stores (#8470). Darling's PostgreSQL
/// drill-down collector runs it (with the <c>"C"</c> collation on its text pick) and Lite's DuckDB one runs
/// <see cref="BadActorDetail"/>. The top-CPU reads are separate (#11246 <c>TopCpuSql</c>, #11897
/// <c>PgDrillDownCollector.TopCpuQueriesSql</c>). The shared text binds <c>$1</c>..<c>$5</c> positionally and stays
/// dialect-neutral, with explicit <c>NULLS LAST</c> on every DESC tie-breaker because DuckDB and Postgres place DESC nulls
/// differently.
///
/// <para>#3648: <c>max_dop</c> is a per-plan high-water mark since the plan entered the cache. Each read ranks a hash's rows
/// newest-first (<c>collection_time</c>, compile time, CPU spent) and projects the newest plan's reading as <c>max_dop</c>,
/// with <c>max_dop_any_plan</c>, <c>max_dop_any_plan_last_seen</c> and <c>plan_count</c> beside it. The provenance columns
/// come last, so the ordinals before them are fixed. The readers coerce a NULL <c>max_dop</c> to null, never 0, and compose
/// <c>dop_note</c> through <see cref="QueryDopProvenance"/>.</para>
/// </summary>
public static class DrillDownSql
{
    /// <summary>
    /// The <c>bad_actor_query</c> read: one hash's figures over the window, unfiltered by CPU spent, so the newest-plan
    /// tie-break separates a stale parallel plan still in the cache from the serial one doing the work. <c>$1</c> server_id,
    /// <c>$2</c> and <c>$3</c> the window, <c>$4</c> the hash. #8317: <c>$5</c> is the finding's database, and an empty <c>$5</c>
    /// picks the database that spent the most CPU on the hash. #9879: <c>NULLS LAST</c> keeps a database whose CPU deltas are all
    /// NULL (#4394) behind every database with a known sum, since PostgreSQL sorts NULL first under DESC. #11735: the text is the
    /// greatest <c>query_text</c> among the pair's rows at its newest <c>collection_time</c> in the window, in code point order
    /// (DuckDB's <c>MAX</c> compares bytes, Darling adds <c>COLLATE "C"</c>, see <c>PgDrillDownCollector.BadActorDetailSql</c>).
    /// Ordinals: 0 database_name, 1 query_hash, 2 query_text, 3 exec_count, 4 avg_cpu_ms, 5 avg_elapsed_ms,
    /// 6 avg_reads, 7 total_cpu_us, 8 total_reads, 9 total_spills, 10 max_dop, 11 plan_count, 12 max_dop_any_plan,
    /// 13 max_dop_any_plan_last_seen.
    /// </summary>
    public const string BadActorDetail = @"
WITH windowed AS
(
    -- #3648: see CollectTopCpuQueries' windowed CTE; same ranking, same hash-wide maximum.
    SELECT database_name, query_hash, query_plan_hash, collection_time, max_dop,
           delta_worker_time, delta_execution_count, delta_elapsed_time, delta_logical_reads, delta_spills,
           query_text,
           ROW_NUMBER() OVER
           (
               PARTITION BY database_name, query_hash
               ORDER BY collection_time DESC, creation_time DESC NULLS LAST, delta_worker_time DESC NULLS LAST
           ) AS newest_rn,
           MAX(max_dop) OVER (PARTITION BY database_name, query_hash) AS max_dop_any_plan,
           MAX(collection_time) OVER (PARTITION BY database_name, query_hash) AS newest_time
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   query_hash = $4
    AND   ($5 = '' OR database_name = $5)
)
SELECT database_name, query_hash,
       MAX(CASE WHEN collection_time = newest_time THEN query_text END) AS query_text,
       SUM(delta_execution_count)::BIGINT AS exec_count,
       CASE WHEN SUM(delta_execution_count) > 0
            THEN SUM(delta_worker_time)::DOUBLE PRECISION / SUM(delta_execution_count) / 1000.0
            ELSE 0 END AS avg_cpu_ms,
       CASE WHEN SUM(delta_execution_count) > 0
            THEN SUM(delta_elapsed_time)::DOUBLE PRECISION / SUM(delta_execution_count) / 1000.0
            ELSE 0 END AS avg_elapsed_ms,
       CASE WHEN SUM(delta_execution_count) > 0
            THEN SUM(delta_logical_reads)::DOUBLE PRECISION / SUM(delta_execution_count)
            ELSE 0 END AS avg_reads,
       SUM(delta_worker_time)::BIGINT AS total_cpu_us,
       SUM(delta_logical_reads)::BIGINT AS total_reads,
       SUM(delta_spills)::BIGINT AS total_spills,
       MAX(CASE WHEN newest_rn = 1 THEN max_dop END) AS max_dop,
       COUNT(DISTINCT query_plan_hash) AS plan_count,
       MAX(max_dop_any_plan) AS max_dop_any_plan,
       MAX(CASE WHEN max_dop = max_dop_any_plan THEN collection_time END) AS max_dop_any_plan_last_seen
FROM windowed
GROUP BY database_name, query_hash
ORDER BY total_cpu_us DESC NULLS LAST
LIMIT 1";
}
