/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #11493: a frozen copy of the Viewer's Query Store comparison statement as it stood before the text step moved behind the top-100 cut
/// (the dedupe, the tie-break order and the self-statement filter are the statement's own, the period CTEs aggregate every group of the
/// period with the text join inside). It is the reference the live test compares the product's statements with, so a change to the
/// product's statement cannot move the reference with it. Do not edit it to follow the product.
/// #13342: a window is the intervals that start in it, [start, end), each with its last snapshot.
/// </summary>
internal static class QueryStoreComparisonReferenceSql
{
    public static readonly string Sql = $$"""
        WITH deduped_current AS (
            /* LOAD-BEARING (correctness, not just perf) — #1841. The rows are CUMULATIVE per-interval
               snapshots and the collector re-fetches the OPEN interval every cycle, so the SAME interval
               (same first_execution_time) is stored repeatedly with a growing execution_count. Keep the
               LATEST snapshot per interval before aggregating.

               The execution-count weighting below does NOT rescue this on its own: the repeated snapshots
               of one interval carry DIFFERENT (growing) weights AND different avg_* values, so an open
               interval is weighted by the triangular sum of its own growth. That bias is stronger in the
               recent window than in the baseline window (recent windows hold more still-open intervals),
               which skews the very delta this comparison exists to compute. One deduped CTE per window,
               so both arms are treated identically. */
            SELECT
                database_name,
                /* #2150: query_id is projected (it was already a partition key) so the period CTEs can
                   resolve text from collect.query_store_text, which is keyed on it. */
                query_id,
                query_hash,
                query_text,
                execution_count,
                avg_duration_us,
                avg_cpu_time_us,
                avg_logical_io_reads,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            WHERE server_id = $1
            AND   COALESCE(interval_start_time_utc, collection_time) >= $2 AND COALESCE(interval_start_time_utc, collection_time) < $3
            AND   ($6::text[] IS NULL OR database_name = ANY($6))
            /*SELFKEY:stats*/
        ),
        deduped_baseline AS (
            SELECT
                database_name,
                /* #2150: query_id is projected (it was already a partition key) so the period CTEs can
                   resolve text from collect.query_store_text, which is keyed on it. */
                query_id,
                query_hash,
                query_text,
                execution_count,
                avg_duration_us,
                avg_cpu_time_us,
                avg_logical_io_reads,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            WHERE server_id = $1
            AND   COALESCE(interval_start_time_utc, collection_time) >= $4 AND COALESCE(interval_start_time_utc, collection_time) < $5
            AND   ($6::text[] IS NULL OR database_name = ANY($6))
            /*SELFKEY:stats*/
        ),
        top_current AS (
            SELECT database_name, query_hash
            FROM deduped_current
            WHERE rn = 1
            AND   execution_count > 0
            GROUP BY database_name, query_hash
            /* #11493: query_hash and database_name break a tie on the count, so two statements equal at the cut of 100 are kept in one order
               on every read, and the table read and the raw read keep the same ones. */
            ORDER BY SUM(execution_count) DESC, query_hash COLLATE "C" NULLS FIRST, database_name COLLATE "C" NULLS FIRST
            LIMIT 100
        ),
        top_baseline AS (
            SELECT database_name, query_hash
            FROM deduped_baseline
            WHERE rn = 1
            AND   execution_count > 0
            GROUP BY database_name, query_hash
            /* #11493: query_hash and database_name break a tie on the count, so two statements equal at the cut of 100 are kept in one order
               on every read, and the table read and the raw read keep the same ones. */
            ORDER BY SUM(execution_count) DESC, query_hash COLLATE "C" NULLS FIRST, database_name COLLATE "C" NULLS FIRST
            LIMIT 100
        ),
        top_hashes AS (
            SELECT DISTINCT database_name, query_hash
            FROM (
                SELECT * FROM top_current
                UNION ALL
                SELECT * FROM top_baseline
            ) AS combined
        ),
        /* #5420: each period aggregates its deduped rows ONCE (the derived table w) and the top list joins to that, on the
           null-safe pair COALESCE(x,'') = COALESCE(y,'') AND (x IS NULL) = (y IS NULL). The old form joined the top list
           (at most 200 hashes) to the window's rows with IS NOT DISTINCT FROM, which PostgreSQL can only run as a
           nested loop that filters every window row against every hash: seconds on a 24 hour window, 18 to 24 s on 7 days. */
        current_period AS (
            SELECT th.database_name, th.query_hash,
                   w.exec_count, w.avg_duration_ms, w.avg_cpu_ms, w.avg_reads, w.query_text
            FROM top_hashes th
            INNER JOIN (
                SELECT qs.database_name, qs.query_hash,
                       SUM(qs.execution_count) AS exec_count,
                       SUM(qs.execution_count * qs.avg_duration_us::double precision) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_duration_ms,
                       SUM(qs.execution_count * qs.avg_cpu_time_us::double precision) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_cpu_ms,
                       SUM(qs.execution_count * qs.avg_logical_io_reads::double precision) / NULLIF(SUM(qs.execution_count), 0) AS avg_reads,
                       /* #2150: this comparison groups by query_hash, but text is stored per query_id, so the
                          side table is joined on the finer key and MAX still picks one member's text for the
                          group — the same arbitrary-but-deterministic choice MAX(qs.query_text) made before.
                          The join cannot fan out (query_store_text is one row per server/database/query_id, by
                          primary key), so the execution-count SUMs above are unaffected. The COALESCE keeps
                          pre-cutover rows, whose text is still inline, reading exactly as they used to. */
                       MAX(COALESCE(x.query_sql_text, qs.query_text)) AS query_text
                FROM deduped_current qs
                LEFT JOIN query_store_text AS x
                  ON  x.server_id = $1
                  AND x.database_name = qs.database_name
                  AND x.query_id = qs.query_id
                WHERE qs.rn = 1
                AND   qs.execution_count > 0
                GROUP BY qs.database_name, qs.query_hash
            ) w
              ON  COALESCE(w.query_hash, '') = COALESCE(th.query_hash, '')
              AND (w.query_hash IS NULL) = (th.query_hash IS NULL)
              AND COALESCE(w.database_name, '') = COALESCE(th.database_name, '')
              AND (w.database_name IS NULL) = (th.database_name IS NULL)
        ),
        baseline_period AS (
            SELECT th.database_name, th.query_hash,
                   w.exec_count, w.avg_duration_ms, w.avg_cpu_ms, w.avg_reads, w.query_text
            FROM top_hashes th
            INNER JOIN (
                SELECT qs.database_name, qs.query_hash,
                       SUM(qs.execution_count) AS exec_count,
                       SUM(qs.execution_count * qs.avg_duration_us::double precision) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_duration_ms,
                       SUM(qs.execution_count * qs.avg_cpu_time_us::double precision) / NULLIF(SUM(qs.execution_count), 0) / 1000.0 AS avg_cpu_ms,
                       SUM(qs.execution_count * qs.avg_logical_io_reads::double precision) / NULLIF(SUM(qs.execution_count), 0) AS avg_reads,
                       /* #2150 — same resolution as current_period above. Both arms need it because the final
                          projection takes COALESCE(c.query_text, b.query_text): converting only one arm would
                          leave a GONE row (present in baseline only) with no text to fall back to. */
                       MAX(COALESCE(x.query_sql_text, qs.query_text)) AS query_text
                FROM deduped_baseline qs
                LEFT JOIN query_store_text AS x
                  ON  x.server_id = $1
                  AND x.database_name = qs.database_name
                  AND x.query_id = qs.query_id
                WHERE qs.rn = 1
                AND   qs.execution_count > 0
                GROUP BY qs.database_name, qs.query_hash
            ) w
              ON  COALESCE(w.query_hash, '') = COALESCE(th.query_hash, '')
              AND (w.query_hash IS NULL) = (th.query_hash IS NULL)
              AND COALESCE(w.database_name, '') = COALESCE(th.database_name, '')
              AND (w.database_name IS NULL) = (th.database_name IS NULL)
        )
        SELECT COALESCE(c.database_name, b.database_name) AS database_name,
               COALESCE(c.query_hash, b.query_hash) AS query_hash,
               COALESCE(c.query_text, b.query_text) AS query_text,
               c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
               b.exec_count AS baseline_exec_count,
               b.avg_duration_ms AS baseline_avg_duration_ms,
               b.avg_cpu_ms AS baseline_avg_cpu_ms,
               b.avg_reads AS baseline_avg_reads
        FROM current_period c
        FULL OUTER JOIN baseline_period b
          ON  COALESCE(c.database_name, '') = COALESCE(b.database_name, '')
          AND COALESCE(c.query_hash, '') = COALESCE(b.query_hash, '')
          AND (c.database_name IS NULL) = (b.database_name IS NULL)
          AND (c.query_hash IS NULL) = (b.query_hash IS NULL)
        /* #6665: the monitor's own statement is left out of the comparison by the shared read-side predicate. It is applied to the
           text the comparison resolved, after the top-100 cut, so a statement that ranks in the top 100 costs the grid one row. */
        WHERE {{QueryStoreSelfStatement.NotSelfOfText("COALESCE(c.query_text, b.query_text)")}}
        """;
}
