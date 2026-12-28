/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The blocked-session statement behind the Viewer's Current Waits chart, the web's and <c>get_current_waits_trend</c>
/// (#13858): one text, so a change of the figure reaches all three.
/// </summary>
public static class BlockedSessionTrendStatements
{
    /// <summary>
    /// Blocked-session count per database per collection. Blocked means a task with <c>blocking_session_id > 0</c> and not its
    /// own session (parallel exchange waits, #7577). DISTINCT sessions. Bucketed, divided by EVERY collection that ran (#7974).
    /// Sessions without a database name are a series of their own, and a database filter leaves them out (#13802, #13819).
    /// $1 server_id, $2/$3 window (naive UTC), $4 databases (<c>text[]</c>, NULL = all, #5244), $5 bucket minutes.
    /// The log is stamped at a run's END and the rows at its start, so a run counts in the bucket of its log time minus <c>duration_ms</c> (#13858).
    /// <c>first_collection_time</c> is the first collection with a blocked session, for a chart that stamps a bucket of one collection at its own time.
    /// </summary>
    public const string TrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                database_name,
                COUNT(DISTINCT session_id) AS blocked_count
            FROM waiting_tasks
            WHERE server_id = $1
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY
                collection_time,
                database_name
        ),
        bucketed AS
        (
            SELECT
                GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                database_name,
                SUM(blocked_count) AS sum_blocked_count,
                MAX(blocked_count) AS peak_blocked_count,
                COUNT(*) AS present_count,
                MIN(collection_time) AS first_collection_time
            FROM per_collection
            GROUP BY
                1, database_name
        ),
        runs AS
        (
            SELECT
                GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', run_start, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                COUNT(*) AS run_count
            FROM
            (
                SELECT collection_time - COALESCE(duration_ms, 0) * INTERVAL '1 millisecond' AS run_start
                FROM v_collection_log
                WHERE server_id = $1
                AND   collector_name = 'waiting_tasks'
                AND   status = 'SUCCESS'
                AND   collection_time > $2
                AND   collection_time <= $3 + INTERVAL '1 hour'
            ) AS logged
            WHERE run_start > $2
            AND   run_start <= $3
            GROUP BY
                1
        )
        SELECT
            b.bucket_start,
            b.database_name,
            CAST(b.sum_blocked_count AS double precision) / GREATEST(COALESCE(r.run_count, 0), b.present_count) AS avg_blocked_count,
            b.peak_blocked_count,
            CAST(GREATEST(COALESCE(r.run_count, 0), b.present_count) AS bigint) AS collection_count,
            b.first_collection_time
        FROM bucketed AS b
        LEFT JOIN runs AS r
            ON r.bucket_start = b.bucket_start
        ORDER BY
            b.bucket_start, b.database_name
        """;
}
