/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System.Linq;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The waiting-task duration statements behind the Viewer's Current Waits chart, the web's and <c>get_current_waits_trend</c>
/// (#13852): one text, so a filter or a change of the figure reaches all three.
/// </summary>
public static class WaitingTaskTrendStatements
{
    /// <summary>Waiting-task wait duration per wait type, bucketed (#7877, #7904, #7974), averaged over EVERY collection
    /// run in the bucket, an absent type counting 0. M is the SUCCESS runs in <c>v_collection_log</c> (an empty run writes no
    /// row), or the rows' own count if larger. Grouped on <c>rtrim(wait_type)</c> (#4884). $1 server_id, $2/$3 window (naive
    /// UTC), $4 bucket minutes, $5 ignored types (<c>text[]</c>). The first bucket is clamped to $2.
    /// The log is stamped at a run's END and the rows at its start, so a run counts in the bucket of its log time minus <c>duration_ms</c> (#13858).
    /// <c>first_collection_time</c> is the first collection with the wait, for a chart that stamps a bucket of one collection at its own time.</summary>
    public const string TrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                rtrim(wait_type) AS wait_type,
                CAST(SUM(wait_duration_ms) AS bigint) AS total_wait_ms
            FROM waiting_tasks
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   wait_type IS NOT NULL
            AND   upper(rtrim(wait_type)) <> ALL($5)
            AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
            GROUP BY
                collection_time,
                rtrim(wait_type)
        ),
        bucketed AS
        (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                wait_type,
                SUM(total_wait_ms) AS sum_wait_ms,
                MAX(total_wait_ms) AS peak_wait_ms,
                COUNT(*) AS present_count,
                MIN(collection_time) AS first_collection_time
            FROM per_collection
            GROUP BY
                1, wait_type
        ),
        runs AS
        (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', run_start, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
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
            b.wait_type,
            CAST(ROUND(b.sum_wait_ms / GREATEST(COALESCE(r.run_count, 0), b.present_count)) AS bigint) AS avg_wait_ms,
            b.peak_wait_ms,
            CAST(GREATEST(COALESCE(r.run_count, 0), b.present_count) AS bigint) AS collection_count,
            b.first_collection_time
        FROM bucketed AS b
        LEFT JOIN runs AS r
            ON r.bucket_start = b.bucket_start
        ORDER BY
            b.bucket_start, b.wait_type
        """;

    /// <summary>How many wait types the window holds: the series count the bucket width is sized for (#7904). Same filters as <see cref="TrendSql"/>.
    /// $1 server_id, $2 start, $3 end (naive UTC), $4 the ignored wait types as one <c>text[]</c> (<see cref="IgnoredWaitTypesParameter"/>).</summary>
    public const string SeriesCountSql = """
        SELECT COUNT(DISTINCT rtrim(wait_type))
        FROM waiting_tasks
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   wait_type IS NOT NULL
        AND   upper(rtrim(wait_type)) <> ALL($4)
        AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
        """;

    /// <summary>#11474: <see cref="IgnoredWaitDefaults.All"/> (upper case) as one <c>text[]</c>, the list wait statistics ignores at collection, so a
    /// row stored before an entry was added is still hidden. The sp_server_diagnostics match is in the SQL text.</summary>
    private static readonly string[] s_ignoredWaitTypes = IgnoredWaitDefaults.All.Select(w => w.ToUpperInvariant()).ToArray();

    /// <summary>The ignored wait types, the last parameter of both statements.</summary>
    public static NpgsqlParameter IgnoredWaitTypesParameter() => new NpgsqlParameter<string[]> { TypedValue = s_ignoredWaitTypes };
}
