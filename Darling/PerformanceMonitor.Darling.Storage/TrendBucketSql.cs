/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The SQL half of the trend bucketing contract (#3897) for the store's own readers: the MCP reads and the PostgreSQL
/// trend reads build their <c>date_bin</c> from it. The sizing rules live in <c>PerformanceMonitor.Common.TrendBuckets</c>,
/// which this assembly cannot see, so <c>TrendBucketSqlTests</c> pins <see cref="OriginSql"/> equal to
/// <c>TrendBuckets.OriginSql</c> and both SKUs bin the same rows into the same buckets.
/// </summary>
public static class TrendBucketSql
{
    /// <summary>
    /// The origin every bucketing read aligns to. A midnight, so every ladder width (each divides a day) lands on round
    /// clock times. Explicit because PostgreSQL's <c>date_bin</c> requires it and DuckDB's <c>time_bucket</c> defaults to
    /// 2000-01-03, which bins a width that does not divide that offset differently.
    /// </summary>
    public const string OriginSql = "TIMESTAMP '2000-01-01 00:00:00'";

    /// <summary>
    /// The memory-grant series' shared per-collection read (#3548, #4349): total granted MB across all pools per grants
    /// collection, SUM CAST to double precision. <c>DarlingTrendReader.MemoryGrantTrendSql</c> and
    /// <c>ViewerDataService.MemoryGrantTrendSql</c> each wrap this text in their own <c>date_bin</c>, so this text must
    /// never bucket or the data would bucket twice. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string MemoryGrantPerCollectionSql = """
        SELECT
            collection_time,
            CAST(SUM(granted_memory_mb) AS double precision) AS total_granted_mb
        FROM v_memory_grant_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        GROUP BY collection_time
        """;

    /// <summary>
    /// The Memory Grants chart data, bucketed (#4349): per collection_time + pool_id, the summed sizing MB and activity
    /// counts. The outer bucket AVERAGES the gauges and SUMS the two true deltas over a <c>rated</c> CTE that nulls them
    /// out, not filters the row, when <c>sample_interval_seconds</c> is 0 (#3540), so a bucket's sizing gauges survive an
    /// unrated delta. <c>grantee_count</c> / <c>waiter_count</c> <c>ROUND</c> the average before the CAST to bigint.
    /// Shared by the viewer's Memory Grants charts and get_memory_grants' <c>chart: true</c> (#6299). $1 server_id,
    /// $2 window start, $3 window end (naive UTC), $4 bucket width minutes.
    /// </summary>
    public const string MemoryGrantChartDataSql = $$"""
        WITH per_collection AS (
            SELECT
                collection_time,
                pool_id,
                CAST(SUM(available_memory_mb) AS double precision) AS available_memory_mb,
                CAST(SUM(granted_memory_mb) AS double precision) AS granted_memory_mb,
                CAST(SUM(used_memory_mb) AS double precision) AS used_memory_mb,
                CAST(SUM(target_memory_mb) AS double precision) AS target_memory_mb,
                CAST(SUM(max_target_memory_mb) AS double precision) AS max_target_memory_mb,
                CAST(SUM(grantee_count) AS bigint) AS grantee_count,
                CAST(SUM(waiter_count) AS bigint) AS waiter_count,
                /* #3540/#4349/#4364: MAX over the collection's own resource-semaphore rows. interval_seconds
                   is the sanctioned NULLIF form the measurement-contract census requires of any alias named
                   interval_sec(onds) — 0 (a restart, the ONLY known-unrateable case) becomes NULL through it.
                   But NULLIF cannot by itself tell that known-zero NULL apart from a pre-V128 row's true NULL
                   (interval never recorded) once collapsed into one alias, so the rated CTE below tests the
                   RAW max_interval_seconds_raw instead — the same IS DISTINCT FROM 0 the pre-#4364 guard used —
                   to keep an unknown interval's delta (LockWaitTrendSql's NULL-falls-back idiom, not #3540's
                   drop rule) while still nulling a genuine restart's. */
                NULLIF(MAX(sample_interval_seconds), 0) AS interval_seconds,
                MAX(sample_interval_seconds) AS max_interval_seconds_raw,
                CAST(SUM(timeout_error_count_delta) AS bigint) AS timeout_error_count_delta,
                CAST(SUM(forced_grant_count_delta) AS bigint) AS forced_grant_count_delta
            FROM v_memory_grant_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY collection_time, pool_id
        ),
        rated AS (
            SELECT
                collection_time,
                pool_id,
                available_memory_mb,
                granted_memory_mb,
                used_memory_mb,
                target_memory_mb,
                max_target_memory_mb,
                grantee_count,
                waiter_count,
                CASE WHEN max_interval_seconds_raw IS DISTINCT FROM 0 THEN timeout_error_count_delta END AS rated_timeout_error_count_delta,
                CASE WHEN max_interval_seconds_raw IS DISTINCT FROM 0 THEN forced_grant_count_delta END AS rated_forced_grant_count_delta
            FROM per_collection
        )
        SELECT
            pool_id,
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{OriginSql}}), $2) AS bucket_start,
            AVG(available_memory_mb) AS available_memory_mb,
            AVG(granted_memory_mb) AS granted_memory_mb,
            AVG(used_memory_mb) AS used_memory_mb,
            CAST(ROUND(AVG(grantee_count)) AS bigint) AS grantee_count,
            CAST(ROUND(AVG(waiter_count)) AS bigint) AS waiter_count,
            CAST(SUM(rated_timeout_error_count_delta) AS bigint) AS timeout_error_count_delta,
            CAST(SUM(rated_forced_grant_count_delta) AS bigint) AS forced_grant_count_delta,
            AVG(target_memory_mb) AS target_memory_mb,
            AVG(max_target_memory_mb) AS max_target_memory_mb,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM rated
        GROUP BY pool_id, 2
        ORDER BY pool_id, 2
        """;
}
