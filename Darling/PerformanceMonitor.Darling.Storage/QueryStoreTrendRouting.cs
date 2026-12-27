/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Where the Query Store duration trend reads from (#2736), shared by the MCP reader and the viewer. The raw
/// dedup rank times out under the mcp role's <c>statement_timeout</c>, so the materialized part comes from
/// <c>query_store_stats_corrected_hourly</c> (#1849) and only the tail is ranked raw. The rollup SQL is chosen only
/// after <see cref="RollupProbeSql"/> (#1665: an absent relation fails at parse time) and only for materialized
/// time (#1759).
/// <para>The rollup buckets on COLLECTION hour, not interval start (#1869). History below its materialized floor is
/// not served but disclosed, with <c>--backfill-rollups</c> as the remedy.</para>
/// </summary>
public static class QueryStoreTrendRouting
{
    /// <summary>
    /// Does the corrected hourly rollup EXIST here? <c>to_regclass</c> resolves through the database's search_path and returns NULL
    /// on a plain-PostgreSQL store (the availability-first discipline of <see cref="TimescaleSupport.RollupColdFloorSql"/>). A
    /// relation named in a statement is resolved at parse time, so the rollup SQL may only be CHOSEN after this probe.
    /// </summary>
    public const string RollupProbeSql =
        "SELECT to_regclass('" + TimescaleSupport.QueryStoreStatsCorrectedHourlyView + "') IS NOT NULL";

    /// <summary>
    /// The rollup's materialized span: oldest and newest bucket. Run ONLY after <see cref="RollupProbeSql"/> returned true. Both are
    /// global, not per-server: <c>min(bucket)</c> is the expression the #1759 coverage probe and the retention arming gate read, and
    /// it answers how far the rollup has materialized. A server with no rows in a materialized bucket is quiet there.
    /// </summary>
    public const string RollupBoundsSql =
        "SELECT min(bucket), max(bucket) FROM " + TimescaleSupport.QueryStoreStatsCorrectedHourlyView;

    /// <summary>
    /// The routing decision for one Query Store trend read. When <see cref="UseRollup"/> is false the read keeps its raw-only SQL
    /// (no TimescaleDB, or a rollup with no materialized bucket). When true, <see cref="RawStartUtc"/> is the first instant the raw
    /// arms serve, everything before it comes from the rollup, and <see cref="RollupFloorUtc"/> is the rollup's oldest materialized
    /// bucket so a caller can disclose a window head the rollup has not reached.
    /// </summary>
    public readonly record struct QueryStoreTrendRoute(bool UseRollup, DateTime RawStartUtc, DateTime? RollupFloorUtc)
    {
        /// <summary>The raw-only route: the pre-#2736 read, unchanged.</summary>
        public static QueryStoreTrendRoute RawOnly => new(false, default, null);
    }

    /// <summary>
    /// The one word both apps use for what a Query Store trend was served from (<c>source</c> in get_query_store_duration_trend's
    /// payload): <c>rollup+raw</c> or <c>raw</c>. Shared with the viewer's chart title (#3653), as
    /// <see cref="DurationTrendRouting.SourceWord"/> is, so a user and an agent are told the same thing.
    /// </summary>
    public static string SourceWord(QueryStoreTrendRoute route) => route.UseRollup ? "rollup+raw" : "raw";

    /// <summary>
    /// Where the rollup route served NOTHING for a window, or null (#2736, #3653). History below
    /// <see cref="QueryStoreTrendRoute.RollupFloorUtc"/> is missing, not zero (<c>routing.unserved_before</c> in the MCP
    /// payload, "data begins" on the chart). Measured, so no slack. Raw-only is always null: the #1680 gate keeps raw.
    /// </summary>
    public static DateTime? UnservedBefore(QueryStoreTrendRoute route, DateTime windowStartUtc) =>
        route.UseRollup && route.RollupFloorUtc is DateTime floor && floor > windowStartUtc ? floor : null;

    /// <summary>
    /// The pure decision, split from the probing so it is testable: rollup absent or empty (no <paramref name="newestBucketUtc"/>)
    /// routes raw-only. Otherwise the raw arms start at the bucket AFTER the newest materialized one (<c>newest + 1 hour</c>), so
    /// the rollup serves buckets strictly below that instant and raw serves points at or above it.
    /// </summary>
    public static QueryStoreTrendRoute Resolve(bool rollupExists, DateTime? oldestBucketUtc, DateTime? newestBucketUtc)
    {
        if (!rollupExists || newestBucketUtc is not DateTime newest)
        {
            return QueryStoreTrendRoute.RawOnly;
        }

        return new QueryStoreTrendRoute(true, newest.Add(TimescaleSupport.HourlyBucket), oldestBucketUtc);
    }

    /// <summary>
    /// #4611: the cached-first route, from the shared <see cref="RollupCoverage"/> floor and ceiling.
    /// <see cref="RollupCoverage.CeilingOf"/> is the same exclusive edge <see cref="Resolve"/> computes. With no ceiling
    /// it falls back to the live probe.
    /// </summary>
    public static Task<QueryStoreTrendRoute> ResolveAsync(
        RollupCoverage coverage, NpgsqlDataSource dataSource, CancellationToken cancellationToken = default)
    {
        if (coverage is null)
        {
            throw new ArgumentNullException(nameof(coverage));
        }

        if (coverage.CeilingOf(TimescaleSupport.QueryStoreStatsCorrectedHourlyView) is DateTime ceilingUtc)
        {
            return Task.FromResult(new QueryStoreTrendRoute(
                true, ceilingUtc, coverage.FloorOf(TimescaleSupport.QueryStoreStatsCorrectedHourlyView)));
        }

        return ResolveAsync(dataSource, cancellationToken);
    }

    /// <summary>
    /// Probes availability (<see cref="RollupProbeSql"/>) then coverage (<see cref="RollupBoundsSql"/>) and hands the result to
    /// <see cref="Resolve"/>. Two statements because the bounds statement names the view, so it may only run once the probe proved the
    /// name resolves. A probe failure propagates, because falling back to raw-only would reintroduce the #2736 timeout under a
    /// different error. This is the fallback for a cold or unknown coverage (#4611).
    /// </summary>
    public static async Task<QueryStoreTrendRoute> ResolveAsync(
        NpgsqlDataSource dataSource, CancellationToken cancellationToken = default)
    {
        if (dataSource is null)
        {
            throw new ArgumentNullException(nameof(dataSource));
        }

        await using (var probe = dataSource.CreateCommand(RollupProbeSql))
        {
            probe.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return QueryStoreTrendRoute.RawOnly;
            }
        }

        await using var bounds = dataSource.CreateCommand(RollupBoundsSql);
        bounds.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        await using var reader = await bounds.ExecuteReaderAsync(cancellationToken);
        DateTime? oldest = null;
        DateTime? newest = null;
        if (await reader.ReadAsync(cancellationToken))
        {
            oldest = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
            newest = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
        }

        return Resolve(rollupExists: true, oldest, newest);
    }

    /// <summary>
    /// The rollup-routed trend SQL. $1 server_id, $2/$3 window (naive UTC), $4 the raw boundary. $5 is the viewer's
    /// database filter (#1319) on every arm. The rollup arm uses <c>bucket &lt; $3</c>: a bucket is stamped at its START.
    /// <para>A bucket or interval that overlaps the window's start is returned whole (#13035), so the first point can be
    /// stamped before $2.</para>
    /// <para>The rollup arm takes buckets strictly BELOW $4 and raw at or above it, so a refresh between probe and read
    /// cannot serve a bucket twice. An interval that started below $4 is read from raw only when no row of it was
    /// collected below $4 (#13458): the rollup holds every other one. It joins the hourly point of its start hour.</para>
    /// <para>Raw chunk floor <c>GREATEST($2 - 1 day, $4) - 1 hour</c>, ceiling <c>$3 + 1 day</c> (the largest
    /// <c>INTERVAL_LENGTH_MINUTES</c>). Legacy rows (<c>interval_start_time_utc IS NULL</c>) below $4 come from the
    /// rollup.</para>
    /// <para>A rollup point is rated over its bucket width, a raw point over its stored interval (#4765), with LAG only
    /// where no end was stored. A LAG across a quiet hour halves the next rate (#3653).</para>
    /// </summary>
    public static string BuildRollupTrendSql(bool withDatabaseFilter)
    {
        var rollupFilter = withDatabaseFilter
            ? "\n    AND   ($5::text[] IS NULL OR database_name = ANY($5))"
            : "";
        var legacyFilter = withDatabaseFilter
            ? "\n    AND   ($5::text[] IS NULL OR database_name = ANY($5))"
            : "";

        return $"""
WITH identified AS
(
    SELECT
        database_name,
        query_id,
        plan_id,
        runtime_stats_interval_id,
        first_execution_time,
        execution_type_desc,
        replica_role,
        interval_start_time_utc,
        interval_end_time_utc,
        execution_count,
        avg_duration_us,
        collection_time AS snapshot_time,
        MIN(collection_time) OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
        ) AS first_collected,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM query_store_stats
    WHERE server_id = $1
    /* #13035: an interval that started before $2 and ends after it belongs to the answer. The one-day bound is
       the longest INTERVAL_LENGTH_MINUTES, and a row that stored no end counts from its start. */
    AND   interval_start_time_utc >= $2 - interval '1 day'
    AND   (interval_start_time_utc >= $2 OR interval_end_time_utc > $2)
    AND   interval_start_time_utc < $3
    /* Tail-tight chunk exclusion — the #2736 fix. See the builder remarks for both margins. */
    AND   collection_time >= GREATEST($2 - interval '1 day', $4) - interval '1 hour'
    AND   collection_time <= $3 + interval '1 day'
    AND   interval_start_time_utc IS NOT NULL{legacyFilter}
),
late_candidates AS MATERIALIZED
(
    /* #13458: started below $4 with no row collected in the last hour below $4, which the scan above shows. */
    SELECT *
    FROM identified
    WHERE rn = 1
    AND   interval_start_time_utc < $4
    AND   first_collected >= $4
),
late_checked AS
(
    /* An interval that started before that hour can have an older row, and the rollup then holds it. One scan
       reads those rows for all candidates: a lookup per interval has no index to use here. */
    SELECT
        c.point_time,
        c.execution_count,
        c.avg_duration_us,
        bool_or(c.is_held) OVER
        (
            PARTITION BY c.database_name, c.query_id, c.plan_id, c.runtime_stats_interval_id, c.first_execution_time, c.execution_type_desc, c.replica_role
        ) AS held_by_rollup
    FROM
    (
        SELECT
            database_name,
            query_id,
            plan_id,
            runtime_stats_interval_id,
            first_execution_time,
            execution_type_desc,
            replica_role,
            date_trunc('hour', interval_start_time_utc) AS point_time,
            execution_count,
            avg_duration_us,
            false AS is_held
        FROM late_candidates

        UNION ALL

        SELECT
            database_name,
            query_id,
            plan_id,
            runtime_stats_interval_id,
            first_execution_time,
            execution_type_desc,
            replica_role,
            NULL,
            NULL,
            NULL,
            true
        FROM query_store_stats
        WHERE server_id = $1
        AND   EXISTS (SELECT 1 FROM late_candidates WHERE interval_start_time_utc < $4 - interval '1 hour')
        AND   collection_time >= $2 - interval '1 day'
        AND   collection_time >= (SELECT MIN(interval_start_time_utc) FROM late_candidates)
        AND   collection_time < $4 - interval '1 hour'
        AND   interval_start_time_utc = ANY (ARRAY(SELECT DISTINCT interval_start_time_utc FROM late_candidates WHERE interval_start_time_utc < $4 - interval '1 hour')){legacyFilter}
    ) AS c
),
late_intervals AS
(
    SELECT
        point_time,
        execution_count * avg_duration_us / 1000.0 AS total_duration_ms,
        execution_count AS total_executions
    FROM late_checked
    WHERE point_time IS NOT NULL
    AND   NOT held_by_rollup
),
hourly_points AS
(
    /* The materialized region: one point per collection-hour bucket, already deduped at interval grain by
       L1's last() — the sum here is a rollup scan, not a rank. Weighted sums recompose the same
       execution_count * avg_duration_us total the raw arm computes per interval. */
    SELECT
        bucket AS point_time,
        SUM(duration_us_weighted_sum) / 1000.0 AS total_duration_ms,
        SUM(execution_count_sum) AS total_executions
    FROM {TimescaleSupport.QueryStoreStatsCorrectedHourlyView}
    WHERE server_id = $1
    /* #13035: an hour that overlaps the range's start belongs to the answer, one that ends at it does not. */
    AND   bucket > $2 - interval '1 hour'
    AND   bucket < $3
    AND   bucket < $4{rollupFilter}
    GROUP BY bucket
),
rollup_points AS
(
    SELECT
        point_time,
        SUM(total_duration_ms) AS total_duration_ms,
        SUM(total_executions) AS total_executions
    FROM
    (
        SELECT point_time, total_duration_ms, total_executions FROM hourly_points
        UNION ALL
        SELECT point_time, total_duration_ms, total_executions FROM late_intervals
    ) AS h
    GROUP BY point_time
),
placed AS
(
    /* Arm 1 (#1841 tier 2), restricted to the unmaterialized tail: dedup each interval to its FINAL
       cumulative snapshot, placed at interval_start_time_utc. Whole intervals stay on one side of the $4
       seam — see the builder remarks. */
    SELECT
        interval_start_time_utc AS point_time,
        interval_end_time_utc,
        execution_count,
        avg_duration_us,
        snapshot_time
    FROM identified
    WHERE rn = 1
    AND   interval_start_time_utc >= $4

    UNION ALL

    /* Arm 2 — pre-tier-2 rows in the tail, kept on their old un-deduped treatment. Practically empty on
       any store with rollups (legacy rows predate raw retention), kept so the arms still partition the
       tail's rows with no overlap and no gap. The end is stated NULL (#4765): a row placed at its collection
       time is not measured from an interval start, so it keeps the spacing to the previous point below. */
    SELECT
        collection_time AS point_time,
        CAST(NULL AS timestamp) AS interval_end_time_utc,
        execution_count,
        avg_duration_us,
        CAST(NULL AS timestamp) AS snapshot_time
    FROM query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time >= $4
    AND   collection_time < $3
    AND   interval_start_time_utc IS NULL{legacyFilter}
),
raw_points AS
(
    SELECT
        point_time,
        SUM(execution_count * avg_duration_us / 1000.0) AS total_duration_ms,
        SUM(execution_count) AS total_executions,
        /* #11187: the interval's stored end, NULL when no row of the point stored one. The latest end when databases sharing the start differ in interval length (#11192). */
        MAX(interval_end_time_utc) AS interval_end,
        /* #4765: the interval's OWN length, its stored end less its start. NULL when no row of the point
           stored an end (collected before the column); the rated step below then falls back to the spacing
           to the previous point. Computed here, where the end can still be aggregated per point. */
        extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))) AS own_interval_seconds,
        /* #8575: an interval whose end is still in the future is OPEN: it has run only until the newest snapshot that
           stored one of its rows, so that is the time its totals cover. NULL for a closed interval. A rollup point is
           never open: the corrected hourly's refresh policy keeps an hour behind the clock. */
        CASE WHEN date_trunc('second', MAX(interval_end_time_utc)) > date_trunc('second', timezone('UTC', now()))
             THEN extract(epoch FROM (date_trunc('second', MAX(snapshot_time)) - date_trunc('second', point_time)))
        END AS open_covered_seconds
    FROM placed
    GROUP BY point_time
),
united AS
(
    /* Rollup points sit strictly below $4 and raw points at or above it, so the union never carries the
       same instant twice. Each point carries its CLASS, because the two classes are rated over different
       denominators below. A rollup point has no own length to carry (its denominator is the bucket width),
       so its column is an untyped NULL that takes the raw arm's type. */
    SELECT point_time, total_duration_ms, total_executions, NULL AS own_interval_seconds, NULL AS open_covered_seconds, CAST(NULL AS timestamp) AS interval_end, TRUE AS from_rollup FROM rollup_points
    UNION ALL
    SELECT point_time, total_duration_ms, total_executions, own_interval_seconds, open_covered_seconds, interval_end, FALSE AS from_rollup FROM raw_points
),
rated AS
(
    /* The denominator is each point class's OWN covered interval (#3653, measurement A8).

       A rollup point is one corrected-hourly bucket: the work the collector fetched in that collection
       hour, deduped at interval grain. Its covered interval is the bucket width — known, the same for every
       bucket, and the same literal the query-stats hourly tier divides by (the HourlyBucketSecondsSql
       constant on DurationTrendRouting, pinned equal to TimescaleSupport.HourlyBucket). Before this the
       rollup points were rated over a LAG to the previous EMITTED point, and a bucket with no rows — a quiet
       hour on this server, or an unmaterialized hole — is simply absent from rollup_points, so the next
       bucket's LAG read 7,200 and its true hourly rate was published HALVED. The bucket's work did not
       spread over the quiet hour; the quiet hour has no point at all (a hole in the series, which is what
       it is), and the bucket beside it is rated over its own 3,600 seconds. It follows that a rollup point
       is never unrated: the first bucket in the window has a known denominator too, exactly as the
       query-stats hourly tier's first bucket does, so the first-point NULL below is a RAW-class rule, not
       a series rule.

       A raw point is a Query Store interval placed at its own start (arm 1) or a legacy row at its
       collection time (arm 2). Since #4765 an arm-1 row stores its interval's end, so the point is rated
       over its OWN length, end minus start, which raw_points computed as own_interval_seconds. Query Store
       stores no row for an interval with no executions, so the spacing to the previous STORED point is the
       interval's length plus every quiet interval before it, and dividing by that read a busy interval
       after a quiet one too low (the same defect this CTE removed for rollup points). Only a point whose
       rows stored no end has no length of its own: a row collected before the column, and every arm-2 row.
       That point keeps the spacing to the previous point, the way sample_interval_seconds falls back to the
       gap for a collection that predates it (#3540), and that stays the LAG over the united series: across
       the seam the previous point is the last rollup bucket, an hour before the first raw interval on the
       default INTERVAL_LENGTH_MINUTES = 60, which is the right denominator; such a raw point's
       first-in-window LAG is NULL and its rate unrated (#3541 A12). */
    SELECT
        point_time,
        total_duration_ms,
        total_executions,
        CASE WHEN from_rollup
             THEN {DurationTrendRouting.HourlyBucketSecondsSql}
             ELSE COALESCE(own_interval_seconds, extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time)))))
        END AS interval_seconds,
        open_covered_seconds,
        interval_end
    FROM united
),
rated_open AS
(
    /* #8575: an open raw interval is partial when its covered time is under its whole length. It is then rated over that
       covered time, and left unrated (NULL, so no rate below) when that is under 60 seconds: a rate over a few seconds is
       noise. A closed interval and every rollup point have no covered time and keep interval_seconds. */
    SELECT
        point_time,
        total_duration_ms,
        total_executions,
        CASE WHEN open_covered_seconds < interval_seconds
             THEN CASE WHEN open_covered_seconds >= 60 THEN open_covered_seconds END
             ELSE interval_seconds
        END AS interval_seconds,
        CASE WHEN open_covered_seconds < interval_seconds THEN open_covered_seconds END AS covered_seconds,
        interval_end
    FROM rated
)
SELECT
    point_time AS collection_time,
    /* No ELSE: a raw point that opens the window has a NULL LAG and an unknowable rate, so the rate is NULL —
       never a fabricated 0 (#3541 A12); a rollup point always has its bucket width (above). Shared by the
       MCP reader and the viewer, so both surfaces see the same point the same way: the MCP payload publishes
       an unrated point as null with the reason, the viewer's chart reader skips it (a chart has nowhere to
       draw "unknown"). */
    CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
    CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second,
    /* #8073: the point's stored executions (an hour's sum on the rollup arm, the interval's on the raw arms), a count
       the store holds whether or not the point's length is knowable. */
    CAST(total_executions AS bigint) AS execution_count,
    /* #8575: the seconds an OPEN interval's rates cover, null on a closed interval and on every rollup point. */
    covered_seconds,
    /* #11187: the interval's stored end, null on a rollup point (an hour bucket, not a Query Store interval) and on a point that stored none. */
    interval_end
FROM rated_open
ORDER BY point_time
""";
    }
}
