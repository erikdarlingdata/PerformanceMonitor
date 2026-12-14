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
/// Where the Query Store duration trend reads from (#2736): the routing decision and the rollup-routed SQL,
/// shared by the MCP reader (<c>DarlingTrendReader</c>) and the desktop viewer
/// (<c>ViewerDataService.QueryTrends</c>) so the two apps cannot drift apart about the same hour.
///
/// <para><b>The problem this exists for.</b> The trend's raw read does #1841's dedup — a
/// <c>ROW_NUMBER()</c> over <c>query_store_stats</c> at full interval-identity grain — per call, forever,
/// chunk-excluded only by a deliberately slack <c>collection_time</c> slab
/// (<c>-1 day / +30 days</c> around the window). On a store carrying millions of Query Store rows per hour
/// that fixed cost exceeds the mcp role's <c>statement_timeout</c> backstop at ANY window width, including
/// a 2-hour window anchored at now — the read that cannot run on exactly the store big enough to need it.</para>
///
/// <para><b>The route.</b> <c>query_store_stats_corrected_hourly</c> (#1849) already materializes this
/// series' ingredients — per-bucket <c>execution_count_sum</c> and <c>duration_us_weighted_sum</c>, deduped
/// at interval grain by L1's <c>last()</c> — so the window portion the rollup has materialized becomes a
/// rollup scan, and the raw rank runs only over the still-unmaterialized tail (bounded by the refresh
/// policy's <c>end_offset</c>, normally an hour or two). ComposeSourceRouter-style, the decision is gated on
/// what the store actually HAS (#1665: a plain-PostgreSQL store has no CAGGs, and naming an absent relation
/// fails at PARSE time — so the rollup SQL is only ever chosen after <see cref="RollupProbeSql"/> proved the
/// view present) and on what it has MATERIALIZED (#1759: a CAGG born <c>WITH NO DATA</c> serves only what a
/// refresh or backfill has reached; these CAGGs are materialized-only by design, so an un-materialized
/// window reads EMPTY off the view while raw still holds the rows).</para>
///
/// <para><b>What the rollup route trades, stated rather than hidden (#1849's boundary disclosure).</b> The
/// corrected hourly buckets on the COLLECTION hour, not the interval start the raw arm places at, so
/// rollup-served points sit at the hour the snapshots were collected (within the collection lag of the hour
/// the work ran), and an interval whose snapshots straddle an hour boundary contributes to both adjacent
/// buckets — the residual #1869 measured and left at this grain. Callers surface that in their payload
/// rather than presenting the two regions as one estimator. History below the rollup's materialized floor is
/// NOT served by falling back to ranking the raw slab — that is the exact timeout this routing removes — it
/// is disclosed, with <c>--backfill-rollups</c> as the remedy.</para>
/// </summary>
public static class QueryStoreTrendRouting
{
    /// <summary>
    /// Does the corrected hourly rollup EXIST here? <c>to_regclass</c> resolves through the database's
    /// search_path — the same resolution the trend SQL's own bare table names get — and returns NULL rather
    /// than erroring on a plain-PostgreSQL store, which is the availability-first discipline
    /// <see cref="TimescaleSupport.RollupColdFloorSql"/> documents: a relation named in a statement is
    /// resolved at parse time, so the rollup SQL may only be CHOSEN after this probe, never guarded
    /// in-statement.
    /// </summary>
    public const string RollupProbeSql =
        "SELECT to_regclass('" + TimescaleSupport.QueryStoreStatsCorrectedHourlyView + "') IS NOT NULL";

    /// <summary>
    /// The rollup's materialized span: oldest and newest bucket. Run ONLY after
    /// <see cref="RollupProbeSql"/> returned true (the relation is parse-time-resolved). Both are global
    /// rather than per-server, deliberately — <c>min(bucket)</c> is the same expression the #1759 coverage
    /// probe and the retention arming gate read, and it answers "how far has the rollup materialized", which
    /// is a property of the rollup, not of one server's data. A server with no rows in a materialized bucket
    /// is genuinely quiet there, and the read reports that honestly as an empty hour.
    /// </summary>
    public const string RollupBoundsSql =
        "SELECT min(bucket), max(bucket) FROM " + TimescaleSupport.QueryStoreStatsCorrectedHourlyView;

    /// <summary>
    /// The routing decision for one Query Store trend read. When <see cref="UseRollup"/> is false the read
    /// keeps its original raw-only SQL byte for byte — the fallback IS today's behavior, chosen for the
    /// stores where it is affordable (no TimescaleDB, or a rollup that has not materialized a single
    /// bucket). When true, <see cref="RawStartUtc"/> is the first instant the raw arms serve; everything
    /// before it comes from the rollup, and <see cref="RollupFloorUtc"/> carries the rollup's oldest
    /// materialized bucket so a caller can disclose a window head the rollup has not reached.
    /// </summary>
    public readonly record struct QueryStoreTrendRoute(bool UseRollup, DateTime RawStartUtc, DateTime? RollupFloorUtc)
    {
        /// <summary>The raw-only route: the pre-#2736 read, unchanged.</summary>
        public static QueryStoreTrendRoute RawOnly => new(false, default, null);
    }

    /// <summary>
    /// The one word both apps use for what a Query Store trend was served from — get_query_store_duration_trend's
    /// payload vocabulary (<c>source</c>): <c>rollup+raw</c> when the materialized region came from the corrected
    /// hourly and the tail from the raw arms, <c>raw</c> when the original single-estimator read ran. Shared with
    /// the viewer's chart title (#3653) for the reason <see cref="DurationTrendRouting.SourceWord"/> is: a user
    /// reading the chart and an agent reading the tool must be told the same thing in the same word.
    /// </summary>
    public static string SourceWord(QueryStoreTrendRoute route) => route.UseRollup ? "rollup+raw" : "raw";

    /// <summary>
    /// The instant before which the rollup route served NOTHING for a window, or null when the route reached
    /// the window's start (#2736's boundary disclosure, made one rule for both apps by #3653).
    ///
    /// <para>On the rollup route, history below <see cref="QueryStoreTrendRoute.RollupFloorUtc"/> — the oldest
    /// bucket the corrected hourly has materialized — is not served by falling back to ranking the raw slab
    /// (that rank IS the #2736 timeout); it is missing, not zero, and <c>--backfill-rollups</c> is the remedy.
    /// So a window whose start sits below the floor has an unserved HEAD, and whoever renders the series owes
    /// the reader that fact: the MCP payload publishes it as <c>routing.unserved_before</c>, the viewer's
    /// chart as its title's "data begins" clause. This is a MEASURED boundary, not an inference from a late
    /// first point, which is why it carries no slack: <see cref="DurationTrendRouting.TruncationSlack"/>
    /// exists because a series legitimately opens a cadence or a bucket late and a late head is ambiguous;
    /// a rollup floor above the requested start is not ambiguous — the store provably did not answer for
    /// the stretch below it, however short.</para>
    ///
    /// <para>On the raw-only route there is no unserved head by construction, and the rule says so with null:
    /// raw <c>query_store_stats</c> is dropped at four days only once its rollup covers what it holds (the
    /// #1680 arming gate), so a store whose route is raw-only — plain PostgreSQL, or a rollup that has
    /// materialized nothing — has its raw purge held and raw complete. A late first point there is a quiet
    /// server, not a dropped one, and calling it truncated would be the false narrative this routing exists
    /// to remove.</para>
    /// </summary>
    public static DateTime? UnservedBefore(QueryStoreTrendRoute route, DateTime windowStartUtc) =>
        route.UseRollup && route.RollupFloorUtc is DateTime floor && floor > windowStartUtc ? floor : null;

    /// <summary>
    /// The pure decision, split from the probing so it is testable without a store: rollup absent or empty
    /// (no <paramref name="newestBucketUtc"/>) routes raw-only; otherwise the raw arms start at the bucket
    /// AFTER the newest materialized one — <c>newest + 1 hour</c> — so the two regions partition the window
    /// with no overlap: the rollup serves buckets strictly below that instant, raw serves points at or above
    /// it.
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
    /// #4611: the cached-first route. Both callers already hold a <see cref="RollupCoverage"/> — probed on a
    /// timer and shared with every other reader of the same store — so this reads its floor and ceiling for
    /// <c>query_store_stats_corrected_hourly</c> instead of running <see cref="RollupBoundsSql"/> again on
    /// every trend load. <see cref="RollupCoverage.CeilingOf"/> is already the exact instant
    /// <see cref="Resolve"/> computes from <c>max(bucket)</c> — the boundary at or above which the rollup
    /// serves nothing — so it becomes <see cref="QueryStoreTrendRoute.RawStartUtc"/> directly, with no bucket
    /// adjustment: both name the same exclusive edge, one measured live, one read from the cache.
    ///
    /// <para>When the coverage carries no ceiling for this view — the rollup was never probed, does not
    /// exist, or has materialized nothing (a null floor and a null ceiling arrive together) — this falls back
    /// to the live probe-and-read below, unchanged, so a cold or unknown coverage is never LESS correct than
    /// before #4611.</para>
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
    /// Probes availability (<see cref="RollupProbeSql"/>) then coverage (<see cref="RollupBoundsSql"/>) and
    /// hands the result to <see cref="Resolve"/>. Two statements by necessity, not laziness: the bounds
    /// statement names the view, so it may only be issued once the probe proved the name resolves.
    /// A probe failure propagates rather than degrading to raw-only — silently falling back would
    /// reintroduce the #2736 timeout wearing a different error.
    ///
    /// <para>#4611: this is now the FALLBACK path, kept byte-for-byte for the cold/unknown coverage case —
    /// see the coverage-taking overload above, which every caller now calls first.</para>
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
    /// The rollup-routed trend SQL. $1 server_id, $2/$3 window (naive UTC), $4 the raw boundary
    /// (<see cref="QueryStoreTrendRoute.RawStartUtc"/>); with <paramref name="withDatabaseFilter"/>, $5 is
    /// the viewer's guarded <c>text[]</c> database filter (#1319) on every arm — the corrected hourly
    /// carries <c>database_name</c>, so the filter survives the routing. The rollup arm stops BEFORE $3
    /// (<c>bucket &lt; $3</c>): a bucket is stamped at its START, so with $3 exactly on a bucket start the
    /// hour that begins there lies after the window. The raw arms stamp a point when it happened and keep
    /// <c>&lt;=</c>.
    ///
    /// <para><b>The partition seam.</b> The rollup arm takes buckets strictly BELOW $4; the raw arms take
    /// points at or ABOVE it. <c>bucket &lt; $4</c> is load-bearing rather than decorative: a refresh can
    /// materialize another bucket between the route probe and this read, and without the predicate that
    /// bucket would be served by BOTH regions. The raw interval arm keeps whole intervals on one side —
    /// an interval STARTING below $4 belongs to the rollup region even when its later snapshots land above
    /// the watermark. Those later snapshots are visible to NEITHER arm until the next refresh materializes
    /// their bucket, so a watermark-straddling interval is served at its last MATERIALIZED value and its
    /// accrual since then lags the read by the refresh cadence — a visibility LAG bounded by the refresh
    /// policy, never a loss (the rows sit in current-collection-hour buckets the invalidation engine will
    /// materialize, at the same collection-hour placement #1849 gives all history). The lag is the
    /// deliberate side of a trade: admitting those rows into the raw arm by <c>collection_time</c> instead
    /// would serve the same interval TWICE — its partial value inside a materialized bucket PLUS a raw
    /// point placed at an interval start inside the rollup region — and a double count cannot be disclosed
    /// away, while a bounded lag can be and is. With hourly Query Store intervals the lag touches only the
    /// intervals open across the watermark, for one refresh cycle; a database running
    /// <c>INTERVAL_LENGTH_MINUTES = 1440</c> keeps its one open interval lagged until its buckets
    /// materialize, which is the #1849 collection-hour semantics this route already discloses.</para>
    ///
    /// <para><b>The raw arms are bounded to the tail they actually serve — the ±slab is gone here.</b>
    /// The chunk-exclusion floor is <c>GREATEST($2, $4) - 1 hour</c> (a snapshot cannot precede its
    /// interval's start by more than clock skew, and the raw region starts at the later of the window start
    /// and the boundary — GREATEST so a stalled refresh widens the scan only to the stall, never to the
    /// window's full depth). The ceiling is <c>$3 + 1 day</c>: the engine's maximum
    /// INTERVAL_LENGTH_MINUTES is a day of closing-fetch margin, and the raw region sits at the recent
    /// edge by construction (at or above the rollup watermark, which trails now by the refresh policy's
    /// end_offset), so on a now-anchored window the ceiling reaches into hours that do not exist yet and
    /// excludes nothing. The old <c>+30 days</c> of collector-behind generosity is not needed at this
    /// edge: rows a catch-up sweep collects late land at their late COLLECTION time, which is inside this
    /// region's bounds, and history below the boundary is the rollup's to serve.</para>
    ///
    /// <para><b>Legacy rows</b> (pre-tier-2, <c>interval_start_time_utc IS NULL</c>) below $4 are served by
    /// the rollup too — L1 keys them on tier 1's <c>first_execution_time</c> proxy, so they arrive deduped
    /// per collection hour rather than one point per collection. That supersedes the pre-tier-2
    /// treatment for the rollup region only (such rows are older than any raw retention on a store with
    /// rollups; the raw tail keeps the legacy arm byte for byte).</para>
    ///
    /// <para><b>Two point classes, two denominators (#3653, measurement A8).</b> A rollup point is rated over
    /// its bucket width (<see cref="DurationTrendRouting.HourlyBucketSecondsSql"/>), a raw point over its own
    /// stored length, <c>interval_end_time_utc</c> less its start (#4765), and over the spacing to the previous
    /// point (the LAG idiom) only where the row stored no end. Before #3653 every point was rated over a LAG to
    /// the previous EMITTED point, so an hour with no rows — a quiet hour, or an unmaterialized hole — made the
    /// next bucket's denominator 7,200 seconds and halved its published rate; before #4765 a raw point after a
    /// quiet Query Store interval still was. The <c>rated</c> CTE's comment carries the rule. A consequence
    /// for callers: a rollup point is never unrated, so the window's first point is NULL-rated only when it is
    /// a raw point whose rows stored no end.</para>
    /// </summary>
    public static string BuildRollupTrendSql(bool withDatabaseFilter)
    {
        var rollupFilter = withDatabaseFilter
            ? "\n    AND   ($5::text[] IS NULL OR database_name = ANY($5))"
            : "";
        var rawFilter = withDatabaseFilter
            ? "\n            AND   ($5::text[] IS NULL OR database_name = ANY($5))"
            : "";
        var legacyFilter = withDatabaseFilter
            ? "\n    AND   ($5::text[] IS NULL OR database_name = ANY($5))"
            : "";

        return $"""
WITH rollup_points AS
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
    AND   bucket >= $2
    AND   bucket < $3
    AND   bucket < $4{rollupFilter}
    GROUP BY bucket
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
    FROM
    (
        SELECT
            interval_start_time_utc,
            interval_end_time_utc,
            execution_count,
            avg_duration_us,
            collection_time AS snapshot_time,
            ROW_NUMBER() OVER
            (
                PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                ORDER BY collection_time DESC, execution_count DESC
            ) AS rn
        FROM query_store_stats
        WHERE server_id = $1
        AND   interval_start_time_utc >= $2
        AND   interval_start_time_utc >= $4
        AND   interval_start_time_utc < $3
        /* Tail-tight chunk exclusion — the #2736 fix. See the builder remarks for both margins. */
        AND   collection_time >= GREATEST($2, $4) - interval '1 hour'
        AND   collection_time <= $3 + interval '1 day'
        AND   interval_start_time_utc IS NOT NULL{rawFilter}
    ) AS identified
    WHERE rn = 1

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
