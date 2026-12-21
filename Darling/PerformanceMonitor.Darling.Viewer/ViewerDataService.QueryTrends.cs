/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One point on a Performance Trends chart, the viewer copy of Lite's <c>QueryTrendPoint</c>. <see cref="Value"/> is the per-second rate the chart plots,
/// <see cref="ExecutionCount"/> the executions/sec rate the duration trends also compute (unused by the execution-count trend).
/// CollectionTime is naive UTC: the chart plots it unconverted and draws it in <see cref="ViewerTimeHelper.CurrentDisplayZone"/> (#4766).
/// </summary>
public sealed class QueryTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public double Value { get; set; }
    public long ExecutionCount { get; set; }
}

/// <summary>
/// One routed Performance Trends series and what it covers (#3653): the points, the tier they came from, and the coverage description,
/// the MCP trio's <c>DurationTrendResult</c> shape (#3590), so the chart can say what it served.
/// </summary>
/// <param name="Points">The plotted points, oldest first. A NULL-rate row is not among them.</param>
/// <param name="Tier">The tier <see cref="DurationTrendRouting.ResolveTier"/> picked: raw (bucketed, #4234) or the hourly rollup.</param>
/// <param name="EffectiveStartUtc">The first served point, or the requested start when nothing came back (<see cref="DurationTrendRouting.DescribeCoverage"/>).</param>
/// <param name="Truncated">True when the head sits more than <see cref="DurationTrendRouting.TruncationSlack"/> after the requested start.</param>
/// <param name="BucketMinutes">The width the raw tier gathered its points at (#4234), or 0 when every point is one collection.</param>
/// <param name="StartOlderThanTier">True when the series is truncated and the requested start is older than the answering tier keeps (#7416 item 21), the only case the chart may say the earlier part aged out.</param>
/// <param name="TierKeepsDays">How many days the answering tier keeps, or null when it keeps everything (<see cref="DurationTrendRouting.TierKeepsDays"/>).</param>
public sealed record QueryTrendSeries(List<QueryTrendPoint> Points, RetentionTier Tier, DateTime EffectiveStartUtc, bool Truncated, int BucketMinutes = 0,
    bool StartOlderThanTier = false, int? TierKeepsDays = null)
{
    /// <summary>The payload word for the tier — <see cref="DurationTrendRouting.SourceWord"/>, so the chart and the tool use one vocabulary.</summary>
    public string Source => DurationTrendRouting.SourceWord(Tier);

    /// <summary>An empty raw series with nothing to describe — the shape the untouched reads return so every caller handles one type.</summary>
    public static QueryTrendSeries Empty(DateTime startUtc) => new(new List<QueryTrendPoint>(), RetentionTier.Raw, startUtc, false);
}

/// <summary>
/// The Query Store duration trend and what it covers (#3653): the points, the #2736 route that produced them, and the coverage facts
/// <c>get_query_store_duration_trend</c> publishes. Not a <see cref="QueryTrendSeries"/>: this route is a materialization watermark
/// (the corrected hourly serves the window below <see cref="QueryStoreTrendRouting.QueryStoreTrendRoute.RawStartUtc"/>, the raw arms from it),
/// so one <see cref="RetentionTier"/> value cannot describe a rollup+raw read.
/// </summary>
/// <param name="Points">The plotted points, oldest first. The window's first united point (NULL rate, #3541 A12) is not among them.</param>
/// <param name="Route">The #2736 route the read took: raw-only, or the rollup below <c>RawStartUtc</c> and raw from it.</param>
/// <param name="EffectiveStartUtc">The first served point, or the requested start when nothing came back (<see cref="DurationTrendRouting.DescribeCoverage"/>).</param>
/// <param name="UnservedBeforeUtc">
/// The rollup's materialized floor when it sits above the requested start (<see cref="QueryStoreTrendRouting.UnservedBefore"/>, the payload's
/// <c>routing.unserved_before</c>), else null. The chart discloses on this, not on <c>Truncated</c>: a floor above the start is a measured
/// missing head (<c>--backfill-rollups</c> reaches it), where a late first point on a route that reached the start is a quiet server.
/// </param>
public sealed record QueryStoreTrendSeries(
    List<QueryTrendPoint> Points, QueryStoreTrendRouting.QueryStoreTrendRoute Route, DateTime EffectiveStartUtc, DateTime? UnservedBeforeUtc)
{
    /// <summary>The payload word for the route — <see cref="QueryStoreTrendRouting.SourceWord"/> (<c>rollup+raw</c> / <c>raw</c>), so the chart and the tool use one vocabulary.</summary>
    public string Source => QueryStoreTrendRouting.SourceWord(Route);

    /// <summary>Whether the window's head went unserved — <see cref="UnservedBeforeUtc"/> is set. The chart's "data begins" clause hangs on this.</summary>
    public bool HeadUnserved => UnservedBeforeUtc is not null;
}

public sealed partial class ViewerDataService
{
    /* The four Performance-Trends reads — Lite's Get{Query,Procedure,ExecutionCount}DurationTrendAsync
       (LocalDataService.QueryStats.cs:1029-1168) + GetQueryStoreDurationTrendAsync
       (LocalDataService.QueryStore.cs:582) ported to Postgres. The SQL is byte-identical to Lite's
       apart from the table name (Lite reads the v_* views; the viewer reads the base tables, matching
       W1f-1's Top-Queries read) — every operator Lite uses (date_trunc('second', …), the
       LAG() OVER (ORDER BY collection_time) fallback interval, extract(epoch FROM interval),
       CAST(… AS double precision), the positional $1/$2/$3 placeholders) is native Postgres, so no
       dialect rewrite is needed here (unlike the heatmap's time_bucket/ARG_MAX). The per-snapshot
       rate = summed delta over the collection's interval: the STORED sample_interval_seconds where the
       rows have one (#3653 A11 — the three delta-family trends read the interval the store has, with
       0 meaning unknowable and NULL meaning pre-V128; the LAG over collection_time stands in only for
       NULL), and a NULL interval_seconds — a restart pass, or the first row of a pre-V128 stretch — makes
       the CASE yield NULL: the rate is unknowable, and the reader skips the point rather than plotting
       the fabricated 0 it used to (#3653; the MCP readers stopped in #3642, the procedure copy in
       #3630). Summed bigint deltas come back as Postgres numeric, so the reads go through Convert
       tolerantly.
       $1 server_id, $2 window start, $3 window end (naive UTC), $4 the #1319 database filter.

       #3653: the query-stats and procedure-stats trends are ROUTED (DurationTrendRouting, the ladder the
       MCP trio took in #3590): raw for a window raw can serve, the hourly rollup otherwise, and the
       series carries what it served (QueryTrendSeries) so the chart can say so. Before this the tab read
       raw only, and a 7-day chart on a TimescaleDB store plotted the 4 days raw still held under an axis
       that said 7. The execution-count trend routes the same way and, on the hourly tier, reads the
       duration statement's second column (it is that read drawn on its own chart). The Query Store trend
       keeps its own routing (#2736, QueryStoreTrendRouting): its rollup is the corrected hourly and its
       seam is a materialization watermark rather than a tier choice, so it is not on this ladder; its
       chart-side disclosure (the floor the rollup has materialized to, which the MCP tool has published as
       routing.unserved_before since #2736) rides its own series type, QueryStoreTrendSeries. */

    /// <summary>
    /// Query-stats duration trend: elapsed ms/sec + executions/sec per BUCKET, <see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/>
    /// over <c>query_stats</c> with the viewer's $4 database filter (#4234, #3653 A11). The per-collection CTE and its three-state interval
    /// (the stored <c>sample_interval_seconds</c>, MAX over its rows, 0 to NULL so a restart pass is unrated, NULL to the LAG over
    /// <c>collection_time</c> for a pre-V128 collection) are the builder's, whose remarks state the rate rule once.
    /// The reader (<c>ReadBucketedDurationTrendAsync</c>) stamps a bucket at its own <c>first_collection_time</c>, not <c>bucket_start</c>,
    /// when every bucket held one collection, the pattern <see cref="ViewerDataService.WaitTrendsSql"/> set (PR #4304).
    /// Static readonly because the builder yields one text with the filter and one without.
    /// </summary>
    public static readonly string QueryDurationTrendSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("query_stats", withDatabaseFilter: true);

    /// <summary>
    /// The hourly-tier twin of <see cref="QueryDurationTrendSql"/> (#3653): the same text as the MCP reader's
    /// <c>DarlingTrendReader.QueryDurationTrendHourlySql</c>, from <see cref="DurationTrendRouting.QueryDurationTrendHourlySql"/>
    /// with the $4 filter (the rollup groups by <c>database_name</c>, so the #1319 filter survives the routing).
    /// Chosen by <see cref="DurationTrendRouting.ResolveTier"/>. The bucket-width denominator leaves no unrated first point.
    /// </summary>
    public static readonly string QueryDurationTrendHourlySql =
        DurationTrendRouting.QueryDurationTrendHourlySql(withDatabaseFilter: true);

    /// <summary>
    /// Procedure-stats duration trend: elapsed ms/sec + executions/sec per BUCKET, <see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/>
    /// over <c>procedure_stats</c> with the viewer's $4 database filter (#4234). See <see cref="QueryDurationTrendSql"/> for the bucketing.
    ///
    /// <para>#3540 (V128): the interval is the collection's stored one, <c>MAX</c> over its rows, because a plan first seen in a steady pass
    /// (a TOP (150) readmission) carries 0 beside its siblings' real interval. MAX is 0 only when every row was unknowable (a restart),
    /// and <c>NULLIF</c> turns that 0 into NULL so the reader drops the point rather than render 0.00 ms/sec.
    /// NULL (a pre-V128 collection) falls back to the LAG over collection_time. No <c>ELSE 0</c>: the first row of a pre-V128 series is absent,
    /// not a fabricated 0.0, as V127 did for the wait trends. The builder states the rule once.</para>
    /// </summary>
    public static readonly string ProcedureDurationTrendSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("procedure_stats", withDatabaseFilter: true);

    /// <summary>The hourly-tier twin of <see cref="ProcedureDurationTrendSql"/> (#3653) over
    /// <c>procedure_stats_hourly</c> — <see cref="DurationTrendRouting.ProcedureDurationTrendHourlySql"/> with
    /// the $4 filter; see <see cref="QueryDurationTrendHourlySql"/>.</summary>
    public static readonly string ProcedureDurationTrendHourlySql =
        DurationTrendRouting.ProcedureDurationTrendHourlySql(withDatabaseFilter: true);

    /// <summary>
    /// Query Store duration trend: each interval's work, placed at the time it ran.
    ///
    /// <para>Query Store has no per-cycle DELTA columns. Its cumulative per-interval snapshots are re-fetched every cycle while the interval stays open,
    /// so summing them overcounts (#1841 tier 2). Dedup alone makes the chart worse: Query Store's default INTERVAL_LENGTH_MINUTES is 60 against a 5-minute
    /// cadence, so twelve snapshots collapse onto one collection_time and a 1-hour window renders a single point valued 0.
    /// The fix is the x-axis: <c>interval_start_time_utc</c> is the interval's start boundary converted to UTC at collection, so it shares collection_time's clock
    /// (Query Store's interval start_time and first_execution_time are <c>datetimeoffset</c>, normalized through <c>DateTimeOffset.UtcDateTime</c> by the collector).
    /// Deduped and placed at its start, each interval contributes its total once at the hour it ran.</para>
    ///
    /// <para>Rows with no interval start (collected before tier 2) cannot be reconstructed, so they are un-deduped at collection_time and still overstate.
    /// The arms split on <c>interval_start_time_utc IS NULL</c>, a partition with no overlap and no gap. Mirrors Lite's GetQueryStoreDurationTrendAsync.</para>
    /// <para>#2736: this is the fallback. The rank-over-raw costs the whole slab regardless of the window, so on stores with a materialized
    /// <c>query_store_stats_corrected_hourly</c> the read routes through <see cref="QueryStoreDurationTrendRollupSql"/> and this shape runs only
    /// where it is affordable. Its ±slab stays untouched (see <see cref="QueryStoreTrendRouting"/>).</para>
    /// <para>The rate is over the interval's own length (#4765): an interval that stored its end (<c>interval_end_time_utc</c>) is rated over end minus start.
    /// Query Store stores no row for an interval with no executions, so differencing against the previous stored interval reads too low after a quiet one.
    /// Only a row with no stored end keeps the gap, as <c>sample_interval_seconds</c> does for a pre-V128 collection (#3540).
    /// The table twin, the MCP reader and the rollup route's raw class carry the same expression, pinned identical to this one.</para>
    /// <para>The first placed interval carries NULL rates, not 0 (#3653, #3642), unless it stored its end: a row with no end has no gap to difference against,
    /// so the reader skips it. The rollup route's builder applies the same rule to its first raw bucket.</para>
    /// </summary>
    public const string QueryStoreDurationTrendSql = """
        WITH placed AS
        (
            /* Arm 1 (#1841 tier 2) — rows carrying the interval identity. Dedup to the interval's FINAL
               cumulative snapshot, then place it at interval_start_time_utc: the hour the work ran, not
               the cycle that last fetched it. Both halves are needed; see the remarks for why dedup alone
               collapses this series and placement alone leaves it inflated. */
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
                /* Windowed on the column this arm PLACES its points at (#1892), which inside the IS NOT NULL
                   guard below is what COALESCE(interval_start_time_utc, collection_time) resolves to anyway.
                   Filtering on collection_time here put a point outside the range the caller asked for, and
                   dropped the range's final interval because its closing fetch had not happened yet. */
                AND   interval_start_time_utc >= $2
                AND   interval_start_time_utc < $3
                /* Chunk-exclusion bounds only; see the slicer for why the floor is free and why the ceiling
                   is a month rather than tight. */
                AND   collection_time >= $2 - interval '1 day'
                AND   collection_time <= $3 + interval '30 days'
                AND   interval_start_time_utc IS NOT NULL
                AND   ($4::text[] IS NULL OR database_name = ANY($4))
            ) AS identified
            WHERE rn = 1

            UNION ALL

            /* Arm 2 — rows collected before tier 2. No interval start exists and none can be
               reconstructed, so these keep the pre-tier-2 treatment byte for byte: un-deduped, placed at
               collection_time, still overstating. The split is on IS NULL / IS NOT NULL, so the two arms
               partition the rows exactly — nothing counted twice, nothing dropped. The end is stated NULL:
               a row placed at its collection time is not measured from an interval start, so it keeps
               the gap to the previous point below (#4765). */
            SELECT
                collection_time AS point_time,
                CAST(NULL AS timestamp) AS interval_end_time_utc,
                execution_count,
                avg_duration_us,
                CAST(NULL AS timestamp) AS snapshot_time
            FROM query_store_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $3
            AND   interval_start_time_utc IS NULL
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        raw AS
        (
            SELECT
                point_time,
                SUM(execution_count * avg_duration_us / 1000.0) AS total_duration_ms,
                SUM(execution_count) AS total_executions,
                /* #4765: the interval's OWN length, its stored end less its start. Query Store stores no row
                   for an interval with no executions, so the gap to the previous stored point is the
                   interval's length PLUS every quiet interval before it. Only a point whose rows stored no
                   end (collected before the column) keeps that gap, as sample_interval_seconds does (#3540). */
                COALESCE(
                    extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))),
                    extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))
                ) AS interval_seconds,
                /* #8575: an interval whose end is still in the future is OPEN: it has run only until the newest snapshot that
                   stored one of its rows, so that is the time its totals cover. NULL for a closed interval, whose own
                   length stays the denominator. */
                CASE WHEN date_trunc('second', MAX(interval_end_time_utc)) > date_trunc('second', timezone('UTC', now()))
                     THEN extract(epoch FROM (date_trunc('second', MAX(snapshot_time)) - date_trunc('second', point_time)))
                END AS open_covered_seconds
            FROM placed
            GROUP BY point_time
        ),
        rated AS
        (
            /* #8575: an open interval is partial when its covered time is under its whole length. It is then rated over that
               covered time, and left unrated (NULL, so no rate below) when that is under 60 seconds: a rate over a few seconds is
               noise. A closed interval has no covered time and keeps its own interval_seconds. */
            SELECT
                point_time,
                total_duration_ms,
                total_executions,
                CASE WHEN open_covered_seconds < interval_seconds
                     THEN CASE WHEN open_covered_seconds >= 60 THEN open_covered_seconds END
                     ELSE interval_seconds
                END AS interval_seconds,
                CASE WHEN open_covered_seconds < interval_seconds THEN open_covered_seconds END AS covered_seconds
            FROM raw
        )
        SELECT
            point_time AS collection_time,
            CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second
        FROM rated
        ORDER BY point_time
        """;

    /// <summary>
    /// The rollup-routed Query Store duration trend (#2736): the materialized window portion from <c>query_store_stats_corrected_hourly</c>,
    /// the unmaterialized tail from the raw arms with tail-tight bounds instead of the fixed ±slab. Built by
    /// <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/>, the builder the MCP reader's twin uses, so browser and viewer agree on the same hour.
    /// $5 is the #1319 database filter (the corrected hourly groups by database_name). Chosen by <see cref="QueryStoreTrendRouting.ResolveAsync"/>.
    /// A store without the rollup keeps <see cref="QueryStoreDurationTrendSql"/>.
    /// $1 server_id, $2/$3 window, $4 the raw boundary (naive UTC), $5 database filter.
    /// </summary>
    public static readonly string QueryStoreDurationTrendRollupSql =
        QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter: true);

    /// <summary>
    /// The table-routed twin of <see cref="QueryStoreDurationTrendSql"/> (#4310 site 3): reads <c>query_store_interval_wide</c>, which already holds the latest
    /// snapshot per interval (<see cref="QueryStoreIntervalWide.UpsertSql"/>'s running-maximum guard), so arm 1's identity subquery and ROW_NUMBER drop out.
    /// Arm 2 (legacy rows with no <c>interval_start_time_utc</c>) reads the same table, as <see cref="ViewerDataService.QueryStoreTopTablePrefix"/> does for the grid's top read.
    /// <para>Arm 2's dedup is not a no-op here. A legacy row's identity (<see cref="QueryStoreIntervalWide.IdentityColumns"/>) carries no <c>collection_time</c>,
    /// so a legacy interval re-fetched across cycles keeps only its latest snapshot in the table, while this arm places every snapshot at its own
    /// collection_time and needs all of them. So <see cref="QueryStoreIntervalWide.ReadsTableAsync"/>'s clause 6 (this read passes LegacyRows.Refuse)
    /// refuses the table when the window holds any legacy row.</para>
    /// $1 server_id, $2 the gate's clamp (<see cref="QueryStoreIntervalWide.ClampedStart"/>), $3/$4 the caller's unclamped <c>endUtc</c>
    /// ($3 binds arm 1's placement filter, $4 arm 2's collection-time filter), $5 database filter.
    /// <para>The <c>first_execution_time</c> floor on arm 2 (#4605): neither the unique key (it leads with <c>server_id</c>) nor
    /// <c>idx_query_store_interval_wide_first_exec</c> serves <c>collection_time</c> or <c>interval_start_time_utc</c>, so both arms walked all of the server's rows.
    /// <c>first_execution_time</c> is a key column of the unique key, so <c>first_execution_time &gt;= $2 - </c><see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>
    /// filters entries before the heap and drops no row, because every stored row has
    /// <c>first_execution_time &gt; collection_time - (IntervalSpanMargin + MaxCatchup + MaxLookBack)</c> and
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> is that bound plus an hour (argued in <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>'s summary).</para>
    /// <para>Arm 1's range comes from the window itself (#5523). Its rows are placed by <c>interval_start_time_utc</c> in [$2, $3) and
    /// <c>first_execution_time</c> lies inside the interval, so <c>first_execution_time &gt;= $2 - </c><see cref="QueryStoreIntervalWide.IntervalStartSlackSql"/>
    /// and <c>first_execution_time &lt;= $3 + </c><see cref="QueryStoreIntervalWide.IntervalStartFirstExecMarginSql"/> (an interval spans at most a day, plus an hour of slack)
    /// hold for every row it returns. Microsoft documents <c>sys.query_store_runtime_stats.first_execution_time</c> as
    /// "First execution time for the query plan within the aggregation interval. This is the end time of the query execution."
    /// The purge-edge floor ran 26 hours below $2 and read a day of the server's rows more than the window holds.
    /// Arm 2 is placed by <c>collection_time</c> in [$2, $4], so it takes the upper twin, <c>first_execution_time &lt;= $4 + </c><see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/>.
    /// Static readonly because the interval literal is derived from that TimeSpan, and <c>$$"""</c> keeps <c>$1</c> literal.</para>
    /// </summary>
    public static readonly string QueryStoreDurationTrendTableSql = $$"""
        WITH placed AS
        (
            SELECT
                interval_start_time_utc AS point_time,
                interval_end_time_utc,
                execution_count,
                avg_duration_us,
                collection_time AS snapshot_time
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   interval_start_time_utc >= $2
            AND   interval_start_time_utc < $3
            AND   interval_start_time_utc IS NOT NULL
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.IntervalStartSlackSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))

            UNION ALL

            /* Arm 2 — legacy rows (no interval_start_time_utc). The table's upsert keeps only the LATEST
               snapshot per identity, and a legacy identity carries no collection_time, so this arm can only
               be trusted when the gate's clause 6 has already confirmed the window holds no such row — see
               ReadsTableAsync and QueryStoreDurationTrendTableSql's own remarks. Byte-identical to
               QueryStoreDurationTrendSql's own arm 2 apart from the source table. */
            SELECT
                collection_time AS point_time,
                CAST(NULL AS timestamp) AS interval_end_time_utc,
                execution_count,
                avg_duration_us,
                CAST(NULL AS timestamp) AS snapshot_time
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $4
            AND   interval_start_time_utc IS NULL
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $4 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        ),
        raw AS
        (
            SELECT
                point_time,
                SUM(execution_count * avg_duration_us / 1000.0) AS total_duration_ms,
                SUM(execution_count) AS total_executions,
                /* #4765: the interval's OWN length, its stored end less its start. Query Store stores no row
                   for an interval with no executions, so the gap to the previous stored point is the
                   interval's length PLUS every quiet interval before it. Only a point whose rows stored no
                   end (collected before the column) keeps that gap, as sample_interval_seconds does (#3540). */
                COALESCE(
                    extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))),
                    extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))
                ) AS interval_seconds,
                /* #8575: an interval whose end is still in the future is OPEN: it has run only until the newest snapshot that
                   stored one of its rows, so that is the time its totals cover. NULL for a closed interval, whose own
                   length stays the denominator. */
                CASE WHEN date_trunc('second', MAX(interval_end_time_utc)) > date_trunc('second', timezone('UTC', now()))
                     THEN extract(epoch FROM (date_trunc('second', MAX(snapshot_time)) - date_trunc('second', point_time)))
                END AS open_covered_seconds
            FROM placed
            GROUP BY point_time
        ),
        rated AS
        (
            /* #8575: an open interval is partial when its covered time is under its whole length. It is then rated over that
               covered time, and left unrated (NULL, so no rate below) when that is under 60 seconds: a rate over a few seconds is
               noise. A closed interval has no covered time and keeps its own interval_seconds. */
            SELECT
                point_time,
                total_duration_ms,
                total_executions,
                CASE WHEN open_covered_seconds < interval_seconds
                     THEN CASE WHEN open_covered_seconds >= 60 THEN open_covered_seconds END
                     ELSE interval_seconds
                END AS interval_seconds,
                CASE WHEN open_covered_seconds < interval_seconds THEN open_covered_seconds END AS covered_seconds
            FROM raw
        )
        SELECT
            point_time AS collection_time,
            CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second
        FROM rated
        ORDER BY point_time
        """;

    /// <summary>Execution-count trend: executions/sec per BUCKET from query_stats (#4234). It reads the interval as <see cref="QueryDurationTrendSql"/> does (#3653 A11):
    /// the stored <c>sample_interval_seconds</c>, 0 to NULL (unrated, left out of the bucket's numerator and denominator), and the LAG over <c>collection_time</c>
    /// only for a pre-V128 collection. It is its own text so the raw tier does not pay for the elapsed sum this chart does not plot, and it has no shared builder
    /// because it is the only raw trend that projects one rate. Static readonly because the interpolated <see cref="TrendBucketSql.OriginSql"/> is not a constant.
    /// $1 server_id, $2/$3 window (naive UTC), $4 database filter, $5 the bucket width in minutes. The database filter sits inside the aggregates (#5414 M1),
    /// as in <see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/>: a collection the chosen database had no rows in still counts its seconds,
    /// so the rate is the true per-second rate over the bucket.</summary>
    public static readonly string ExecutionCountTrendSql = $"""
        WITH {DurationTrendRouting.QueryExecutionCollectionsCte()},
        rated AS
        (
            SELECT
                collection_time,
                CASE WHEN interval_seconds > 0 THEN total_executions END AS rated_executions,
                CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds,
                CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second,
                matched_rows
            FROM raw
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            CAST(SUM(rated_executions) AS DOUBLE PRECISION) / SUM(rated_seconds) AS executions_per_second,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM rated
        WHERE EXISTS (SELECT 1 FROM rated WHERE matched_rows > 0)
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// Query-stats duration trend over [<paramref name="startUtc"/>, <paramref name="endUtc"/>], routed by <see cref="DurationTrendRouting.ResolveTier"/> (#3653):
    /// raw <c>query_stats</c> for a window raw can serve, <c>query_stats_hourly</c> otherwise. <paramref name="nowUtc"/> is the wall clock the age rule
    /// measures against, never the window's end (a two-hour window from ten days ago is not recent). It defaults to the real clock, and a test passes a fixed instant.
    /// </summary>
    public Task<QueryTrendSeries> GetQueryDurationTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? nowUtc = null, CancellationToken cancellationToken = default)
        => ReadRoutedDurationTrendAsync(
            QueryDurationTrendSql, QueryDurationTrendHourlySql, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            static rollups => rollups.QueryGrainHourly, serverId, startUtc, endUtc, databaseNames, nowUtc,
            coverIdleHours: false, executionRatePoints: null, cancellationToken);

    /// <summary>
    /// The query-stats duration trend and the execution-count trend from one statement (#8549): the duration statement's <c>executions_per_second</c>
    /// column (ordinal 2 on both tiers) is the Executions chart's value, so the Performance Trends tab reads the window once where
    /// <see cref="GetQueryDurationTrendAsync"/> beside <see cref="GetExecutionCountTrendAsync"/> reads it twice. The execution series equals what
    /// <see cref="GetExecutionCountTrendAsync"/> returns for the same arguments: the raw statements share the per-collection CTE, bucket expression,
    /// database match, <c>first_collection_time</c> and <c>collection_count</c>, and the hourly route is the same text. Each point sits at its duration
    /// point's instant with the rate as a double (not the truncated <see cref="QueryTrendPoint.ExecutionCount"/>), and carries the duration series' tier and coverage.
    /// </summary>
    public async Task<(QueryTrendSeries Duration, QueryTrendSeries Executions)> GetQueryDurationAndExecutionCountTrendsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? nowUtc = null, CancellationToken cancellationToken = default)
    {
        var executionRatePoints = new List<QueryTrendPoint>();
        var duration = await ReadRoutedDurationTrendAsync(
            QueryDurationTrendSql, QueryDurationTrendHourlySql, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            static rollups => rollups.QueryGrainHourly, serverId, startUtc, endUtc, databaseNames, nowUtc,
            coverIdleHours: false, executionRatePoints, cancellationToken);
        return (duration, duration with { Points = executionRatePoints });
    }

    /// <summary>Procedure-stats duration trend over the window — the procedure twin of
    /// <see cref="GetQueryDurationTrendAsync"/>, routed the same way over <c>procedure_stats_hourly</c>.</summary>
    public Task<QueryTrendSeries> GetProcedureDurationTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? nowUtc = null, CancellationToken cancellationToken = default)
        => ReadRoutedDurationTrendAsync(
            ProcedureDurationTrendSql, ProcedureDurationTrendHourlySql, TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView,
            static rollups => rollups.ProcedureGrainHourly, serverId, startUtc, endUtc, databaseNames, nowUtc,
            coverIdleHours: true, executionRatePoints: null, cancellationToken);

    /// <summary>
    /// The hourly-tier statement a routed trend runs (#3653 A6, #8821). The tier is decided over the legacy pair's coverage (the deeper of the two on an upgraded store),
    /// and the FROM-clause item is <see cref="RollupCoverage.StitchedRelationSql"/>: "collect.&lt;legacy&gt; AS f" unchanged (byte-equal to
    /// <paramref name="hourlySql"/>, the MCP reader's pinned constant), or the successor view, or the stitched form of both.
    /// The legacy view is frozen at the upgrade, so naming it alone leaves nothing past that date. Every chart on this tier goes through here, so the
    /// Executions chart cannot read a different relation than the Query Duration chart beside it.
    /// #10226: where the interval hourly alone serves the window and the io hourly reaches it (<see cref="RollupCoverage.IoServedHourlyFor"/>), the item is the io hourly,
    /// the relation <see cref="DarlingTrendReader"/>'s trend reads walk. Its text is never byte-equal to the legacy's, so it is always the builder's statement.
    /// </summary>
    private static string HourlyTrendSqlFor(RollupCoverage coverage, string hourlyView, string hourlySql, DateTime startUtc, bool coverIdleHours)
    {
        var hourlyFromClause = coverage.StitchedRelationSql(coverage.IoServedHourlyFor(hourlyView, startUtc), "f", startUtc, RollupCoverage.StitchTier.Hourly);
        /* #11226: the plan-cache trend sums its whole hours from the per-collection summary where it covers them, as the MCP reader does, so the
           Past week form does not walk the rollup's row per query per hour. The summary arm is always the builder's statement, never the pinned constant. */
        if (string.Equals(hourlyView, TimescaleSupport.QueryStatsHourlyView, StringComparison.Ordinal))
        {
            return DurationTrendRouting.BuildHourlyTrendSql(hourlyFromClause, withDatabaseFilter: true, coverIdleHours, fromSummary: true);
        }

        return string.Equals(hourlyFromClause, $"collect.{hourlyView} AS f", StringComparison.Ordinal)
            ? hourlySql
            : DurationTrendRouting.BuildHourlyTrendSql(hourlyFromClause, withDatabaseFilter: true, coverIdleHours);
    }

    /// <summary>
    /// The shared body of the two routed reads (#3653): probe what the store has materialized (<see cref="GetRollupAvailabilityAsync"/>), resolve the tier,
    /// run that tier's SQL, and describe the coverage. One method so the query and procedure trends cannot drift, as in the MCP reader's <c>ReadRoutedDurationTrendAsync</c>.
    /// <paramref name="coverIdleHours"/> (#5449, the procedure grain) adds the hours a collector run fell in with no raw row as zero work,
    /// because the procedure collector stores no row for an hour in which no procedure worked.
    /// <paramref name="hourlyAvailable"/> picks the grain's own availability flag: a store with the query rollup but not the procedure one
    /// (a failed ensure sweep, #1664) routes the procedure trend to raw.
    /// <para>The raw arm is bucketed (#4234, <see cref="ReadBucketedDurationTrendAsync"/>). The hourly arm is already one row per hour.</para>
    /// <para>#8549: <paramref name="executionRatePoints"/>, when given, receives the statement's <c>executions_per_second</c> column as a series of its own, on either tier.</para>
    /// </summary>
    private async Task<QueryTrendSeries> ReadRoutedDurationTrendAsync(
        string rawSql, string hourlySql, string hourlyView, string dailyView, Func<RollupAvailability, bool> hourlyAvailable,
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, DateTime? nowUtc,
        bool coverIdleHours, List<QueryTrendPoint>? executionRatePoints, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var tier = DurationTrendRouting.ResolveTier(
            startUtc, nowUtc ?? DateTime.UtcNow, hourlyAvailable(rollups), coverage.For(hourlyView, dailyView));

        List<QueryTrendPoint> points;
        var bucketMinutes = 0;
        DateTime? firstServedUtc;
        if (tier == RetentionTier.Raw)
        {
            (points, bucketMinutes, firstServedUtc) = await ReadBucketedDurationTrendAsync(
                rawSql, serverId, startUtc, endUtc, databaseNames,
                valueOrdinal: 1, executionsOrdinal: 2, firstCollectionTimeOrdinal: 4, collectionCountOrdinal: 6, executionRatePoints, cancellationToken);
        }
        else
        {
            points = await ReadTrendPointsAsync(
                HourlyTrendSqlFor(coverage, hourlyView, hourlySql, startUtc, coverIdleHours),
                serverId, startUtc, endUtc, databaseNames, valueOrdinal: 1, executionsOrdinal: 2, executionRatePoints, cancellationToken);
            firstServedUtc = points.Count > 0 ? points[0].CollectionTime : null;
        }
        /* A bucket start is not a collection the store held (#4234): "data begins" names the first served
           collection's own instant, the instant the MCP payload's effective_start names. */
        var rawRetentionApplies = hourlyAvailable(rollups);
        var (effectiveStart, truncated, startOlderThanTier) = DurationTrendRouting.DescribeCoverage(
            firstServedUtc, startUtc, DurationTrendRouting.TierFloorUtc(tier, rawRetentionApplies, nowUtc ?? DateTime.UtcNow));
        return new QueryTrendSeries(points, tier, effectiveStart, truncated, bucketMinutes, startOlderThanTier,
            DurationTrendRouting.TierKeepsDays(tier, rawRetentionApplies));
    }

    /// <summary>
    /// #4310 site 3's minimum window (ruling issuecomment-5836972848 item 5): below it the table's gate round trips (a second connection, a transaction,
    /// the coverage and floor probes) cost more than they save, so the read stays raw. It does not share <see cref="QueryStoreIntervalWide.GridWideMinWindow"/>
    /// because this query shape measured differently. 48 hours is the lower of the two measured wins (the table lost at 24h and won at 48h and 72h, #4310),
    /// and the crossover between 24h and 48h was not bisected.
    /// </summary>
    public static readonly TimeSpan QueryStoreDurationTrendMinWindow = TimeSpan.FromHours(48);

    /// <summary>
    /// Query Store duration trend over the window, routed through the corrected rollup where the store has one (#2736, <see cref="QueryStoreDurationTrendRollupSql"/>).
    /// The raw-only read is the fallback for stores without a materialized rollup, where it is affordable.
    /// <para>#3653: returns the series with its route and coverage (<see cref="QueryStoreTrendSeries"/>) so the chart can disclose what it served.
    /// The rollup's floor (<see cref="QueryStoreTrendRouting.QueryStoreTrendRoute.RollupFloorUtc"/>) otherwise goes unreported, and a seven-day chart on a store
    /// whose rollup was never backfilled plots the days it has under an axis that says seven. The MCP tool discloses this floor as <c>routing.unserved_before</c> (#2736).</para>
    /// <para>#4310 site 3: below <see cref="QueryStoreDurationTrendMinWindow"/> the read is the rollup route or raw. At or above it, and only when the store's schema is V145 or later,
    /// <see cref="QueryStoreIntervalWide.ReadsTableAsync"/> gets one chance to route the raw arm (never the rollup route) through <see cref="QueryStoreDurationTrendTableSql"/>.
    /// Any fault or a "no" leaves <paramref name="startUtc"/>/<paramref name="endUtc"/> on the raw read.
    /// <paramref name="literalEndUtc"/> is the gate's clause-4 input as on the grid: null for an open end (the WPF preset means "through now"), or a concrete instant for a custom range.
    /// The window check comes before the schema probe, so a short window costs no extra round trips.</para>
    /// </summary>
    public async Task<QueryStoreTrendSeries> GetQueryStoreDurationTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? literalEndUtc = null, CancellationToken cancellationToken = default)
    {
        var (_, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var route = await QueryStoreTrendRouting.ResolveAsync(coverage, _dataSource, cancellationToken);
        List<QueryTrendPoint> points;
        if (route.UseRollup)
        {
            points = await ReadQueryStoreRollupTrendAsync(route, serverId, startUtc, endUtc, databaseNames, cancellationToken);
        }
        else
        {
            List<QueryTrendPoint>? fromTable = null;
            if (endUtc - startUtc >= QueryStoreDurationTrendMinWindow)
            {
                var schemaVersion = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
                if (schemaVersion is int version && version >= QueryStoreIntervalWideMinSchemaVersion)
                {
                    fromTable = await TryReadQueryStoreDurationTrendFromTableAsync(
                        serverId, startUtc, endUtc, literalEndUtc, databaseNames, cancellationToken);
                }
            }

            points = fromTable ?? await ReadDurationTrendAsync(QueryStoreDurationTrendSql, serverId, startUtc, endUtc, databaseNames, cancellationToken);
        }

        /* Coverage the MCP tool's way: effective_start from the first served point (the shared rule, so the
           chart and the payload name the same instant), the unserved head from the route's measured floor. */
        var (effectiveStart, _) = DurationTrendRouting.DescribeCoverage(points.Count > 0 ? points[0].CollectionTime : null, startUtc);
        return new QueryStoreTrendSeries(points, route, effectiveStart, QueryStoreTrendRouting.UnservedBefore(route, startUtc));
    }

    /// <summary>
    /// #4310 site 3's gate and table read, on one connection in one read-only REPEATABLE READ transaction, as <see cref="TryGetQueryStoreTopQueriesFromTableAsync"/>
    /// does for the grid, so the gate's decision and the read it authorizes see one snapshot. Returns null (never an empty list) when the gate says raw,
    /// so the caller can tell "read raw instead" from "the table has nothing". Any fault opening the connection, starting the transaction, running the gate,
    /// or reading the table also returns null, except cancellation, which propagates.
    /// </summary>
    private async Task<List<QueryTrendPoint>?> TryReadQueryStoreDurationTrendFromTableAsync(
        int serverId, DateTime startUtc, DateTime endUtc, DateTime? literalEndUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

            await using (var readOnly = new Npgsql.NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* Stays on the clamp (ReadsTableAsync, not ResolveReadAsync): _wide can hold legacy NULL
               interval_start_time_utc rows (QueryStoreCollector.cs:805), which make the table differ from raw
               for this read, and below raw's floor they can't be checked without a probe that walks every
               server's rows. This is the one reader that passes LegacyRows.Refuse (clause 6): arm 2 places
               a legacy row at every collection_time it was stored at, and the table keeps one snapshot of it. */
            var (useTable, clampedStart) = await QueryStoreIntervalWide.ReadsTableAsync(
                connection, serverId, startUtc, endUtc, literalEndUtc, QueryStoreDurationTrendMinWindow,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, logger: null, legacyRows: QueryStoreIntervalWide.LegacyRows.Refuse,
                cancellationToken, inTransaction: true);
            if (!useTable)
            {
                return null;
            }

            var items = new List<QueryTrendPoint>();
            await using var command = new Npgsql.NpgsqlCommand(QueryStoreDurationTrendTableSql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds };
            command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(clampedStart, DateTimeKind.Unspecified) });
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(1))
                {
                    continue;
                }

                items.Add(new QueryTrendPoint
                {
                    CollectionTime = reader.GetDateTime(0),
                    Value = Convert.ToDouble(reader.GetValue(1)),
                    ExecutionCount = reader.IsDBNull(2) ? 0 : (long)Convert.ToDouble(reader.GetValue(2)),
                });
            }

            return items;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            System.Diagnostics.Trace.TraceWarning($"#4310 Query Store duration trend table read fell back to raw: {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>The rollup-routed read (#2736): <see cref="QueryStoreDurationTrendRollupSql"/> with the route's
    /// raw boundary as $4 and the database filter as $5.</summary>
    private async Task<List<QueryTrendPoint>> ReadQueryStoreRollupTrendAsync(
        QueryStoreTrendRouting.QueryStoreTrendRoute route, int serverId, DateTime startUtc, DateTime endUtc,
        IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var items = new List<QueryTrendPoint>();

        await using var command = _dataSource.CreateCommand(QueryStoreDurationTrendRollupSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(route.RawStartUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* #3541 A12: the shared builder returns NULL rates for a raw-arm point that opens the window (its
               LAG has nothing to difference against); a rollup point is always rated over its bucket width
               (#3653 A8). A chart has nowhere to draw "unknown", so the point is skipped here rather than
               coerced to the 0 it used to be plotted as. */
            if (reader.IsDBNull(1))
                continue;

            items.Add(new QueryTrendPoint
            {
                CollectionTime = reader.GetDateTime(0),
                Value = Convert.ToDouble(reader.GetValue(1)),
                ExecutionCount = reader.IsDBNull(2) ? 0 : (long)Convert.ToDouble(reader.GetValue(2)),
            });
        }

        return items;
    }

    /// <summary>
    /// Shared reader for the three duration trends (same column shape: collection_time, value/sec, executions/sec).
    /// Value is column 1, and ExecutionCount is column 2 truncated to long (Lite's <c>(long)ToDouble(…)</c>).
    /// </summary>
    private Task<List<QueryTrendPoint>> ReadDurationTrendAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
        => ReadTrendPointsAsync(sql, serverId, startUtc, endUtc, databaseNames, valueOrdinal: 1, executionsOrdinal: 2, executionRatePoints: null, cancellationToken);

    /// <summary>
    /// The one loop every trend read here goes through. <paramref name="valueOrdinal"/> is the column plotted as <see cref="QueryTrendPoint.Value"/>,
    /// <paramref name="executionsOrdinal"/> the column carried as <see cref="QueryTrendPoint.ExecutionCount"/>, or null for a series with none.
    /// The ordinal is a parameter because the execution-count trend's hourly route reads the duration trend's rollup statement and plots its second column.
    /// <paramref name="executionRatePoints"/> (#8549), when given, receives that column as a series of its own: one point per kept row, at the row's instant, with the rate as a double.
    /// </summary>
    private async Task<List<QueryTrendPoint>> ReadTrendPointsAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames,
        int valueOrdinal, int? executionsOrdinal, List<QueryTrendPoint>? executionRatePoints, CancellationToken cancellationToken)
    {
        var items = new List<QueryTrendPoint>();

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A NULL rate is an unknowable interval — a collection whose stored sample_interval_seconds is 0 (a
               restart pass, #3540 V128; every raw trend here reads the stored interval since #3653 A11), or the
               first collection of a pre-V128 stretch, whose LAG has nothing to difference against (#3653, every
               raw trend here since the ELSE 0 came out). The point is SKIPPED, not read as 0
               and not interpolated across: a chart has nowhere to draw "unknown", and the fabricated quiet
               instant it used to plot dragged every series' opening toward zero. The hourly tier never
               produces one (its denominator is the bucket width), so this is a no-op on that route. */
            if (reader.IsDBNull(valueOrdinal))
            {
                continue;
            }

            items.Add(new QueryTrendPoint
            {
                CollectionTime = reader.GetDateTime(0),
                Value = Convert.ToDouble(reader.GetValue(valueOrdinal)),
                ExecutionCount = executionsOrdinal is int executions && !reader.IsDBNull(executions)
                    ? (long)Convert.ToDouble(reader.GetValue(executions))
                    : 0,
            });

            if (executionRatePoints is not null && executionsOrdinal is int rate && !reader.IsDBNull(rate))
            {
                executionRatePoints.Add(new QueryTrendPoint
                {
                    CollectionTime = reader.GetDateTime(0),
                    Value = Convert.ToDouble(reader.GetValue(rate)),
                });
            }
        }

        return items;
    }

    /// <summary>
    /// #4234: the raw tier's bucketed reader for the three delta-based trends, the pattern of <see cref="GetWaitStatsTrendsByTypesAsync"/> (PR #4304).
    /// Computes the auto bucket width against <see cref="TrendBudget.Chart"/>'s per-series point budget, runs <paramref name="sql"/>
    /// (a <see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/> statement or <see cref="ExecutionCountTrendSql"/>), and buffers every row to apply one timestamp rule.
    /// A bucket is stamped at its own <c>first_collection_time</c> only when every bucket returned held exactly one collection
    /// (<paramref name="collectionCountOrdinal"/> == 1 throughout). One merged bucket anywhere keeps <c>bucket_start</c> for every point, so a series never mixes on-grid and off-grid timestamps.
    /// A NULL value is a bucket with nothing rated (#3541 A12) and is skipped, as in <see cref="ReadTrendPointsAsync"/>.
    /// <paramref name="executionRatePoints"/> (#8549), when given, receives the <paramref name="executionsOrdinal"/> column as a series of its own, stamped by the same rule.
    /// A bucket's two rates share one denominator, so they are NULL together and the two series keep the same buckets.
    /// </summary>
    private async Task<(List<QueryTrendPoint> Points, int BucketMinutes, DateTime? FirstServedUtc)> ReadBucketedDurationTrendAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames,
        int valueOrdinal, int? executionsOrdinal, int firstCollectionTimeOrdinal, int collectionCountOrdinal,
        List<QueryTrendPoint>? executionRatePoints, CancellationToken cancellationToken)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var rows = new List<(DateTime BucketStart, DateTime FirstCollectionTime, double Value, double? ExecutionsPerSecond)>();
        var everyBucketSingleton = true;

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = bucketMinutes });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A NULL rate is a bucket with nothing rated in it (#3541 A12, at the bucket level since #4234's
               bucketing): every collection the bucket held was unrated (a restart, or the window's first
               pre-V128 collection with no LAG). Skipped, not read as 0 — a chart has nowhere to draw "unknown". */
            if (reader.IsDBNull(valueOrdinal))
            {
                continue;
            }

            if (reader.GetInt64(collectionCountOrdinal) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.GetDateTime(firstCollectionTimeOrdinal),
                Convert.ToDouble(reader.GetValue(valueOrdinal)),
                executionsOrdinal is int executions && !reader.IsDBNull(executions)
                    ? Convert.ToDouble(reader.GetValue(executions))
                    : null));
        }

        var items = new List<QueryTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            var pointTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart;
            items.Add(new QueryTrendPoint
            {
                CollectionTime = pointTime,
                Value = row.Value,
                ExecutionCount = (long)(row.ExecutionsPerSecond ?? 0),
            });

            if (row.ExecutionsPerSecond is double rate)
            {
                executionRatePoints?.Add(new QueryTrendPoint { CollectionTime = pointTime, Value = rate });
            }
        }

        return (items, everyBucketSingleton ? 0 : bucketMinutes, rows.Count > 0 ? rows[0].FirstCollectionTime : (DateTime?)null);
    }

    /// <summary>
    /// Execution-count trend over the window (a single value column, no ExecutionCount), routed like <see cref="GetQueryDurationTrendAsync"/> (#3653):
    /// raw <see cref="ExecutionCountTrendSql"/> (bucketed, #4234) for a window raw can serve, else the hourly statement the duration trend runs
    /// (<see cref="QueryDurationTrendHourlySql"/> over the same stitched relation, #8821), plotting its <c>executions_per_second</c> column.
    /// For a caller that wants the execution series alone. The Performance Trends tab takes the pair from
    /// <see cref="GetQueryDurationAndExecutionCountTrendsAsync"/> (#8549), which returns this same series.
    /// </summary>
    public async Task<QueryTrendSeries> GetExecutionCountTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? nowUtc = null, CancellationToken cancellationToken = default)
    {
        var (rollups, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var tier = DurationTrendRouting.ResolveTier(
            startUtc, nowUtc ?? DateTime.UtcNow, rollups.QueryGrainHourly,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));

        List<QueryTrendPoint> points;
        var bucketMinutes = 0;
        DateTime? firstServedUtc;
        if (tier == RetentionTier.Raw)
        {
            (points, bucketMinutes, firstServedUtc) = await ReadBucketedDurationTrendAsync(
                ExecutionCountTrendSql, serverId, startUtc, endUtc, databaseNames,
                valueOrdinal: 1, executionsOrdinal: null, firstCollectionTimeOrdinal: 2, collectionCountOrdinal: 3, executionRatePoints: null, cancellationToken);
        }
        else
        {
            /* #8821: the same relation the Query Duration chart reads (the stitched legacy and successor hourly), not the frozen legacy view alone. */
            points = await ReadTrendPointsAsync(
                HourlyTrendSqlFor(coverage, TimescaleSupport.QueryStatsHourlyView, QueryDurationTrendHourlySql, startUtc, coverIdleHours: false),
                serverId, startUtc, endUtc, databaseNames, valueOrdinal: 2, executionsOrdinal: null, executionRatePoints: null, cancellationToken);
            firstServedUtc = points.Count > 0 ? points[0].CollectionTime : null;
        }
        /* A bucket start is not a collection the store held (#4234): "data begins" names the first served
           collection's own instant, the instant the MCP payload's effective_start names. */
        var (effectiveStart, truncated, startOlderThanTier) = DurationTrendRouting.DescribeCoverage(
            firstServedUtc, startUtc, DurationTrendRouting.TierFloorUtc(tier, rollups.QueryGrainHourly, nowUtc ?? DateTime.UtcNow));
        return new QueryTrendSeries(points, tier, effectiveStart, truncated, bucketMinutes, startOlderThanTier,
            DurationTrendRouting.TierKeepsDays(tier, rollups.QueryGrainHourly));
    }
}
