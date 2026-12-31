/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One point on a Performance Trends chart (Lite's <c>QueryTrendPoint</c>). CollectionTime is naive UTC, drawn in
/// <see cref="ViewerTimeHelper.CurrentDisplayZone"/> (#4766).
/// </summary>
public sealed class QueryTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public double Value { get; set; }
    public long ExecutionCount { get; set; }

    /// <summary>A Query Store point that was read only in part, which the chart marks with a ring (#13975).</summary>
    public bool Partial { get; set; }
}

/// <summary>One routed Performance Trends series and what it covers (#3653).</summary>
/// <param name="Points">The plotted points, oldest first. A NULL-rate row is not among them.</param>
/// <param name="Tier">The tier <see cref="DurationTrendRouting.ResolveTier"/> picked.</param>
/// <param name="EffectiveStartUtc">The first served point, or the requested start when nothing came back or that point began before it.</param>
/// <param name="Truncated">The head is more than <see cref="DurationTrendRouting.TruncationSlack"/> after the requested start.</param>
/// <param name="BucketMinutes">The raw tier's bucket width (#4234), or 0 when every point is one collection.</param>
/// <param name="StartOlderThanTier">Truncated and older than the tier keeps (#7416): only then may the chart say it aged out.</param>
/// <param name="TierKeepsDays">Days the tier keeps, or null for everything (<see cref="DurationTrendRouting.TierKeepsDays"/>).</param>
/// <param name="NewestHoursCanBeMissing">The hourly rollup answered alone and its end is unknown (#13401).</param>
/// <param name="NewestHoursFromRaw">The hours the rollup has not built come from the raw rows (#13401).</param>
public sealed record QueryTrendSeries(List<QueryTrendPoint> Points, RetentionTier Tier, DateTime EffectiveStartUtc, bool Truncated, int BucketMinutes = 0,
    bool StartOlderThanTier = false, int? TierKeepsDays = null, bool NewestHoursCanBeMissing = false, bool NewestHoursFromRaw = false)
{
    /// <summary>The payload word for the tier — <see cref="DurationTrendRouting.SourceWord"/>, so the chart and the tool use one vocabulary.</summary>
    public string Source => DurationTrendRouting.SourceWord(Tier);

    /// <summary>An empty raw series with nothing to describe — the shape the untouched reads return so every caller handles one type.</summary>
    public static QueryTrendSeries Empty(DateTime startUtc) => new(new List<QueryTrendPoint>(), RetentionTier.Raw, startUtc, false);
}

/// <summary>
/// The Query Store duration trend and its coverage (#3653). Not a <see cref="QueryTrendSeries"/> because it reads
/// rollup below a materialization watermark and raw above, which one <see cref="RetentionTier"/> cannot describe (#2736).
/// </summary>
/// <param name="Points">The plotted points, oldest first. The first united point (NULL rate, #3541) is not among them.</param>
/// <param name="Route">The route the read took: raw-only, or rollup below <c>RawStartUtc</c> and raw from it.</param>
/// <param name="EffectiveStartUtc">The first served point, or the requested start when nothing came back or that point began before it.</param>
/// <param name="UnservedBeforeUtc">
/// The rollup's floor when above the requested start (<see cref="QueryStoreTrendRouting.UnservedBefore"/>), else null.
/// The chart discloses on this, not <c>Truncated</c>, as a late first point can just mean a quiet server.
/// </param>
/// <param name="RawStartUtc">#13010: where the served rows start when raw or the interval table answered and holds only part of the window, else null.</param>
/// <param name="FromTable">#13062: the interval table answered. Its points have raw's grain.</param>
/// <param name="FromIntervalTotals">#13117: the hourly interval totals answered the whole range, each interval counted once. <c>Route</c> is raw-only then: no seam.</param>
/// <param name="PartialPoints">#13950: how many points of the range were read only in part (<see cref="QueryStorePartialPoints.Count"/>). An unrated one counts, though it is not in <c>Points</c>.</param>
public sealed record QueryStoreTrendSeries(
    List<QueryTrendPoint> Points, QueryStoreTrendRouting.QueryStoreTrendRoute Route, DateTime EffectiveStartUtc, DateTime? UnservedBeforeUtc, DateTime? RawStartUtc = null, bool FromTable = false, bool FromIntervalTotals = false, int PartialPoints = 0)
{
    /// <summary>A drawn point has a ring, so the note says so (#13975).</summary>
    public bool HasMarkedPoint => Points.Exists(p => p.Partial);

    /// <summary>What served the chart: <see cref="QueryStoreTrendRouting.SourceWord"/> (<c>rollup+raw</c> / <c>raw</c>), the tool's own words, or the table that answered.</summary>
    public string Source => FromIntervalTotals ? QueryStoreTrendHourlyRead.SourceWord : FromTable ? "interval table" : QueryStoreTrendRouting.SourceWord(Route);

    /// <summary>#13062: an hour of the rollup is drawn. It holds the running total of each interval collected in that hour, so an interval collected in two hours counts in both.</summary>
    public bool CountsStraddlingIntervalsTwice => Route.UseRollup && Points.Count > 0 && Points[0].CollectionTime < Route.RawStartUtc;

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
    /// Query-stats duration trend per bucket (<see cref="DurationTrendRouting.BuildBucketedRawTrendSql"/>, #4234), with the
    /// $4 database filter. The reader stamps a bucket at its own first collection when every bucket held one.
    /// </summary>
    public static readonly string QueryDurationTrendSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("query_stats", withDatabaseFilter: true);

    /// <summary>
    /// The hourly-tier twin of <see cref="QueryDurationTrendSql"/> (#3653), with the $4 filter, which the rollup keeps by
    /// grouping on <c>database_name</c> (#1319).
    /// </summary>
    public static readonly string QueryDurationTrendHourlySql =
        DurationTrendRouting.QueryDurationTrendHourlySql(withDatabaseFilter: true);

    /// <summary>
    /// Procedure-stats twin of <see cref="QueryDurationTrendSql"/> (#4234). The interval is the collection's <c>MAX</c>
    /// because a plan readmitted in a steady pass carries 0 beside its siblings' real interval (#3540). A pre-V128
    /// collection uses the LAG, and its first row is absent, not 0.0.
    /// </summary>
    public static readonly string ProcedureDurationTrendSql =
        DurationTrendRouting.BuildBucketedRawTrendSql("procedure_stats", withDatabaseFilter: true);

    /// <summary>The hourly-tier twin of <see cref="ProcedureDurationTrendSql"/> (#3653) over
    /// <c>procedure_stats_hourly</c> — <see cref="DurationTrendRouting.ProcedureDurationTrendHourlySql"/> with
    /// the $4 filter; see <see cref="QueryDurationTrendHourlySql"/>.</summary>
    public static readonly string ProcedureDurationTrendHourlySql =
        DurationTrendRouting.ProcedureDurationTrendHourlySql(withDatabaseFilter: true);

    /// <summary>
    /// Query Store duration trend: Query Store re-fetches cumulative per-interval snapshots, so each interval is deduped to
    /// its last and placed at <c>interval_start_time_utc</c> (#1841). Rows with no interval start stay at collection_time
    /// and overstate. The rate is over the interval's own stored end (#4765), as a quiet interval has no row. The first
    /// placed interval with no end has a NULL rate (#3653). Fallback for stores with no corrected hourly (#2736).
    /// </summary>
    public static readonly string QueryStoreDurationTrendSql = $"""
        WITH {QueryStoreTrendOpenInterval.Ctes},
        placed AS
        (
            /* Arm 1 (#1841 tier 2) — rows carrying the interval identity. Dedup to the interval's FINAL
               cumulative snapshot, then place it at interval_start_time_utc: the hour the work ran, not
               the cycle that last fetched it. Both halves are needed; see the remarks for why dedup alone
               collapses this series and placement alone leaves it inflated. */
            SELECT
                database_name,
                interval_start_time_utc AS point_time,
                interval_end_time_utc,
                execution_count,
                avg_duration_us,
                snapshot_time
            FROM
            (
                SELECT
                    database_name,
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
                /* #13035: an interval that started before $2 and ends after it belongs to the answer. The one-day bound is
                   the longest INTERVAL_LENGTH_MINUTES, and a row that stored no end counts from its start. */
                AND   interval_start_time_utc >= $2 - interval '1 day'
                AND   (interval_start_time_utc >= $2 OR interval_end_time_utc > $2)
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
                database_name,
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
        {QueryStoreTrendOpenInterval.PerDatabaseSql("placed", "SUM(p.execution_count * p.avg_duration_us / 1000.0)", "SUM(p.execution_count)", " AND ($4::text[] IS NULL OR database_name = ANY($4))")},
        raw AS
        (
            SELECT
                point_time,
                SUM(duration_ms) AS total_duration_ms,
                SUM(executions) AS total_executions,
                /* #4765: the interval's OWN length, its stored end less its start. Query Store stores no row
                   for an interval with no executions, so the gap to the previous stored point is the
                   interval's length PLUS every quiet interval before it. Only a point whose rows stored no
                   end (collected before the column) keeps that gap, as sample_interval_seconds does (#3540). */
                COALESCE(
                    extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))),
                    extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))
                ) AS interval_seconds,
                /* #13895: the shortest covered time of the databases whose interval was not read after its end or that holds a part of a skipped range (#13927). NULL when there is none. */
                MIN(open_covered_seconds) AS open_covered_seconds,
                MAX(interval_end_time_utc) AS interval_end
            FROM per_database
            GROUP BY point_time
        ),
        rated AS
        (
            /* #8575: a rate over under 60 seconds is noise. One open database under that leaves the point unrated (NULL, so no rate
               below), because a rate without that database's work would look complete. */
            SELECT
                point_time,
                total_duration_ms,
                total_executions,
                CASE WHEN open_covered_seconds IS NULL OR open_covered_seconds >= 60 THEN interval_seconds END AS interval_seconds,
                open_covered_seconds,
                interval_end
            FROM raw
        )
        SELECT
            point_time AS collection_time,
            CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second,
            open_covered_seconds AS covered_seconds,
            interval_end
        FROM rated
        ORDER BY point_time
        """;

    /// <summary>
    /// The rollup-routed Query Store duration trend (#2736), from <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/> so
    /// browser and viewer agree. $1 server_id, $2/$3 window, $4 raw boundary (naive UTC), $5 database filter (#1319).
    /// </summary>
    public static readonly string QueryStoreDurationTrendRollupSql =
        QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter: true);

    /// <summary>
    /// The table-routed twin of <see cref="QueryStoreDurationTrendSql"/> (#4310) over <c>query_store_interval_wide</c>.
    /// The table keeps only the latest legacy snapshot per interval, so its points are wrong for a window with a legacy row:
    /// <c>has_legacy</c> is true then, also below raw's floor (#13062), and the reader discards them. $1 server_id, $2 the plan's read start, $3/$4 unclamped end, $5 database.
    /// The <c>first_execution_time</c> bounds let the unique key filter rows without dropping any (#4605, #5523,
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>).
    /// </summary>
    public static readonly string QueryStoreDurationTrendTableSql = $$"""
        WITH {{QueryStoreTrendOpenInterval.Ctes}},
        placed AS
        (
            SELECT
                database_name,
                interval_start_time_utc AS point_time,
                interval_end_time_utc,
                execution_count,
                avg_duration_us,
                collection_time AS snapshot_time
            FROM query_store_interval_wide
            WHERE server_id = $1
            /* #13035: an interval that started before $2 and ends after it belongs to the answer. The one-day bound is
               the longest INTERVAL_LENGTH_MINUTES, and a row that stored no end counts from its start. */
            AND   interval_start_time_utc >= $2 - interval '1 day'
            AND   (interval_start_time_utc >= $2 OR interval_end_time_utc > $2)
            AND   interval_start_time_utc < $3
            AND   interval_start_time_utc IS NOT NULL
            AND   first_execution_time >= $2 - interval '1 day' - {{QueryStoreIntervalWide.IntervalStartSlackSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))

            UNION ALL

            /* Arm 2 — legacy rows (no interval_start_time_utc). The table's upsert keeps only the LATEST
               snapshot per identity, so any row here makes has_legacy true. One collected at or after $4 counts too:
               an earlier snapshot of it may have been collected inside the window. */
            SELECT
                database_name,
                collection_time AS point_time,
                CAST(NULL AS timestamp) AS interval_end_time_utc,
                execution_count,
                avg_duration_us,
                CAST(NULL AS timestamp) AS snapshot_time
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   interval_start_time_utc IS NULL
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $4 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        ),
        {{QueryStoreTrendOpenInterval.PerDatabaseSql("placed", "SUM(p.execution_count * p.avg_duration_us / 1000.0)", "SUM(p.execution_count)", " AND ($5::text[] IS NULL OR database_name = ANY($5))")}},
        raw AS
        (
            SELECT
                point_time,
                SUM(duration_ms) AS total_duration_ms,
                SUM(executions) AS total_executions,
                /* #4765: the interval's OWN length, its stored end less its start. Query Store stores no row
                   for an interval with no executions, so the gap to the previous stored point is the
                   interval's length PLUS every quiet interval before it. Only a point whose rows stored no
                   end (collected before the column) keeps that gap, as sample_interval_seconds does (#3540). */
                COALESCE(
                    extract(epoch FROM (date_trunc('second', MAX(interval_end_time_utc)) - date_trunc('second', point_time))),
                    extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time))))
                ) AS interval_seconds,
                /* #13895: the shortest covered time of the databases whose interval was not read after its end or that holds a part of a skipped range (#13927). NULL when there is none. */
                MIN(open_covered_seconds) AS open_covered_seconds,
                MAX(interval_end_time_utc) AS interval_end,
                /* On every point, so the range is read once. */
                bool_or(bool_or(snapshot_time IS NULL)) OVER () AS has_legacy
            FROM per_database
            GROUP BY point_time
        ),
        rated AS
        (
            /* #8575: a rate over under 60 seconds is noise. One open database under that leaves the point unrated (NULL, so no rate
               below), because a rate without that database's work would look complete. */
            SELECT
                point_time,
                total_duration_ms,
                total_executions,
                CASE WHEN open_covered_seconds IS NULL OR open_covered_seconds >= 60 THEN interval_seconds END AS interval_seconds,
                has_legacy,
                open_covered_seconds,
                interval_end
            FROM raw
        )
        SELECT
            point_time AS collection_time,
            CASE WHEN interval_seconds > 0 THEN total_duration_ms / interval_seconds END AS duration_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second,
            has_legacy,
            open_covered_seconds AS covered_seconds,
            interval_end
        FROM rated
        WHERE point_time < $3
        ORDER BY point_time
        """;

    /// <summary>
    /// Execution-count trend, executions/sec per bucket from query_stats (#4234, #3653). Its own text so it skips the elapsed
    /// sum. The database filter sits inside the aggregates so a collection with no rows for it still counts its seconds
    /// (#5414). $1 server_id, $2/$3 window (naive UTC), $4 database filter, $5 bucket minutes.
    /// </summary>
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
    /// Query-stats duration trend, routed raw or hourly by <see cref="DurationTrendRouting.ResolveTier"/> (#3653).
    /// <paramref name="nowUtc"/> is the wall clock for the age rule, not the window end. Tests pass a fixed instant.
    /// </summary>
    public Task<QueryTrendSeries> GetQueryDurationTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? nowUtc = null, CancellationToken cancellationToken = default)
        => ReadRoutedDurationTrendAsync(
            QueryDurationTrendSql, QueryDurationTrendHourlySql, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            static rollups => rollups.QueryGrainHourly, serverId, startUtc, endUtc, databaseNames, nowUtc,
            coverIdleHours: false, executionRatePoints: null, cancellationToken);

    /// <summary>
    /// The duration and execution-count trends from one statement, reading the window once (#8549). The execution series
    /// equals <see cref="GetExecutionCountTrendAsync"/>'s, but its rate is a double, not the truncated
    /// <see cref="QueryTrendPoint.ExecutionCount"/>.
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
    /// The hourly statement of a routed trend (#3653, #8821), over <see cref="RollupCoverage.StitchedRelationSql"/> because
    /// the legacy view is frozen at the upgrade, or the io hourly where it reaches the window (#10226).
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

    /// <summary>Where the rollup behind an hourly trend ends, or null when that is unknown.</summary>
    private static DateTime? HourlyTrendEndUtc(RollupCoverage coverage, string hourlyView, DateTime startUtc) =>
        coverage.HourlyEndCeiling(coverage.IoServedHourlyFor(hourlyView, startUtc), startUtc);

    /// <summary>
    /// The hourly tier's points: the rollup's hours, then the hours it has not built from <paramref name="rawTable"/> (#13401).
    /// </summary>
    private async Task<List<QueryTrendPoint>> ReadHourlyTrendWithRawTailAsync(
        RollupCoverage coverage, string hourlyView, string dailyView, string hourlySql, string rawTable,
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, bool coverIdleHours,
        int valueOrdinal, int? executionsOrdinal, List<QueryTrendPoint>? executionRatePoints, CancellationToken cancellationToken)
    {
        const int hourMinutes = 60;
        var split = TrendRawTail.StartUtc(
            HourlyTrendEndUtc(coverage, hourlyView, startUtc), coverage.For(hourlyView, dailyView).RawOldestUtc, startUtc, endUtc, hourMinutes);

        async Task<List<QueryTrendPoint>> ReadPartAsync(TrendRawTail.Part part)
        {
            /* The procedure tables hold no row for a collection in which nothing ran, so only their unfiltered text answers the idle ones. */
            var unfiltered = part.EveryRow && coverIdleHours;
            var sql = part.Raw
                ? DurationTrendRouting.BuildBucketedRawTrendSql(rawTable, withDatabaseFilter: !unfiltered)
                : unfiltered
                    ? DurationTrendRouting.BuildHourlyTrendSql(
                        coverage.StitchedRelationSql(coverage.IoServedHourlyFor(hourlyView, startUtc), "f", startUtc, RollupCoverage.StitchTier.Hourly),
                        withDatabaseFilter: false, coverIdleHours)
                    : HourlyTrendSqlFor(coverage, hourlyView, hourlySql, startUtc, coverIdleHours);
            var rates = executionRatePoints is null ? null : new List<QueryTrendPoint>();
            var points = await ReadTrendPointsAsync(
                sql, serverId, part.StartUtc, part.EndUtc, part.EveryRow ? null : databaseNames, valueOrdinal, executionsOrdinal, rates, cancellationToken,
                withDatabaseFilter: !unfiltered, bucketMinutes: part.Raw ? hourMinutes : null);
            if (rates is not null)
            {
                executionRatePoints!.AddRange(part.EveryRow ? rates.ConvertAll(WithoutWork) : rates);
            }

            return points;
        }

        var joined = await TrendRawTail.ReadAsync(split, startUtc, endUtc, ReadPartAsync, WithoutWork);
        /* The hourly part can be read again after the raw one. */
        executionRatePoints?.Sort(static (a, b) => a.CollectionTime.CompareTo(b.CollectionTime));
        return joined;
    }

    private static QueryTrendPoint WithoutWork(QueryTrendPoint point) => new() { CollectionTime = point.CollectionTime };

    /// <summary>
    /// Shared body of the routed query and procedure trends (#3653). <paramref name="coverIdleHours"/> adds idle collector
    /// hours as zero, since the procedure collector stores no row for them (#5449). <paramref name="hourlyAvailable"/> is the
    /// grain's own flag, as one rollup can be missing (#1664). <paramref name="executionRatePoints"/> receives the rate (#8549).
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
        DateTime? hourlyEndUtc = null;
        if (tier == RetentionTier.Raw)
        {
            (points, bucketMinutes, firstServedUtc) = await ReadBucketedDurationTrendAsync(
                rawSql, serverId, startUtc, endUtc, databaseNames,
                valueOrdinal: 1, executionsOrdinal: 2, firstCollectionTimeOrdinal: 4, collectionCountOrdinal: 6, executionRatePoints, cancellationToken);
        }
        else
        {
            hourlyEndUtc = HourlyTrendEndUtc(coverage, hourlyView, startUtc);
            points = await ReadHourlyTrendWithRawTailAsync(
                coverage, hourlyView, dailyView, hourlySql, coverIdleHours ? "procedure_stats" : "query_stats", serverId, startUtc, endUtc, databaseNames,
                coverIdleHours, valueOrdinal: 1, executionsOrdinal: 2, executionRatePoints, cancellationToken);
            firstServedUtc = points.Count > 0 ? points[0].CollectionTime : null;
        }
        /* A bucket start is not a collection the store held (#4234): "data begins" names the first served
           collection's own instant, the instant the MCP payload's effective_start names. */
        var rawRetentionApplies = hourlyAvailable(rollups);
        var (effectiveStart, truncated, startOlderThanTier) = DurationTrendRouting.DescribeCoverage(
            firstServedUtc, startUtc, DurationTrendRouting.TierFloorUtc(tier, rawRetentionApplies, nowUtc ?? DateTime.UtcNow));
        return new QueryTrendSeries(points, tier, effectiveStart, truncated, bucketMinutes, startOlderThanTier,
            DurationTrendRouting.TierKeepsDays(tier, rawRetentionApplies), NewestHoursCanBeMissing: tier != RetentionTier.Raw && hourlyEndUtc is null,
            NewestHoursFromRaw: hourlyEndUtc < endUtc);
    }

    /// <summary>
    /// Minimum window for the table read (#4310): below it the gate's round trips cost more than they save. Separate from
    /// <see cref="QueryStoreIntervalWide.GridWideMinWindow"/> because this query shape measures differently.
    /// </summary>
    public static readonly TimeSpan QueryStoreDurationTrendMinWindow = TimeSpan.FromHours(48);

    /// <summary>
    /// Query Store duration trend, from the hourly interval totals where they hold the range (#13117). Else the corrected rollup (#2736), which counts an
    /// interval collected in two hours twice, and the chart says so (#13062). With no rollup, raw or the interval table (#4310).
    /// <paramref name="literalEndUtc"/> is null for an open end.
    /// </summary>
    public async Task<QueryStoreTrendSeries> GetQueryStoreDurationTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null,
        DateTime? literalEndUtc = null, CancellationToken cancellationToken = default)
    {
        if (await QueryStoreTrendHourlyRead.TryReadAsync(
                _dataSource, serverId, startUtc, endUtc, DatabaseFilter.Of(databaseNames), ViewerCommandDeadlines.CurrentInteractiveReadSeconds,
                ex => ViewerLogger.Warn("QueryStore", $"Query Store duration trend: the interval totals read failed ({ex.GetType().Name}: {ex.Message}), so the older route answers (#13117)"),
                ViewerReadScope.Effective(cancellationToken)) is { } exact)
        {
            var endedBy = QueryStorePartialPoints.EndedBy();
            /* A chart has nowhere to draw an unknown rate, so an unrated point is left out, as in the reads below. */
            var drawn = exact.Where(p => p.DurationMsPerSecond is not null).Select(p => new QueryTrendPoint
            {
                CollectionTime = p.IntervalStartUtc,
                Value = p.DurationMsPerSecond!.Value,
                ExecutionCount = (long)(p.ExecutionsPerSecond ?? 0),
                Partial = QueryStorePartialPoints.IsPartial(p.IntervalStartUtc, p.IntervalEndUtc, p.CoveredSeconds, endedBy),
            }).ToList();
            var (servedFrom, _) = DurationTrendRouting.DescribeCoverage(drawn.Count > 0 ? drawn[0].CollectionTime : null, startUtc);
            return new QueryStoreTrendSeries(drawn, QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly, servedFrom, UnservedBeforeUtc: null, FromIntervalTotals: true,
                PartialPoints: QueryStorePartialPoints.Count(exact.Select(p => (p.IntervalStartUtc, p.IntervalEndUtc, p.CoveredSeconds)), endedBy));
        }

        var (_, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var route = await QueryStoreTrendRouting.ResolveAsync(coverage, _dataSource, cancellationToken);

        (QueryStoreTrendRows Rows, DateTime ReadStart)? fromTable = null;
        if (!route.UseRollup && QueryStoreIntervalWide.MayReadTable(startUtc, endUtc, QueryStoreDurationTrendMinWindow))
        {
            var schemaVersion = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
            if (schemaVersion is int version && version >= QueryStoreIntervalWideMinSchemaVersion)
            {
                fromTable = await TryReadQueryStoreDurationTrendFromTableAsync(
                    serverId, startUtc, endUtc, literalEndUtc, databaseNames, cancellationToken);
            }
        }

        QueryStoreTrendRows rows;
        DateTime? rawStart = null;
        if (fromTable is { } table)
        {
            rows = table.Rows;
            rawStart = RawWindowFloor.IsTruncated(table.ReadStart, startUtc) ? table.ReadStart : null;
        }
        else if (route.UseRollup)
        {
            rows = await ReadQueryStoreTrendAsync(QueryStoreDurationTrendRollupSql, route.RawStartUtc, serverId, startUtc, endUtc, databaseNames, cancellationToken);
        }
        else
        {
            rawStart = await QueryStoreRawStartInsideAsync(serverId, startUtc, endUtc, cancellationToken);
            rows = await ReadQueryStoreTrendAsync(QueryStoreDurationTrendSql, rawBoundaryUtc: null, serverId, startUtc, endUtc, databaseNames, cancellationToken);
        }

        var points = rows.Points;
        /* Coverage the MCP tool's way: effective_start from the first served point (the shared rule, so the
           chart and the payload name the same instant), the unserved head from the route's measured floor. */
        var (effectiveStart, _) = DurationTrendRouting.DescribeCoverage(points.Count > 0 ? points[0].CollectionTime : null, startUtc);
        return new QueryStoreTrendSeries(points, route, effectiveStart, QueryStoreTrendRouting.UnservedBefore(route, startUtc), rawStart, fromTable is not null,
            PartialPoints: QueryStorePartialPoints.Count(rows.Spans, rows.EndedBy));
    }

    /// <summary>
    /// The gate and table read on one REPEATABLE READ transaction so both see one snapshot (#4310). Null means "read raw": the gate
    /// refused, the table gave no row, or a fault. A row without a rate is an answer: raw may hold none of it. A fault over a window raw holds none of is thrown (#13010).
    /// </summary>
    private async Task<(QueryStoreTrendRows Rows, DateTime ReadStart)?> TryReadQueryStoreDurationTrendFromTableAsync(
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

            /* A literal end does not refuse the table: raw's answer takes each interval's newest snapshot too, also one collected after the end.
               The probe for legacy rows reads raw, and the statement's has_legacy covers the part of the range below raw's floor. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalEndUtc, QueryStoreDurationTrendMinWindow,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, logger: null, legacyRows: QueryStoreIntervalWide.LegacyRows.Refuse,
                cancellationToken, splitAtLiteralEnd: true, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionError is { } decisionError)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, transaction, [serverId], endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
                }

                return null;
            }

            var rows = new QueryStoreTrendRows([], []);
            await using var command = new Npgsql.NpgsqlCommand(QueryStoreDurationTrendTableSql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds };
            command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.ReadStart, DateTimeKind.Unspecified) });
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.GetBoolean(3))
                {
                    return null;
                }

                rows.Add(reader);
            }

            return rows.Spans.Count == 0 ? null : (rows, plan.ReadStart);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(ex, _dataSource, [serverId], endUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
            ViewerLogger.Warn("QueryTrends", $"#4310 Query Store duration trend table read fell back to raw: {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>What a Query Store trend statement returned: the rated points, and the span and covered seconds of every point.</summary>
    private sealed record QueryStoreTrendRows(List<QueryTrendPoint> Points, List<(DateTime Start, DateTime? End, double? CoveredSeconds)> Spans)
    {
        /// <summary>The latest end of a partial point, one instant for the marks and the count.</summary>
        public DateTime EndedBy { get; } = QueryStorePartialPoints.EndedBy();

        /// <summary>Adds the reader's row.</summary>
        public void Add(Npgsql.NpgsqlDataReader reader)
        {
            var (covered, end) = (reader.GetOrdinal("covered_seconds"), reader.GetOrdinal("interval_end"));
            var start = reader.GetDateTime(0);
            DateTime? endedAt = reader.IsDBNull(end) ? null : reader.GetDateTime(end);
            double? coveredSeconds = reader.IsDBNull(covered) ? null : Convert.ToDouble(reader.GetValue(covered));
            Spans.Add((start, endedAt, coveredSeconds));

            /* #3541 A12: a chart has nowhere to draw an unknown rate, so an unrated point is left out and not drawn as 0. */
            if (!reader.IsDBNull(1))
            {
                Points.Add(new QueryTrendPoint
                {
                    CollectionTime = start,
                    Value = Convert.ToDouble(reader.GetValue(1)),
                    ExecutionCount = reader.IsDBNull(2) ? 0 : (long)Convert.ToDouble(reader.GetValue(2)),
                    Partial = QueryStorePartialPoints.IsPartial(start, endedAt, coveredSeconds, EndedBy),
                });
            }
        }
    }

    /// <summary>The raw read, or the rollup-routed one (#2736), which takes the route's raw boundary as $4 before the database filter.</summary>
    private async Task<QueryStoreTrendRows> ReadQueryStoreTrendAsync(
        string sql, DateTime? rawBoundaryUtc, int serverId, DateTime startUtc, DateTime endUtc,
        IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        var rows = new QueryStoreTrendRows([], []);

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        if (rawBoundaryUtc is DateTime boundary)
        {
            command.Parameters.Add(new Npgsql.NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(boundary, DateTimeKind.Unspecified) });
        }

        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(reader);
        }

        return rows;
    }

    /// <summary>
    /// The loop for every trend read here. The ordinals are parameters because the execution-count hourly route plots the
    /// duration statement's second column. <paramref name="executionRatePoints"/> receives that column too (#8549).
    /// </summary>
    private async Task<List<QueryTrendPoint>> ReadTrendPointsAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames,
        int valueOrdinal, int? executionsOrdinal, List<QueryTrendPoint>? executionRatePoints, CancellationToken cancellationToken,
        bool withDatabaseFilter = true, int? bucketMinutes = null)
    {
        var items = new List<QueryTrendPoint>();

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        if (withDatabaseFilter)
        {
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        }

        if (bucketMinutes is int width)
        {
            command.Parameters.Add(new Npgsql.NpgsqlParameter<int> { TypedValue = width });
        }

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
    /// Bucketed reader for the delta-based trends (#4234). A bucket is stamped at its first collection only when every bucket
    /// held exactly one, else all keep <c>bucket_start</c>, so a series never mixes grids. NULL buckets are skipped (#3541).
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
    /// Execution-count trend alone, routed like <see cref="GetQueryDurationTrendAsync"/> (#3653, #4234, #8821). The
    /// Performance Trends tab uses <see cref="GetQueryDurationAndExecutionCountTrendsAsync"/> instead.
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
        DateTime? hourlyEndUtc = null;
        if (tier == RetentionTier.Raw)
        {
            (points, bucketMinutes, firstServedUtc) = await ReadBucketedDurationTrendAsync(
                ExecutionCountTrendSql, serverId, startUtc, endUtc, databaseNames,
                valueOrdinal: 1, executionsOrdinal: null, firstCollectionTimeOrdinal: 2, collectionCountOrdinal: 3, executionRatePoints: null, cancellationToken);
        }
        else
        {
            /* #8821: the same relation the Query Duration chart reads (the stitched legacy and successor hourly), not the frozen legacy view alone. */
            hourlyEndUtc = HourlyTrendEndUtc(coverage, TimescaleSupport.QueryStatsHourlyView, startUtc);
            points = await ReadHourlyTrendWithRawTailAsync(
                coverage, TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView, QueryDurationTrendHourlySql, "query_stats",
                serverId, startUtc, endUtc, databaseNames,
                coverIdleHours: false, valueOrdinal: 2, executionsOrdinal: null, executionRatePoints: null, cancellationToken);
            firstServedUtc = points.Count > 0 ? points[0].CollectionTime : null;
        }
        /* A bucket start is not a collection the store held (#4234): "data begins" names the first served
           collection's own instant, the instant the MCP payload's effective_start names. */
        var (effectiveStart, truncated, startOlderThanTier) = DurationTrendRouting.DescribeCoverage(
            firstServedUtc, startUtc, DurationTrendRouting.TierFloorUtc(tier, rollups.QueryGrainHourly, nowUtc ?? DateTime.UtcNow));
        return new QueryTrendSeries(points, tier, effectiveStart, truncated, bucketMinutes, startOlderThanTier,
            DurationTrendRouting.TierKeepsDays(tier, rollups.QueryGrainHourly), NewestHoursCanBeMissing: tier != RetentionTier.Raw && hourlyEndUtc is null,
            NewestHoursFromRaw: hourlyEndUtc < endUtc);
    }
}
