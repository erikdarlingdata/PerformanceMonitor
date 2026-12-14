/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Where an unkeyed duration trend (query-stats, procedure-stats) reads from, and what it says about what it
/// served — the tier decision, the hourly-tier SQL, the raw-tier SQL (<see cref="BuildBucketedRawTrendSql"/>, #3653
/// A11), and the coverage description that the MCP reader
/// (<c>DarlingTrendReader</c>, #3590) and the desktop viewer's Performance Trends tab
/// (<c>ViewerDataService.QueryTrends</c>, #3653) share, so the two apps cannot disagree about which relation
/// answers a window or about what a served series covers.
///
/// <para><b>Why this lives in Storage.</b> The viewer does not reference the service assembly (the #1661 /
/// #2530 arrangement: reads both apps run live here, beside <see cref="QueryStoreTrendRouting"/>, which is
/// this file's model), so a decision that has to be the SAME in both cannot live in the MCP reader alone.
/// Before #3653 the viewer's chart read the raw tier only — the exact shape #3590 removed from the MCP trio —
/// so a seven-day chart on a TimescaleDB store plotted the four days raw still held, under an axis that said
/// seven, with nothing on the chart marking the difference. The MCP reader keeps its own named constants for
/// its tests and its payload; DarlingMcpTrendToolsTests pins them equal to what this file produces, so a
/// change to either side that is not made to both fails CI rather than drifting.</para>
///
/// <para><b>Not <see cref="RetentionTierRouter"/>, and the difference is deliberate.</b> The router is the
/// built-in tabs' three-tier ladder with a one-day margin under every horizon; this is get_query_trend's
/// (#2353) two-tier ladder with a one-HOUR margin under raw, because the trends' widest accepted window
/// (seven days) sits far inside the hourly horizon so the daily tier is never reached, and because widening
/// the raw margin to a day would push every three-to-four-day window onto the hourly tier for nothing (the
/// #2353 trade of resolution for purge-independence is one hour, stated there). Both ladders are built from
/// the same <see cref="TierCoverage"/> primitives and degrade the same way.</para>
/// </summary>
public static class DurationTrendRouting
{
    /// <summary>
    /// #6303: the predicate that picks ONE procedure out of a procedure rollup or <c>procedure_stats</c>, on the name the Top
    /// Procedures grid shows (its <c>full_name</c>: <c>schema.object</c>, or the bare object when the schema is empty). One
    /// text parameter, so the name never needs splitting on a dot a procedure name may itself hold. Case-sensitive, as the grid's
    /// own filter is.
    /// </summary>
    public const string ProcedureFullNameMatchSql = ProcedureFullNameSql + " = $5";

    /// <summary>
    /// The name <see cref="ProcedureFullNameMatchSql"/> compares: <c>schema.object</c>, or the bare object when the schema is empty or
    /// NULL. <see cref="ProcedureStatsNameIndex"/> indexes this expression, so the predicate and the index key are one text.
    /// </summary>
    public const string ProcedureFullNameSql = "COALESCE(NULLIF(schema_name, '') || '.', '') || object_name";

    /// <summary>
    /// The seconds in one hourly-rollup bucket, as the SQL literal the hourly-tier duration trends divide by.
    /// A string because a constant interpolated string admits only string constants; pinned equal to
    /// <see cref="TimescaleSupport.HourlyBucket"/> by DarlingMcpTrendToolsTests so the two cannot drift.
    /// </summary>
    public const string HourlyBucketSecondsSql = "3600.0";

    /// <summary>
    /// Extra room inside the raw horizon before a window is handed to the aggregate (#2353). The purge is
    /// periodic, so a window whose oldest point sits exactly on the four-day line may or may not still find its
    /// rows depending on when the purge last ran; preferring the aggregate there trades resolution for an answer
    /// that does not change with the purge schedule. Exposed so a test pins the boundary rather than restating it.
    /// </summary>
    public static readonly TimeSpan RawTierMargin = TimeSpan.FromHours(1);

    /// <summary>
    /// How far past the requested start the first served point may sit before the answer calls itself
    /// <c>window_truncated</c> (the wire key since #3653 item 17). Ninety minutes: an hourly bucket can begin up to an hour after a window start that
    /// falls mid-hour (<c>bucket &gt;= $start</c> excludes the bucket the start falls inside), and a raw series
    /// legitimately opens a collection cadence or two late; anything past that means the tier did not hold the
    /// window's head. Extracted from #2353's inline literal so every tiered read shares one boundary.
    /// </summary>
    public static readonly TimeSpan TruncationSlack = TimeSpan.FromMinutes(90);

    /// <summary>
    /// Whether the raw per-collection table can serve a window, decided by the age of its OLDEST point measured
    /// from WALL CLOCK (#2353).
    ///
    /// <para><b>The second parameter is <c>now</c>, not the window's end, and the difference is not cosmetic.</b>
    /// Retention drops chunks by actual elapsed time, so what decides whether raw still holds a row is how long
    /// ago that row happened — never where it sits inside the requested window. Measuring the start against the
    /// END would call a two-hour window from ten days ago "recent", because it is recent relative to its own
    /// end, and route it to a tier that dropped those rows six days earlier.</para>
    ///
    /// <para>Pure so the boundary is unit-testable without a store. Width is deliberately not consulted: a
    /// narrow window sitting entirely in last week is exactly as unservable from raw as a wide one.</para>
    /// </summary>
    public static bool ShouldUseRawTier(DateTime startUtc, DateTime nowUtc) =>
        startUtc >= nowUtc - TimescaleSupport.RawRetentionSpan + RawTierMargin;

    /// <summary>
    /// The clock the tier decision (<see cref="ShouldUseRawTier"/>, <see cref="ResolveTier"/>) measures against, captured ONCE
    /// where a window is built (#5638, #5725). When the window's end IS now (<paramref name="windowEndIsNow"/>: an MCP call with no
    /// <c>as_of</c>, a viewer range that slides with the clock) that end instant is the clock, so the tier is decided against the very
    /// instant the window was computed. A router that read a second <c>DateTime.UtcNow</c> a few milliseconds LATER saw a window whose
    /// start sat exactly on the raw boundary (<see cref="TimescaleSupport.RawRetentionSpan"/> less <see cref="RawTierMargin"/>, 95 h)
    /// fall just past it and flip to the hourly tier on a read that should always be raw. When the end is an anchor in the past (an
    /// <c>as_of</c>, a fixed or finished viewer range) it is NEVER the clock: <see cref="ShouldUseRawTier"/> (#2353) measures against
    /// the wall clock because retention drops by age, so the clock is one <paramref name="wallClock"/> reading (the real clock unless a
    /// test passes one). The MCP tools (<c>DarlingMcpTrendTools.TierClock</c>) and the viewer's Performance Trends load both call this
    /// one definition.
    /// </summary>
    public static DateTime TierClock(bool windowEndIsNow, DateTime windowEndUtc, Func<DateTime>? wallClock = null) =>
        windowEndIsNow ? windowEndUtc : (wallClock?.Invoke() ?? DateTime.UtcNow);

    /// <summary>
    /// The one tier decision every unkeyed duration trend makes (#3541 A2): get_query_trend's age rule
    /// (<see cref="ShouldUseRawTier"/>), degraded to what the store HAS and to what it has MATERIALIZED, in that
    /// order.
    ///
    /// <para><b>Availability (#1664).</b> A plain-PostgreSQL store has no continuous aggregates, and a relation
    /// named in a statement is resolved at PARSE time — so an age-only rule sent a 168-hour window on such a
    /// store to a view that does not exist and the read failed with 42P01. Raw is the right answer there anyway:
    /// without the extension nothing ever drops raw, so it holds the complete window.</para>
    ///
    /// <para><b>Coverage (#1759).</b> A rollup created <c>WITH NO DATA</c> serves only what a refresh or a
    /// backfill has materialized, so on a store that pre-existed its rollups and was never backfilled the hourly
    /// tier is SHALLOWER than raw, whose purge the arming gate holds paused until the rollup covers it. The rule
    /// is comparative and only ever moves DOWN on a positive measurement: raw wins only when it is measured to
    /// reach further back than the rollup's floor (<see cref="TierCoverage.ReachesFurtherBack"/>); unmeasured
    /// coverage (nulls) is inert and the age + availability answer stands. Hourly is never abandoned merely
    /// because the window starts below its floor — on a healthy store raw keeps four days against the rollup's
    /// ninety, and dropping to raw there would return LESS. The part of the window the rollup has not reached is
    /// the caller's job to disclose (<see cref="DescribeCoverage"/>), not routing's job to hide.</para>
    /// </summary>
    public static RetentionTier ResolveTier(DateTime startUtc, DateTime nowUtc, bool hourlyAvailable, TierCoverage coverage)
    {
        if (ShouldUseRawTier(startUtc, nowUtc) || !hourlyAvailable)
        {
            return RetentionTier.Raw;
        }

        if (TierCoverage.Covers(coverage.HourlyFloorUtc, startUtc))
        {
            return RetentionTier.Hourly;
        }

        return TierCoverage.ReachesFurtherBack(coverage.RawOldestUtc, coverage.HourlyFloorUtc)
            ? RetentionTier.Raw
            : RetentionTier.Hourly;
    }

    /// <summary>
    /// What a series actually covers, which is what the caller gets told (#2353): the first served point, or
    /// the requested start when nothing came back — an empty result says nothing about coverage, so the
    /// requested start stands rather than being narrowed to a window nobody can describe. <c>Truncated</c> is
    /// true only on a NON-empty series whose head sits more than <see cref="TruncationSlack"/> after the
    /// requested start; an empty series reports its coverage through the caller's empty branch instead.
    /// </summary>
    public static (DateTime EffectiveStartUtc, bool Truncated) DescribeCoverage(DateTime? firstPointUtc, DateTime startUtc)
        => firstPointUtc is DateTime first
            ? (first, first > startUtc + TruncationSlack)
            : (startUtc, false);

    /// <summary>
    /// How long a tier keeps its rows (#7416, item 21): the raw tier's four days or the hourly rollup's ninety, the figures
    /// <see cref="ShouldUseRawTier"/> and <see cref="ResolveTier"/> already route on. Null when the tier never drops rows: raw on a
    /// store without the extension (<paramref name="rawRetentionApplies"/> false, nothing ever drops it, #1664), or a tier this
    /// ladder does not serve. The one place the days are stated, so the payload field and the web and desktop notes agree.
    /// </summary>
    public static TimeSpan? TierRetention(RetentionTier tier, bool rawRetentionApplies) => tier switch
    {
        RetentionTier.Raw => rawRetentionApplies ? TimescaleSupport.RawRetentionSpan : null,
        RetentionTier.Hourly => TimescaleSupport.HourlyRetentionSpan,
        _ => null,
    };

    /// <summary>The whole days <see cref="TierRetention"/> names, for the payload field and the notes that say how long the tier keeps data.</summary>
    public static int? TierKeepsDays(RetentionTier tier, bool rawRetentionApplies) =>
        TierRetention(tier, rawRetentionApplies) is TimeSpan keeps ? (int)keeps.TotalDays : null;

    /// <summary>The oldest instant the tier keeps at <paramref name="nowUtc"/>, or null when it keeps everything (<see cref="TierRetention"/>).</summary>
    public static DateTime? TierFloorUtc(RetentionTier tier, bool rawRetentionApplies, DateTime nowUtc) =>
        TierRetention(tier, rawRetentionApplies) is TimeSpan keeps ? nowUtc - keeps : null;

    /// <summary>
    /// <see cref="DescribeCoverage(DateTime?, DateTime)"/> plus the one reason a late head can be NAMED (#7416, item 21). A first point
    /// later than the start is not proof that anything aged out: a query first run five hours ago, or a server that was off earlier in
    /// the day, gives the same late head with every row the tier ever had still in place. <c>StartOlderThanTier</c> is true only on a
    /// truncated answer whose requested start sits before <paramref name="tierFloorUtc"/>, the oldest instant the tier that answered
    /// keeps (<see cref="TierFloorUtc"/>): then the part of the window before that floor is gone from this tier by retention, whatever else
    /// is also true. A null floor (the tier keeps everything) is never older.
    /// </summary>
    public static (DateTime EffectiveStartUtc, bool Truncated, bool StartOlderThanTier) DescribeCoverage(
        DateTime? firstPointUtc, DateTime startUtc, DateTime? tierFloorUtc)
    {
        var (effectiveStart, truncated) = DescribeCoverage(firstPointUtc, startUtc);
        return (effectiveStart, truncated, truncated && tierFloorUtc is DateTime floor && startUtc < floor);
    }

    /// <summary>
    /// The one word both apps use for the tier a trend was served from — get_query_trend's payload vocabulary
    /// (<c>source</c>), reused by the viewer's chart subtitle so a user reading the chart and an agent reading
    /// the tool describe the same series with the same word. The daily tier is not on this ladder (see the
    /// type remarks), so it has no word here.
    /// </summary>
    public static string SourceWord(RetentionTier tier) => tier == RetentionTier.Raw ? "raw" : "hourly";

    /// <summary>
    /// The hourly-tier duration trend over <paramref name="hourlyView"/> (#3541 A2): the same two per-second
    /// rates the raw reads compute, from the continuous aggregate, for windows whose oldest point the raw tier
    /// no longer holds. The rollup carries <c>elapsed_time_sum</c> and <c>execution_count_sum</c> per
    /// (server, database, identity, hour); summing those across the identity columns per bucket is exactly what
    /// the raw read's <c>GROUP BY collection_time</c> does one grain finer, so the two tiers answer the same
    /// question at different resolution. <c>bucket</c> is projected as <c>collection_time</c> so the point shape
    /// does not change underneath a caller that got a raw answer last time.
    ///
    /// <para><b>The denominator is the bucket width, not a LAG.</b> The raw read has to recompute its interval
    /// from the gap to the previous collection because a per-sweep row carries no shared interval; an hour
    /// bucket's width is KNOWN, so this read divides by <see cref="HourlyBucketSecondsSql"/> and every bucket has
    /// a real denominator — the LAG idiom's first collection, whose interval is NULL and whose rate is therefore
    /// unknowable (published as NULL by the raw reads since #3541 A12; as a fabricated 0 before it), does not
    /// exist here. The trade is stated rather than hidden: an hour the collector covered only partly (a service
    /// restart mid-hour, a gap past the delta policy) reads LOW, never high, because its summed work is still
    /// spread over the full 3,600 seconds.</para>
    ///
    /// <para><b>Materialized-only</b>, like every rollup here (#1759): the current hour is never materialized
    /// and an hour is added one to two hours after it ends, so this series trails the clock by up to three hours.</para>
    ///
    /// <para>With <paramref name="withDatabaseFilter"/>, $4 is the viewer's guarded <c>text[]</c> database
    /// filter (#1319) — both hourly rollups group by <c>database_name</c>, so the filter survives the routing.
    /// Without it the text is the MCP reader's constant byte for byte, which is what its pin asserts.
    /// $1 server_id, $2/$3 window (naive UTC; $3 is EXCLUSIVE — a bucket is stamped at its START, so the hour
    /// that begins at $3 lies after the window and is not read).</para>
    /// </summary>
    public static string BuildHourlyTrendSql(string hourlyView, bool withDatabaseFilter, bool coverIdleHours = false, bool fromSummary = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hourlyView);
        /* #11226: the summary arm is the plan-cache query trend's (query_stats), database-filtered, and no procedure read takes it. */
        if (fromSummary && (!withDatabaseFilter || coverIdleHours))
        {
            throw new ArgumentException("The summary arm is the database-filtered query_stats read.", nameof(fromSummary));
        }

        if (fromSummary)
        {
            /* #11226: the viewer's hourly read (one point per hour) sums its whole hours from the per-collection summary where it covers them, as the
               bucketed read does (BuildBucketedHourlyTrendSql): the same source, so the Past week form reads about one row per database per collection
               instead of the rollup's row per query per hour. matched_rows counts the rollup rows the summary row stands for (row_count), so the
               window-level "the chosen databases had a row" test answers what the rollup's COUNT(*) answers. */
            const string summaryMatch = "$4::text[] IS NULL OR database_name = ANY($4)";
            return $"""
                {SummaryCoverCteSql()} hourly AS
                (
                    SELECT
                        bucket,
                        COALESCE(SUM(elapsed_time_sum) FILTER (WHERE {summaryMatch}), 0) AS elapsed_time_sum,
                        COALESCE(SUM(execution_count_sum) FILTER (WHERE {summaryMatch}), 0) AS execution_count_sum,
                        COALESCE(SUM(row_count) FILTER (WHERE {summaryMatch}), 0)::bigint AS matched_rows
                    FROM {SummaryHourlySourceSql(hourlyView)}
                    GROUP BY bucket
                )
                SELECT
                    bucket AS collection_time,
                    elapsed_time_sum / 1000.0 / {HourlyBucketSecondsSql} AS elapsed_ms_per_second,
                    CAST(execution_count_sum AS DOUBLE PRECISION) / {HourlyBucketSecondsSql} AS executions_per_second
                FROM hourly
                WHERE EXISTS (SELECT 1 FROM hourly WHERE matched_rows > 0)
                ORDER BY bucket
                """;
        }

        if (coverIdleHours)
        {
            return BuildHourlyTrendWithIdleHoursSql(hourlyView, withDatabaseFilter);
        }

        if (withDatabaseFilter)
        {
            /* #5414 round 2: the same rule as the bucketed read. The filter sits inside the sums, so an hour the chosen
               databases had no rollup row in is a measured 0 (the store held the hour), not a missing point, and the
               chart's data-start banner is not pushed to the databases' first hour. Whether they had any row in the
               window is one window-level test, which keeps the answer empty when they had none. */
            const string match = "$4::text[] IS NULL OR database_name = ANY($4)";
            return $"""
                WITH hourly AS
                (
                    SELECT
                        bucket,
                        COALESCE(SUM(elapsed_time_sum) FILTER (WHERE {match}), 0) AS elapsed_time_sum,
                        COALESCE(SUM(execution_count_sum) FILTER (WHERE {match}), 0) AS execution_count_sum,
                        COUNT(*) FILTER (WHERE {match}) AS matched_rows
                    FROM {hourlyView}
                    WHERE server_id = $1
                    AND   bucket >= $2
                    AND   bucket < $3
                    GROUP BY bucket
                )
                SELECT
                    bucket AS collection_time,
                    elapsed_time_sum / 1000.0 / {HourlyBucketSecondsSql} AS elapsed_ms_per_second,
                    CAST(execution_count_sum AS DOUBLE PRECISION) / {HourlyBucketSecondsSql} AS executions_per_second
                FROM hourly
                WHERE EXISTS (SELECT 1 FROM hourly WHERE matched_rows > 0)
                ORDER BY bucket
                """;
        }

        return $"""
            SELECT
                bucket AS collection_time,
                SUM(elapsed_time_sum) / 1000.0 / {HourlyBucketSecondsSql} AS elapsed_ms_per_second,
                CAST(SUM(execution_count_sum) AS DOUBLE PRECISION) / {HourlyBucketSecondsSql} AS executions_per_second
            FROM {hourlyView}
            WHERE server_id = $1
            AND   bucket >= $2
            AND   bucket < $3
            GROUP BY bucket
            ORDER BY bucket
            """;
    }

    /* ---- the plan-cache trend's per-collection summary arm (#11226), shared by the bucketed read and the viewer's unbucketed read (#11226 parity) ---- */

    /// <summary>The <c>summary_cover</c> CTE (with its trailing comma) of the summary arm: whether the per-collection summary covers the window from its first whole hour.</summary>
    private static string SummaryCoverCteSql()
    {
        /* #11226: the Past week form read the rollup at (database, query, statement) grain, a row per distinct query per hour, 168 times over, where the
           per-collection summary (QueryStatsCollectionSummary) holds one row per database per collection. For the hours the summary covers, the hours are
           summed from it: the same two sums the rollup holds (the rollup's WHERE leaves out the rows whose interval is 0, which carry 0 deltas, so a summary
           row of only such rows, max_interval 0, is left out here too and a collection of mixed rows adds the same sums), one hour per bucket exactly as
           the rollup stamps it. Only WHOLE hours are read from it (the hour starts at or after $2 and has ended by $3), so the newest partial hour is never
           a low-reading bucket, which is also what the rollup does while that hour is not yet materialized. The covering test is the raw trend's
           (RawCollectionsCte), taken at the first whole hour: the summary's oldest row and the server's floor are at or before it, and no raw collection
           lies after the summary's newest row. A window the summary does not cover, or a server with no summary row, reads the rollup as before.
           #11682: collection_time < $3 in the summary read is the end bound the index and chunk exclusion can use, because the hour-end test is on
           date_trunc of the column. The interval form beside it keeps the whole-hour rule, and the rows are the same because the whole-hour test implies
           collection_time < $3. */
        return $"""
            WITH summary_cover AS
            (
                SELECT COALESCE(s.oldest <= first_hour.at, false)
                       AND COALESCE((SELECT f.valid_from FROM {QueryStatsCollectionSummary.FloorTable} AS f WHERE f.server_id = $1) <= first_hour.at, true)
                       AND NOT EXISTS
                           (
                               SELECT 1
                               FROM query_stats AS q
                               WHERE q.server_id = $1
                               AND   q.collection_time > s.newest
                               AND   q.collection_time < $3
                           ) AS covered
                FROM
                (
                    SELECT MIN(collection_time) AS oldest, MAX(collection_time) AS newest
                    FROM {QueryStatsCollectionSummary.Table}
                    WHERE server_id = $1
                ) AS s
                CROSS JOIN (SELECT date_trunc('hour', $2::timestamp - INTERVAL '1 microsecond') + INTERVAL '1 hour' AS at) AS first_hour
            ),
            """;
    }

    /// <summary>The <c>src</c> derived table of the summary arm: whole hours from the summary where it covers the window, the rollup <paramref name="hourlyView"/> otherwise. Columns bucket, database_name, elapsed_time_sum, execution_count_sum, row_count.</summary>
    private static string SummaryHourlySourceSql(string hourlyView)
    {
        return $"""
                (
                    SELECT date_trunc('hour', collection_time) AS bucket, database_name, sum_elapsed AS elapsed_time_sum, sum_exec AS execution_count_sum, n AS row_count
                    FROM {QueryStatsCollectionSummary.Table}
                    WHERE server_id = $1
                    AND   collection_time >= $2
                    AND   collection_time < $3
                    AND   date_trunc('hour', collection_time) >= $2
                    AND   date_trunc('hour', collection_time) + INTERVAL '1 hour' <= $3
                    AND   max_interval IS DISTINCT FROM 0
                    AND   (SELECT covered FROM summary_cover)
                    UNION ALL
                    SELECT bucket, database_name, elapsed_time_sum, execution_count_sum, 1
                    FROM {hourlyView}
                    WHERE server_id = $1
                    AND   bucket >= $2
                    AND   bucket < $3
                    AND   NOT (SELECT covered FROM summary_cover)
                ) AS src
            """;
    }

    /// <summary>
    /// #5449: the procedure rollups hold no row for an hour in which no procedure did work (the collector stores no row for a
    /// procedure that did none, where an older store kept zero rows), so a fully idle hour is a gap in the rollup where an older
    /// store has a measured 0. <see cref="BuildHourlyTrendSql"/>'s read with the idle hours (<see cref="ProcedureIdleHoursSql"/>)
    /// added to the rollup's hours as zero work over the same <see cref="HourlyBucketSecondsSql"/>. Read time only, no change to
    /// the rollup. $1..$4 as <see cref="BuildHourlyTrendSql"/>.
    /// </summary>
    private static string BuildHourlyTrendWithIdleHoursSql(string hourlyView, bool withDatabaseFilter)
    {
        const string match = "$4::text[] IS NULL OR database_name = ANY($4)";
        var sums = withDatabaseFilter
            ? $"COALESCE(SUM(elapsed_time_sum) FILTER (WHERE {match}), 0) AS elapsed_time_sum,\n"
              + $"                COALESCE(SUM(execution_count_sum) FILTER (WHERE {match}), 0) AS execution_count_sum,\n"
              + $"                COUNT(*) FILTER (WHERE {match}) AS matched_rows"
            : "SUM(elapsed_time_sum) AS elapsed_time_sum,\n"
              + "                SUM(execution_count_sum) AS execution_count_sum";
        var windowHasRows = withDatabaseFilter
            ? "\n            WHERE EXISTS (SELECT 1 FROM hourly WHERE matched_rows > 0)"
            : "";

        return $"""
            WITH hourly AS
            (
                SELECT
                    bucket,
                    {sums}
                FROM {hourlyView}
                WHERE server_id = $1
                AND   bucket >= $2
                AND   bucket < $3
                GROUP BY bucket
            ),
            {ProcedureIdleHoursSql()},
            filled AS
            (
                SELECT bucket, elapsed_time_sum, execution_count_sum
                FROM hourly
                UNION ALL
                SELECT idle_hours.bucket, 0, 0
                FROM idle_hours
                WHERE NOT EXISTS (SELECT 1 FROM hourly WHERE hourly.bucket = idle_hours.bucket)
            )
            SELECT
                bucket AS collection_time,
                elapsed_time_sum / 1000.0 / {HourlyBucketSecondsSql} AS elapsed_ms_per_second,
                CAST(execution_count_sum AS DOUBLE PRECISION) / {HourlyBucketSecondsSql} AS executions_per_second
            FROM filled{windowHasRows}
            ORDER BY bucket
            """;
    }

    /// <summary>
    /// #5449: the CTEs (<c>run_hours</c> and <c>idle_hours</c>, the hours the rollup has no row for) that add the idle hours to the
    /// hourly read. An hour is in the series when the rollup has a row, OR a SUCCESS run of the collector falls in it AND the raw
    /// <c>procedure_stats</c> table holds no row in that hour: a collector that ran and stored nothing measured zero work over the
    /// 3,600 seconds. The runs come from <c>collect.collection_log</c> (a run is logged after it finishes, so its point is the log
    /// time less its <c>duration_ms</c>, the same instant the raw tier plots an idle run at).
    ///
    /// <para>The raw-row test is what keeps the one or two trailing hours the continuous aggregate has not materialized yet a gap on
    /// a busy server instead of a false 0: those hours have raw rows. An outage hour (no rollup row, no run) stays a gap, so a
    /// bucket's seconds do not count time the collector was down. Hours older than the log (it keeps 60 days) have no runs, and a
    /// store that never logged runs has none at all: both read as the rollup alone, which is the rule before this fill existed. An
    /// old materialization hole past raw retention, with runs, reads 0. Uses the log's watermark index; the raw probe per hour
    /// is a no-op once the raw rows are past retention. Only idle runs (<c>rows_collected = 0</c>) make an hour: a busy run that starts at
    /// H:59:58 plots in the next hour, and counting it there would fill an outage hour with a 0 instead of a gap. $1 server_id, $2/$3 window (naive UTC, $3 exclusive, as the rollup read).</para>
    /// </summary>
    private static string ProcedureIdleHoursSql()
        => $"""
            run_hours AS
            (
                SELECT DISTINCT date_trunc('hour', collection_time - COALESCE(duration_ms, 0) * INTERVAL '1 millisecond') AS bucket
                FROM {PgSchemaGenerator.CollectSchema}.collection_log
                WHERE server_id = $1
                AND   collector_name = 'procedure_stats'
                AND   status = 'SUCCESS'
                AND   rows_collected = 0
                AND   collection_time >= $2
                AND   collection_time < $3 + INTERVAL '1 hour'
            ),
            idle_hours AS
            (
                SELECT run_hours.bucket
                FROM run_hours
                WHERE run_hours.bucket >= $2
                AND   run_hours.bucket < $3
                AND   NOT EXISTS
                (
                    SELECT 1
                    FROM procedure_stats
                    WHERE procedure_stats.server_id = $1
                    AND   procedure_stats.collection_time >= run_hours.bucket
                    AND   procedure_stats.collection_time < run_hours.bucket + INTERVAL '1 hour'
                )
            )
            """;

    /// <summary>The query-stats hourly trend — <see cref="BuildHourlyTrendSql"/> over
    /// <see cref="TimescaleSupport.QueryStatsHourlyView"/>.</summary>
    public static string QueryDurationTrendHourlySql(bool withDatabaseFilter)
        => BuildHourlyTrendSql(TimescaleSupport.QueryStatsHourlyView, withDatabaseFilter);

    /// <summary>
    /// The per-collection CTE both raw-tier bucketed statements read (<see cref="BuildBucketedRawTrendSql"/>: the MCP
    /// tools, #3897, and the viewer's and desktop's charts, #4234): per collection, the summed
    /// <c>delta_elapsed_time</c> (to ms) and <c>delta_execution_count</c> and the interval the store HAS (#3653,
    /// measurement A11), the gap-to-previous-collection LAG only where the store never recorded one. (The per-collection
    /// builder this CTE was factored out of had no production caller after #4234 and is gone; its rate rule is stated here.)
    ///
    /// <para><b>The interval is read, not recomputed.</b> Both tables have carried <c>sample_interval_seconds</c>
    /// since their first rung, stamped per row by the shared delta calculator from the SAME two collection instants a
    /// LAG over <c>collection_time</c> would see; reading it keeps a restart honest. A restart zeroes the delta, and
    /// a LAG divides that fabricated 0 by the real elapsed seconds into a confident <c>0.00 ms/sec</c> at exactly the
    /// instant nothing was knowable.</para>
    ///
    /// <para><b>Three states per collection, read distinctly</b> (the #2234 / #3540 contract): <c>MAX</c> over
    /// the collection's rows, because a plan first seen in an otherwise steady pass (a TOP (150) readmission)
    /// stores 0 beside its siblings' real interval and contributes 0 to the sums, so MAX is the collection's
    /// measured interval and is 0 only when EVERY row was unknowable (a restart). That 0 becomes NULL through
    /// <c>NULLIF</c>, so the rates are NULL: an UNRATED collection, never <c>0.00</c>. A NULL MAX is a pre-V128
    /// collection that never recorded an interval, and only there does the LAG stand in, so history renders
    /// exactly as it did. <c>COALESCE(NULLIF(sample_interval_seconds, 0), LAG)</c> would be the WRONG spelling:
    /// it falls back to a fabricated interval on precisely the restart row the marker exists to flag. No
    /// <c>ELSE 0</c> anywhere: a collection with no rate keeps its row with NULL rate columns (#3541 A12: the
    /// collection happened, and <c>effective_start</c> is truthfully its instant).</para>
    ///
    /// <para>With <paramref name="withDatabaseFilter"/>, $4 is the viewer's database clause, applied INSIDE the
    /// aggregates (#5414 M1) and not in the WHERE: the collection's interval is the collection's, whichever databases
    /// were asked about, so a collection where the chosen database had no rows (the query-stats collector keeps only
    /// plans that ran in the last ten minutes, so a quiet database is absent from most collections) stays in the bucket
    /// as zero work over its real seconds instead of vanishing from the denominator and reading the rate high.
    /// <c>matched_rows</c> counts the rows that passed the filter; it decides ONE thing, whether the chosen databases had
    /// any row in the WHOLE window (the tool's <c>empty</c>), never which buckets exist (#5414 round 2: a per-bucket test
    /// dropped the buckets the databases were quiet in, so they read missing instead of 0 and the window read
    /// truncated). Unfiltered, the text carries no FILTER and no <c>matched_rows</c>. Reads the BASE table (no text
    /// columns are projected, so the payload-resolving <c>v_*</c> view is not needed). $1 server_id, $2/$3 window
    /// (naive UTC).</para>
    /// </summary>
    private static string RawCollectionsCte(string rawTable, bool withDatabaseFilter, bool includeElapsed = true)
    {
        const string match = "$4::text[] IS NULL OR database_name = ANY($4)";
        var maxGap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
        var elapsedSum = !includeElapsed ? ""
            : withDatabaseFilter
                ? $"COALESCE(SUM(elapsed) FILTER (WHERE {match}), 0) / 1000.0 AS total_elapsed_ms,\n                "
                : "SUM(elapsed) / 1000.0 AS total_elapsed_ms,\n                ";
        var executionSum = withDatabaseFilter
            ? $"COALESCE(SUM(executions) FILTER (WHERE {match}), 0) AS total_executions,\n"
              + $"                COALESCE(SUM(row_count) FILTER (WHERE {match}), 0)::bigint AS matched_rows,"
            : "SUM(executions) AS total_executions,";
        var elapsedOut = includeElapsed ? "total_elapsed_ms, " : "";
        var matchedOut = withDatabaseFilter ? ", matched_rows" : "";

        /* #9147: query_stats has a per-collection summary (QueryStatsCollectionSummary, V286). The collections are read from it, in place of the
           rows, when the summary covers the whole window for this server: its oldest row is at or before $2 and so is the server's floor
           (#9193, V290; no floor row means no floor), so every collection after $2 has a summary row, and so does the one before it that the LAG
           needs (the first collection after $2 finds its previous collection at or after the floor). The cover also needs the other end: no raw collection of the server lies after the newest summary row and
           at or before $3. A build older than V286 that ran after a rollback writes raw rows with no summary row, and until the next batch
           moves the floor up (FloorMoveSql) the summary would drop them from a window that ends after them. The probe is one look at the
           (server_id, collection_time) index past the newest summary row and normally finds nothing. A server with no summary row (a store fresh from V286, or a server first collected after it) has no floor and
           reads the rows, as does a window that starts before the oldest summary row. Both arms carry the same one-time test, so only one of
           them runs. A summary row stands for the rows of one (collection, database): its sums add, its n adds to the filtered row count and
           its max_interval maxes, which is what the aggregates below take over the rows. */
        var fromSummary = rawTable == "query_stats";
        var coverCte = fromSummary ? $"""
        summary_cover AS
        (
            SELECT COALESCE(s.oldest <= $2, false)
                   AND COALESCE((SELECT f.valid_from FROM {QueryStatsCollectionSummary.FloorTable} AS f WHERE f.server_id = $1) <= $2, true)
                   AND NOT EXISTS
                       (
                           SELECT 1
                           FROM {rawTable} AS q
                           WHERE q.server_id = $1
                           AND   q.collection_time > s.newest
                           AND   q.collection_time <= $3
                       ) AS covered
            FROM
            (
                SELECT MIN(collection_time) AS oldest, MAX(collection_time) AS newest
                FROM {QueryStatsCollectionSummary.Table}
                WHERE server_id = $1
            ) AS s
        ),
        """ : "";
        var coverFilter = fromSummary ? "AND   NOT (SELECT covered FROM summary_cover)" : "";
        var summaryArm = fromSummary ? $"""
                    UNION ALL
                    SELECT collection_time, database_name, sum_elapsed, sum_exec, n, max_interval
                    FROM {QueryStatsCollectionSummary.Table}
                    WHERE server_id = $1
                    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
                    AND   collection_time <= $3
                    AND   (SELECT covered FROM summary_cover)
        """ : "";

        // #7161: the collection's seconds are its gap to the previous collection (the shape ProcedureCollectionsCte settled on in
        // #5449), not MAX(sample_interval_seconds): that is the longest interval of ANY query in the collection, and a query that
        // returns every 15 or 30 minutes stretched a 60 s collection to 900 s, cutting the rate about 15-fold. The table is read from
        // maxGap before $2 so the first in-window collection has its previous one; the rows before $2 are dropped after the LAG.
        return $"""
        {coverCte}
        raw AS
        (
            SELECT
                collection_time, {elapsedOut}total_executions{matchedOut},
                -- Three states: every row stored 0 (a restart) is unrated whatever the gap; a previous collection within the collector's
                -- own gap policy gives the seconds; the store's first collection has no previous one and keeps its stored interval.
                CASE WHEN stored_interval = 0 THEN NULL
                     WHEN gap_seconds IS NOT NULL THEN CASE WHEN gap_seconds <= {maxGap} THEN gap_seconds END
                     ELSE NULLIF(stored_interval, 0)
                END AS interval_seconds
            FROM
            (
                SELECT
                    collection_time,
                    {elapsedSum}{executionSum}
                    MAX(seconds) AS stored_interval,
                    extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS gap_seconds
                FROM
                (
                    SELECT collection_time, database_name, delta_elapsed_time AS elapsed, delta_execution_count AS executions, 1 AS row_count, sample_interval_seconds AS seconds
                    FROM {rawTable}
                    WHERE server_id = $1
                    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
                    AND   collection_time <= $3
                    {coverFilter}
        {summaryArm}
                ) AS src
                GROUP BY collection_time
            ) AS g
            WHERE collection_time > $2
        )
        """;
    }

    /// <summary>
    /// #7161: the query grain's per-collection <c>raw</c> CTE without the elapsed sum, for the execution-count chart the viewer
    /// builds ($4 database filter, always on). Same interval rule as <see cref="RawCollectionsCte"/>.
    /// </summary>
    public static string QueryExecutionCollectionsCte() => RawCollectionsCte("query_stats", withDatabaseFilter: true, includeElapsed: false);

    /// <summary>
    /// #5449: the per-collection CTE the bucketed raw statement reads for <c>procedure_stats</c>, in place of
    /// <see cref="RawCollectionsCte"/>. The collector stores no row for a procedure that did no work in a cycle, so the stored
    /// collections alone are not the time axis: a minute in which nothing ran is a measured 0, not missing data.
    ///
    /// <para><b>The axis is the collector's SUCCESS runs.</b> A run that stored rows is a point at its stored
    /// <c>collection_time</c> (rows are stamped at the run's start). A run that stored none (<c>collect.collection_log</c> logs it
    /// after it finishes, so its row is later than the run's start) is an idle point carrying work 0 at the instant it began,
    /// the log time less its <c>duration_ms</c>. <c>duration_ms</c> is the SQL and storage time, never more than the run's wall
    /// clock, so the point never lands before the real start. A run owns the rows stamped after the previous SUCCESS run's log
    /// time up to its own; it is idle when it owns none. (The stored collections and the runs are merged into one ordered list,
    /// and a run whose predecessor in that list is another run, or nothing, owns no row: one sort, never a probe of the
    /// stored collections per run.) A run that failed stores nothing and is no point: the next point's gap
    /// covers it. Without a log (imported or old data) the axis is the stored collections alone.</para>
    ///
    /// <para><b>Where a stored collection's sums come from (#5638).</b> The collector writes one row per (collection, database) to
    /// <see cref="ProcedureStatsTotals"/> in the same transaction as the procedure rows, so a collection's sums are the sums of a
    /// handful of totals rows in place of about a thousand <c>procedure_stats</c> rows. The two sources are stitched at the server's
    /// FLOOR, <c>MIN(collection_time)</c> of the totals table for <c>$1</c> (<c>totals_floor</c>; <c>infinity</c> when the server has
    /// none): a collection at or after it reads the totals, a collection before it (written before the upgrade, which backfills
    /// nothing) reads the rows, so no collection is read from both. Each measure is the same aggregate of the same values (the sums of
    /// the per-database sums, the max of the per-database maxes, <c>matched_rows</c> = the sum of <c>row_count</c> over the chosen
    /// databases), NULL where every row's value was NULL, so the three-state interval contract reads the same from either source. The
    /// floor is its own scalar CTE so the rows arm carries <c>collection_time &lt; floor</c> as an index range (and TimescaleDB
    /// excludes chunks past it) and reads nothing for a window after the floor. A store below the V176 rung has no table; the
    /// Viewer's connect gate blocks it and the service migrates before it reads.</para>
    ///
    /// <para><b>A point's seconds</b> are the gap to the previous point, or NULL (an unrated point, counted by the bucket) when the
    /// gap passes <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>, the collector's own limit: a longer outage is
    /// out of the bucket's seconds, and a shorter one sits in the next point's gap, whose deltas measured it. A stored
    /// collection whose rows all carry interval 0 is a restart (the three-state contract, #3540) and stays unrated. The first
    /// point of the series has no previous point and uses the stored interval it carries (an idle one has none: unrated). A
    /// returning procedure's whole delta lands in the run that stored it and divides by that run's gap, never by the 10-50 minutes
    /// the row itself was last seen: the bucket's total work over its seconds is exact, and that run's own rate and peak read
    /// high.</para>
    ///
    /// <para>Both tables are read from <c>$2 - 1 hour</c> so the first point in the window has its previous point; points before
    /// <c>$2</c> are dropped after the previous point is found. The runs are read to <c>$3 + 1 hour</c>, because a run is logged
    /// after it finishes: an idle run that began inside the window but was logged just past <c>$3</c> still plots its 0. Stored
    /// rows stop at <c>$3</c> and the points do too (a run past <c>$3</c> whose rows were not read is dropped by that final bound,
    /// its point is never earlier than its own start). With <paramref name="withDatabaseFilter"/> the database clause is
    /// applied inside the sums as in <see cref="RawCollectionsCte"/>, and an idle point carries <c>matched_rows</c> 0. Ends in a
    /// CTE named <c>raw</c> with the query grain's columns. $1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    private static string ProcedureCollectionsCte(bool withDatabaseFilter, bool withProcedureFilter, bool procedureRowsByName)
    {
        /* #6303: with the procedure filter the database clause is parenthesized and ANDed with the procedure's name ($5); off, the text is unchanged. */
        var match = withProcedureFilter
            ? $"($4::text[] IS NULL OR database_name = ANY($4)) AND {ProcedureFullNameMatchSql}"
            : "$4::text[] IS NULL OR database_name = ANY($4)";
        var maxGap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
        var sums = withDatabaseFilter
            ? $"COALESCE(SUM(delta_elapsed_time) FILTER (WHERE {match}), 0) / 1000.0 AS total_elapsed_ms,\n"
              + $"        COALESCE(SUM(delta_execution_count) FILTER (WHERE {match}), 0) AS total_executions,\n"
              + $"        COUNT(*) FILTER (WHERE {match}) AS matched_rows,"
            : "SUM(delta_elapsed_time) / 1000.0 AS total_elapsed_ms,\n"
              + "        SUM(delta_execution_count) AS total_executions,";

        // #5638: the same three measures from the per-collection totals table, one row per (collection, database). SUM of the per-database
        // sums is the sum of the rows, and the filter picks the same databases (a NULL database never matches, here or on the rows).
        // row_count is COUNT(*), so its filtered sum is matched_rows; SUM(bigint) is numeric, so it is cast back to the bigint COUNT(*) gives.
        var totalsSums = withDatabaseFilter
            ? $"COALESCE(SUM(total_elapsed_time) FILTER (WHERE {match}), 0) / 1000.0 AS total_elapsed_ms,\n"
              + $"        COALESCE(SUM(total_execution_count) FILTER (WHERE {match}), 0) AS total_executions,\n"
              + $"        COALESCE(SUM(row_count) FILTER (WHERE {match}), 0)::bigint AS matched_rows,"
            : "SUM(total_elapsed_time) / 1000.0 AS total_elapsed_ms,\n"
              + "        SUM(total_execution_count) AS total_executions,";
        var matched = withDatabaseFilter ? ", matched_rows" : "";
        var idleMatched = withDatabaseFilter ? ", CAST(0 AS bigint)" : "";

        /* #6303: a read of ONE procedure. The totals table holds one row per (collection, database) and has no procedure columns, so
           it cannot give the procedure's sums. The rows are read for the whole window with the filter inside the sums (the totals are
           a copy of their sums, and the rows are kept), which is the read #3897 ran before #5638.

           #8570: procedureRowsByName is the same read for a store that has ProcedureStatsNameIndex. The totals do give what the read
           needs from every OTHER row of a collection: that the collection exists, and its longest stored interval. At or after the
           server's floor the collections and their interval are read from the totals, and the procedure's own rows are read with the
           name and the database in the WHERE (named), which the index seeks, so the aggregate takes in that procedure's rows and not
           every procedure's. A collection the procedure has no row in joins to nothing and is zero work with matched_rows 0, which is
           what the filtered sums give over a collection's rows. Before the floor (collections written before the totals table
           existed) the rows are the only source, and they are read with the filter inside the sums. Each collection comes from one
           side, as in the all-procedures read. Without the index the named read filters every row of the server in the window after
           fetching it, slower than the sums over the same rows, so the caller picks this text only when the index is there. */
        var storedCte = withProcedureFilter && procedureRowsByName
            ? $"""
totals_floor AS
(
    SELECT COALESCE(MIN(collection_time), 'infinity'::timestamp) AS floor_time
    FROM {ProcedureStatsTotals.Table}
    WHERE server_id = $1
),
named AS
(
    SELECT
        collection_time,
        SUM(delta_elapsed_time) AS elapsed_time,
        SUM(delta_execution_count) AS execution_count,
        COUNT(*) AS matched_rows
    FROM procedure_stats
    WHERE server_id = $1
    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
    AND   collection_time <= $3
    AND   collection_time >= (SELECT floor_time FROM totals_floor)
    AND   {match}
    GROUP BY collection_time
),
stored AS
(
    SELECT
        collection_time,
        {sums}
        MAX(sample_interval_seconds) AS max_interval_seconds
    FROM procedure_stats
    WHERE server_id = $1
    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
    AND   collection_time <= $3
    AND   collection_time < (SELECT floor_time FROM totals_floor)
    GROUP BY collection_time
    UNION ALL
    SELECT
        collections.collection_time,
        COALESCE(named.elapsed_time, 0) / 1000.0 AS total_elapsed_ms,
        COALESCE(named.execution_count, 0) AS total_executions,
        COALESCE(named.matched_rows, 0) AS matched_rows,
        collections.max_interval_seconds
    FROM
    (
        SELECT
            collection_time,
            MAX(max_sample_interval_seconds) AS max_interval_seconds
        FROM {ProcedureStatsTotals.Table}
        WHERE server_id = $1
        AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
        AND   collection_time <= $3
        GROUP BY collection_time
    ) AS collections
    LEFT JOIN named
      ON named.collection_time = collections.collection_time
),
"""
            : withProcedureFilter
            ? $"""
stored AS
(
    SELECT
        collection_time,
        {sums}
        MAX(sample_interval_seconds) AS max_interval_seconds
    FROM procedure_stats
    WHERE server_id = $1
    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
    AND   collection_time <= $3
    GROUP BY collection_time
),
"""
            : $"""
totals_floor AS
(
    SELECT COALESCE(MIN(collection_time), 'infinity'::timestamp) AS floor_time
    FROM {ProcedureStatsTotals.Table}
    WHERE server_id = $1
),
stored AS
(
    SELECT
        collection_time,
        {sums}
        MAX(sample_interval_seconds) AS max_interval_seconds
    FROM procedure_stats
    WHERE server_id = $1
    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
    AND   collection_time <= $3
    AND   collection_time < (SELECT floor_time FROM totals_floor)
    GROUP BY collection_time
    UNION ALL
    SELECT
        collection_time,
        {totalsSums}
        MAX(max_sample_interval_seconds) AS max_interval_seconds
    FROM {ProcedureStatsTotals.Table}
    WHERE server_id = $1
    AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
    AND   collection_time <= $3
    GROUP BY collection_time
),
""";

        return $"""
        {storedCte}
        runs AS
        (
            SELECT
                collection_time AS logged_at,
                COALESCE(duration_ms, 0) AS duration_ms
            FROM {PgSchemaGenerator.CollectSchema}.collection_log
            WHERE server_id = $1
            AND   collector_name = 'procedure_stats'
            AND   status = 'SUCCESS'
            AND   collection_time >= $2 - INTERVAL '{maxGap} seconds'
            AND   collection_time <= $3 + INTERVAL '{maxGap} seconds'
        ),
        events AS
        (
            SELECT collection_time AS event_time, 0 AS is_run, CAST(0 AS bigint) AS duration_ms
            FROM stored
            UNION ALL
            SELECT logged_at, 1, duration_ms
            FROM runs
        ),
        sequenced AS
        (
            SELECT
                event_time,
                is_run,
                duration_ms,
                LAG(is_run) OVER (ORDER BY event_time, is_run) AS previous_is_run
            FROM events
        ),
        points AS
        (
            SELECT collection_time, total_elapsed_ms, total_executions{matched}, max_interval_seconds, TRUE AS is_stored
            FROM stored
            UNION ALL
            SELECT
                q.event_time - q.duration_ms * INTERVAL '1 millisecond',
                CAST(0 AS numeric),
                CAST(0 AS numeric){idleMatched},
                CAST(NULL AS bigint),
                FALSE
            FROM sequenced AS q
            WHERE q.is_run = 1
            AND   COALESCE(q.previous_is_run, 1) = 1
        ),
        gapped AS
        (
            SELECT
                collection_time, total_elapsed_ms, total_executions{matched}, max_interval_seconds, is_stored,
                extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS gap_seconds
            FROM points
        ),
        raw AS
        (
            SELECT
                collection_time,
                total_elapsed_ms,
                total_executions,
                -- #5449: a stored collection whose rows ALL carry interval 0 reads as a restart and stays unrated, its seconds out of
                -- the bucket. This is the chosen three-state rule. It also catches a collection of only 0/0 rows (a quiet server whose
                -- procedure returns at or past the 3600 s gap policy): SQL cannot tell that from a collector restart, so the minute is
                -- unrated and counted in unrated_collections rather than rated 0.
                CASE WHEN is_stored AND max_interval_seconds = 0 THEN NULL
                     WHEN gap_seconds IS NOT NULL THEN CASE WHEN gap_seconds <= {maxGap} THEN gap_seconds END
                     WHEN is_stored THEN NULLIF(max_interval_seconds, 0)
                END AS interval_seconds{matched}
            FROM gapped
            WHERE collection_time > $2
            AND   collection_time <= $3
        )
        """;
    }

    /// <summary>
    /// The raw-tier duration trend BUCKETED (#3897): the per-collection CTE (see <c>RawCollectionsCte</c>: the same
    /// three-state interval, the same no-ELSE rate arms), with every collection then counted in the bucket of <c>$4</c>
    /// minutes its collection time falls in.
    ///
    /// <para><b>A bucket's rate is its summed work over its summed seconds</b> — time-weighted, never an average of
    /// the per-collection rates, which would weight a 30-second collection the same as a 300-second one (fleet
    /// gaps run p50 299 s, p99 830 s). Only RATED collections enter either sum: a collection whose interval was
    /// unknowable (a restart's stored 0, or the window's first pre-V128 collection with no LAG) carries fabricated
    /// zeros, so it is left out of the numerator AND the denominator rather than diluting the bucket toward 0. A
    /// bucket that held nothing rated has NULL rates — the unrated point #3541 A12 keeps — and
    /// <c>unrated_collections</c> counts every collection left out, so a restart inside a rated bucket is still
    /// reported. The peak is the bucket's worst single collection's rate, so a one-minute regression survives an
    /// hour-wide bucket.</para>
    ///
    /// <para><c>first_collection_time</c> is the bucket's first collection, rated or not, which is what
    /// <c>effective_start</c> reports: the point is stamped at its bucket's start (the first at the window's start,
    /// <c>GREATEST</c>), and a bucket start is not a collection the store held. With <paramref name="withDatabaseFilter"/>,
    /// $4 is the viewer's guarded <c>text[]</c> database filter (#1319), and
    /// the bucket width moves to $5 so the filter's own numbering never shifts; every MCP caller passes <c>false</c>,
    /// so the text and its $4 width are exactly what #3897 always ran. <c>collection_count</c> (#4234) is
    /// <c>COUNT(*)</c> over the same population as <c>first_collection_time</c> — every collection in the bucket,
    /// rated or not — trailing so the MCP tools, which read this statement positionally and stop at
    /// <c>unrated_collections</c>, are unaffected; the viewer's chart uses it to tell a true singleton bucket from
    /// one the bucketing actually merged (see <c>ViewerDataService.QueryTrends.cs</c>'s bucketed reader).
    /// $1 server_id, $2/$3 window (naive UTC), [$4 database filter], the last $ the bucket width in minutes.</para>
    ///
    /// <para><paramref name="procedureRowsByName"/> (#8570) is the one-procedure read for a store that has
    /// <see cref="ProcedureStatsNameIndex"/>: the same rows out, with the procedure's rows read by name and the collections taken
    /// from the per-collection totals. Off, the one-procedure text is the read with the filter inside the sums.</para>
    /// </summary>
    public static string BuildBucketedRawTrendSql(string rawTable, bool withDatabaseFilter, bool withProcedureFilter = false, bool procedureRowsByName = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rawTable);
        /* #8570: the by-name text is a shape of the one-procedure read and of nothing else. */
        if (procedureRowsByName && !withProcedureFilter)
        {
            throw new ArgumentException("Reading the procedure's rows by name is a one-procedure read.", nameof(procedureRowsByName));
        }

        /* #6303: one procedure of procedure_stats, by $5 (ProcedureFullNameMatchSql); the width moves to $6. Only the database-filtered procedure read takes it. */
        if (withProcedureFilter && (!withDatabaseFilter || rawTable != "procedure_stats"))
        {
            throw new ArgumentException("A procedure filter is a database-filtered read of procedure_stats.", nameof(withProcedureFilter));
        }

        var widthParam = withProcedureFilter ? "$6" : withDatabaseFilter ? "$5" : "$4";
        /* #5449: procedure_stats stores no row for a cycle in which nothing ran, so its collections are read through the
           collector's runs (ProcedureCollectionsCte); every other table stores every cycle and reads its own rows. */
        var collections = rawTable == "procedure_stats" ? ProcedureCollectionsCte(withDatabaseFilter, withProcedureFilter, procedureRowsByName) : RawCollectionsCte(rawTable, withDatabaseFilter);
        /* #5414 M1: every bucket is read over EVERY collection in it. Round 2: whether the chosen databases had any
           row at all is decided once, for the whole window (the tool's empty), and never per bucket: a bucket the
           databases were quiet in is a measured 0 and a bucket the store covered, and dropping it made it read missing
           and the window read truncated. */
        var matchedColumn = withDatabaseFilter ? ",\n                    matched_rows" : "";
        var windowHasRows = withDatabaseFilter
            ? "\n            WHERE EXISTS (SELECT 1 FROM rated WHERE matched_rows > 0)"
            : "";

        return $"""
            WITH {collections},
            rated AS
            (
                SELECT
                    collection_time,
                    CASE WHEN interval_seconds > 0 THEN total_elapsed_ms END AS rated_elapsed_ms,
                    CASE WHEN interval_seconds > 0 THEN total_executions END AS rated_executions,
                    CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds,
                    CASE WHEN interval_seconds > 0 THEN total_elapsed_ms / interval_seconds END AS elapsed_ms_per_second,
                    CASE WHEN interval_seconds > 0 THEN CAST(total_executions AS DOUBLE PRECISION) / interval_seconds END AS executions_per_second{matchedColumn}
                FROM raw
            )
            SELECT
                GREATEST(date_bin(CAST({widthParam} AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
                SUM(rated_elapsed_ms) / SUM(rated_seconds) AS elapsed_ms_per_second,
                CAST(SUM(rated_executions) AS DOUBLE PRECISION) / SUM(rated_seconds) AS executions_per_second,
                MAX(elapsed_ms_per_second) AS peak_elapsed_ms_per_second,
                MIN(collection_time) AS first_collection_time,
                COUNT(*) - COUNT(rated_seconds) AS unrated_collections,
                COUNT(*) AS collection_count,
                SUM(rated_executions) AS execution_count
            FROM rated{windowHasRows}
            GROUP BY 1
            ORDER BY 1
            """;
    }

    /// <summary>
    /// The hourly-tier duration trend BUCKETED (#3897): <see cref="BuildHourlyTrendSql"/>'s rollup read, with the
    /// rollup's hours then gathered into buckets of <c>$4</c> minutes (a whole number of hours; the tool refuses
    /// any other width on this tier). At 60 minutes each bucket is one hour and every figure is the unbucketed
    /// read's, divided by the same <see cref="HourlyBucketSecondsSql"/>. Wider, a bucket's rate is its hours'
    /// summed work over <see cref="HourlyBucketSecondsSql"/> per hour the rollup holds in it — the per-hour rates
    /// time-weighted, so a bucket the window cuts short, or one whose newest hour has not materialized yet, is
    /// not read low for hours it does not contain. The rollup keeps hourly sums, not the collections inside them,
    /// so the peak on this tier is the bucket's busiest HOUR — the finest grain the rollup holds, and at 60 minutes
    /// the point's own rate; nor is any hour unrated, because its denominator is known. $1 server_id, $2/$3 window
    /// (naive UTC; $3 is EXCLUSIVE — a bucket is stamped at its START, so the hour that begins at $3 lies after
    /// the window and is not read), $4 the bucket width in minutes. With <paramref name="withDatabaseFilter"/> (#5244:
    /// every hourly rollup and the interval successors group by <c>database_name</c>), $4 is the guarded
    /// <c>text[]</c> database filter (<see cref="DatabaseFilter.Clause"/>'s shape) and the width moves to $5, as
    /// <see cref="BuildBucketedRawTrendSql"/> does; off, the text is the one the MCP reader's constants pin.
    /// With <paramref name="coverIdleHours"/> (#5449, the procedure rollups only) the hours <see cref="ProcedureIdleHoursSql"/> finds
    /// (a SUCCESS run of the collector, no raw row) count as zero work, so a quiet hour is in the bucket's seconds as it is on a
    /// store that kept the idle rows; off, the text is unchanged.
    /// </summary>
    public static string BuildBucketedHourlyTrendSql(string hourlyView, bool withDatabaseFilter = false, bool coverIdleHours = false, bool withProcedureFilter = false, bool fromSummary = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hourlyView);
        /* #11226: the summary arm is the plan-cache query trend's (query_stats), database-filtered, and no procedure read takes it. */
        if (fromSummary && (!withDatabaseFilter || coverIdleHours || withProcedureFilter))
        {
            throw new ArgumentException("The summary arm is the database-filtered query_stats read.", nameof(fromSummary));
        }

        /* #6303: one procedure of the procedure rollups (they group by schema_name, object_name): $5 the name, the width $6. */
        if (withProcedureFilter && (!withDatabaseFilter || !coverIdleHours))
        {
            throw new ArgumentException("A procedure filter is a database-filtered read of a procedure rollup.", nameof(withProcedureFilter));
        }

        /* #5414 M1: the filter goes inside the aggregates, so an hour where the chosen databases had no rollup row
           still counts (zero work) in the bucket's hour count; matched_rows decides empty, once for the whole window
           (round 2: never per bucket, so a quiet bucket reads 0 and not missing). */
        var match = withProcedureFilter
            ? $"($4::text[] IS NULL OR database_name = ANY($4)) AND {ProcedureFullNameMatchSql}"
            : "$4::text[] IS NULL OR database_name = ANY($4)";
        var matchedRows = fromSummary ? $"COALESCE(SUM(row_count) FILTER (WHERE {match}), 0)::bigint" : $"COUNT(*) FILTER (WHERE {match})";
        var sums = withDatabaseFilter
            ? $"COALESCE(SUM(elapsed_time_sum) FILTER (WHERE {match}), 0) / 1000.0 AS elapsed_ms,\n"
              + $"                    COALESCE(SUM(execution_count_sum) FILTER (WHERE {match}), 0) AS executions,\n"
              + $"                    {matchedRows} AS matched_rows"
            : "SUM(elapsed_time_sum) / 1000.0 AS elapsed_ms,\n"
              + "                    SUM(execution_count_sum) AS executions";
        var windowHasRows = withDatabaseFilter
            ? "\n            WHERE EXISTS (SELECT 1 FROM hourly WHERE matched_rows > 0)"
            : "";
        var widthParam = withProcedureFilter ? "$6" : withDatabaseFilter ? "$5" : "$4";

        /* #5449: procedure rollups hold no row for an hour in which no procedure worked, so the hours the bucket divides by (COUNT(*)
           of the rollup's hours in it) leave out the idle ones and a wider bucket reads high where an older store, which kept the
           idle rows, reads lower. ProcedureIdleHoursSql adds the hours a SUCCESS run of the collector falls in with no raw row in
           them as zero work; an outage hour (no rollup row, no run) stays out of the bucket's seconds. */
        var filled = coverIdleHours
            ? $"""
            ,
            {ProcedureIdleHoursSql()},
            filled AS
            (
                SELECT bucket, elapsed_ms, executions
                FROM hourly
                UNION ALL
                SELECT idle_hours.bucket, 0, 0
                FROM idle_hours
                WHERE NOT EXISTS (SELECT 1 FROM hourly WHERE hourly.bucket = idle_hours.bucket)
            )
            """
            : "";
        var source = coverIdleHours ? "filled" : "hourly";

        /* #11226: every read but the plan-cache trend's summary arm keeps its text exactly. */
        if (!fromSummary)
        {
            return $"""
                WITH hourly AS
                (
                    SELECT
                        bucket,
                        {sums}
                    FROM {hourlyView}
                    WHERE server_id = $1
                    AND   bucket >= $2
                    AND   bucket < $3
                    GROUP BY bucket
                ){filled}
                SELECT
                    GREATEST(date_bin(CAST({widthParam} AS integer) * INTERVAL '1 minute', bucket, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
                    SUM(elapsed_ms) / (COUNT(*) * {HourlyBucketSecondsSql}) AS elapsed_ms_per_second,
                    CAST(SUM(executions) AS DOUBLE PRECISION) / (COUNT(*) * {HourlyBucketSecondsSql}) AS executions_per_second,
                    MAX(elapsed_ms / {HourlyBucketSecondsSql}) AS peak_elapsed_ms_per_second,
                    MIN(bucket) AS first_collection_time,
                    0 AS unrated_collections,
                    SUM(executions) AS execution_count
                FROM {source}{windowHasRows}
                GROUP BY 1
                ORDER BY 1
                """;
        }

        var coverCte = SummaryCoverCteSql();
        var hourlySource = SummaryHourlySourceSql(hourlyView);

        return $"""
            {coverCte} hourly AS
            (
                SELECT
                    bucket,
                    {sums}
                FROM {hourlySource}
                GROUP BY bucket
            ){filled}
            SELECT
                GREATEST(date_bin(CAST({widthParam} AS integer) * INTERVAL '1 minute', bucket, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
                SUM(elapsed_ms) / (COUNT(*) * {HourlyBucketSecondsSql}) AS elapsed_ms_per_second,
                CAST(SUM(executions) AS DOUBLE PRECISION) / (COUNT(*) * {HourlyBucketSecondsSql}) AS executions_per_second,
                MAX(elapsed_ms / {HourlyBucketSecondsSql}) AS peak_elapsed_ms_per_second,
                MIN(bucket) AS first_collection_time,
                0 AS unrated_collections,
                SUM(executions) AS execution_count
            FROM {source}{windowHasRows}
            GROUP BY 1
            ORDER BY 1
            """;
    }

    /// <summary>
    /// #6303: the average CPU per execution of ONE procedure, in the same buckets as <see cref="BuildBucketedRawTrendSql"/> (raw) or
    /// <see cref="BuildBucketedHourlyTrendSql"/> (hourly: <paramref name="hourlyFromClause"/> is the route's relation). A bucket's
    /// figure is its summed worker time over its summed executions (never an average of averages), NULL when nothing executed in it.
    /// Both tiers carry worker time; the hourly rollup carries no spills or reads columns of the Viewer's other series, so this is
    /// the only extra series. Rows with stored interval 0 (restart) are left out on both tiers, as the hourly rollup leaves them out.
    /// $1 server_id, $2/$3 window (naive UTC), $4 database filter, $5 the procedure's name, $6 the bucket width in minutes.
    /// </summary>
    public static string BuildProcedureAvgCpuSql(bool hourly, string hourlyFromClause)
    {
        var match = $"($4::text[] IS NULL OR database_name = ANY($4)) AND {ProcedureFullNameMatchSql}";
        var bucketStart = $"GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', {(hourly ? "bucket" : "collection_time")}, {TrendBucketSql.OriginSql}), $2)";
        if (!hourly)
        {
            return $"""
                SELECT {bucketStart} AS bucket_start,
                       SUM(delta_worker_time) / 1000.0 / NULLIF(SUM(delta_execution_count), 0) AS avg_cpu_ms
                FROM procedure_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   sample_interval_seconds IS DISTINCT FROM 0
                AND   {match}
                GROUP BY 1
                ORDER BY 1
                """;
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(hourlyFromClause);
        return $"""
            SELECT {bucketStart} AS bucket_start,
                   SUM(worker_time_sum) / 1000.0 / NULLIF(SUM(execution_count_sum), 0) AS avg_cpu_ms
            FROM {hourlyFromClause}
            WHERE server_id = $1
            AND   bucket >= $2
            AND   bucket < $3
            AND   {match}
            GROUP BY 1
            ORDER BY 1
            """;
    }

    /// <summary>The procedure-stats hourly trend — <see cref="BuildHourlyTrendSql"/> over
    /// <see cref="TimescaleSupport.ProcedureStatsHourlyView"/>.</summary>
    public static string ProcedureDurationTrendHourlySql(bool withDatabaseFilter)
        => BuildHourlyTrendSql(TimescaleSupport.ProcedureStatsHourlyView, withDatabaseFilter, coverIdleHours: true);

    /// <summary>
    /// #7608: the query-history trend read over an hourly rollup relation (<paramref name="hourlyRelation"/>: the legacy
    /// <c>query_stats_hourly</c>, its interval-honest successor, or a stitched relation). The rollup keeps one row per
    /// <c>sql_handle</c> per hour, so the three measures are summed per bucket. #8063: the rollup's hours are gathered into
    /// buckets of <c>$6</c> minutes (a whole number of hours; the tool refuses any other width on this tier) from the shared
    /// origin, the first clamped to the window's start, so a window of N hours gives at most N points at 60 minutes and
    /// fewer at a wider width. The columns the rollup does not carry are typed NULLs in the raw query's ordinals; the first
    /// collection is the bucket's first hour, and <c>collection_count</c> is NULL because the rollup does not count collections.
    /// $1 server_id, $2 database_name, $3 query_hash, $4/$5 window (naive UTC, end exclusive), $6 the bucket width in minutes.
    /// </summary>
    public static string BuildQueryHistoryHourlySql(string hourlyRelation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hourlyRelation);

        return $"""
        SELECT
            bucket_start AS collection_time,
            CAST(SUM(execution_count_sum) AS bigint) AS delta_execution_count,
            CAST(SUM(worker_time_sum) AS bigint) AS delta_worker_time,
            CAST(SUM(elapsed_time_sum) AS bigint) AS delta_elapsed_time,
            CAST(NULL AS bigint) AS delta_logical_reads,
            CAST(NULL AS bigint) AS delta_logical_writes,
            CAST(NULL AS bigint) AS delta_physical_reads,
            CAST(NULL AS bigint) AS delta_rows,
            CAST(NULL AS bigint) AS delta_spills,
            CAST(NULL AS int) AS min_dop,
            CAST(NULL AS int) AS max_dop,
            CAST(NULL AS text) AS query_plan_hash,
            CAST(NULL AS int) AS plan_count,
            MIN(bucket) AS first_collection_time,
            CAST(NULL AS int) AS collection_count
        FROM
        (
            SELECT
                bucket,
                execution_count_sum,
                worker_time_sum,
                elapsed_time_sum,
                GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', bucket, {TrendBucketSql.OriginSql}), $4) AS bucket_start
            FROM {hourlyRelation}
            WHERE server_id = $1
            AND   database_name = $2
            AND   query_hash = $3
            AND   bucket >= $4
            AND   bucket < $5
        ) AS h
        GROUP BY bucket_start
        ORDER BY bucket_start
        """;
    }

    /// <summary>
    /// #8801: <see cref="BuildQueryHistoryHourlySql"/> with the hours the rollup has not built read from the raw rows. The
    /// rollup side stops below <c>$7</c>, the rollup's measured end (<see cref="RollupCoverage.HourlyEndCeiling"/>), and the
    /// raw side sums <c>query_stats</c> from <c>$7</c> to the window's end into the same buckets, so each hour comes from one
    /// side and the window's totals are the raw totals. A raw row's first collection is its hour's start, the stamp the rollup
    /// keeps for an hour, and the columns the rollup does not carry stay typed NULLs on every point. $1 to $6 as
    /// <see cref="BuildQueryHistoryHourlySql"/> (the window's end is inclusive on the raw side), $7 the rollup's end (naive UTC).
    /// </summary>
    public static string BuildQueryHistoryHourlyWithRawTailSql(string hourlyRelation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hourlyRelation);

        return $"""
        SELECT
            bucket_start AS collection_time,
            CAST(SUM(execution_count_sum) AS bigint) AS delta_execution_count,
            CAST(SUM(worker_time_sum) AS bigint) AS delta_worker_time,
            CAST(SUM(elapsed_time_sum) AS bigint) AS delta_elapsed_time,
            CAST(NULL AS bigint) AS delta_logical_reads,
            CAST(NULL AS bigint) AS delta_logical_writes,
            CAST(NULL AS bigint) AS delta_physical_reads,
            CAST(NULL AS bigint) AS delta_rows,
            CAST(NULL AS bigint) AS delta_spills,
            CAST(NULL AS int) AS min_dop,
            CAST(NULL AS int) AS max_dop,
            CAST(NULL AS text) AS query_plan_hash,
            CAST(NULL AS int) AS plan_count,
            MIN(bucket) AS first_collection_time,
            CAST(NULL AS int) AS collection_count
        FROM
        (
            SELECT
                bucket,
                execution_count_sum,
                worker_time_sum,
                elapsed_time_sum,
                GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', bucket, {TrendBucketSql.OriginSql}), $4) AS bucket_start
            FROM {hourlyRelation}
            WHERE server_id = $1
            AND   database_name = $2
            AND   query_hash = $3
            AND   bucket >= $4
            AND   bucket < $5
            AND   bucket < $7
            UNION ALL
            SELECT
                GREATEST(date_trunc('hour', qs.collection_time), $4) AS bucket,
                COALESCE(qs.delta_execution_count, 0) AS execution_count_sum,
                COALESCE(qs.delta_worker_time, 0) AS worker_time_sum,
                COALESCE(qs.delta_elapsed_time, 0) AS elapsed_time_sum,
                GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', qs.collection_time, {TrendBucketSql.OriginSql}), $4) AS bucket_start
            FROM query_stats AS qs
            WHERE qs.server_id = $1
            AND   qs.database_name = $2
            AND   qs.query_hash = $3
            AND   qs.collection_time >= $7
            AND   qs.collection_time > $4
            AND   qs.collection_time <= $5
        ) AS h
        GROUP BY bucket_start
        ORDER BY bucket_start
        """;
    }
}
