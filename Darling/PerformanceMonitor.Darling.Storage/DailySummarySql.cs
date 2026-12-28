/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The Performance Calendar / Daily Summary aggregate SQL and its #1661 retention-tier routing. It lives in Storage so the viewer's
/// <c>ViewerDataService</c> and the service's <c>DarlingHealthReader</c> (<c>get_daily_health</c>) route the same day identically.
/// </summary>
public static class DailySummarySql
{
    /// <summary>
    /// Per-day daily summary. $1 server_id, [$2, $3) naive UTC, $4 <see cref="EventWindowFloor"/> for $2, $5 Azure master scope
    /// (master-scoped routes only), $6 to $8 bounds from <see cref="CollectionLogDaily.ReadRunAsync"/>. <see cref="RangeReadFor"/>
    /// texts also name $9 to $14 where <see cref="DailySummaryRangeRead.Binds(string)"/> says so (#11722), read in the same
    /// transaction. Deadlocks and blocked reports count on the day they happened, other sources on the day collected.
    /// Waits merge on <c>rtrim(wait_type)</c> for names SQL Server reports with a trailing space (#4884).
    /// </summary>
    private const string RangeSqlTemplate = $"""
        WITH wait_per_spelling AS (
            SELECT date_trunc('day', collection_time) AS d, wait_type, SUM(delta_wait_time_ms) AS ms
            FROM v_wait_stats
            WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND delta_wait_time_ms > 0
            GROUP BY 1, 2
        ),
        wait_per_type AS (
            SELECT d, rtrim(wait_type) AS wait_type, SUM(ms) AS ms
            FROM wait_per_spelling
            GROUP BY 1, 2
        ),
        wait_totals AS (
            SELECT d, SUM(ms) / 1000.0 AS total_wait_sec
            FROM wait_per_type
            GROUP BY d
        ),
        wait_top AS (
            /* Per-day top wait type = the wait with the most delta time that day (Postgres DISTINCT ON). */
            SELECT DISTINCT ON (d) d, wait_type AS top_wait_type
            FROM wait_per_type
            ORDER BY d, ms DESC
        ),
        waits AS (
            SELECT t.d, t.total_wait_sec, tp.top_wait_type
            FROM wait_totals t
            LEFT JOIN wait_top tp ON tp.d = t.d
        ),
        queries AS (
            /* #3905: distinct (day, hash) pairs, then counted -- the distinct-hash count per day, in a shape
               the planner can hash rather than sort. See DailySummarySql.QueriesCteRaw. */
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
                /* #7147: collect.query_stats, not the v_query_stats view: the view's payload joins keep the planner off an
                   index-only scan even though this read needs only server_id, collection_time and query_hash.
                   #8651: unique queries counts queries with credited executions in the window, so a restart row
                   (sample_interval_seconds = 0: a first sighting, an uncredited reset or a gap) does not count its hash. A NULL
                   interval (a row from before the column) passes, the rule the interval rollups' own WHERE states. */
                FROM collect.query_stats
                WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                  AND sample_interval_seconds IS DISTINCT FROM 0
            ) AS x
            GROUP BY x.d
        ),
        deadlocks AS (
            /* Windowed and day-bucketed on when the deadlock HAPPENED, so a deadlock at 23:50 that was collected
               at 00:10 counts on the day it happened. $4 is the EventWindowFloor for $2: a partition-column bound
               with no upper limit, so an event collected late still counts. */
            SELECT date_trunc('day', deadlock_time) AS d, COUNT(*) AS c
            FROM v_deadlocks
            WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time < $3
            AND   collection_time >= $4
            GROUP BY 1
        ),
        /*blocking-waits*/
        bpr AS (
            /* #7028: the day's blocking WAITS, chosen per hour as the blocking alerts choose them for their rolling
               hour (BlockingWaits.HourlyChosenWaitsSql): each hour (on Azure SQL Database each database and hour) takes its blocked-process-report waits when it has
               any, else its DMV snapshot waits, so an hour that paged on DMV waits alone still counts in a day that
               holds reports in another hour. c is the count the band bands and every surface shows, max_wait_ms
               the longest of those waits. A wait lands on the day of its representative report (XE: event_time,
               DMV: collection_time). xe_c counts the waits that came from reports: an hour that holds any report
               waits chooses them, so a day holds blocked-process reports exactly when xe_c > 0, whatever else the
               hour-choice picked. */
            SELECT date_trunc('day', event_time) AS d, COUNT(*) AS c, MAX(wait_time_ms) AS max_wait_ms,
                   COUNT(*) FILTER (WHERE from_xe) AS xe_c
            FROM blk
            GROUP BY 1
        ),
        dmv AS (
            /* #7028: the snapshot arm's value per day, from the gated chain above (dmv_gated). */
            SELECT d, peak_snapshot_wait_ms FROM dmv_gated
        ),
        cpu AS (
            /* Total host CPU = SQL + other-process (NULL on Linux -> 0), matching the Overview headline. The
               80 is ServerHealthThresholds.CpuWarningPercent, the card band's Warning bar, restated as a
               literal because this is a SQL string and pinned equal by both suites (#3539 A2). Deliberately
               NOT the alert engine's configurable CPU threshold: this statement re-counts at read time, so
               binding it to a knob would recolour every past day the moment the knob moved. The count feeds
               a bar that scales with the window (DailyHealthThresholds.HighCpuCriticalSamplesFor). */
            SELECT date_trunc('day', measured.sample_time) AS d,
                   COUNT(*) FILTER (WHERE (measured.sqlserver_cpu_utilization + COALESCE(measured.other_process_cpu_utilization, 0)) >= 80) AS c
            FROM (/*cpu-samples*/) AS measured
            GROUP BY 1
        ),
        /* coll counts runs and errors per day (#8549, #11247). The caller reads the run of stored days first (CollectionLogDaily.ReadRunAsync) and binds
           $6 the oldest hour the hourly rollup can hold, $7 the first stored day inside the window and $8 the end of the contiguous run of stored days from it
           (an empty table gives $7 = $8 = $2). Every raw arm is bounded by those plain parameters, so only the chunks of the days outside the run are planned
           (a bound the planner cannot see plans every raw chunk, 351 of them on a 366-day window):
             - coll_stored: the stored days [$7, $8). A stored row with zero runs is an empty day, which has no row here, as the raw read has none.
             - coll_raw_head: raw before $7, the window's head (the partial first day, the days before the first stored day).
             - coll_rolled, coll_raw_ranges, coll_raw: from $8 on, the closed hours the hourly rollup (V186, collect.collection_log_hourly) holds, summed per hour,
               and the raw log for the hours it does not hold (an hour with no row is read raw and found empty, which is the raw answer): the window's partial
               edge hours, an hour the rollup pass has not reached, the open hour.
             - coll_raw_old: raw from $8 to $6, the days older than the hourly table that no stored row covers.
           The stored day and the hourly and raw arms never overlap, so the answer equals a plain raw count. A row written after the run was read lies
           outside [$7, $8) or is in the same transaction snapshot, so a writer pass between the two statements cannot change the rows. */
        coll_stored AS MATERIALIZED (
            SELECT s.day AS d, s.runs, s.errs
            FROM collect.collection_log_daily AS s
            WHERE s.server_id = $1 AND s.day >= $7::timestamp AND s.day < $8::timestamp AND s.runs > 0
        ),
        coll_rolled AS MATERIALIZED (
            SELECT hr.hour_start, SUM(hr.total_runs) AS runs, SUM(hr.error_count) AS errs
            FROM collect.collection_log_hourly AS hr
            WHERE hr.server_id = $1 AND hr.hour_start >= GREATEST($2, $6::timestamp, $8::timestamp) AND hr.hour_start <= $3 - INTERVAL '1 hour'
            GROUP BY hr.hour_start
        ),
        coll_raw_head AS (
            SELECT date_trunc('day', x.collection_time) AS d,
                   COUNT(*) AS runs,
                   COUNT(*) FILTER (WHERE x.status = 'ERROR') AS errs
            FROM v_collection_log AS x
            WHERE x.server_id = $1 AND x.collection_time >= $2 AND x.collection_time < $3 AND x.collection_time < $7::timestamp
            AND   x.{CollectionCycleRow.NotCycleRowSql}
            GROUP BY 1
        ),
        coll_raw_old AS (
            SELECT date_trunc('day', x.collection_time) AS d,
                   COUNT(*) AS runs,
                   COUNT(*) FILTER (WHERE x.status = 'ERROR') AS errs
            FROM v_collection_log AS x
            WHERE x.server_id = $1 AND x.collection_time >= $2 AND x.collection_time < $3 AND x.collection_time >= $8::timestamp AND x.collection_time < $6::timestamp
            AND   x.{CollectionCycleRow.NotCycleRowSql}
            GROUP BY 1
        ),
        coll_raw_ranges AS (
            /* The hours from $8 on that the rollup does not hold, as islands of consecutive hours, clipped to the window. */
            SELECT GREATEST(MIN(g.hour_start), $2) AS range_start,
                   LEAST(MAX(g.hour_start) + INTERVAL '1 hour', $3) AS range_end
            FROM (
                SELECT s.hour_start,
                       s.hour_start - ROW_NUMBER() OVER (ORDER BY s.hour_start) * INTERVAL '1 hour' AS island
                FROM generate_series(date_trunc('hour', GREATEST($2, $6::timestamp, $8::timestamp)::timestamp), date_trunc('hour', $3::timestamp - INTERVAL '1 microsecond'), INTERVAL '1 hour') AS s(hour_start)
                WHERE NOT EXISTS (SELECT 1 FROM coll_rolled AS r WHERE r.hour_start = s.hour_start)
            ) AS g
            GROUP BY g.island
        ),
        coll_raw AS (
            /* #5506's bounded probe per range: OFFSET 0 keeps the planner from flattening the LATERAL into a join over
               the server's whole window, the plan that read every uncompressed chunk. */
            SELECT date_trunc('day', l.collection_time) AS d,
                   COUNT(*) AS runs,
                   COUNT(*) FILTER (WHERE status = 'ERROR') AS errs
            FROM coll_raw_ranges AS rr
            CROSS JOIN LATERAL (
                SELECT x.collection_time, x.status
                FROM v_collection_log AS x
                WHERE x.server_id = $1
                AND   x.collection_time >= rr.range_start AND x.collection_time < rr.range_end
                AND   x.collection_time >= GREATEST($2, $6::timestamp, $8::timestamp) AND x.collection_time < $3
                AND   x.{CollectionCycleRow.NotCycleRowSql}
                OFFSET 0
            ) AS l
            GROUP BY 1
        ),
        coll AS (
            /* Any run (all statuses) marks the day as collected -> it appears even if every metric is quiet
               (a quiet monitored day is Healthy/green, not No-Data/grey). runs is also the denominator the
               error SHARE bands on (#3539 A2); errs alone used to make the day Critical on presence. */
            SELECT p.d, SUM(p.runs)::bigint AS runs, SUM(p.errs)::bigint AS errs
            FROM (
                SELECT d, runs, errs FROM coll_stored
                UNION ALL
                SELECT date_trunc('day', hour_start) AS d, runs, errs FROM coll_rolled
                UNION ALL
                SELECT d, runs, errs FROM coll_raw_head
                UNION ALL
                SELECT d, runs, errs FROM coll_raw_old
                UNION ALL
                SELECT d, runs, errs FROM coll_raw
            ) AS p
            GROUP BY p.d
        ),
        mem AS (
            /* #7691: one event is one (second, notification), however many memory nodes reported it. The distinct pairs come from one GROUP BY
               (hashed), never from a DISTINCT aggregate, which PostgreSQL sorts. An event counts in a bar when any of its records meets the bar. */
            SELECT ev.d,
                   COUNT(*) FILTER (WHERE ev.pressured) AS pressure,
                   COUNT(*) FILTER (WHERE ev.criticalp) AS critical
            FROM (
                SELECT date_trunc('day', collection_time) AS d,
                       BOOL_OR(memory_indicators_process >= 2 OR memory_indicators_system >= 2) AS pressured,
                       BOOL_OR(memory_indicators_process >= 3) AS criticalp
                FROM v_memory_pressure_events
                WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                GROUP BY date_trunc('day', collection_time), date_trunc('second', sample_time), memory_notification
            ) ev
            GROUP BY ev.d
        ),
        alerts AS (
            /* Actionable alerts only: exclude dismissed rows and resolution/good-news notices, mirroring
               AlertMetricClassifier.IsResolution. The suffix list must match that method exactly — it is a
               hand-maintained SQL copy, so widening one without the other silently counts recoveries
               ("Collection Resumed", "Agent Restarted", "AG Sync Recovered") as actionable alerts. */
            SELECT date_trunc('day', alert_time) AS d, COUNT(*) AS c
            FROM config_alert_log
            WHERE server_id = $1 AND alert_time >= $2 AND alert_time < $3
              AND dismissed = FALSE
              AND metric_name NOT LIKE '%Cleared%'
              AND metric_name NOT LIKE '%Resolved%'
              AND metric_name NOT LIKE '%Restored%'
              AND metric_name NOT LIKE '%Resumed%'
              AND (metric_name NOT LIKE '%Restarted%' OR metric_name = 'Instance Restarted')
              AND metric_name NOT LIKE '%Recovered%'
              AND metric_name NOT LIKE '%Reconnected%'
            GROUP BY 1
        ),
        day_spine AS (
            SELECT d FROM waits
            UNION SELECT d FROM queries
            UNION SELECT d FROM deadlocks
            UNION SELECT d FROM bpr
            UNION SELECT d FROM dmv
            UNION SELECT d FROM cpu
            UNION SELECT d FROM coll
            UNION SELECT d FROM mem
            UNION SELECT d FROM alerts
        )
        SELECT
            s.d AS day,
            COALESCE(w.total_wait_sec, 0) AS total_wait_sec,
            w.top_wait_type,
            /* #3653 A6: the count when the queries CTE holds the day with one, 0 when it does not hold the day,
               and NULL when it holds the day WITHOUT a count — the routed form's "not carried at this tier" row
               (QueriesCteForCagg's third member). On raw the CTE never produces a NULL count (a COUNT is never
               NULL), so here this is the old COALESCE-to-zero by another spelling, and the spelling is what lets one
               outer select serve every tier without a second projection swap. Measurement contract rule 1
               (MeasurementContractCensusTests): what was not measured is NULL, never 0 — the daily calendar
               is an instance of it. The readers keep the NULL (long?) and name the day in days_missing[]. */
            CASE WHEN q.d IS NULL THEN 0 ELSE q.c END AS unique_queries,
            COALESCE(dl.c, 0) AS deadlock_count,
            COALESCE(b.c, 0) AS blocking_events,
            COALESCE(cp.c, 0) AS high_cpu_events,
            COALESCE(cl.errs, 0) AS collection_errors,
            COALESCE(m.pressure, 0) AS memory_pressure_events,
            COALESCE(m.critical, 0) AS memory_critical_events,
            COALESCE(al.c, 0) AS alert_count,
            /* Peak block wait (ms): the longest of the waits blocking_events counts (#7028), so the day-detail blocking
               reason ('N blocking events (peak block X)') reconciles with the count. 0 when the day has none. */
            COALESCE(b.max_wait_ms, 0) AS peak_block_wait_ms,
            /* Every collector run in the window (#3539 A2): the denominator that turns collection_errors
               into a share. Appended after peak_block_wait_ms so every existing ordinal read stays where it was. */
            COALESCE(cl.runs, 0) AS collection_runs,
            /* #3541 A9: how many of the seven per-signal sources hold at least one row for the day — the
               retention arm's PRESENCE fact. The spine is a UNION over nine sources aging out at different
               horizons, each LEFT JOINed and COALESCEd to zero, so a day the collection log (60 days) or the
               alert log (90) still names can have every signal (30) purged and read as measured-zero-Healthy.
               The reader judges such a day by this count against the store's retention horizon: zero sources
               past the horizon is a purged shell, some sources past it is a day the purge has not reached.
               A source counts as present when its grouped CTE produced a row for the day, which for cpu is
               "any sample" (the FILTER is inside the aggregate) and for waits is "any positive delta".
               Appended LAST, after collection_runs, for the same ordinal reason.
               #3653 A6: the queries arm reads the COUNT rather than the day, because the routed form's
               not-carried row (QueriesCteForCagg) carries the day with a NULL count — the rollup holds no row
               for that day, so it is not a source that holds the day, and counting it present would turn a
               purged shell whose one surviving "signal" is a day the tier never carried into past_horizon.
               On raw a queries row always carries a count, so the two spellings agree there. */
            (CASE WHEN w.d IS NULL THEN 0 ELSE 1 END)
              + (CASE WHEN q.c IS NULL THEN 0 ELSE 1 END)
              + (CASE WHEN dl.d IS NULL THEN 0 ELSE 1 END)
              /* Blocking is TWO sources, as the retention notes' "N of 7" counts them: the blocked-process reports and the
                 DMV snapshots are separate tables with their own retention (#7028). The chosen waits (b.d) can come from
                 either side, so the reports arm reads xe_c, the report-sourced waits, and a DMV-only day does not count
                 as holding reports. dm.d is non-null on every day that holds a snapshot, whatever its gated value (the
                 gate keeps one row per day with an in-window snapshot, and a low value is 0, not no row). */
              + (CASE WHEN COALESCE(b.xe_c, 0) = 0 THEN 0 ELSE 1 END)
              + (CASE WHEN dm.d IS NULL THEN 0 ELSE 1 END)
              + (CASE WHEN cp.d IS NULL THEN 0 ELSE 1 END)
              + (CASE WHEN m.d IS NULL THEN 0 ELSE 1 END) AS signal_sources_present,
            /* #7028: the blocking band's snapshot arm, the Blocking Wait Time alert's own measure: the largest total
               blocked wait of one DMV snapshot in the day after the alert's persistence gate (three adjacent snapshots,
               or one at three times the bar), in milliseconds, 0 when the day has no snapshot. Replaces
               blocking_reports (#5644), which the band no longer reads: it bands on blocking_events (waits). Appended
               after signal_sources_present, so every existing ordinal read stays where it was. */
            COALESCE(CAST(ROUND(dm.peak_snapshot_wait_ms) AS bigint), 0) AS peak_snapshot_wait_ms,
            /* #13486: how many of blocking_events came from blocked process reports. The rest came from the snapshots. */
            COALESCE(b.xe_c, 0) AS blocking_report_waits
        FROM day_spine s
        LEFT JOIN waits w ON w.d = s.d
        LEFT JOIN queries q ON q.d = s.d
        LEFT JOIN deadlocks dl ON dl.d = s.d
        LEFT JOIN bpr b ON b.d = s.d
        LEFT JOIN dmv dm ON dm.d = s.d
        LEFT JOIN cpu cp ON cp.d = s.d
        LEFT JOIN coll cl ON cl.d = s.d
        LEFT JOIN mem m ON m.d = s.d
        LEFT JOIN alerts al ON al.d = s.d
        ORDER BY s.d
        """;

    /// <summary>
    /// <see cref="RangeSqlTemplate"/> with the blocking chains spliced in. <c>blocking_events</c> counts blocking WAITS, not
    /// blocked-process report rows, which repeat per wait (<see cref="BlockingWaits.WaitsCteSql"/>, #7028).
    /// </summary>
    public static readonly string RangeSql = RangeSqlTemplate.Replace(
        "/*cpu-samples*/",
        /* #13645: a sample belongs to the day it was measured. Samples reads (start, end], and the day window is [$2, $3). */
        CpuSampleTimeSql.Samples("($2::timestamp - INTERVAL '1 microsecond')", "($3::timestamp - INTERVAL '1 microsecond')"),
        StringComparison.Ordinal).Replace(
        "/*blocking-waits*/",
        /* The DMV rows are read once, from the lookback floor (a streak that began before $2 is seen), and the waits
           and the gate both take them from here. */
        @"dmv_src AS (
    SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope FROM v_dmv_blocking_snapshots
    " + DmvSourceWhere + " AND collection_time >= " + BlockingSnapshotFloorSql("$2", "$1") + @"
),"
        + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "bpr_waits",
            @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, database_name, " + SnapshotSessionScope.OfRow("") + @" AS session_scope FROM v_blocked_process_reports
    " + BprSourceWhere, new[] { "session_scope" }) + "," + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "dmv_waits",
            @"SELECT blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms, session_scope FROM dmv_src
    WHERE collection_time >= $2", new[] { "session_scope" }) + ","
        /* Hourly buckets from a fixed midnight, so every bucket lies inside one day (date_bin on a day-aligned origin
           is date_trunc('hour')); the DMV side buckets on collection_time, as this statement always has. */
        + BlockingWaits.HourlyChosenWaitsSql(
            "blk", "bpr_waits", "dmv_waits", "TIMESTAMP '2000-01-01'", false, new[] { "session_scope" }, "event_time", "collection_time") + ","
        + BlockingWaits.GatedSnapshotWaitSql(
            "dmv_gated", "SELECT server_id, collection_time, wait_time_ms, blocked_spid, blocking_spid FROM dmv_src",
            "$2", "$3", false,
            AlertEngine.BlockingWaitBreachSamples, AlertEngine.BlockingWaitSingleSnapshotMultiplier,
            AlertEngine.BlockingWaitEpisodeGapFactor, DefaultSnapshotCadenceMinutes, byDay: true) + ",",
        StringComparison.Ordinal);

    /// <summary>The blocked-process-report source's window, one line: <see cref="DailySummaryAzureMasterScope"/> appends
    /// its keep predicate to it.</summary>
    internal const string BprSourceWhere =
        "WHERE server_id = $1 AND event_time >= $2 AND event_time < $3 AND collection_time >= $4";

    /// <summary>The blocking snapshot source's server and end, one line, for the same use as <see cref="BprSourceWhere"/>.</summary>
    internal const string DmvSourceWhere = "WHERE server_id = $1 AND collection_time < $3";

    /* A property, not a static readonly field: RangeSql is initialised above it and would read a zero. */
    private static int DefaultSnapshotCadenceMinutes =>
        PerformanceMonitor.Collectors.CollectorScheduleDefaults.All["dmv_blocking_snapshot"].FrequencyMinutes;

    /// <summary>
    /// Where the snapshot reads start for a window starting at <paramref name="windowStartSql"/>, so a streak that began earlier is seen
    /// (<see cref="BlockingWaits.SnapshotLookbackFloorSql"/>, #7028). <paramref name="serverIdSql"/> is the one server's id, or null for the fleet.
    /// </summary>
    public static string BlockingSnapshotFloorSql(string windowStartSql, string? serverIdSql) =>
        BlockingWaits.SnapshotLookbackFloorSql(
            windowStartSql, serverIdSql, AlertEngine.BlockingWaitBreachSamples, AlertEngine.BlockingWaitEpisodeGapFactor,
            DefaultSnapshotCadenceMinutes);

    /// <summary>
    /// The snapshot arm of the alert's gate (<see cref="BlockingWaits.GatedSnapshotWaitSql"/>, #7028). A null
    /// <paramref name="serverIdSql"/> means every server. <paramref name="floorSql"/> (<see cref="EventWindowFloor"/>) bounds
    /// the lookback. A given <paramref name="sourceRelation"/> must hold rows from at or before it, so one scan serves both.
    /// </summary>
    public static string BlockingSnapshotGateSql(
        string name, string windowStartSql, string? windowEndSql, bool endInclusive, string? serverIdSql, string floorSql,
        string? sourceRelation = null) =>
        BlockingWaits.GatedSnapshotWaitSql(
            name,
            (sourceRelation is null
                ? @"SELECT server_id, collection_time, wait_time_ms, blocked_spid, blocking_spid FROM v_dmv_blocking_snapshots
    WHERE collection_time >= " + floorSql + " AND collection_time >= " + BlockingSnapshotFloorSql(windowStartSql, serverIdSql)
                    + (serverIdSql is null ? string.Empty : " AND server_id = " + serverIdSql)
                : "SELECT server_id, collection_time, wait_time_ms, blocked_spid, blocking_spid FROM " + sourceRelation
                    + " WHERE collection_time >= " + BlockingSnapshotFloorSql(windowStartSql, serverIdSql))
            + (windowEndSql is null ? string.Empty : " AND collection_time " + (endInclusive ? "<=" : "<") + " " + windowEndSql),
            windowStartSql, windowEndSql, endInclusive,
            AlertEngine.BlockingWaitBreachSamples, AlertEngine.BlockingWaitSingleSnapshotMultiplier,
            AlertEngine.BlockingWaitEpisodeGapFactor, DefaultSnapshotCadenceMinutes);

    /// <summary>
    /// <see cref="RangeSql"/>'s <c>queries</c> CTE, the only source on a table with the 4-day raw drop (#3905).
    /// It counts distinct <c>(day, query_hash)</c> pairs because PostgreSQL sorts for <c>COUNT(DISTINCT)</c> but can hash
    /// <c>SELECT DISTINCT</c>.
    /// </summary>
    private const string QueriesCteRaw = """
        queries AS (
            /* #3905: distinct (day, hash) pairs, then counted -- the distinct-hash count per day, in a shape
               the planner can hash rather than sort. See DailySummarySql.QueriesCteRaw. */
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
                /* #7147: collect.query_stats, not the v_query_stats view: the view's payload joins keep the planner off an
                   index-only scan even though this read needs only server_id, collection_time and query_hash.
                   #8651: unique queries counts queries with credited executions in the window, so a restart row
                   (sample_interval_seconds = 0: a first sighting, an uncredited reset or a gap) does not count its hash. A NULL
                   interval (a row from before the column) passes, the rule the interval rollups' own WHERE states. */
                FROM collect.query_stats
                WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                  AND sample_interval_seconds IS DISTINCT FROM 0
            ) AS x
            GROUP BY x.d
        ),
        """;

    /// <summary>
    /// The row predicate of the full-window raw queries read, shared by the credited-pairs shape below.
    /// </summary>
    private const string RawRowPredicate = "server_id = $1 AND collection_time >= $2 AND collection_time < $3";

    /// <summary>
    /// Distinct <c>(day, query_hash)</c> pairs with a credited execution, kept index-only (#8651): restart-only pairs
    /// (<c>sample_interval_seconds = 0</c>) are removed by probe, and a NULL interval counts as credited.
    /// <paramref name="rowPredicate"/> must hold <c>server_id = $1</c>, unqualified. Not for compressed chunks, which lack
    /// the partial index (<see cref="QueriesCteRaw"/>).
    /// </summary>
    private static string CreditedPairs(string relation, string rowPredicate) => $"""
        SELECT p.d, p.query_hash
                FROM (
                    SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
                    FROM {relation}
                    WHERE {rowPredicate}
                ) AS p
                LEFT JOIN (
                    SELECT r0.d, r0.query_hash
                    FROM (
                        SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
                        FROM collect.query_stats
                        WHERE {rowPredicate}
                          AND sample_interval_seconds = 0
                    ) AS r0
                    LEFT JOIN LATERAL (
                        SELECT 1 AS credited
                        FROM collect.query_stats AS k
                        WHERE k.server_id = $1 AND k.query_hash = r0.query_hash
                          AND k.collection_time >= r0.d AND k.collection_time < r0.d + INTERVAL '1 day'
                          AND {rowPredicate}
                          AND k.sample_interval_seconds IS DISTINCT FROM 0
                        LIMIT 1
                    ) AS c ON TRUE
                    WHERE c.credited IS NULL
                ) AS ro ON ro.d = p.d AND ro.query_hash = p.query_hash
                WHERE ro.d IS NULL
        """;

    /// <summary>
    /// <see cref="CreditedPairs"/> in one grouped pass over the raw tail (#11482). Drops a hash whose rows that day all have
    /// <c>sample_interval_seconds = 0</c>. <paramref name="rowPredicate"/> must hold <c>server_id = $1</c>, unqualified.
    /// </summary>
    private static string CreditedPairsOnce(string relation, string rowPredicate) => $"""
        SELECT date_trunc('day', collection_time) AS d, query_hash
                FROM {relation}
                WHERE {rowPredicate}
                GROUP BY date_trunc('day', collection_time), query_hash
                HAVING NOT (query_hash IS NOT NULL AND bool_and(sample_interval_seconds IS NOT DISTINCT FROM 0))
        """;

    /// <summary>
    /// The raw tail's lower bound as <see cref="QueriesCteForCagg"/> writes it: the day the rollup does not hold whole, or the window start when the rollup
    /// holds nothing for the server. <see cref="RangeReadFor"/> binds it (#11482).
    /// </summary>
    private const string QueriesRawFloorSql = "COALESCE((SELECT raw_from FROM queries_ceiling), $2)";

    /// <summary>The raw tail's lower bound once it is bound: <c>$9</c> is the day <see cref="QueriesRawFloorSql"/> reads, NULL when the rollup holds nothing for the server.</summary>
    private const string BoundRawFloorSql = "COALESCE($9::timestamp, $2)";

    /// <summary>The bound parameter of the stored-count read boundary (<see cref="QueryStatsIoDailyCount.ReadBoundarySql"/>).</summary>
    private const string BoundReadBoundarySql = "$10::timestamp";

    /// <summary>
    /// #11482: the raw tier's rollup halves, switched off for a test's reference read. The reference is the same builder with the raw tier reading raw
    /// <c>query_stats</c> and raw <c>wait_stats</c> alone, so a test compares the whole answer of the halves against it.
    /// </summary>
    internal static readonly AsyncLocal<bool> RawTierRollupsOffForTests = new();

    /// <summary>#11482: when a test sets a list, each raw tier half the builder takes (<c>queries</c> from the io hourly, <c>waits</c> from the wait hourly) adds its name.</summary>
    internal static readonly AsyncLocal<List<string>?> RawTierHalvesForTests = new();

    private static void NoteRawTierHalf(string half) => RawTierHalvesForTests.Value?.Add(half);

    /// <summary>The row predicate of one raw hour of <see cref="RawTierQueriesCte"/> and <see cref="ClosedHoursMember"/>, the hour being the grid row <c>q.h</c>, clipped to the window.</summary>
    private const string HourRowPredicate = "server_id = $1 AND collection_time >= GREATEST(q.h, $2) AND collection_time < LEAST(q.h + INTERVAL '1 hour', $3)";

    /// <summary>The raw rows of the window below the io hourly's floor (the CTE <c>io_floor</c>), for <see cref="CreditedPairsOnce"/>. A NULL floor leaves the whole window.</summary>
    private const string BelowIoFloorRowPredicate = "server_id = $1 AND collection_time >= $2 AND collection_time < LEAST($3, COALESCE((SELECT f FROM io_floor), $3))";

    /// <summary>
    /// The raw tier's <c>queries</c> CTE where <c>collect.query_stats_io_hourly</c> exists (#11482, #11820). The rows equal
    /// <see cref="QueriesCteRaw"/>'s because the rollup is built with <c>sample_interval_seconds IS DISTINCT FROM 0</c>.
    /// The statement names no parameter after <c>$8</c>.
    /// </summary>
    private static readonly string RawTierQueriesCte = $"""
        io_floor AS MATERIALIZED (
            SELECT min(m.bucket) AS f FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} AS m WHERE m.server_id = $1
        ),
        queries AS (
            /* #11482: the hours the io hourly holds, from it; the hours below its floor in one raw pass; every other hour from raw, credited pairs only (#8651). One count per day. */
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                SELECT date_trunc('day', s.bucket) AS d, s.query_hash
                FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} AS s
                WHERE s.server_id = $1 AND s.bucket >= $2 AND s.bucket < $3 AND s.bucket + INTERVAL '1 hour' <= $3 /* whole hours only */
                UNION
                {CreditedPairsOnce("collect.query_stats", BelowIoFloorRowPredicate)}
                UNION
                SELECT r.d, r.query_hash
                FROM (
                    SELECT g.h,
                           (g.h >= $2 AND g.h + INTERVAL '1 hour' <= $3
                            AND EXISTS (SELECT 1 FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} AS s WHERE s.server_id = $1 AND s.bucket = g.h OFFSET 0)) AS held
                    FROM generate_series(date_trunc('hour', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 hour') AS g(h)
                    WHERE g.h >= (SELECT f FROM io_floor)
                    OFFSET 0
                ) AS q
                CROSS JOIN LATERAL (
                    {CreditedPairs("collect.query_stats", HourRowPredicate)}
                ) AS r
                WHERE NOT q.held
            ) AS x
            GROUP BY x.d
        ),
        """;

    /// <summary>
    /// The raw tier's <c>wait_per_spelling</c> where <c>collect.wait_stats_hourly</c> exists (#11482, #11810). Raw reads keep
    /// <c>delta_wait_time_ms &gt; 0</c>, the hourly's rule.
    /// </summary>
    internal const string RawTierWaitPerSpelling = """
        WITH wait_floor AS MATERIALIZED (
            SELECT min(m.bucket) AS f FROM collect.wait_stats_hourly AS m WHERE m.server_id = $1
        ),
        wait_hourly AS (
            SELECT h.bucket AS hr, h.wait_type, h.delta_wait_time_ms AS ms
            FROM collect.wait_stats_hourly AS h
            WHERE h.server_id = $1 AND h.bucket >= $2 AND h.bucket < $3 AND h.bucket + INTERVAL '1 hour' <= $3 /* whole hours only */
        ),
        wait_hour_held AS (
            SELECT DISTINCT hr FROM wait_hourly
        ),
        wait_raw_hours AS (
            SELECT g.hr
            FROM generate_series(date_trunc('hour', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 hour') AS g(hr)
            WHERE g.hr >= (SELECT f FROM wait_floor)
            AND NOT EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE k.hr = g.hr)
            OFFSET 0
        ),
        wait_below AS (
            SELECT date_trunc('day', w.collection_time) AS d, w.wait_type, SUM(w.delta_wait_time_ms) AS ms
            FROM v_wait_stats AS w
            WHERE w.server_id = $1
            AND   w.collection_time >= $2
            AND   w.collection_time < LEAST($3, COALESCE((SELECT f FROM wait_floor), $3))
            AND   w.delta_wait_time_ms > 0
            GROUP BY 1, 2
        ),
        wait_per_spelling AS (
            SELECT date_trunc('day', hr) AS d, wait_type, ms FROM wait_hourly
            UNION ALL
            SELECT d, wait_type, ms FROM wait_below
            UNION ALL
            SELECT date_trunc('day', x.hr) AS d, r.wait_type, r.ms
            FROM wait_raw_hours AS x
            CROSS JOIN LATERAL (
                SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms
                FROM v_wait_stats AS w
                WHERE w.server_id = $1
                AND   w.collection_time >= GREATEST(x.hr, $2)
                AND   w.collection_time < LEAST(x.hr + INTERVAL '1 hour', $3)
                AND   w.delta_wait_time_ms > 0
                GROUP BY w.wait_type
            ) AS r
        ),
        """;

    /// <summary>
    /// The queries CTE for a store with no TimescaleDB rollups, where every chunk is uncompressed and the restart rows have their
    /// partial index (#8651). Same result as <see cref="QueriesCteRaw"/>, with the index-only pair read of <see cref="CreditedPairs"/>.
    /// </summary>
    private static readonly string QueriesCteRawUncompressed = $"""
        queries AS (
            /* #3905: distinct (day, hash) pairs, then counted. #8651: the pairs with a credited execution, see CreditedPairs. */
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                {CreditedPairs("collect.query_stats", RawRowPredicate)}
            ) AS x
            GROUP BY x.d
        ),
        """;

    /// <summary>
    /// <see cref="RangeSql"/> for a store with no rollups at all (plain PostgreSQL, so no compressed chunk): its queries CTE reads
    /// the pairs through <see cref="CreditedPairs"/>. The same text as <see cref="RangeSql"/> otherwise.
    /// </summary>
    internal static readonly string RangeSqlPlainStore = RangeSql.Replace(QueriesCteRaw, QueriesCteRawUncompressed, StringComparison.Ordinal);

    /// <summary>
    /// The <c>queries</c> CTE against a rollup. Raw skips restart rows (#8651), but a legacy rollup still counts a
    /// restart-only hash. Days past the newest bucket read raw, and on a partly held day the larger count wins (#3653, #7505).
    /// Days skipped below the ceiling are NULL, not 0 (#3731, <see cref="TimescaleSupport.MaterializationHoleScanSql"/>).
    /// The probes keep <c>OFFSET 0</c> so the planner cannot flatten them into whole-history joins (#3905).
    /// An hourly reads the open day on the <see cref="ClosedHoursMember"/> grid (#11784). Lite has no rollup tier.
    /// </summary>
    private static string QueriesCteForCagg(string relation, (string From, string? Before)? heldDaily = null)
    {
        /* The repair's own target row for this relation: the source it aggregates, that source's time column and
           the CREATE its filter is read from. Looked up rather than restated so the calendar's idea of "what the
           rollup reads" cannot drift from the scan's. A relation the registry does not know is refused here,
           before it reaches the store as a 42P01. */
        var target = TimescaleSupport.RollupCoverageProbeTargets
            .FirstOrDefault(t => string.Equals(t.View, relation, StringComparison.Ordinal));
        if (target.View is null)
        {
            throw new ArgumentException(
                $"'{relation}' is not a registered continuous aggregate (TimescaleSupport.RollupCoverageProbeTargets), so the daily summary cannot name its source or the days it did not carry (#3653 A6).",
                nameof(relation));
        }

        var filter = TimescaleSupport.MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : $"\n          AND {filter}";

        var width = (long)target.BucketWidth.TotalSeconds;

        /* #8549: a daily whose source is itself a rollup (the hourly it is hierarchical from) reads the days it lacks from that
           hourly for the hours the hourly holds, and from raw only for the rest. The hourly tier's relations read raw as their
           source, so there is nothing between them and raw and their text is unchanged. */
        var hourlySource = IsRollup(target.Source) ? target.Source : null;

        /* #11784: an hourly reads the open day on the same grid, so each hour of it comes from one source and the day has one count. */
        var openDayGrid = hourlySource is null;
        var gridRelation = hourlySource ?? (openDayGrid ? relation : null);
        var closedHours = gridRelation is null
            ? string.Empty
            : ClosedHoursMember(
                "(SELECT raw_from FROM queries_ceiling)",
                $"EXISTS (SELECT 1 FROM collect.{gridRelation} AS s WHERE s.server_id = $1 AND s.bucket = g.h OFFSET 0)",
                (gridRelation, string.Empty));
        var rawTailGate = gridRelation is null ? string.Empty : "\n                  AND (SELECT raw_from FROM queries_ceiling) IS NULL";

        var tailRowPredicate =
            $"server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND collection_time >= {QueriesRawFloorSql}{rawTailGate}";

        /* #8549: the rollup half's (day, query_hash) pairs. With a daily to read, the closed days it holds come from it. */
        var held = heldDaily is null
            ? (Ctes: string.Empty, Pairs: string.Empty, StoredCounts: (string?)null)
            : HeldDailyPairs($"collect.{relation}", heldDaily.Value, boundary: null, openDay: openDayGrid ? "(SELECT raw_from FROM queries_ceiling)" : null);

        /* #11247: the daily tier over the plain io daily (no held daily, the relation is the io daily itself) counts its days from the stored and live
           per-day counts too, and the first member of queries reads them in place of the whole window's (day, query_hash) pairs. Every other relation
           (the other dailies and every hourly) keeps the pairs. */
        var ioDailyCounts = heldDaily is null && string.Equals(relation, TimescaleSupport.QueryStatsIoDailyView, StringComparison.Ordinal);
        var pairsBeforeOpenDay = openDayGrid ? " AND bucket < LEAST($3, (SELECT raw_from FROM queries_ceiling))" : string.Empty;
        var rollupPairs = heldDaily is null
            ? $"""
                SELECT DISTINCT date_trunc('day', bucket) AS d, query_hash
                        FROM collect.{relation}
                        WHERE server_id = $1 AND bucket >= $2 AND bucket < $3{pairsBeforeOpenDay}
                """
            : held.Pairs;
        var dailyCtes = ioDailyCounts
            ? IoDailyCountCte($"collect.{relation}", boundary: null, dailyTier: true) + "\n        "
            : held.Ctes;
        var firstMember = ioDailyCounts
            ? "SELECT d, c FROM queries_daily_cnt"
            : $"""
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                {rollupPairs}
            ) AS x
            GROUP BY x.d
            """;

        /* #11247: the plain io daily's stored and live per-day counts (HeldDailyPairs), one more arm beside the pairs' count. */
        var storedCountArm = held.StoredCounts is null
            ? string.Empty
            : $"""

            UNION ALL
            {held.StoredCounts}
            """;

        /* The note's continuation lines carry the indent of the line it lands on. */
        var mergeNote = openDayGrid
            ? """
            /* One row per day. #11784: the open day's held hours come from the rollup and its other hours from raw, in one
                   pair set with one count, so the halves meet on no day. */
            """
            : """
            /* One row per day. The rollup half and the raw half overlap on exactly one day, the partial one, and
                   two distinct counts of the halves cannot be added. Each half is a count of hashes that really
                   appeared that day, so the larger is the closer: the rollup's when raw has lost part of the day
                   (retention), raw's when the rollup has not caught up (#7505). */
            """;

        return $"""
        /* #7505: last_day is the newest day the rollup holds a bucket for. raw_from is the first day the rollup
           does NOT hold whole: the day in which the newest bucket ENDS. For a daily rollup, or an hourly one whose
           newest bucket is 23:00, that is the day after last_day. For an hourly rollup that is still behind the
           clock (its refresh runs an hour apart and stops an hour short of now, so it can lag two hours), the newest
           bucket ends inside last_day, so raw_from = last_day and that day is partial. */
        {dailyCtes}queries_ceiling AS (
            SELECT date_trunc('day', max(bucket)) AS last_day,
                   date_trunc('day', max(bucket) + INTERVAL '{width} seconds') AS raw_from
            FROM collect.{relation}
            WHERE server_id = $1
        ),
        queries AS (
            {mergeNote}
            SELECT u.d, MAX(u.c) AS c
            FROM (
            {firstMember}{storedCountArm}
            UNION ALL
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                /* #8651: raw counts only queries with credited executions, as the interval rollups do. #11482: the raw tail is read once,
                   one grouped pass that drops the restart-only pairs. See CreditedPairsOnce. */
                {CreditedPairsOnce("collect.query_stats", tailRowPredicate)}{closedHours}
            ) AS x
            GROUP BY x.d
            UNION ALL
            /* #3653 A6: the days at or below this server's ceiling that the rollup holds NO row for while its
               source still holds rows the rollup's own WHERE admits -- "not carried at this tier". One row per
               such day with a NULL count; the outer select passes it through as unique_queries = NULL and the
               readers list the day in days_missing[]. The two probes are the hole scan's
               (TimescaleSupport.MaterializationHoleScanSql, the #3731 repair), per server, at day grain. A day
               the source has no admitted row for is not named: the rollup is honestly empty there.
               #3905: every OFFSET 0 below is load-bearing. It keeps each probe a per-day index probe instead of
               a join over the server's whole history, and the source is probed only on the days the rollup
               probe found empty. */
            SELECT b.d, NULL::bigint AS c
            FROM (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), date_trunc('day', $3::timestamp), INTERVAL '1 day') AS g(d)
                WHERE g.d < $3
                  AND g.d < COALESCE((SELECT last_day + INTERVAL '1 day' FROM queries_ceiling), $2)
                  AND NOT EXISTS (
                    SELECT 1 FROM collect.{relation} AS r
                    WHERE r.server_id = $1 AND r.bucket >= g.d AND r.bucket < g.d + INTERVAL '1 day'
                    OFFSET 0)
                OFFSET 0
            ) AS b
            WHERE EXISTS (
                SELECT 1 FROM collect.{target.Source} AS s
                WHERE s.server_id = $1 AND s.{target.SourceTimeColumn} >= b.d AND s.{target.SourceTimeColumn} < b.d + INTERVAL '1 day'{sourceFilter}
                OFFSET 0)
            ) AS u
            GROUP BY u.d
        ),
        """;
    }

    /// <summary>
    /// (day, query_hash) pairs of an interval-honest hourly, counting closed days from the daily to avoid a spill (#8549).
    /// A day is held when wholly inside <c>[$2, $3)</c> and the daily has its bucket. <paramref name="boundary"/> limits the
    /// stitched successor half. The end bound is <c>bucket &lt;= $3 - 1 day</c> so the index serves it. The plain io daily
    /// counts through <see cref="IoDailyCountCte"/>, whose stored days the third result lists (#11247).
    /// </summary>
    private static (string Ctes, string Pairs, string? StoredCounts) HeldDailyPairs(
        string hourlyFrom, (string From, string? Before) heldDaily, string? boundary, string? openDay = null)
    {
        var dailyFrom = heldDaily.From;
        var dayStart = boundary is null ? "$2::timestamp" : $"GREATEST($2::timestamp, {boundary})";
        var bucketBound = boundary is null ? string.Empty : $" AND bucket >= {boundary}";
        var hourlyBound = boundary is null ? string.Empty : $" AND h.bucket >= {boundary}";

        /* #11784: with openDay, the lateral keeps the days at or below the newest held day (a daily hole), and the days above it, up to openDay,
           are one grouped range read of the hourly: the same pairs without a scan per day. The open day itself is the caller's grid. */
        var lateralDays = openDay is null ? string.Empty : "\n                              AND g.d <= (SELECT max(d) FROM queries_daily_days)";
        var rangeDays = openDay is null
            ? string.Empty
            : $"""

                        UNION ALL
                        SELECT date_trunc('day', h.bucket) AS d, h.query_hash
                        FROM {hourlyFrom} AS h
                        WHERE h.server_id = $1 AND h.bucket >= GREATEST($2, COALESCE((SELECT max(d) + INTERVAL '1 day' FROM queries_daily_days), $2))
                          AND h.bucket < LEAST($3, {openDay}){hourlyBound}
                        GROUP BY date_trunc('day', h.bucket), h.query_hash
            """;

        /* #11247: a daily read from the plain io daily takes a day's unique-query count from collect.query_stats_io_daily_cnt when the day is older than
           the stored-count boundary and has a row there. The newest days are one live range read of the io daily, and an older day with no stored row is one
           probe of it. queries_daily_days holds the stored days too, so the hourly read below skips them. The stitched daily (the interval daily below its
           literal) is not the plain io daily and keeps its pair form whole. */
        if (IsPlainIoDaily(dailyFrom))
        {
            var storedCtes = $"""
            {IoDailyCountCte(dailyFrom, boundary, dailyTier: false, heldDaily.Before)}
            queries_daily_days AS (
                SELECT d FROM queries_daily_cnt
            ),

            """;

            var hourlyPairs = $"""
                SELECT r.d, r.query_hash
                        FROM (
                            SELECT g.d
                            FROM generate_series(date_trunc('day', {dayStart}), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
                            WHERE NOT EXISTS (SELECT 1 FROM queries_daily_days AS k WHERE k.d = g.d){lateralDays}
                            OFFSET 0
                        ) AS p
                        CROSS JOIN LATERAL (
                            SELECT DISTINCT p.d AS d, h.query_hash
                            FROM {hourlyFrom} AS h
                            WHERE h.server_id = $1 AND h.bucket >= GREATEST(p.d, $2) AND h.bucket < LEAST(p.d + INTERVAL '1 day', $3){hourlyBound}
                        ) AS r{rangeDays}
                """;

            return (storedCtes, hourlyPairs, "SELECT d, c FROM queries_daily_cnt");
        }

        var ctes = $"""
        /* #8549: the closed days the daily holds, as (day, query_hash) pairs, and the days they cover. See HeldDailyPairs. */
        queries_daily_pairs AS (
            SELECT DISTINCT bucket AS d, query_hash
            FROM {dailyFrom}
            WHERE server_id = $1 AND bucket >= $2 AND bucket <= $3 - INTERVAL '1 day'{bucketBound}
        ),
        queries_daily_days AS (
            SELECT DISTINCT d FROM queries_daily_pairs
        ),

        """;

        var pairs = $"""
                SELECT d, query_hash FROM queries_daily_pairs
                        UNION ALL
                        SELECT r.d, r.query_hash
                        FROM (
                            SELECT g.d
                            FROM generate_series(date_trunc('day', {dayStart}), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
                            WHERE NOT EXISTS (SELECT 1 FROM queries_daily_days AS k WHERE k.d = g.d){lateralDays}
                            OFFSET 0
                        ) AS p
                        CROSS JOIN LATERAL (
                            SELECT DISTINCT p.d AS d, h.query_hash
                            FROM {hourlyFrom} AS h
                            WHERE h.server_id = $1 AND h.bucket >= GREATEST(p.d, $2) AND h.bucket < LEAST(p.d + INTERVAL '1 day', $3){hourlyBound}
                        ) AS r{rangeDays}
                """;

        return (ctes, pairs, null);
    }

    /// <summary>
    /// Whether <paramref name="dailyFrom"/> is the plain io daily, the one relation whose days read a stored unique-query count (#11247).
    /// </summary>
    private static bool IsPlainIoDaily(string dailyFrom)
        => string.Equals(dailyFrom, $"collect.{TimescaleSupport.QueryStatsIoDailyView}", StringComparison.Ordinal);

    /// <summary>
    /// The <c>queries_daily_cnt</c> CTE (day, distinct query_hash count) over the plain io daily, with the trailing comma
    /// (#11247). <paramref name="dailyTier"/> picks the window end (<c>$3</c>, or <c>$3 - 1 day</c> for the hourly tier).
    /// <paramref name="boundary"/> (day-aligned literal) limits all arms to days from it. <paramref name="before"/>
    /// (day-aligned literal) limits all arms to the days before it.
    /// </summary>
    private static string IoDailyCountCte(string dailyFrom, string? boundary, bool dailyTier, string? before = null)
    {
        var readBoundary = QueryStatsIoDailyCount.ReadBoundarySql();
        var countTable = $"collect.{QueryStatsIoDailyCount.Table}";
        var dayStart = boundary is null ? "$2::timestamp" : $"GREATEST($2::timestamp, {boundary})";
        var bucketBound = boundary is null ? string.Empty : $" AND bucket >= {boundary}";
        var spineBound = (boundary is null ? string.Empty : $" AND g.d >= {boundary}") + (before is null ? string.Empty : $" AND g.d < {before}");
        var storedBound = (boundary is null ? string.Empty : $" AND c.bucket >= {boundary}") + (before is null ? string.Empty : $" AND c.bucket < {before}");
        var storedEnd = dailyTier ? "c.bucket < $3" : "c.bucket <= $3 - INTERVAL '1 day'";
        var liveEnd = (dailyTier ? "bucket < $3" : "bucket <= $3 - INTERVAL '1 day'") + (before is null ? string.Empty : $" AND bucket < {before}");
        var spineEnd = dailyTier ? "$3::timestamp - INTERVAL '1 microsecond'" : "$3::timestamp - INTERVAL '1 day'";

        return $"""
            /* #11247: the days' unique-query counts. Stored for the closed days older than the read boundary, one live range read from the boundary on, and one
               probe per older day with no stored row, from the server's first io daily day in the window. See HeldDailyPairs. */
            queries_daily_cnt AS (
                SELECT c.bucket AS d, c.unique_hashes::bigint AS c
                FROM {countTable} AS c
                WHERE c.server_id = $1 AND c.bucket >= $2 AND {storedEnd} AND c.bucket < {readBoundary}{storedBound}
                UNION ALL
                SELECT p.d, COUNT(p.query_hash) AS c
                FROM (
                    SELECT bucket AS d, query_hash
                    FROM {dailyFrom}
                    WHERE server_id = $1 AND bucket >= GREATEST($2, {readBoundary}){bucketBound} AND {liveEnd}
                    GROUP BY bucket, query_hash
                ) AS p
                GROUP BY p.d
                UNION ALL
                SELECT s.d, COUNT(p.query_hash) AS c
                FROM (
                    SELECT g.d
                    FROM generate_series(
                        GREATEST(date_trunc('day', {dayStart}), COALESCE((SELECT date_trunc('day', min(bucket)) FROM {dailyFrom} WHERE server_id = $1 AND bucket >= $2 AND bucket < {readBoundary}{bucketBound}), {readBoundary})),
                        LEAST({readBoundary} - INTERVAL '1 day', {spineEnd}),
                        INTERVAL '1 day') AS g(d)
                    WHERE g.d >= $2{spineBound}
                      AND NOT EXISTS (SELECT 1 FROM {countTable} AS c WHERE c.server_id = $1 AND c.bucket = g.d)
                    OFFSET 0
                ) AS s
                CROSS JOIN LATERAL (
                    SELECT DISTINCT d2.query_hash
                    FROM {dailyFrom} AS d2
                    WHERE d2.server_id = $1 AND d2.bucket = s.d
                ) AS p
                GROUP BY s.d
            ),
            """;
    }

    /// <summary>
    /// The daily that the hourly <paramref name="hourly"/> counts its closed days from (#10226), stitched at the io daily's
    /// <see cref="RollupCoverage.StitchFloor"/> where it starts after the window. <paramref name="ioDailyCut"/> splits an
    /// interval hourly read at its cut (<see cref="RollupCoverage.DailyStitchIoLegOf"/>). The io daily's newest days that are not
    /// whole (<see cref="RollupCoverage.IoDailyNotWholeFrom"/>) are left out, so they are counted from the hourly: inside the
    /// stitched relation, or with <c>Before</c> for the plain io daily, whose name selects the stored counts.
    /// </summary>
    private static (string From, string? Before) HeldDailyFor(RollupCoverage coverage, string hourly, DateTime windowStartUtc, DateTime? ioDailyCut = null)
    {
        const string interval = TimescaleSupport.QueryStatsIntervalDailyView;
        if (!string.Equals(hourly, TimescaleSupport.QueryStatsIoHourlyView, StringComparison.Ordinal))
        {
            return ($"collect.{interval}", null);
        }

        var served = coverage.IoDailyFor(interval, windowStartUtc);
        if (TimescaleSupport.IoDailyOf(interval) is not string io)
        {
            return ($"collect.{served}", null);
        }

        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        static string Literal(DateTime at) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var before = coverage.IoDailyNotWholeFrom(io) is DateTime notWholeFrom ? Literal(notWholeFrom) : null;

        DateTime boundary;
        if (string.Equals(served, io, StringComparison.Ordinal) && ioDailyCut is DateTime cut)
        {
            boundary = cut;
        }
        else if (!string.Equals(served, interval, StringComparison.Ordinal)
            || coverage.StitchFloor(io, RollupCoverage.StitchTier.Daily, windowStartUtc) is not DateTime ioBoundary)
        {
            return ($"collect.{served}", string.Equals(served, io, StringComparison.Ordinal) ? before : null);
        }
        else
        {
            boundary = ioBoundary;
        }

        var literal = Literal(boundary);
        var ioEnd = before is null ? string.Empty : $" AND bucket < {before}";
        return ($"(SELECT server_id, bucket, query_hash FROM collect.{interval} WHERE bucket < {literal} "
            + $"UNION ALL SELECT server_id, bucket, query_hash FROM collect.{io} WHERE bucket >= {literal}{ioEnd}) AS held_daily", null);
    }

    /// <summary>
    /// The day an hourly three-way stitch's held daily cuts at (#10226): the later of <paramref name="dailyCut"/>
    /// (<see cref="RollupCoverage.DailyStitchIoLegOf"/>) and the day of <paramref name="hourlyCut"/>. Null when the daily tier has no io cut.
    /// </summary>
    private static DateTime? HeldDailyCut(DateTime? dailyCut, DateTime hourlyCut) =>
        dailyCut is DateTime daily && daily < hourlyCut.Date ? hourlyCut.Date : dailyCut;

    /// <summary>Whether <paramref name="view"/> is a registered rollup, so a daily whose source is that name is hierarchical from it (#8549).</summary>
    private static bool IsRollup(string view)
        => TimescaleSupport.RollupCoverageProbeTargets.Any(t => string.Equals(t.View, view, StringComparison.Ordinal));

    /// <summary>
    /// The daily <c>queries</c> member for days from the daily ceiling (#8549): held hours from the HOURLY rollup, raw for
    /// the rest and for hours a window edge cuts. Probes keep <c>OFFSET 0</c> (#3905). Halves are combined with <c>UNION</c>
    /// because distinct counts cannot be added. A NULL <paramref name="rawFrom"/> gives an empty grid.
    /// </summary>
    private static string ClosedHoursMember(string rawFrom, string heldProbe, params (string Relation, string Predicate)[] hourlyReads)
    {
        /* #11682: s.bucket < $3 is the end bound the index and chunk exclusion can use. The interval form beside it keeps the whole-bucket rule,
           and the rows are the same because s.bucket + 1 hour <= $3 implies s.bucket < $3. */
        var hourly = string.Concat(hourlyReads.Select(read => $"""
                SELECT date_trunc('day', s.bucket) AS d, s.query_hash
                FROM collect.{read.Relation} AS s
                WHERE s.server_id = $1 AND s.bucket >= $2 AND s.bucket < $3 AND s.bucket + INTERVAL '1 hour' <= $3
                  AND s.bucket >= {rawFrom}{read.Predicate}
                UNION

            """));

        /* #8651: the raw hours' rows, as one predicate for CreditedPairs. Each hour sits inside one day, so the pairs an hour
           yields are that hour's own, and the union of the hours is the day's credited pairs. */
        const string hourRowPredicate = HourRowPredicate;

        return "\n" + $"""
            /* #8549: the hours at and after the daily's ceiling. A held hour is read from the hourly rollup, every other hour from raw,
               and the pairs are UNIONed with the raw tail's (empty here, its gate is closed) under the tail's one count per day. See ClosedHoursMember.
               The interval hourly's count skips restart rows (sample_interval_seconds = 0) by design: unique queries counts queries with credited
               executions in the window (#8651). */
            UNION
            {hourly}                SELECT r.d, r.query_hash
                FROM (
                    SELECT g.h,
                           (g.h >= $2 AND g.h + INTERVAL '1 hour' <= $3 AND {heldProbe}) AS held
                    FROM generate_series(date_trunc('hour', GREATEST($2::timestamp, {rawFrom})), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 hour') AS g(h)
                    WHERE {rawFrom} IS NOT NULL
                    OFFSET 0
                ) AS q
                CROSS JOIN LATERAL (
                    {CreditedPairs("collect.query_stats", hourRowPredicate)}
                ) AS r
                WHERE NOT q.held
            """;
    }

    /// <summary>
    /// <see cref="QueriesCteForCagg"/> stitched across <paramref name="legacy"/> and <paramref name="successor"/> at
    /// <see cref="RollupCoverage.StitchFloor"/> (#3653). The split is DAY-ALIGNED: splitting mid-day would give the floor day
    /// two distinct counts that cannot be summed.
    /// </summary>
    private static string QueriesCteForStitchedCagg(
        string legacy, string successor, DateTime successorFloor, (string From, string? Before)? successorDaily = null, (string IoDaily, DateTime Boundary)? ioLeg = null,
        (string IoHourly, DateTime Boundary)? hourlyIoLeg = null, IslandRoute? islands = null)
    {
        if (ioLeg is not null && (successorDaily is not null || hourlyIoLeg is not null))
        {
            throw new ArgumentException("The io daily above a stitched successor is a daily-tier read, which pairs no held daily and no io hourly.", nameof(ioLeg));
        }

        var legacyTarget = TimescaleSupport.RollupCoverageProbeTargets
            .FirstOrDefault(t => string.Equals(t.View, legacy, StringComparison.Ordinal));
        if (legacyTarget.View is null)
        {
            throw new ArgumentException(
                $"'{legacy}' is not a registered continuous aggregate (TimescaleSupport.RollupCoverageProbeTargets), so the daily summary cannot name its source or the days it did not carry (#3653 A6).",
                nameof(legacy));
        }

        var successorTarget = TimescaleSupport.RollupCoverageProbeTargets
            .FirstOrDefault(t => string.Equals(t.View, successor, StringComparison.Ordinal));
        if (successorTarget.View is null)
        {
            throw new ArgumentException(
                $"'{successor}' is not a registered continuous aggregate (TimescaleSupport.RollupCoverageProbeTargets), so the daily summary cannot name its source or the days it did not carry (#3653 A6).",
                nameof(successor));
        }

        var legacyFilter = TimescaleSupport.MaterializationHoleSourceFilterFor(legacyTarget.CreateSql);
        var legacySourceFilter = legacyFilter.Length == 0 ? string.Empty : $"\n          AND {legacyFilter}";
        var successorFilter = TimescaleSupport.MaterializationHoleSourceFilterFor(successorTarget.CreateSql);
        var successorSourceFilter = successorFilter.Length == 0 ? string.Empty : $"\n          AND {successorFilter}";
        var boundaryDay = successorFloor == successorFloor.Date ? successorFloor : successorFloor.Date.AddDays(1);
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var boundary = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{boundaryDay:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var legacyWidth = (long)legacyTarget.BucketWidth.TotalSeconds;
        var successorWidth = (long)successorTarget.BucketWidth.TotalSeconds;

        /* #10226: a window that starts below the frozen interval daily's floor reads the io daily from the io boundary up (RollupCoverage.DailyStitchIoLegOf).
           The successor half then reads the interval daily below the io boundary and the io daily from it, each day judged against its own hourly source. */
        var successorRelation = $"collect.{successor}";
        var successorFrom = successorRelation;
        var successorSource = $"collect.{successorTarget.Source}";
        string? ioSourceRead = null;
        string? ioBoundaryLiteral = null;
        string? ioDailyRelation = null;
        string? successorCeilingFrom = null;
        if (ioLeg is { } io)
        {
            var ioTarget = TimescaleSupport.RollupCoverageProbeTargets.FirstOrDefault(t => string.Equals(t.View, io.IoDaily, StringComparison.Ordinal));
            if (ioTarget.View is null || !IsRollup(ioTarget.Source) || !IsRollup(successorTarget.Source))
            {
                throw new ArgumentException(
                    $"'{io.IoDaily}' is not a registered continuous aggregate over an hourly rollup, so the daily summary cannot read it above '{successor}' (#10226).",
                    nameof(ioLeg));
            }

            var ioDay = io.Boundary == io.Boundary.Date ? io.Boundary : io.Boundary.Date.AddDays(1);
            ioBoundaryLiteral = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{ioDay:yyyy-MM-dd HH:mm:ss.ffffff}'");
            var ioFilter = TimescaleSupport.MaterializationHoleSourceFilterFor(ioTarget.CreateSql);
            var ioSourceFilter = ioFilter.Length == 0 ? string.Empty : $" AND {ioFilter}";
            successorRelation = $"(SELECT server_id, bucket, query_hash FROM collect.{successor} WHERE bucket < {ioBoundaryLiteral} "
                + $"UNION ALL SELECT server_id, bucket, query_hash FROM collect.{io.IoDaily} WHERE bucket >= {ioBoundaryLiteral})";
            successorFrom = successorRelation + " AS successor_io";
            ioDailyRelation = io.IoDaily;
            successorCeilingFrom = TwoProbeCeilingFrom(successor, io.IoDaily, boundary, ioBoundaryLiteral);
            successorSource = $"(SELECT s.server_id, s.bucket FROM collect.{successorTarget.Source} AS s WHERE s.bucket < {ioBoundaryLiteral}{successorSourceFilter.Replace("\n          ", " ", StringComparison.Ordinal)} "
                + $"UNION ALL SELECT s.server_id, s.bucket FROM collect.{ioTarget.Source} AS s WHERE s.bucket >= {ioBoundaryLiteral}{ioSourceFilter})";
            successorSourceFilter = string.Empty;
            ioSourceRead = ioTarget.Source;
        }

        /* #10226: an hourly window that starts below the frozen interval hourly's floor reads the io hourly from its boundary hour up
           (RollupCoverage.HourlyStitchIoLegOf), the hour StitchedRelationSql cuts the grids' read at. The successor half reads both hourlies under one
           DISTINCT per day and hash, so a cut inside a day counts each hash once. Both hourlies are built from raw, so the not-carried probe keeps the
           interval hourly's raw source. */
        string? ioHourLiteral = null;
        if (hourlyIoLeg is { } hourlyIo)
        {
            ioHourLiteral = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{hourlyIo.Boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");
            successorRelation = $"(SELECT server_id, bucket, query_hash FROM collect.{successor} WHERE bucket < {ioHourLiteral} "
                + $"UNION ALL SELECT server_id, bucket, query_hash FROM collect.{hourlyIo.IoHourly} WHERE bucket >= {ioHourLiteral})";
            successorFrom = successorRelation + " AS successor_io";
            successorCeilingFrom = TwoProbeCeilingFrom(successor, hourlyIo.IoHourly, boundary, ioHourLiteral);
        }

        /* #8549: the closed-hours member, when both dailies read an hourly rollup. Hours before the boundary day read the legacy
           hourly and hours from it the successor's, the split the daily halves already make. See QueriesCteForCagg. */
        const string stitchedRawFrom = "COALESCE((SELECT raw_from FROM queries_ceiling_successor), (SELECT raw_from FROM queries_ceiling_legacy))";
        var hierarchical = IsRollup(legacyTarget.Source) && IsRollup(successorTarget.Source);

        /* #11722: a daily-tier read over a daily rollup stitched from two or three relations skips its hourly rollup reads on the days the daily tier holds.
           The caller reads the longest run of days those dailies hold, [$13, $14), before the statement. Every hourly read and probe below adds
           (bucket < $13 OR bucket >= $14), so the hourly chunks inside the run are excluded when the statement is planned, as plain parameters allow.
           It is exact: each day of the run has a daily row, the hourly reads start at the day after the newest daily bucket (raw_from), the held probe
           only asks about hours from there on, and the per-day probes only ask about days with no daily row, so no read of the unbounded text touches an
           hour of the run. Reading no run (an empty store, or no complete day held) gives $13 = $14 = $2, a bound that excludes nothing the window reads. */
        var bindQueryIsland = islands is not null && hierarchical;
        string Island(string alias, string column = "bucket") =>
            bindQueryIsland ? $" AND ({alias}.{column} < {QueryIslandLo} OR {alias}.{column} >= {QueryIslandHi})" : string.Empty;
        if (bindQueryIsland)
        {
            islands!.QueryDailyArms = ioDailyRelation is not null
                ? [(legacy, $"s.bucket < {boundary}"), (successor, $"s.bucket >= {boundary} AND s.bucket < {ioBoundaryLiteral}"), (ioDailyRelation, $"s.bucket >= {ioBoundaryLiteral}")]
                : [(legacy, $"s.bucket < {boundary}"), (successor, $"s.bucket >= {boundary}")];
        }

        /* #11784: an hourly stitch reads the open day on the same grid from the hourlies themselves, so each hour of it comes from one source and the
           day has one count. The legacy hourly answers the hours below the boundary, the successor the hours from it, the io hourly the hours from its cut. */
        var hourlyGridReads = new List<(string Relation, string Predicate)> { (legacy, $" AND s.bucket < {boundary}") };
        var hourlyGridProbe = $"CASE WHEN g.h < {boundary} THEN EXISTS (SELECT 1 FROM collect.{legacy} AS s WHERE s.server_id = $1 AND s.bucket = g.h OFFSET 0) ";
        if (hourlyIoLeg is { } gridIo && ioHourLiteral is not null)
        {
            hourlyGridReads.Add((successor, $" AND s.bucket >= {boundary} AND s.bucket < {ioHourLiteral}"));
            hourlyGridReads.Add((gridIo.IoHourly, $" AND s.bucket >= {ioHourLiteral}"));
            hourlyGridProbe += $"WHEN g.h < {ioHourLiteral} THEN EXISTS (SELECT 1 FROM collect.{successor} AS s WHERE s.server_id = $1 AND s.bucket = g.h OFFSET 0) "
                + $"ELSE EXISTS (SELECT 1 FROM collect.{gridIo.IoHourly} AS s WHERE s.server_id = $1 AND s.bucket = g.h OFFSET 0) END";
        }
        else
        {
            hourlyGridReads.Add((successor, $" AND s.bucket >= {boundary}"));
            hourlyGridProbe += $"ELSE EXISTS (SELECT 1 FROM collect.{successor} AS s WHERE s.server_id = $1 AND s.bucket = g.h OFFSET 0) END";
        }

        var closedHours = !hierarchical
            ? ClosedHoursMember(stitchedRawFrom, hourlyGridProbe, hourlyGridReads.ToArray())
            : ioSourceRead is null
                ? ClosedHoursMember(
                    stitchedRawFrom,
                    $"CASE WHEN g.h < {boundary} THEN EXISTS (SELECT 1 FROM collect.{legacyTarget.Source} AS s WHERE s.server_id = $1 AND s.bucket = g.h{Island("s")} OFFSET 0) "
                    + $"ELSE EXISTS (SELECT 1 FROM collect.{successorTarget.Source} AS s WHERE s.server_id = $1 AND s.bucket = g.h{Island("s")} OFFSET 0) END",
                    (legacyTarget.Source, $" AND s.bucket < {boundary}{Island("s")}"),
                    (successorTarget.Source, $" AND s.bucket >= {boundary}{Island("s")}"))
                : ClosedHoursMember(
                    stitchedRawFrom,
                    $"CASE WHEN g.h < {boundary} THEN EXISTS (SELECT 1 FROM collect.{legacyTarget.Source} AS s WHERE s.server_id = $1 AND s.bucket = g.h{Island("s")} OFFSET 0) "
                    + $"WHEN g.h < {ioBoundaryLiteral} THEN EXISTS (SELECT 1 FROM collect.{successorTarget.Source} AS s WHERE s.server_id = $1 AND s.bucket = g.h{Island("s")} OFFSET 0) "
                    + $"ELSE EXISTS (SELECT 1 FROM collect.{ioSourceRead} AS s WHERE s.server_id = $1 AND s.bucket = g.h{Island("s")} OFFSET 0) END",
                    (legacyTarget.Source, $" AND s.bucket < {boundary}{Island("s")}"),
                    (successorTarget.Source, $" AND s.bucket >= {boundary} AND s.bucket < {ioBoundaryLiteral}{Island("s")}"),
                    (ioSourceRead, $" AND s.bucket >= {ioBoundaryLiteral}{Island("s")}"));
        var rawTailGate = $"\n                  AND {stitchedRawFrom} IS NULL";
        var tailRowPredicate =
            $"server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND collection_time >= COALESCE((SELECT raw_from FROM queries_ceiling_successor), (SELECT raw_from FROM queries_ceiling_legacy), $2){rawTailGate}";

        /* #8549: the successor half's (day, query_hash) pairs. The legacy half keeps its hourly read: the successor daily is built from the
           successor hourly and the legacy daily from the legacy one, and only the successor's count leaves out a restart row (#8651). */
        var held = successorDaily is null
            ? (Ctes: string.Empty, Pairs: string.Empty, StoredCounts: (string?)null)
            : HeldDailyPairs(successorRelation, successorDaily.Value, boundary, openDay: hierarchical ? null : stitchedRawFrom);

        /* #11784: an hourly stitch's pairs stop where the grid starts, on the day the open day begins. */
        var pairsBeforeOpenDay = hierarchical ? string.Empty : $" AND bucket < LEAST($3, {stitchedRawFrom})";
        var successorPairs = successorDaily is null
            ? $"""
                SELECT DISTINCT date_trunc('day', bucket) AS d, query_hash
                        FROM {successorFrom}
                        WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND bucket >= {boundary}{pairsBeforeOpenDay}
                """
            : held.Pairs;
        var dailyCtes = held.Ctes;

        /* #11247: the plain io daily's stored and live per-day counts (HeldDailyPairs), one more arm beside the pairs' count. */
        var storedCountArm = held.StoredCounts is null
            ? string.Empty
            : $"""

            UNION ALL
            {held.StoredCounts}
            """;

        /* #11247: the ceiling over the stitched successor is two ordered probes, one per relation. max(bucket) over the UNION ALL subquery does not
           match the planner's ordered min/max path and decompresses every row of the server. GREATEST skips a NULL probe as max skips no rows.
           One relation keeps its own max(bucket), which already plans as an ordered probe. */
        var successorCeiling = successorCeilingFrom is null
            ? $"""
                SELECT date_trunc('day', max(bucket)) AS last_day,
                       date_trunc('day', max(bucket) + INTERVAL '{successorWidth} seconds') AS raw_from
                FROM {successorFrom}
                WHERE server_id = $1 AND bucket >= {boundary}
                """
            : $"""
                SELECT date_trunc('day', g.m) AS last_day,
                       date_trunc('day', g.m + INTERVAL '{successorWidth} seconds') AS raw_from
                FROM {successorCeilingFrom}
                """;

        /* #11247: with the io daily above the interval daily the successor arm has one leg per relation, each reading its own relation once for the
           whole window as (bucket, query_hash) pairs and counting them per day. The two relations are never merged into one pair set, and no leg
           probes its relation once per day. The daily relations hold midnight buckets (time_bucket('1 day', bucket)), so the bucket is the day, and
           the window ($2, $3) with each leg's range predicate keeps exactly the days whose midnight bucket lies in both, whether the window opens or
           closes mid-day or straddles the cut. The io cut is a day start above the interval daily's floor (an io leg that starts at or below it is
           dropped before this method), so it is never below the boundary day and its leg needs no bound of its own on it.
           The hourly tiers and the held daily read their pairs through successorPairs (their buckets are not at midnight, or the pairs are the
           held daily's), and so does the one-relation daily. */
        var successorArm = successorDaily is null && successorWidth == 86400 && ioDailyRelation is not null
            ? $"""
                ({DailyCountLeg(successor, $"s.bucket >= {boundary} AND s.bucket < {ioBoundaryLiteral}")}
                 UNION ALL
                 {DailyCountLeg(ioDailyRelation, $"s.bucket >= {ioBoundaryLiteral}")})
                """
            : $"""
                SELECT x.d, COUNT(x.query_hash) AS c
                FROM (
                    {successorPairs}
                ) AS x
                GROUP BY x.d
                """;

        return $"""
        /* #7505: raw_from is the day in which each side's newest bucket ends, the first day that side does not
           hold whole. See QueriesCteForCagg. */
        {dailyCtes}queries_ceiling_legacy AS (
            SELECT date_trunc('day', max(bucket)) AS last_day,
                   date_trunc('day', max(bucket) + INTERVAL '{legacyWidth} seconds') AS raw_from
            FROM collect.{legacy}
            WHERE server_id = $1 AND bucket < {boundary}
        ),
        queries_ceiling_successor AS (
            {successorCeiling}
        ),
        queries AS (
            /* One row per day. A daily-tier day takes the larger of the rollup's and raw's count on the one day both can hold.
               An hourly stitch's open day is one pair set with one count (#11784). See QueriesCteForCagg. */
            SELECT u.d, MAX(u.c) AS c
            FROM (
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                SELECT DISTINCT date_trunc('day', bucket) AS d, query_hash
                FROM collect.{legacy}
                WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND bucket < {boundary}{pairsBeforeOpenDay}
            ) AS x
            GROUP BY x.d
            UNION ALL
            {successorArm}{storedCountArm}
            UNION ALL
            SELECT x.d, COUNT(x.query_hash) AS c
            FROM (
                /* #8651: raw counts only queries with credited executions, as the interval rollups do. See QueriesCteForCagg. */
                {CreditedPairsOnce("collect.query_stats", tailRowPredicate)}{closedHours}
            ) AS x
            GROUP BY x.d
            UNION ALL
            SELECT b.d, NULL::bigint AS c
            FROM (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), date_trunc('day', $3::timestamp), INTERVAL '1 day') AS g(d)
                WHERE g.d < $3
                  AND g.d < {boundary}
                  AND g.d < COALESCE((SELECT last_day + INTERVAL '1 day' FROM queries_ceiling_legacy), $2)
                  AND NOT EXISTS (
                    SELECT 1 FROM collect.{legacy} AS r
                    WHERE r.server_id = $1 AND r.bucket >= g.d AND r.bucket < g.d + INTERVAL '1 day'
                    OFFSET 0)
                OFFSET 0
            ) AS b
            WHERE EXISTS (
                SELECT 1 FROM collect.{legacyTarget.Source} AS s
                WHERE s.server_id = $1 AND s.{legacyTarget.SourceTimeColumn} >= b.d AND s.{legacyTarget.SourceTimeColumn} < b.d + INTERVAL '1 day'{legacySourceFilter}{Island("s", legacyTarget.SourceTimeColumn)}
                OFFSET 0)
            UNION ALL
            SELECT b.d, NULL::bigint AS c
            FROM (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), date_trunc('day', $3::timestamp), INTERVAL '1 day') AS g(d)
                WHERE g.d < $3
                  AND g.d >= {boundary}
                  AND g.d < COALESCE((SELECT last_day + INTERVAL '1 day' FROM queries_ceiling_successor), $2)
                  AND NOT EXISTS (
                    SELECT 1 FROM {successorRelation} AS r
                    WHERE r.server_id = $1 AND r.bucket >= g.d AND r.bucket < g.d + INTERVAL '1 day'
                    OFFSET 0)
                OFFSET 0
            ) AS b
            WHERE EXISTS (
                SELECT 1 FROM {successorSource} AS s
                WHERE s.server_id = $1 AND s.{successorTarget.SourceTimeColumn} >= b.d AND s.{successorTarget.SourceTimeColumn} < b.d + INTERVAL '1 day'{successorSourceFilter}{Island("s", successorTarget.SourceTimeColumn)}
                OFFSET 0)
            ) AS u
            GROUP BY u.d
        ),
        """;
    }

    /// <summary>
    /// The FROM of the stitched successor's ceiling when an io relation sits above the cut (#11247). Each relation is probed
    /// for its own newest bucket, and the larger wins.
    /// </summary>
    private static string TwoProbeCeilingFrom(string successor, string ioRelation, string boundary, string cut)
        => $"(SELECT GREATEST("
            + $"(SELECT max(bucket) FROM collect.{successor} WHERE server_id = $1 AND bucket >= {boundary} AND bucket < {cut}), "
            + $"(SELECT max(bucket) FROM collect.{ioRelation} WHERE server_id = $1 AND bucket >= {cut} AND bucket >= {boundary})) AS m) AS g";

    /// <summary>
    /// One daily leg of the successor arm (#11247): distinct non-NULL <c>query_hash</c> per day. Midnight buckets mean the
    /// bucket is the day, and a day holding only NULL hashes keeps its row with 0.
    /// </summary>
    private static string DailyCountLeg(string relation, string rangePredicate)
        => $"""
            SELECT x.d, COUNT(x.query_hash) AS c
             FROM (SELECT DISTINCT s.bucket AS d, s.query_hash FROM collect.{relation} AS s
                   WHERE s.server_id = $1 AND s.bucket >= $2 AND s.bucket < $3
                     AND {rangePredicate}) AS x
             GROUP BY x.d
            """;

    /// <summary>
    /// The daily summary SQL for <paramref name="tier"/> (#1661). Raw returns the frozen constant and a rollup tier swaps only the
    /// <c>queries</c> CTE. Throws if the swap finds nothing, so editing <see cref="RangeSql"/> without <see cref="QueriesCteRaw"/> fails loudly.
    /// </summary>
    public static string RangeSqlFor(RetentionTier tier)
        => RangeSqlFor(tier, TimescaleSupport.QueryStatsHourlyView);

    /// <summary>
    /// <see cref="RangeSqlFor(RetentionTier)"/> with the caller's hourly relation (#3653). The successor omits restart rows
    /// as raw does (#8651). The daily tier reads legacy <c>query_stats_daily</c> unstitched.
    /// An unregistered continuous aggregate throws <see cref="ArgumentException"/>.
    /// </summary>
    public static string RangeSqlFor(RetentionTier tier, string hourlyRelation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(hourlyRelation);

        if (tier == RetentionTier.Raw)
        {
            return RangeSql;
        }

        var relation = tier == RetentionTier.Hourly
            ? hourlyRelation
            : TimescaleSupport.QueryStatsDailyView;

        var routed = RangeSql.Replace(
            QueriesCteRaw, QueriesCteForCagg(relation), StringComparison.Ordinal);

        if (string.Equals(routed, RangeSql, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Daily-summary CAGG routing found no queries CTE to replace. QueriesCteRaw has drifted from RangeSql (#1661).");
        }

        return routed;
    }

    /// <summary>
    /// <see cref="RangeSqlFor(RetentionTier, string)"/>, stitch-aware on either rollup tier (#3653). Without a
    /// <see cref="RollupCoverage.StitchFloor"/> for the window, the text is identical to the two-argument overload's.
    /// </summary>
    private static string RangeSqlForQueries(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc, out string? rawFloorRelation, IslandRoute? islands = null)
    {
        ArgumentNullException.ThrowIfNull(coverage);

        /* #11482: set only on the one-relation route, the one whose raw tail floor is the relation's own ceiling (queries_ceiling). */
        rawFloorRelation = null;

        if (tier != RetentionTier.Hourly && tier != RetentionTier.Daily)
        {
            /* #8651: a store with no rollups has no compressed chunk and has the restart-row index, so its raw read keeps the
               index-only pair read. A store with rollups may have compressed chunks under a raw read, which the simple
               predicate serves without decompressing more. */
            if (tier == RetentionTier.Raw && !coverage.HasAnyRollup)
            {
                return RangeSqlPlainStore;
            }

            var rawSql = RangeSqlFor(tier);
            if (tier != RetentionTier.Raw || RawTierRollupsOffForTests.Value || !coverage.Has(TimescaleSupport.QueryStatsIoHourlyView))
            {
                return rawSql;
            }

            /* #11482: a store with the io hourly reads the hours it holds from it and raw only for the others, the same rows as the raw read. */
            var withIoHourly = rawSql.Replace(QueriesCteRaw, RawTierQueriesCte, StringComparison.Ordinal);
            if (string.Equals(withIoHourly, rawSql, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    "Daily-summary raw tier routing found no queries CTE to replace. QueriesCteRaw has drifted from RangeSql (#11482).");
            }

            NoteRawTierHalf("queries");
            return withIoHourly;
        }

        var stitchTier = tier == RetentionTier.Hourly ? RollupCoverage.StitchTier.Hourly : RollupCoverage.StitchTier.Daily;
        var legacy = tier == RetentionTier.Hourly ? TimescaleSupport.QueryStatsHourlyView : TimescaleSupport.QueryStatsDailyView;

        var successorFloor = coverage.StitchFloor(legacy, stitchTier, windowStartUtc);
        if (successorFloor is null)
        {
            /* #3653 A6, #4182: this branch already runs only when
               StitchFloor answered null, which per StitchedRelationSql's own remarks means it would splice a
               SINGLE relation — "collect.{legacy} AS f" (no successor, empty successor) or
               "collect.{successor} AS f" (successor covers the whole window) — never a stitch. Reading the name
               back off the builder's own splice (rather than re-deriving "which one won" here) keeps every SQL
               splice on the one path: this call and StitchedRelationSql agree by construction.
               Built with QueriesCteForCagg directly (not the two-argument overload above, whose OWN daily
               branch always names the legacy — it exists for callers with no coverage to probe a successor
               with) so a successor-only daily answer is not silently downgraded back to the legacy. */
            var singleSplice = coverage.StitchedRelationSql(legacy, "f", windowStartUtc, stitchTier);
            var relationStart = "collect.".Length;
            var relationEnd = singleSplice.IndexOf(" AS ", relationStart, StringComparison.Ordinal);
            var relationName = singleSplice[relationStart..relationEnd];

            /* #10226: an io rollup that starts after the window start is read stitched to its frozen interval rollup below its floor
               (RollupCoverage.StitchFloor of the io name), the split StitchedRelationSql makes for the same name. The frozen rollup answers
               the days below the boundary and the io rollup the days from it, so the days after the freeze are counted, and a day neither
               holds is a not-carried day that days_missing lists. */
            var ioServed = tier == RetentionTier.Hourly
                ? coverage.IoServedHourlyFor(legacy, windowStartUtc)
                : coverage.IoServedDailyFor(legacy, windowStartUtc);
            if (!string.Equals(ioServed, legacy, StringComparison.Ordinal)
                && coverage.StitchFloor(ioServed, stitchTier, windowStartUtc) is DateTime ioBoundary)
            {
                var ioHeldDaily = tier == RetentionTier.Hourly && coverage.HasQueryStatsIntervalDaily
                    ? HeldDailyFor(coverage, ioServed, windowStartUtc)
                    : ((string From, string? Before)?)null;
                var ioStitched = RangeSql.Replace(
                    QueriesCteRaw, QueriesCteForStitchedCagg(relationName, ioServed, ioBoundary, ioHeldDaily, islands: islands), StringComparison.Ordinal);
                if (string.Equals(ioStitched, RangeSql, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        "Daily-summary io stitch routing found no queries CTE to replace. QueriesCteRaw has drifted from RangeSql (#1661).");
                }

                return ioStitched;
            }

            /* #10226: the io hourly serves where the interval hourly alone would and the io view reaches as far back into the window. It holds the
               same (day, query_hash) pairs under the same WHERE, so the count, the not-carried probe and the closed days are the interval view's. */
            if (tier == RetentionTier.Hourly)
            {
                relationName = coverage.IoHourlyFor(relationName, windowStartUtc);
            }
            else
            {
                /* #10226: the daily tier reads the io daily where the interval daily alone would serve and the io daily reaches as far back. It holds
                   the interval daily's (day, query_hash) pairs, built from the io hourly's rows under the same WHERE. */
                relationName = coverage.IoDailyFor(relationName, windowStartUtc);
            }

            /* #8549: the hourly tier's interval-honest relation counts its closed days from the interval daily when the store holds it.
               The daily tier reads the daily already, and the legacy hourly keeps its own path. The io hourly is the interval hourly's sibling, so
               the interval daily built from the interval hourly is the family it pairs with. */
            var heldDaily = tier == RetentionTier.Hourly
                && coverage.HasQueryStatsIntervalDaily
                && string.Equals(TimescaleSupport.IntervalHourlyOf(relationName), TimescaleSupport.QueryStatsIntervalHourlyView, StringComparison.Ordinal)
                    ? HeldDailyFor(coverage, relationName, windowStartUtc)
                    : ((string From, string? Before)?)null;
            var singleRouted = RangeSql.Replace(
                QueriesCteRaw, QueriesCteForCagg(relationName, heldDaily), StringComparison.Ordinal);
            if (string.Equals(singleRouted, RangeSql, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    "Daily-summary CAGG routing found no queries CTE to replace. QueriesCteRaw has drifted from RangeSql (#1661).");
            }

            rawFloorRelation = relationName;
            return singleRouted;
        }

        var successor = tier == RetentionTier.Hourly
            ? coverage.HourlyStitchSuccessorOf(legacy)!
            : coverage.DailyStitchSuccessorOf(legacy)!;

        /* #10226: the successor half reads what StitchedRelationSql reads above the legacy boundary: the io rollup alone where its leg starts at the
           boundary, the interval rollup below the leg's boundary and the io rollup from it where the leg starts later, and the interval rollup where
           there is no leg (RollupCoverage refuses one, for instance an io ceiling not measured where the interval ceiling is), so the Daily Summary and
           the grids end at the same ceiling. */
        var hourlyIoLeg = tier == RetentionTier.Hourly ? coverage.HourlyStitchIoLegOf(legacy, windowStartUtc) : null;
        if (hourlyIoLeg is { } hourlyLeg && hourlyLeg.Boundary <= successorFloor.Value)
        {
            successor = hourlyLeg.IoHourly;
            hourlyIoLeg = null;
        }

        /* An hourly read that keeps the interval hourly below its cut hour counts its closed days from the interval daily below the day the daily tier
           cuts at and from the io daily from it, so a day the grid reads from the interval hourly is counted from the daily built from it. The daily tier
           cuts below the hourly cut's day where the interval daily's ceiling is an earlier day, and the held daily does not: it cuts at the hourly cut's
           day, so a day below it that the interval daily lacks is read from the hourly relation, the interval hourly the grid reads it from. */
        var successorDaily = tier == RetentionTier.Hourly && coverage.HasQueryStatsIntervalDaily
            ? hourlyIoLeg is { } held
                ? HeldDailyFor(coverage, held.IoHourly, windowStartUtc, HeldDailyCut(coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, windowStartUtc)?.Boundary, held.Boundary))
                : HeldDailyFor(coverage, successor, windowStartUtc)
            : ((string From, string? Before)?)null;

        /* #10226: a daily window below the frozen interval daily's floor reads the io daily above it, the three relations StitchedRelationSql splits. */
        var ioLeg = tier == RetentionTier.Daily ? coverage.DailyStitchIoLegOf(legacy, windowStartUtc) : null;
        if (ioLeg is { } leg && leg.Boundary <= successorFloor.Value)
        {
            successor = leg.IoDaily;
            ioLeg = null;
        }

        var routed = RangeSql.Replace(
            QueriesCteRaw, QueriesCteForStitchedCagg(legacy, successor, successorFloor.Value, successorDaily, ioLeg, hourlyIoLeg, islands), StringComparison.Ordinal);

        if (string.Equals(routed, RangeSql, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Daily-summary stitched CAGG routing found no queries CTE to replace. QueriesCteRaw has drifted from RangeSql (#1661).");
        }

        return routed;
    }

    /// <summary>
    /// The <c>wait_per_spelling</c> part exactly as it appears in <see cref="RangeSql"/>: the per-day, per-stored-name wait totals, summed
    /// from raw <c>wait_stats</c>. A 30-day window pays most for it (#8549): 2.2 s of a 2.7 s statement on a test store of 11.76 M rows.
    /// </summary>
    private const string WaitPerSpellingRaw = """
        WITH wait_per_spelling AS (
            SELECT date_trunc('day', collection_time) AS d, wait_type, SUM(delta_wait_time_ms) AS ms
            FROM v_wait_stats
            WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND delta_wait_time_ms > 0
            GROUP BY 1, 2
        ),
        """;

    /// <summary>
    /// <see cref="WaitPerSpellingRaw"/> over the daily wait totals (#8549, #11247). A day reads the rollup only if held and
    /// wholly inside <c>[$2, $3)</c>, else raw. <c>OFFSET 0</c> keeps the day list a list, and the raw term groups by stored
    /// spelling so <c>rtrim</c> merges both branches alike.
    /// </summary>
    internal const string WaitPerSpellingFromRollup = """
        WITH wait_daily AS MATERIALIZED (
            /* #11682: bucket < $3 is the end bound the index and chunk exclusion can use. The interval form beside it keeps the whole-day rule. */
            SELECT bucket AS d, wait_type, delta_wait_time_ms AS ms
            FROM collect.wait_stats_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND bucket + INTERVAL '1 day' <= $3
        ),
        wait_covered AS (
            SELECT d FROM wait_daily GROUP BY d
        ),
        wait_per_spelling AS (
            SELECT d, wait_type, ms FROM wait_daily
            UNION ALL
            SELECT x.d, r.wait_type, r.ms
            FROM (
                SELECT g.d
                FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
                WHERE NOT EXISTS (SELECT 1 FROM wait_covered AS c WHERE c.d = g.d)
                OFFSET 0
            ) AS x
            CROSS JOIN LATERAL (
                SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms
                FROM v_wait_stats AS w
                WHERE w.server_id = $1
                AND   w.collection_time >= GREATEST(x.d, $2)
                AND   w.collection_time < LEAST(x.d + INTERVAL '1 day', $3)
                AND   w.delta_wait_time_ms > 0
                GROUP BY w.wait_type
            ) AS r
        ),
        """;

    /// <summary>
    /// <see cref="WaitPerSpellingFromRollup"/> with <c>collect.wait_stats_hourly</c> under the days the daily rollup lacks
    /// (#8824). Only hours neither rollup holds read raw.
    /// </summary>
    internal const string WaitPerSpellingFromRollupWithHourly = """
        WITH wait_daily AS MATERIALIZED (
            /* #11682: bucket < $3 and h.bucket < $3 (wait_hourly below) are the end bounds the index and chunk exclusion can use. The interval
               forms beside them keep the whole-bucket rule. */
            SELECT bucket AS d, wait_type, delta_wait_time_ms AS ms
            FROM collect.wait_stats_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket < $3 AND bucket + INTERVAL '1 day' <= $3
        ),
        wait_covered AS (
            SELECT d FROM wait_daily GROUP BY d
        ),
        wait_open_days AS (
            SELECT g.d
            FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
            WHERE NOT EXISTS (SELECT 1 FROM wait_covered AS c WHERE c.d = g.d)
            OFFSET 0
        ),
        wait_hourly AS (
            SELECT h.bucket AS hr, h.wait_type, h.delta_wait_time_ms AS ms
            FROM collect.wait_stats_hourly AS h
            WHERE h.server_id = $1 AND h.bucket >= $2 AND h.bucket < $3 AND h.bucket + INTERVAL '1 hour' <= $3
            AND   date_trunc('day', h.bucket) IN (SELECT o.d FROM wait_open_days AS o)
        ),
        wait_hour_held AS (
            SELECT DISTINCT hr FROM wait_hourly
        ),
        wait_raw_ranges AS (
            SELECT o.d, o.d AS lo, o.d + INTERVAL '1 day' AS hi
            FROM wait_open_days AS o
            WHERE NOT EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE date_trunc('day', k.hr) = o.d)
            UNION ALL
            SELECT o.d, s.hr AS lo, s.hr + INTERVAL '1 hour' AS hi
            FROM wait_open_days AS o
            CROSS JOIN LATERAL generate_series(o.d, o.d + INTERVAL '23 hours', INTERVAL '1 hour') AS s(hr)
            WHERE EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE date_trunc('day', k.hr) = o.d)
            AND   s.hr < $3
            AND   s.hr + INTERVAL '1 hour' > $2
            AND   NOT EXISTS (SELECT 1 FROM wait_hour_held AS k WHERE k.hr = s.hr)
        ),
        wait_per_spelling AS (
            SELECT d, wait_type, ms FROM wait_daily
            UNION ALL
            SELECT date_trunc('day', hr) AS d, wait_type, ms
            FROM wait_hourly
            UNION ALL
            SELECT x.d, r.wait_type, r.ms
            FROM (
                SELECT q.d, q.lo, q.hi
                FROM wait_raw_ranges AS q
                OFFSET 0
            ) AS x
            CROSS JOIN LATERAL (
                SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms
                FROM v_wait_stats AS w
                WHERE w.server_id = $1
                AND   w.collection_time >= GREATEST(x.lo, $2)
                AND   w.collection_time < LEAST(x.hi, $3)
                AND   w.delta_wait_time_ms > 0
                GROUP BY w.wait_type
            ) AS r
        ),
        """;

    /// <summary>
    /// The coverage-aware <see cref="RangeSqlFor(RetentionTier, string)"/> (#3653, #8549, #11482). Each rollup is read only
    /// where the existence probe says its relation exists, so the text never names a missing one.
    /// </summary>
    public static string RangeSqlFor(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc)
        => RangeSqlRouted(tier, coverage, windowStartUtc, out _);

    /// <summary>
    /// <see cref="RangeSqlFor(RetentionTier, RollupCoverage, DateTime)"/> with bound values (#11482, #11722), because a
    /// subquery floor is not a plan-time constant and TimescaleDB then keeps every raw chunk in the plan.
    /// <c>$9</c> raw floor, <c>$10</c> <see cref="QueryStatsIoDailyCount.ReadBoundarySql"/>, <c>$11</c> to <c>$14</c> the
    /// longest runs of consecutive held days (not first to last, a hole day inside still reads raw or hourly).
    /// Bind what <see cref="DailySummaryRangeRead.Binds(string)"/> names, read by
    /// <see cref="DailySummaryRangeRead.ReadBoundsAsync"/> in the same transaction.
    /// </summary>
    public static DailySummaryRangeRead RangeReadFor(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc)
    {
        var islands = tier == RetentionTier.Daily ? new IslandRoute() : null;
        var sql = RangeSqlRouted(tier, coverage, windowStartUtc, out var rawFloorRelation, islands);

        string? rawFloorProbe = null;
        if (rawFloorRelation is not null)
        {
            var bound = sql.Replace(QueriesRawFloorSql, BoundRawFloorSql, StringComparison.Ordinal);
            if (string.Equals(bound, sql, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    "Daily-summary raw floor binding found no raw tail floor to replace. QueriesRawFloorSql has drifted from QueriesCteForCagg (#11482).");
            }

            sql = bound;
            rawFloorProbe = RawFloorProbeSql(rawFloorRelation);
        }

        var readBoundary = QueryStatsIoDailyCount.ReadBoundarySql();
        var readsBoundary = sql.Contains(readBoundary, StringComparison.Ordinal);
        if (readsBoundary)
        {
            sql = sql.Replace(readBoundary, BoundReadBoundarySql, StringComparison.Ordinal);
        }

        var hasIslands = islands is not null && (islands.WaitBound || islands.QueryDailyArms is not null);
        var boundsSql = rawFloorProbe is null && !readsBoundary && !hasIslands
            ? null
            : islands is not null && hasIslands
                ? IslandBoundsSql(islands, rawFloorProbe ?? "NULL::timestamp", readsBoundary ? readBoundary : "NULL::timestamp")
                : $"SELECT {rawFloorProbe ?? "NULL::timestamp"}, {(readsBoundary ? readBoundary : "NULL::timestamp")}";
        return new DailySummaryRangeRead(sql, boundsSql) { Relation = rawFloorRelation };
    }

    /// <summary>The bound of the wait part's raw read below the run of days the daily rollup holds: <c>$11</c> the run's first day.</summary>
    private const string WaitIslandLo = "$11::timestamp";

    /// <summary>The bound of the wait part's raw read above the run: <c>$12</c> the end of the run (exclusive).</summary>
    private const string WaitIslandHi = "$12::timestamp";

    /// <summary>The first day of the run of days the stitched daily query stats rollups hold: <c>$13</c>.</summary>
    private const string QueryIslandLo = "$13::timestamp";

    /// <summary>The end of that run (exclusive): <c>$14</c>.</summary>
    private const string QueryIslandHi = "$14::timestamp";

    /// <summary>What the bound form of a route reads before the statement runs (#11722): whether the wait part carries its run bounds, and the daily relations whose
    /// days make the stitched query stats run (none when the route has no stitched daily read).</summary>
    private sealed class IslandRoute
    {
        public bool WaitBound { get; set; }

        public (string Relation, string Predicate)[]? QueryDailyArms { get; set; }
    }

    private static readonly Regex WaitRawRead = new(
        @"SELECT w\.wait_type, SUM\(w\.delta_wait_time_ms\) AS ms\s+FROM v_wait_stats AS w\s+WHERE w\.server_id = \$1\s+AND\s+w\.collection_time >= GREATEST\((?<lo>[^,]+), \$2\)\s+AND\s+w\.collection_time < LEAST\((?<hi>.+?), \$3\)\s+AND\s+w\.delta_wait_time_ms > 0\s+GROUP BY w\.wait_type",
        RegexOptions.CultureInvariant | RegexOptions.Compiled,
        TimeSpan.FromSeconds(5));

    /// <summary>
    /// Splits the raw <c>v_wait_stats</c> read of <paramref name="waitPart"/> around <c>[$11, $12)</c>, the days
    /// <c>collect.wait_stats_daily</c> holds, so those chunks are excluded at plan time (#11722). With no run,
    /// <c>$11 = $12 = $2</c>.
    /// </summary>
    private static string BoundWaitIsland(string waitPart)
    {
        var bound = WaitRawRead.Replace(waitPart, match =>
        {
            var lo = match.Groups["lo"].Value;
            var hi = match.Groups["hi"].Value;
            var headBound = $"w.collection_time < {WaitIslandLo}";
            var tailBound = $"w.collection_time >= {WaitIslandHi}";
            var head = $"SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms FROM v_wait_stats AS w WHERE w.server_id = $1 AND w.collection_time >= GREATEST({lo}, $2) AND w.collection_time < LEAST({hi}, $3) AND {headBound} AND w.delta_wait_time_ms > 0 GROUP BY w.wait_type";
            var tail = $"SELECT w.wait_type, SUM(w.delta_wait_time_ms) AS ms FROM v_wait_stats AS w WHERE w.server_id = $1 AND w.collection_time >= GREATEST({lo}, $2) AND w.collection_time < LEAST({hi}, $3) AND {tailBound} AND w.delta_wait_time_ms > 0 GROUP BY w.wait_type";
            return $"SELECT u.wait_type, SUM(u.ms) AS ms FROM ({head} UNION ALL {tail}) AS u GROUP BY u.wait_type";
        });

        if (string.Equals(bound, waitPart, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Daily-summary wait island binding found no raw wait read to split. The wait part has drifted from BoundWaitIsland (#11722).");
        }

        return bound;
    }

    /// <summary>
    /// CTEs finding the longest run of consecutive whole days <paramref name="arms"/> hold, as <c>{prefix}best</c>
    /// (<c>lo</c>, <c>hi</c>). Each arm is its own <c>SELECT DISTINCT</c> because a compressed chunk has no skip scan.
    /// </summary>
    private static string IslandCtes(string prefix, IEnumerable<(string Relation, string? Predicate)> arms)
    {
        var members = string.Join(
            "\n        UNION\n        ",
            arms.Select(arm =>
                $"SELECT DISTINCT s.bucket AS d FROM collect.{arm.Relation} AS s WHERE s.server_id = $1 AND s.bucket >= $2 AND s.bucket < $3 AND s.bucket + INTERVAL '1 day' <= $3"
                + (arm.Predicate is null ? string.Empty : $" AND {arm.Predicate}")));
        return $"""
            {prefix}st AS MATERIALIZED (
                {members}
            ),
            {prefix}isl AS (SELECT {prefix}st.d, {prefix}st.d - ROW_NUMBER() OVER (ORDER BY {prefix}st.d) * INTERVAL '1 day' AS k FROM {prefix}st),
            {prefix}runs AS (SELECT MIN({prefix}isl.d) AS lo, MAX({prefix}isl.d) + INTERVAL '1 day' AS hi FROM {prefix}isl GROUP BY {prefix}isl.k),
            {prefix}best AS (SELECT {prefix}runs.lo, {prefix}runs.hi FROM {prefix}runs ORDER BY {prefix}runs.hi - {prefix}runs.lo DESC, {prefix}runs.lo DESC LIMIT 1)
            """;
    }

    /// <summary>
    /// The one-row bounds read of a bound route (#11722): <c>$1</c> server, <c>$2</c>, <c>$3</c> window. An unbound column
    /// is NULL, and an empty run is <c>$2</c> for both ends.
    /// </summary>
    private static string IslandBoundsSql(IslandRoute islands, string rawFloor, string readBoundary)
    {
        var ctes = new List<string>();
        var waitLo = "NULL::timestamp";
        var waitHi = "NULL::timestamp";
        if (islands.WaitBound)
        {
            ctes.Add(IslandCtes("w", [(TimescaleSupport.WaitStatsDailyView, null)]));
            waitLo = "COALESCE((SELECT wbest.lo FROM wbest), $2)";
            waitHi = "COALESCE((SELECT wbest.hi FROM wbest), $2)";
        }

        var queryLo = "NULL::timestamp";
        var queryHi = "NULL::timestamp";
        if (islands.QueryDailyArms is { } arms)
        {
            ctes.Add(IslandCtes("q", arms.Select(arm => (arm.Relation, (string?)arm.Predicate))));
            queryLo = "COALESCE((SELECT qbest.lo FROM qbest), $2)";
            queryHi = "COALESCE((SELECT qbest.hi FROM qbest), $2)";
        }

        var withClause = ctes.Count == 0 ? string.Empty : "WITH " + string.Join(",\n", ctes) + "\n";
        return $"{withClause}SELECT {rawFloor}, {readBoundary}, {waitLo}, {waitHi}, {queryLo}, {queryHi}";
    }

    /// <summary>
    /// The scalar read of the day <c>queries_ceiling</c> calls <c>raw_from</c> for <paramref name="relation"/>, for the server bound to
    /// <c>$1</c> (NULL when the server has none). It is the same expression <see cref="QueriesCteForCagg"/> writes into its ceiling CTE.
    /// </summary>
    private static string RawFloorProbeSql(string relation)
    {
        var target = TimescaleSupport.RollupCoverageProbeTargets
            .FirstOrDefault(t => string.Equals(t.View, relation, StringComparison.Ordinal));
        if (target.View is null)
        {
            throw new ArgumentException(
                $"'{relation}' is not a registered continuous aggregate (TimescaleSupport.RollupCoverageProbeTargets), so its raw floor cannot be read (#11482).",
                nameof(relation));
        }

        var width = (long)target.BucketWidth.TotalSeconds;
        return $"(SELECT date_trunc('day', max(bucket) + INTERVAL '{width} seconds') FROM collect.{relation} WHERE server_id = $1)";
    }

    private static string RangeSqlRouted(RetentionTier tier, RollupCoverage coverage, DateTime windowStartUtc, out string? rawFloorRelation, IslandRoute? islands = null)
    {
        var routed = RangeSqlForQueries(tier, coverage, windowStartUtc, out rawFloorRelation, islands);
        if (tier == RetentionTier.Raw)
        {
            /* #11482: a store with the hourly wait rollup reads the raw tier's hours it holds from it. The plain store and a store without the rollup keep the raw read. */
            if (RawTierRollupsOffForTests.Value || !coverage.HasAnyRollup || !coverage.HasWaitStatsHourly)
            {
                return routed;
            }

            var withHourly = routed.Replace(WaitPerSpellingRaw, RawTierWaitPerSpelling, StringComparison.Ordinal);
            if (string.Equals(withHourly, routed, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    "Daily-summary raw tier wait routing found no wait_per_spelling CTE to replace: WaitPerSpellingRaw has drifted from RangeSql (#11482).");
            }

            NoteRawTierHalf("waits");
            return withHourly;
        }

        if (!coverage.HasWaitStatsDaily)
        {
            return routed;
        }

        var waitPart = coverage.HasWaitStatsHourly ? WaitPerSpellingFromRollupWithHourly : WaitPerSpellingFromRollup;
        if (islands is not null)
        {
            waitPart = BoundWaitIsland(waitPart);
            islands.WaitBound = true;
        }

        var withRollup = routed.Replace(WaitPerSpellingRaw, waitPart, StringComparison.Ordinal);
        if (string.Equals(withRollup, routed, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                "Daily-summary wait rollup routing found no wait_per_spelling CTE to replace: WaitPerSpellingRaw has drifted from RangeSql (#8549).");
        }

        return withRollup;
    }

}
