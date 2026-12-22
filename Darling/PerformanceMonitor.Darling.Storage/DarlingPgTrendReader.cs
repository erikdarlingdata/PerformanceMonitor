// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Time-series reads for PostgreSQL (#2663).
/// <para>Every series differences CONSECUTIVE snapshots, not the window's ends, because a shape over time needs each interval on its own.</para>
/// <para>A counter going backwards is a RESET, not negative work, following <see cref="DarlingPgWaitSamplingReader"/>.
/// <c>pg_wait_sampling_reset_profile()</c> and a server restart both zero the profile. <c>GREATEST(delta, 0)</c> would report a quiet
/// interval across a restart, which is wrong because the server was not idle. The interval takes the new value whole and says so per point.</para>
/// </summary>
public static class DarlingPgTrendReader
{
    /// <param name="EstimatedWaitMsPerSecond">Samples in the interval × <c>profile_period_ms</c>, over the interval's length. Per SECOND
    /// because collection intervals are not uniform and a raw total would show a stretched interval as a spike. Null when the SQL's rate arm
    /// yields NULL (no positive interval to rate over, #3653), which the statement's guard keeps unreachable today. NULL is carried rather
    /// than read as 0, because 0 is a measured idle interval. The same holds for every <c>*PerSecond</c> field on
    /// <see cref="PgIoTrendPoint"/> and <see cref="PgDatabaseTrendPoint"/>.</param>
    /// <param name="BackendCount">#7428: the stored <c>backend_count</c> of the snapshot, null on a point whose interval had no samples.
    /// On the extension tier it is the distinct pids in pg_wait_sampling's cumulative profile, which only rises until a reset and would put
    /// backends on an interval where nothing waited. On the service sampler it is the last window's.</param>
    /// <param name="CounterReset">The profile was reset inside this interval, so the point covers only the time since the reset.</param>
    /// <param name="PeakEstimatedWaitMsPerSecond">#8319: on a bucketed point, the highest single interval's rate inside the
    /// bucket, so a spike survives the rollup; null where no interval could be rated.</param>
    /// <param name="Intervals">#8319: how many rated intervals the bucket summarizes (1 on a per-collection point).</param>
    /// <param name="CounterResets">#8319: how many of the bucket's intervals span a profile reset.</param>
    public readonly record struct PgWaitTrendPoint(
        DateTime CollectionTimeUtc,
        long SampleCount,
        double? EstimatedWaitMsPerSecond,
        int? BackendCount,
        bool CounterReset,
        double? PeakEstimatedWaitMsPerSecond = null,
        long Intervals = 1,
        long CounterResets = 0);

    /// <summary>
    /// #8074: the stored source a wait trend is read from. The pg_wait_sampling extension and the service's own sampler both
    /// write <c>pg_wait_sampling</c>. Aurora's cumulative counters write <c>pg_wait_stats</c>. The sampler also runs on Aurora (#12055),
    /// but the server-level trend there stays on the engine's counters, so the two sources are never added together. Resolved from the
    /// registry's engine kind.
    /// </summary>
    public enum PgWaitTrendArm
    {
        /// <summary>Sampled profile rows in <c>pg_wait_sampling</c>: the <c>extension_sampled</c> and <c>service_sampled</c> instruments.</summary>
        Sampled,

        /// <summary>Per-collection deltas of the engine's cumulative wait counters in <c>pg_wait_stats</c>: the <c>engine_cumulative</c> instrument.</summary>
        EngineCumulative,
    }

    /// <param name="MeanExecMs">The interval's total execution time over its calls, the number a regression moves.</param>
    /// <param name="PeakMeanExecMs">#3960: on a bucketed point, the costliest single interval's mean, so a regression's step
    /// survives the bucket, and is null where no interval in it ran.</param>
    /// <param name="FirstMeanExecMs">#3960: the mean of the bucket's first interval that ran. With
    /// <paramref name="LastMeanExecMs"/>, what the tool's window ends are read from.</param>
    /// <param name="IntervalsWithCalls">#3960: how many of the bucket's intervals ran the statement.</param>
    /// <param name="Intervals">#3960: how many rated intervals the bucket summarizes.</param>
    public readonly record struct PgQueryDurationTrendPoint(
        DateTime CollectionTimeUtc,
        long Calls,
        double TotalExecMs,
        double MeanExecMs,
        double CallsPerSecond,
        double? PeakMeanExecMs = null,
        double? FirstMeanExecMs = null,
        double? LastMeanExecMs = null,
        long IntervalsWithCalls = 0,
        long Intervals = 0);

    /// <summary>
    /// One wait event over time, summed across the queries that waited on it. Summed across <c>query_id</c> because the question is
    /// about the SERVER, and per-query attribution is what <c>get_pg_wait_sampling</c> serves for a single window.
    /// </summary>
    public static readonly string WaitTrendSql = $$"""
        WITH {{SampledEventGainsCtes()}}
        SELECT
            collection_time,
            delta_samples,
            /* END, not ELSE 0 (#3653; the reasoning is on IoTrendSql's rate arms). interval_seconds is a LAG
               over GROUPED collection times - NULL on the first snapshot, which the WHERE below drops, and
               positive on every other - so the NULL arm is unreachable today and is the honest spelling. */
            /* #7876: the span divided by is the time actually WATCHED. The service sampler watches 30 one-second snapshots
               of each 300 second cycle and stores sampled_ms = 30000, so dividing by the 300 second gap read the rate about
               10x low and disagreed with analyze_server on the same rows. coalesce keeps the extension arm's and every pre-V133
               row's whole-interval arithmetic. The > 0 guard also keeps a stored sampled_ms of 0 from dividing by zero. */
            CASE
                WHEN coalesce(sampled_ms / 1000.0, interval_seconds) > 0
                THEN delta_samples
                     * coalesce(profile_period_ms, 0)::double precision
                     / CAST(coalesce(sampled_ms / 1000.0, interval_seconds) AS double precision)
            END AS estimated_wait_ms_per_second,
            /* #7428: NULL, not the stored figure, on an interval with no samples. The extension's backend_count is a running
               total of distinct pids since the profile started, so it kept climbing through intervals where nothing waited. */
            CASE WHEN delta_samples > 0
                 THEN coalesce(backend_count, 0)
            END                                 AS backend_count,
            counter_reset
        FROM differenced
        /* The event's left edge has nothing to difference against. Dropping it is not a lost point: reporting it as a value
           would report the whole uptime as one interval. */
        WHERE collection_time > (SELECT edge_at FROM event_edge)
        ORDER BY collection_time
        """;

    /// <summary>
    /// #12233: the CTE chain of the sampler arm's trend over one event (<c>$2</c>; <c>$1</c> server, <c>$3</c>/<c>$4</c> the window), to follow
    /// <c>WITH</c>. The profile is cumulative PER SERIES (event type, event, query id) and the collector writes a series only when its tally
    /// moved, so a capture's total over the event's rows is not a cumulative series: a heavy series that sat a capture out would read as a
    /// reset. Each series' gain is its value less the one at its previous row (<c>PrevCountSql</c>), taken whole where its counter went
    /// backwards, and the capture's gain is the sum of its series' gains. The event's left edge is the window's first capture when the event
    /// has a row at or before it, else the event's first row. The rate's span is the capture's <c>sampled_ms</c> or its gap to the previous capture.
    /// </summary>
    private static string SampledEventGainsCtes() => $$"""
        {{PgWaitSamplingLookback.Ctes(server: 1, start: 3, end: 4)}},
        per_series AS (
            SELECT event_type, event, query_id, collection_time,
                   CAST(SUM(sample_count) AS bigint) AS sample_count,
                   MAX(profile_period_ms)          AS profile_period_ms,
                   MAX(backend_count)              AS backend_count,
                   /* #7876: the milliseconds the service sampler was WATCHING in this collection (V133), one value per
                      collection. NULL on the extension arm (it watches the whole interval) and on any pre-V133 row. */
                   MAX(sampled_ms)                 AS sampled_ms
            FROM pg_wait_sampling
            WHERE server_id = $1
            AND   event = $2
            AND   {{PgWaitSamplingLookback.Bind(PgWaitSamplingLookback.ScanFrom, server: 1, start: 3, end: null)}}
            AND   collection_time <= $4
            GROUP BY event_type, event, query_id, collection_time
        ),
        series AS (
            SELECT w.collection_time, w.event_type, w.event, w.query_id, w.sample_count, w.profile_period_ms, w.backend_count, w.sampled_ms,
                   {{DarlingPgWaitSamplingReader.PrevCountSql}} AS prev_count,
                   f.first_at
            FROM per_series AS w
            CROSS JOIN first_snapshot AS f
            CROSS JOIN lookback AS l
        ),
        event_edge AS (
            SELECT CASE WHEN bool_or(collection_time <= first_at) THEN max(first_at) ELSE min(collection_time) END AS edge_at
            FROM series
        ),
        captures AS (
            /* Every capture of the window, whether or not the event has a row in it: a series is written only when its tally
               moved (#12233), so a capture without the event's row is a capture where it gained nothing, and its watched
               seconds belong in a bucket's denominator. */
            SELECT collection_time,
                   MAX(profile_period_ms)          AS profile_period_ms,
                   MAX(sampled_ms)                 AS sampled_ms
            FROM pg_wait_sampling
            WHERE server_id = $1
            /* The window's start bounds the scan as a constant; first_at is never before it. */
            AND   collection_time >= $3
            AND   collection_time >= (SELECT first_at FROM first_snapshot)
            AND   collection_time <= $4
            GROUP BY collection_time
        ),
        per_snapshot AS (
            SELECT c.collection_time,
                   /* Across a reset the new value is taken WHOLE - it is everything since the reset, which is the
                      only honest reading. GREATEST(delta, 0) would report zero waits across a restart. */
                   coalesce(CAST(SUM(CASE WHEN s.prev_count IS NULL THEN 0
                                          WHEN s.sample_count < s.prev_count THEN s.sample_count
                                          ELSE s.sample_count - s.prev_count
                                     END) AS bigint), 0) AS delta_samples,
                   coalesce(bool_or(s.sample_count < s.prev_count), false) AS counter_reset,
                   coalesce(MAX(s.profile_period_ms), c.profile_period_ms) AS profile_period_ms,
                   MAX(s.backend_count)            AS backend_count,
                   coalesce(MAX(s.sampled_ms), c.sampled_ms) AS sampled_ms
            FROM captures AS c
            LEFT JOIN series AS s ON s.collection_time = c.collection_time
            GROUP BY c.collection_time, c.profile_period_ms, c.sampled_ms
        ),
        differenced AS (
            SELECT collection_time, delta_samples, counter_reset, profile_period_ms, backend_count, sampled_ms,
                   extract(epoch FROM (collection_time - LAG(collection_time) OVER (ORDER BY collection_time))) AS interval_seconds
            FROM per_snapshot
        )
        """;

    /// <summary>
    /// #8074: the engine_cumulative arm of the wait trend, over <c>pg_wait_stats</c>. One point per collection, differenced by the
    /// collector: <c>delta_wait_time_us</c> and <c>delta_waits</c> are the change since the previous collection and
    /// <c>sample_interval_seconds</c> the seconds between. A row with no measured interval (a first sighting, or the collection after a
    /// reset or gap, where the collector writes 0 for both) is the series' left edge and not a point. The counters carry no backend count
    /// and no sample period.
    /// <para>The divisor is the collection's CADENCE, the shortest interval any of its rated rows measured, with every rated row's delta
    /// credited whole. A row that returns after a skipped cycle carries the gap it spanned, and dividing by that longer gap under-reports
    /// the collection.</para>
    /// <para>$1 server_id, $2 wait_event, $3/$4 window (naive UTC). Bounded by <c>idx_pg_wait_stats_time (server_id,
    /// collection_time)</c>, so a hypertable touches only the window's chunks.</para>
    /// </summary>
    public const string WaitTrendEngineSql = """
        SELECT
            collection_time,
            CAST(SUM(delta_waits) FILTER (WHERE sample_interval_seconds > 0) AS bigint) AS delta_waits,
            CAST(SUM(delta_wait_time_us) FILTER (WHERE sample_interval_seconds > 0) / 1000.0
                 / NULLIF(MIN(sample_interval_seconds) FILTER (WHERE sample_interval_seconds > 0), 0) AS double precision) AS wait_ms_per_second
        FROM pg_wait_stats
        WHERE server_id = $1
        AND   wait_event = $2
        AND   collection_time > $3
        AND   collection_time <= $4
        AND   sample_interval_seconds > 0
        GROUP BY collection_time
        ORDER BY collection_time
        """;

    /// <summary>
    /// #8074: the engine_cumulative arm's automatic choice: the event that accrued the most wait time in the window, ranked on the
    /// collector's deltas so a restart inside the window costs nothing. <c>Activity</c>, <c>Client</c> and <c>Timeout</c> waits never reach
    /// the table. The generic <c>Extension</c> / <c>Extension</c> event does (#8916): background workers (the pg_cron launcher, the
    /// TimescaleDB scheduler) sleep in it and the counters have no backend type, so it is skipped here. A caller who names it still gets it.
    /// An event the engine reports but does not name is skipped. $1 server_id, $2/$3 window.
    /// </summary>
    public const string DominantWaitEventEngineSql = """
        SELECT wait_event
        FROM pg_wait_stats
        WHERE server_id = $1
        AND   wait_event IS NOT NULL
        AND   NOT (wait_type IS NOT DISTINCT FROM 'Extension' AND wait_event IS NOT DISTINCT FROM 'Extension')
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   sample_interval_seconds > 0
        GROUP BY wait_event
        HAVING SUM(delta_wait_time_us) > 0
        ORDER BY SUM(delta_wait_time_us) DESC, wait_event
        LIMIT 1
        """;

    /// <summary>#8074: the registry's engine kind, which picks the wait trend's arm. $1 server_id.</summary>
    public const string WaitTrendArmSql = "SELECT engine_kind FROM servers WHERE server_id = $1";

    /// <summary>
    /// #8319: <see cref="WaitTrendSql"/>'s intervals gathered into buckets of <c>$5</c> minutes, for the MCP tool and the web read.
    /// The bucket sums its samples and rates them as its summed estimated wait time over the seconds the profiler watched in it, never
    /// an average of per-interval rates, which would weight a quiet interval like a busy one. The peak is the busiest single interval.
    /// <c>backend_count</c> is the highest figure among the bucket's intervals with samples (neither the extension's running total nor the
    /// sampler's per-window count sums). A reset anywhere flags the point, and <c>counter_resets</c> counts the intervals that span one.
    /// Each point is stamped at its bucket's start, the first at the window's start.
    /// <para>$1 server_id, $2 event, $3/$4 window (naive UTC), $5 bucket width in minutes.</para>
    /// </summary>
    public static readonly string WaitTrendBucketedSql = $$"""
        WITH {{SampledEventGainsCtes()}},
        per_interval AS (
            SELECT
                collection_time,
                /* Across a reset the new value is taken WHOLE, as WaitTrendSql takes it. */
                delta_samples,
                delta_samples * coalesce(profile_period_ms, 0)::double precision AS wait_ms,
                /* The seconds the profiler WATCHED (#7876): the stored sampled_ms on the service sampler, the interval on the
                   extension arm and every pre-V133 row. NULL, not 0, where there is nothing to rate over (#3653). */
                CASE
                    WHEN coalesce(sampled_ms / 1000.0, interval_seconds) > 0
                    THEN CAST(coalesce(sampled_ms / 1000.0, interval_seconds) AS double precision)
                END AS watched_seconds,
                CASE WHEN delta_samples > 0
                     THEN coalesce(backend_count, 0)
                END                                 AS backend_count,
                counter_reset
            FROM differenced
            WHERE collection_time > (SELECT edge_at FROM event_edge)
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $3) AS bucket_start,
            CAST(SUM(delta_samples) AS bigint)      AS delta_samples,
            CAST(SUM(wait_ms) FILTER (WHERE watched_seconds IS NOT NULL) / NULLIF(SUM(watched_seconds), 0) AS double precision) AS estimated_wait_ms_per_second,
            CAST(MAX(backend_count) AS bigint)      AS backend_count,
            bool_or(counter_reset)                  AS counter_reset,
            COUNT(*) FILTER (WHERE counter_reset)   AS counter_resets,
            COUNT(*)                                AS intervals,
            CAST(MAX(wait_ms / watched_seconds) AS double precision) AS peak_estimated_wait_ms_per_second
        FROM per_interval
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// #8319: <see cref="WaitTrendEngineSql"/>'s collections gathered into buckets of <c>$5</c> minutes. The bucket sums the waits and
    /// wait time of its collections and rates the sum over their summed cadences (see WaitTrendEngineSql), so the rate is time-weighted,
    /// never an average of rates. The peak is the busiest single collection. No point spans a reset, because the collector re-baselines.
    /// <para>$1 server_id, $2 wait_event, $3/$4 window (naive UTC), $5 bucket width in minutes.</para>
    /// </summary>
    public const string WaitTrendEngineBucketedSql = $"""
        WITH per_collection AS (
            SELECT
                collection_time,
                SUM(delta_waits)                    AS delta_waits,
                SUM(delta_wait_time_us) / 1000.0    AS wait_ms,
                MIN(sample_interval_seconds)        AS cadence_seconds
            FROM pg_wait_stats
            WHERE server_id = $1
            AND   wait_event = $2
            AND   collection_time > $3
            AND   collection_time <= $4
            AND   sample_interval_seconds > 0
            GROUP BY collection_time
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            CAST(SUM(delta_waits) AS bigint)        AS delta_waits,
            CAST(SUM(wait_ms) / NULLIF(SUM(cadence_seconds), 0) AS double precision) AS estimated_wait_ms_per_second,
            COUNT(*)                                AS intervals,
            CAST(MAX(wait_ms / NULLIF(cadence_seconds, 0)) AS double precision) AS peak_estimated_wait_ms_per_second
        FROM per_collection
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// One statement over time, by <c>queryid</c>.
    /// <para>Reads the <c>delta_*</c> columns the collector computes rather than differencing the cumulative ones again, because a LAG
    /// here would span the gap in the stored data while the collector's delta spans the gap it actually observed.</para>
    /// <para>The same holds for the interval (#3540, V128): <c>sample_interval_seconds</c> is the span the delta accrued over. The collector
    /// skips idle rows at the write, so a statement that ran, went quiet for three passes and ran again stores a delta spanning four intervals,
    /// where a LAG spans one. Per snapshot the interval is <c>MAX</c> over the queryid's rows: an entry first seen in a steady pass carries 0,
    /// so MAX is 0 only when every row was unknowable (a restart or <c>pg_stat_statements_reset()</c>), and that becomes NULL through
    /// <c>NULLIF</c>. A NULL rate drops the point rather than plotting 0.00 calls/sec. A NULL interval (a pre-V128 row) falls back to LAG.
    /// No <c>ELSE 0</c>, so the first snapshot of a pre-V128 series is absent rather than a fabricated 0.0.</para>
    /// </summary>
    public static readonly string QueryDurationTrendSql = $"""
        WITH {QueryDurationSnapshotsCte()}
        SELECT
            collection_time,
            coalesce(calls, 0)::bigint                      AS calls,
            coalesce(total_exec_ms, 0)::double precision    AS total_exec_ms,
            /* Null rather than zero when the statement did not run in this interval: a mean over no calls
               is not 0 ms, it is absent, and a zero would draw a line through the floor of the chart at
               exactly the moments the query was idle. */
            CASE WHEN coalesce(calls, 0) > 0
                 THEN coalesce(total_exec_ms, 0)::double precision / calls
                 ELSE NULL
            END                                             AS mean_exec_ms,
            /* NULL, not 0, when the interval is unknowable or absent — the reader drops the point. */
            CASE WHEN interval_seconds > 0
                 THEN coalesce(calls, 0)::double precision / interval_seconds
            END                                             AS calls_per_second
        FROM per_snapshot
        WHERE collection_time > $3
        ORDER BY collection_time
        """;


    /// <summary>The statement's per-snapshot read (#3960), used only by <see cref="QueryDurationTrendSql"/>, which rates a snapshot by its own
    /// stored interval (<see cref="QueryDurationTrendBucketedSql"/> rates over the seconds the collector's runs covered, #7566). A METHOD, not a
    /// field: it is a bare SELECT fragment with no WITH, and <see cref="DarlingPgReadSqlParsesLiveTests"/> parse-checks every string FIELD
    /// that contains SELECT.</summary>
    private static string QueryDurationSnapshotsCte() => """
        per_snapshot AS (
            SELECT
                collection_time,
                SUM(delta_calls)                AS calls,
                SUM(delta_total_exec_time_ms)   AS total_exec_ms,
                CASE WHEN MAX(sample_interval_seconds) IS NULL
                     THEN extract(epoch FROM (collection_time - LAG(collection_time) OVER (ORDER BY collection_time)))
                     ELSE NULLIF(MAX(sample_interval_seconds), 0)
                END                             AS interval_seconds
            FROM pg_statement_stats
            WHERE server_id = $1
            AND   queryid = $2
            /* A pre-V128 snapshot takes its interval from the row before it, so the snapshot stamped on $3 is read as that predecessor only:
               the read below drops it, and every row it returns was collected in ($3, $4]. */
            AND   collection_time >= $3
            AND   collection_time <= $4
            GROUP BY collection_time
        )
        """;

    /// <summary>
    /// One statement over time, BUCKETED (#3960, #7566). A bucket's call rate is the statement's summed calls over the seconds the
    /// collector's RUNS covered in that bucket, so a run in which the statement had no row counts as zero calls over its real seconds.
    /// Dividing by the seconds of only the runs where it had a row (the collector skips idle rows at the write) read a bursty statement
    /// far too high: 29 calls every 5 minutes charted near 0.48 per second instead of 0.097.
    /// <para>The axis is the collector's SUCCESS runs in <c>collect.collection_log</c> (the shape
    /// <c>DurationTrendRouting.ProcedureCollectionsCte</c> uses, #5449). A run is logged after it finishes and its rows are stamped at its
    /// start, so a snapshot belongs to the nearest run logged at or after it, within ten minutes. A run that owns a snapshot is a point at
    /// the snapshot's stamp. A run that owns none is an idle point with zero calls at the log time less its <c>duration_ms</c>. A point's
    /// seconds are the gap to the previous run point, or unrated when the gap passes
    /// <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> (an outage is a gap, never zero calls) or when every stored row has
    /// interval 0 (a restart). A snapshot no run claims (a store without the log) is its own point: its stored interval, else the gap to
    /// the previous such snapshot. A window with no snapshot returns nothing.</para>
    /// <para>The mean is the bucket's summed time over its summed calls (NULL where nothing ran), and the peak is the costliest single
    /// run's mean. The first and last runs that ran the statement keep their own means for the tool's window ends. Each point is stamped
    /// at its bucket's start, the first at the window's start. $1 server_id, $2 queryid, $3/$4 window (naive UTC), $5 bucket width in minutes.</para>
    /// </summary>
    public static readonly string QueryDurationTrendBucketedSql = $"""
        WITH statement_snapshots AS (
            SELECT
                collection_time,
                SUM(delta_calls)                AS calls,
                SUM(delta_total_exec_time_ms)   AS total_exec_ms,
                MAX(sample_interval_seconds)    AS stored_interval
            FROM pg_statement_stats
            WHERE server_id = $1
            AND   queryid = $2
            /* The snapshot stamped on $3 is read so the run that stored it owns it, and so a snapshot no run claims has its
               predecessor: its point sits on $3 and the read below drops it, as it drops every point outside ($3, $4]. */
            AND   collection_time >= $3
            AND   collection_time <= $4
            GROUP BY collection_time
        ),
        runs AS (
            SELECT collection_time AS logged_at, COALESCE(duration_ms, 0)::bigint AS duration_ms
            FROM {PgSchemaGenerator.CollectSchema}.collection_log
            WHERE server_id = $1
            AND   collector_name = 'pg_statement_stats'
            AND   status = 'SUCCESS'
            AND   collection_time >= $3 - INTERVAL '{CollectorDeltaCalculator.DefaultMaxGapSeconds} seconds'
            AND   collection_time <= $4 + INTERVAL '{CollectorDeltaCalculator.DefaultMaxGapSeconds} seconds'
        ),
        events AS (
            SELECT collection_time AS event_time, 0 AS is_run, calls, total_exec_ms, stored_interval,
                   CAST(NULL AS timestamp) AS logged_at
            FROM statement_snapshots
            UNION ALL
            SELECT logged_at, 1, NULL, NULL, NULL, logged_at
            FROM runs
        ),
        claimed AS (
            SELECT event_time, is_run, calls, total_exec_ms, stored_interval,
                   MIN(logged_at) OVER (ORDER BY event_time DESC, is_run DESC) AS next_run
            FROM events
        ),
        owned AS (
            SELECT next_run AS run_logged_at, MIN(event_time) AS snapshot_time,
                   SUM(calls) AS calls, SUM(total_exec_ms) AS total_exec_ms, MAX(stored_interval) AS stored_interval
            FROM claimed
            WHERE is_run = 0
            AND   next_run IS NOT NULL
            AND   next_run - event_time <= INTERVAL '600 seconds'
            GROUP BY next_run
        ),
        run_points AS (
            SELECT
                COALESCE(o.snapshot_time, r.logged_at - r.duration_ms * INTERVAL '1 millisecond') AS point_time,
                COALESCE(o.calls, 0)          AS calls,
                COALESCE(o.total_exec_ms, 0)  AS total_exec_ms,
                o.stored_interval             AS stored_interval,
                o.snapshot_time IS NOT NULL   AS has_rows
            FROM runs AS r
            LEFT JOIN owned AS o ON o.run_logged_at = r.logged_at
        ),
        run_gaps AS (
            SELECT point_time, calls, total_exec_ms, stored_interval, has_rows,
                   extract(epoch FROM (date_trunc('second', point_time) - date_trunc('second', LAG(point_time) OVER (ORDER BY point_time)))) AS gap_seconds
            FROM run_points
        ),
        loose AS (
            SELECT event_time AS point_time, calls, total_exec_ms, stored_interval,
                   extract(epoch FROM (event_time - LAG(event_time) OVER (ORDER BY event_time))) AS gap_seconds
            FROM claimed
            WHERE is_run = 0
            AND   (next_run IS NULL OR next_run - event_time > INTERVAL '600 seconds')
        ),
        rated AS (
            SELECT
                point_time,
                calls,
                total_exec_ms,
                CASE WHEN has_rows AND stored_interval = 0 THEN NULL
                     WHEN gap_seconds IS NOT NULL THEN CASE WHEN gap_seconds <= {CollectorDeltaCalculator.DefaultMaxGapSeconds} THEN gap_seconds END
                     ELSE NULLIF(stored_interval, 0)
                END AS interval_seconds
            FROM run_gaps
            UNION ALL
            SELECT
                point_time,
                calls,
                total_exec_ms,
                CASE WHEN stored_interval IS NULL THEN gap_seconds ELSE NULLIF(stored_interval, 0) END
            FROM loose
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', point_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            SUM(coalesce(calls, 0))::bigint                                      AS calls,
            SUM(coalesce(total_exec_ms, 0))::double precision                    AS total_exec_ms,
            CASE WHEN SUM(calls) > 0 THEN SUM(total_exec_ms) / SUM(calls) END    AS mean_exec_ms,
            CASE WHEN SUM(interval_seconds) > 0
                 THEN SUM(coalesce(calls, 0))::double precision / SUM(interval_seconds)
            END                                                                  AS calls_per_second,
            MAX(CASE WHEN calls > 0 THEN total_exec_ms / calls END)              AS peak_mean_exec_ms,
            (array_agg(total_exec_ms / NULLIF(calls, 0) ORDER BY point_time)
                FILTER (WHERE calls > 0))[1]                                     AS first_mean_exec_ms,
            (array_agg(total_exec_ms / NULLIF(calls, 0) ORDER BY point_time DESC)
                FILTER (WHERE calls > 0))[1]                                     AS last_mean_exec_ms,
            COUNT(*) FILTER (WHERE calls > 0)                                    AS intervals_with_calls,
            COUNT(*)                                                             AS intervals
        FROM rated
        WHERE interval_seconds > 0
        AND   point_time > $3
        AND   point_time <= $4
        AND   EXISTS (SELECT 1 FROM statement_snapshots WHERE collection_time > $3)
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// The wait event with the most samples in the window, so a caller that has not chosen one gets the event that dominates the server.
    /// Null when nothing was sampled.
    /// <para>Ranked on the sum of the per-interval DIFFERENCES, not the newest cumulative value, which would return the event accumulating
    /// longest since startup. A restart zeroes the counters, so the differences use the reset rule of <see cref="WaitTrendSql"/> (#7205),
    /// where a MAX minus MIN would span the restart.</para>
    /// <para><c>event_type = 'CPU'</c> is excluded from the CHOICE only: it means the backend was NOT waiting and dominates any healthy
    /// profile (on the rig <c>Running</c> grew by 1,534 samples against 194 for the next event). It stays askable by name.</para>
    /// <para>The generic <c>Extension</c> / <c>Extension</c> event is skipped too (#8916): background workers (the pg_cron launcher, the
    /// TimescaleDB scheduler) sleep in it around the clock. Rows stored before the sampler arm dropped background workers keep the old
    /// shape and the extension arm has no backend type. Still askable by name.</para>
    /// </summary>
    public const string DominantWaitEventSql = $$"""
        WITH {{DarlingPgWaitSamplingReader.FirstSnapshotCte}},
        {{PgWaitSamplingLookback.Cte}},
        per_series AS (
            SELECT event_type, event, query_id, collection_time, CAST(SUM(sample_count) AS bigint) AS sample_count
            FROM pg_wait_sampling
            WHERE server_id = $1
            AND   event IS NOT NULL
            AND   coalesce(event_type, '') <> 'CPU'
            AND   NOT (event_type IS NOT DISTINCT FROM 'Extension' AND event IS NOT DISTINCT FROM 'Extension')
            AND   {{PgWaitSamplingLookback.ScanFrom}}
            AND   collection_time <= $3
            GROUP BY event_type, event, query_id, collection_time
        ),
        series AS (
            SELECT w.collection_time, w.event, w.sample_count,
                   {{DarlingPgWaitSamplingReader.PrevCountSql}} AS prev_count,
                   f.first_at
            FROM per_series AS w
            CROSS JOIN first_snapshot AS f
            CROSS JOIN lookback AS l
        ),
        event_edge AS (
            SELECT event,
                   CASE WHEN bool_or(collection_time <= first_at) THEN max(first_at) ELSE min(collection_time) END AS edge_at
            FROM series
            GROUP BY event
        ),
        differenced AS (
            SELECT s.event,
                   CASE
                       WHEN s.prev_count IS NULL THEN 0
                       WHEN s.sample_count < s.prev_count THEN s.sample_count
                       ELSE s.sample_count - s.prev_count
                   END AS delta_samples
            FROM series AS s
            JOIN event_edge AS e ON e.event = s.event
            WHERE s.collection_time > e.edge_at
        )
        SELECT event
        FROM differenced
        GROUP BY event
        /* #7409: an event whose samples did not move in the window is not the one that dominates it. Without this the
           tie of an all-zero window fell to the name, and the trend drew a caption about an event with 0 samples. */
        HAVING SUM(delta_samples) > 0
        /* Summed per-series gains, with WaitTrendSql's reset rule (#7205): the counters restart at zero when
           the target restarts, and across the restart the new value is taken whole. MAX - MIN across a window
           holding a restart is the pre-restart lifetime total, which ranks whichever event ran longest before
           it. An event's left edge adds nothing, as in the trend: the window's first capture when the event has a row at or
           before it, else the event's first row, so a series first seen as that row reads from its next row here, where
           get_pg_wait_sampling counts it from 0. The HAVING above drops an event whose sum is 0 (#7409), so a window with a
           single snapshot, like one where nothing moved, chooses nothing and the tool says so in words that cover both. */
        ORDER BY SUM(delta_samples) DESC, event
        LIMIT 1
        """;

    /// <summary>
    /// The statement that spent the most execution time in the window. Same purpose as
    /// <see cref="DominantWaitEventSql"/>: a caller with no queryid gets the one worth looking at.
    /// </summary>
    public const string TopQueryIdSql =
        "SELECT queryid\n"
        + "FROM pg_statement_stats\n"
        + "WHERE server_id = $1\n"
        + "AND   collection_time > $2\n"
        + "AND   collection_time <= $3\n"
        /* #7567: never one of the service's own statements (PgOwnStatement.Marker): on a quiet server the wait sampler's
           pg_sleep is the heaviest statement, and a chart of the service's own sampler is nobody's question. */
        + "AND   " + PerformanceMonitor.Collectors.PgOwnStatement.NotOwnOnStats + "\n"
        + "GROUP BY queryid\n"
        + "HAVING SUM(delta_total_exec_time_ms) > 0\n"
        + "ORDER BY SUM(delta_total_exec_time_ms) DESC\n"
        + "LIMIT 1";

    public static async Task<string?> GetDominantWaitEventAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(DominantWaitEventSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value as string;
    }

    public static async Task<long?> GetTopQueryIdAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TopQueryIdSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is long id ? id : null;
    }

    public static async Task<List<PgWaitTrendPoint>> GetWaitTrendAsync(
        NpgsqlDataSource postgres, int serverId, string waitEvent, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var points = new List<PgWaitTrendPoint>();
        await using var command = postgres.CreateCommand(WaitTrendSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(waitEvent);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then converts these naive columns at the store session's
           TimeZone, which silently empties the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgWaitTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? (double?)null : reader.GetDouble(2),
                reader.IsDBNull(3) ? (int?)null : (int)reader.GetInt64(3),
                !reader.IsDBNull(4) && reader.GetBoolean(4)));
        }

        return points;
    }

    /// <summary>
    /// #8074: which arm this server's wait trend is read from: <see cref="PgWaitTrendArm.EngineCumulative"/> when the registry says the
    /// target is Aurora PostgreSQL, otherwise <see cref="PgWaitTrendArm.Sampled"/>, including for a server the registry does not hold.
    /// </summary>
    public static async Task<PgWaitTrendArm> GetWaitTrendArmAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(WaitTrendArmSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        var kind = await command.ExecuteScalarAsync(cancellationToken) as string;
        return MonitoredEngineKind.IsAurora(kind) ? PgWaitTrendArm.EngineCumulative : PgWaitTrendArm.Sampled;
    }

    /// <summary>The dominant wait event on <paramref name="arm"/>: the sampler's most-sampled waiting event, or the engine
    /// counters' event with the most wait time (<see cref="DominantWaitEventEngineSql"/>).</summary>
    public static async Task<string?> GetDominantWaitEventAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, PgWaitTrendArm arm,
        CancellationToken cancellationToken = default)
    {
        if (arm != PgWaitTrendArm.EngineCumulative)
        {
            return await GetDominantWaitEventAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
        }

        await using var command = postgres.CreateCommand(DominantWaitEventEngineSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>The wait trend on <paramref name="arm"/>: the sampler's differenced profile, or the engine counters' per-collection
    /// deltas (<see cref="WaitTrendEngineSql"/>), in the one point shape.</summary>
    public static async Task<List<PgWaitTrendPoint>> GetWaitTrendAsync(
        NpgsqlDataSource postgres, int serverId, string waitEvent, DateTime startUtc, DateTime endUtc, PgWaitTrendArm arm,
        CancellationToken cancellationToken = default)
    {
        if (arm != PgWaitTrendArm.EngineCumulative)
        {
            return await GetWaitTrendAsync(postgres, serverId, waitEvent, startUtc, endUtc, cancellationToken);
        }

        var points = new List<PgWaitTrendPoint>();
        await using var command = postgres.CreateCommand(WaitTrendEngineSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(waitEvent);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgWaitTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? (double?)null : reader.GetDouble(2),
                /* The native counters carry no backend count, and the collector re-baselines at a reset, so no point spans one. */
                BackendCount: null,
                CounterReset: false));
        }

        return points;
    }

    /// <summary>
    /// #8319: the wait trend on <paramref name="arm"/> in buckets of <paramref name="bucketMinutes"/>: <see cref="WaitTrendBucketedSql"/>
    /// over the sampler, <see cref="WaitTrendEngineBucketedSql"/> over the engine counters, in the one point shape.
    /// </summary>
    public static async Task<List<PgWaitTrendPoint>> GetWaitTrendBucketsAsync(
        NpgsqlDataSource postgres, int serverId, string waitEvent, DateTime startUtc, DateTime endUtc, int bucketMinutes, PgWaitTrendArm arm,
        CancellationToken cancellationToken = default)
    {
        var engineCounters = arm == PgWaitTrendArm.EngineCumulative;
        var points = new List<PgWaitTrendPoint>();
        await using var command = postgres.CreateCommand(engineCounters ? WaitTrendEngineBucketedSql : WaitTrendBucketedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(waitEvent);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline (see GetWaitTrendAsync). */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(engineCounters
                ? new PgWaitTrendPoint(
                    reader.GetDateTime(0),
                    reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                    /* Null-preserving (#3653): a NULL rate had nothing to rate over, which is not a measured 0. */
                    reader.IsDBNull(2) ? (double?)null : reader.GetDouble(2),
                    /* The native counters carry no backend count, and the collector re-baselines at a reset, so no point spans one. */
                    BackendCount: null,
                    CounterReset: false,
                    PeakEstimatedWaitMsPerSecond: reader.IsDBNull(4) ? (double?)null : reader.GetDouble(4),
                    Intervals: reader.GetInt64(3),
                    CounterResets: 0)
                : new PgWaitTrendPoint(
                    reader.GetDateTime(0),
                    reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                    reader.IsDBNull(2) ? (double?)null : reader.GetDouble(2),
                    reader.IsDBNull(3) ? (int?)null : (int)reader.GetInt64(3),
                    !reader.IsDBNull(4) && reader.GetBoolean(4),
                    PeakEstimatedWaitMsPerSecond: reader.IsDBNull(7) ? (double?)null : reader.GetDouble(7),
                    Intervals: reader.GetInt64(6),
                    CounterResets: reader.GetInt64(5)));
        }

        return points;
    }

    /// <summary>Runs <see cref="QueryDurationTrendBucketedSql"/> (#3960): one point per bucket holding a rated
    /// snapshot, <c>MeanExecMs</c> 0 where nothing ran (the tool publishes null there, as it always did).</summary>
    public static async Task<List<PgQueryDurationTrendPoint>> GetQueryDurationBucketsAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var points = new List<PgQueryDurationTrendPoint>();
        await using var command = postgres.CreateCommand(QueryDurationTrendBucketedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgQueryDurationTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDouble(5),
                reader.IsDBNull(6) ? null : reader.GetDouble(6),
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                reader.GetInt64(8),
                reader.GetInt64(9)));
        }

        return points;
    }

    /// <summary>
    /// #12276: one wait class in one bucket of <see cref="GetWaitLoadBucketsAsync"/>. <c>Events</c> is the waits that completed (engine
    /// counters) or the samples gained (sampler). <c>WaitMsPerSecond</c> is the class's wait time over the seconds the bucket's collections
    /// covered, so the classes of one bucket share a denominator. <c>Peak</c> is the busiest single collection.
    /// </summary>
    public sealed record PgWaitLoadClass(string WaitClass, long Events, double? WaitMsPerSecond, double? PeakWaitMsPerSecond);

    /// <summary>
    /// #12276: one bucket of the server-wide wait load. A bucket whose collections gained nothing in any class has an empty
    /// <c>Classes</c> list, never a missing point. <c>CounterResets</c> counts the collections that spanned a profile reset (always 0
    /// on the engine counters).
    /// </summary>
    public sealed record PgWaitLoadBucket(
        DateTime BucketStartUtc, long Intervals, double? WatchedSeconds, long CounterResets, double? TotalWaitMsPerSecond, List<PgWaitLoadClass> Classes);

    /// <summary>
    /// #12276: server-wide wait load by wait class on the engine counters (Aurora's <c>pg_wait_stats</c>), in buckets of <c>$4</c> minutes
    /// aligned on <see cref="TrendBucketSql.OriginSql"/>, so any other trend read with the same width and window shares its edges. A
    /// bucket sums the collector's per-collection deltas over its collections' cadences summed, the rule
    /// <see cref="WaitTrendEngineBucketedSql"/> uses. The generic <c>Extension</c> / <c>Extension</c> event is left out (#8916). A class
    /// with no wait time in a bucket is not listed.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 bucket width in minutes. One row per (bucket, class), and one row with a NULL class for
    /// a bucket where nothing waited.</para>
    /// </summary>
    public const string WaitLoadEngineSql = $"""
        WITH per_collection AS (
            SELECT collection_time, MIN(sample_interval_seconds) AS cadence_seconds
            FROM pg_wait_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   sample_interval_seconds > 0
            GROUP BY collection_time
        ),
        bucketed AS (
            SELECT GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
                   CAST(SUM(cadence_seconds) AS double precision) AS watched_seconds,
                   COUNT(*)                                       AS intervals
            FROM per_collection
            GROUP BY 1
        ),
        class_collection AS (
            SELECT w.collection_time, w.wait_type AS wait_class,
                   SUM(w.delta_waits)                 AS waits,
                   SUM(w.delta_wait_time_us) / 1000.0 AS wait_ms
            FROM pg_wait_stats AS w
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   w.sample_interval_seconds > 0
            AND   w.wait_type IS NOT NULL
            AND   NOT (w.wait_type IS NOT DISTINCT FROM 'Extension' AND w.wait_event IS NOT DISTINCT FROM 'Extension')
            GROUP BY w.collection_time, w.wait_type
        ),
        by_class AS (
            SELECT GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', c.collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
                   c.wait_class,
                   CAST(SUM(c.waits) AS bigint) AS events,
                   SUM(c.wait_ms)               AS wait_ms,
                   CAST(MAX(c.wait_ms / NULLIF(p.cadence_seconds, 0)) AS double precision) AS peak_wait_ms_per_second
            FROM class_collection AS c
            JOIN per_collection AS p ON p.collection_time = c.collection_time
            GROUP BY 1, 2
            HAVING SUM(c.wait_ms) > 0
        )
        SELECT b.bucket_start, b.intervals, b.watched_seconds, CAST(0 AS bigint) AS counter_resets,
               c.wait_class, c.events,
               CAST(c.wait_ms / NULLIF(b.watched_seconds, 0) AS double precision) AS wait_ms_per_second,
               c.peak_wait_ms_per_second,
               /* The classes' load added up over the bucket's one denominator: 0 for a bucket where nothing waited, NULL only where nothing was watched. */
               CAST(coalesce(SUM(c.wait_ms) OVER (PARTITION BY b.bucket_start), 0) / NULLIF(b.watched_seconds, 0) AS double precision) AS total_wait_ms_per_second
        FROM bucketed AS b
        LEFT JOIN by_class AS c ON c.bucket_start = b.bucket_start
        ORDER BY b.bucket_start, c.wait_class
        """;

    /// <summary>
    /// #12276: server-wide wait load by wait class on the sampler (<c>pg_wait_sampling</c>), the same shape as
    /// <see cref="WaitLoadEngineSql"/>. Each series is differenced by <c>DarlingPgWaitSamplingReader.PrevCountSql</c>, so a counter that
    /// goes backwards is taken WHOLE and flags the capture. A class's gain at a capture is its series' gains times each series' profile
    /// period. A bucket's denominator is the seconds the profiler watched in its captures (<c>sampled_ms</c>, else the gap to the previous
    /// capture) over every capture whether or not a class moved. Points are the captures after the window's first. <c>CPU</c> and the
    /// generic <c>Extension</c> / <c>Extension</c> event are left out, as <see cref="DominantWaitEventSql"/> leaves them out.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 bucket width in minutes.</para>
    /// </summary>
    public static readonly string WaitLoadSampledSql = $$"""
        WITH {{PgWaitSamplingLookback.Ctes(server: 1, start: 2, end: 3)}},
        per_series AS (
            SELECT event_type, event, query_id, collection_time,
                   CAST(SUM(sample_count) AS bigint) AS sample_count,
                   MAX(profile_period_ms)            AS profile_period_ms
            FROM pg_wait_sampling
            WHERE server_id = $1
            AND   event_type IS NOT NULL
            AND   event_type <> 'CPU'
            AND   NOT (event_type IS NOT DISTINCT FROM 'Extension' AND event IS NOT DISTINCT FROM 'Extension')
            AND   {{PgWaitSamplingLookback.ScanFrom}}
            AND   collection_time <= $3
            GROUP BY event_type, event, query_id, collection_time
        ),
        series AS (
            SELECT w.collection_time, w.event_type, w.sample_count, w.profile_period_ms,
                   {{DarlingPgWaitSamplingReader.PrevCountSql}} AS prev_count,
                   f.first_at
            FROM per_series AS w
            CROSS JOIN first_snapshot AS f
            CROSS JOIN lookback AS l
        ),
        gains AS (
            SELECT collection_time, event_type,
                   /* The new value is taken WHOLE across a reset, as WaitTrendSql takes it. */
                   CASE WHEN prev_count IS NULL THEN 0
                        WHEN sample_count < prev_count THEN sample_count
                        ELSE sample_count - prev_count
                   END AS delta_samples,
                   coalesce(sample_count < prev_count, false) AS is_reset,
                   profile_period_ms
            FROM series
            WHERE collection_time > first_at
        ),
        class_capture AS (
            SELECT collection_time, event_type AS wait_class,
                   CAST(SUM(delta_samples) AS bigint) AS samples,
                   CAST(SUM(delta_samples * coalesce(profile_period_ms, 0)::double precision) AS double precision) AS wait_ms
            FROM gains
            GROUP BY collection_time, event_type
        ),
        captures AS (
            SELECT collection_time, MAX(sampled_ms) AS sampled_ms
            FROM pg_wait_sampling
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time >= (SELECT first_at FROM first_snapshot)
            AND   collection_time <= $3
            GROUP BY collection_time
        ),
        per_capture AS (
            SELECT d.collection_time,
                   CASE WHEN coalesce(d.sampled_ms / 1000.0, d.interval_seconds) > 0
                        THEN CAST(coalesce(d.sampled_ms / 1000.0, d.interval_seconds) AS double precision)
                   END AS watched_seconds,
                   coalesce(r.is_reset, false) AS is_reset
            FROM (
                SELECT collection_time, sampled_ms,
                       extract(epoch FROM (collection_time - LAG(collection_time) OVER (ORDER BY collection_time))) AS interval_seconds
                FROM captures
            ) AS d
            LEFT JOIN (SELECT collection_time, bool_or(is_reset) AS is_reset FROM gains GROUP BY collection_time) AS r
                   ON r.collection_time = d.collection_time
            WHERE d.collection_time > (SELECT first_at FROM first_snapshot)
        ),
        bucketed AS (
            SELECT GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                   CAST(SUM(watched_seconds) AS double precision) AS watched_seconds,
                   COUNT(*)                                       AS intervals,
                   COUNT(*) FILTER (WHERE is_reset)               AS counter_resets
            FROM per_capture
            GROUP BY 1
        ),
        by_class AS (
            SELECT GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', c.collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                   c.wait_class,
                   CAST(SUM(c.samples) AS bigint) AS events,
                   SUM(c.wait_ms)                 AS wait_ms,
                   CAST(MAX(c.wait_ms / NULLIF(p.watched_seconds, 0)) AS double precision) AS peak_wait_ms_per_second
            FROM class_capture AS c
            JOIN per_capture AS p ON p.collection_time = c.collection_time
            GROUP BY 1, 2
            HAVING SUM(c.samples) > 0
        )
        SELECT b.bucket_start, b.intervals, b.watched_seconds, b.counter_resets,
               c.wait_class, c.events,
               CAST(c.wait_ms / NULLIF(b.watched_seconds, 0) AS double precision) AS wait_ms_per_second,
               c.peak_wait_ms_per_second,
               /* The classes' load added up over the bucket's one denominator: 0 for a bucket where nothing waited, NULL only where nothing was watched. */
               CAST(coalesce(SUM(c.wait_ms) OVER (PARTITION BY b.bucket_start), 0) / NULLIF(b.watched_seconds, 0) AS double precision) AS total_wait_ms_per_second
        FROM bucketed AS b
        LEFT JOIN by_class AS c ON c.bucket_start = b.bucket_start
        ORDER BY b.bucket_start, c.wait_class
        """;

    /// <summary>
    /// #12276: the server's wait load by wait class in buckets of <paramref name="bucketMinutes"/>, from <see cref="WaitLoadEngineSql"/>
    /// on the engine counters or <see cref="WaitLoadSampledSql"/> on the sampler. One <see cref="PgWaitLoadBucket"/> per bucket with a
    /// measured interval.
    /// </summary>
    public static async Task<List<PgWaitLoadBucket>> GetWaitLoadBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, PgWaitTrendArm arm,
        CancellationToken cancellationToken = default)
    {
        var buckets = new List<PgWaitLoadBucket>();
        await using var command = postgres.CreateCommand(arm == PgWaitTrendArm.EngineCumulative ? WaitLoadEngineSql : WaitLoadSampledSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline (see GetWaitTrendAsync). */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var bucketStart = reader.GetDateTime(0);
            if (buckets.Count == 0 || buckets[^1].BucketStartUtc != bucketStart)
            {
                buckets.Add(new PgWaitLoadBucket(
                    bucketStart,
                    reader.GetInt64(1),
                    reader.IsDBNull(2) ? (double?)null : reader.GetDouble(2),
                    reader.GetInt64(3),
                    reader.IsDBNull(8) ? (double?)null : reader.GetDouble(8),
                    new List<PgWaitLoadClass>()));
            }

            if (!reader.IsDBNull(4))
            {
                buckets[^1].Classes.Add(new PgWaitLoadClass(
                    reader.GetString(4),
                    reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                    reader.IsDBNull(6) ? (double?)null : reader.GetDouble(6),
                    reader.IsDBNull(7) ? (double?)null : reader.GetDouble(7)));
            }
        }

        return buckets;
    }

    /// <summary>
    /// #12273: one bucket of a statement's resource series. <c>TempBlksRead</c>, <c>TempBlksWritten</c> and <c>WalBytes</c> are the
    /// bucket's differenced increments. <c>WalBytes</c> is null, not a measured zero, when no row of the bucket carries a WAL counter.
    /// <c>IntervalSeconds</c> is the seconds the differenced intervals cover. <c>CounterResets</c> is how many (series, snapshot) steps were
    /// a reset: a credited sample with an earlier row, or a measured sample whose counter went backwards.
    /// </summary>
    public sealed record PgQueryResourceBucket(
        DateTime BucketStartUtc,
        long Rows,
        long TempBlksRead,
        long TempBlksWritten,
        long? WalBytes,
        double IntervalSeconds,
        long CounterResets);

    /// <summary>
    /// #12273: one statement's rows, temp block and WAL increments over time, bucketed. Each series (database, user, toplevel) uses the
    /// increment rule of the top queries read (#7909, the <c>differenced</c> CTE in <c>DarlingPgStatementReader.PgTopQueriesSql</c>), so the
    /// two reads agree for one id and window: a sample with <c>delta_calls = calls</c> is credited its cumulative figure, a sample with
    /// <c>delta_calls = 0</c> contributes 0, and any other is <c>GREATEST(x - LAG(x), 0)</c> against its series' previous stored row,
    /// looked up to <see cref="DarlingPgStatementReader.SeedLookbackSql"/> before the window. A counter reset is counted for a credited sample
    /// that has an earlier row, and for a measured sample whose counter went backwards (clamped to 0). WAL stays NULL for a bucket where the
    /// store holds none. Rows are the stored <c>delta_rows</c> of every in-window sample. The sampler's own <c>pg_sleep</c> is out (#12088).
    /// Series that share a snapshot time share its interval, so the interval is the snapshot's MAX, not a sum, and it leaves out a step that
    /// contributed nothing measured, so a rate over it is not too quiet.
    /// $1 server_id, $2 queryid, $3/$4 window (naive UTC), $5 the bucket width in minutes.
    /// </summary>
    public static readonly string QueryResourceBucketedSql = $"""
        WITH series AS (
            SELECT
                p.collection_time,
                p.calls,
                p.delta_calls,
                p.delta_rows,
                p.temp_blks_read,
                p.temp_blks_written,
                p.wal_bytes,
                LAG(p.collection_time)    OVER w AS prev_time,
                LAG(p.temp_blks_read)     OVER w AS prev_temp_read,
                LAG(p.temp_blks_written)  OVER w AS prev_temp_written,
                LAG(p.wal_bytes)          OVER w AS prev_wal
            FROM pg_statement_stats AS p
            WHERE p.server_id = $1
            AND   p.queryid = $2
            AND   p.collection_time >= CAST($3 AS timestamp) - {DarlingPgStatementReader.SeedLookbackSql}
            AND   p.collection_time <= $4
            AND   {PerformanceMonitor.Collectors.PgWaitSamplingCollector.NotSamplerSleepOnStats("p")}
            WINDOW w AS (PARTITION BY p.database_id, p.user_id, p.toplevel ORDER BY p.collection_time)
        ),
        classified AS (
            SELECT
                *,
                /* #7909, #12273: the classification PgTopQueriesSql makes. A NULL delta_calls is neither, and takes the difference. */
                coalesce(delta_calls = calls, false)                                   AS is_credit,
                NOT coalesce(delta_calls = calls, false) AND coalesce(delta_calls = 0, false) AS is_unmeasured
            FROM series
            WHERE collection_time > $3
        ),
        stepped AS (
            SELECT
                collection_time,
                delta_rows,
                wal_bytes,
                extract(epoch FROM (collection_time - prev_time)) AS interval_seconds,
                is_unmeasured,
                /* A credited sample with an earlier row in its series is a dated reset. A measured sample whose counter went backwards is a reset the difference clamps. */
                (is_credit AND prev_time IS NOT NULL)
                    OR (NOT is_credit AND NOT is_unmeasured
                        AND (coalesce(temp_blks_read < prev_temp_read, false)
                          OR coalesce(temp_blks_written < prev_temp_written, false)
                          OR coalesce(wal_bytes < prev_wal, false)))                    AS is_reset,
                NOT is_credit AND NOT is_unmeasured
                    AND (coalesce(temp_blks_read < prev_temp_read, false)
                      OR coalesce(temp_blks_written < prev_temp_written, false)
                      OR coalesce(wal_bytes < prev_wal, false))                         AS is_clamped,
                CASE WHEN is_credit THEN temp_blks_read    WHEN is_unmeasured THEN 0 ELSE GREATEST(temp_blks_read    - prev_temp_read,    0) END AS d_temp_read,
                CASE WHEN is_credit THEN temp_blks_written WHEN is_unmeasured THEN 0 ELSE GREATEST(temp_blks_written - prev_temp_written, 0) END AS d_temp_written,
                CASE WHEN is_credit THEN wal_bytes         WHEN is_unmeasured THEN 0 ELSE GREATEST(wal_bytes         - prev_wal,           0) END AS d_wal
            FROM classified
        ),
        per_snapshot AS (
            SELECT
                collection_time,
                SUM(coalesce(delta_rows, 0))                                              AS delta_rows,
                SUM(coalesce(d_temp_read, 0))                                             AS temp_read,
                SUM(coalesce(d_temp_written, 0))                                          AS temp_written,
                CASE WHEN COUNT(wal_bytes) = 0 THEN NULL ELSE SUM(coalesce(d_wal, 0)) END AS wal,
                MAX(interval_seconds) FILTER (WHERE NOT is_unmeasured AND NOT is_clamped) AS interval_seconds,
                COUNT(*) FILTER (WHERE is_reset)                                          AS resets
            FROM stepped
            GROUP BY collection_time
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            CAST(SUM(delta_rows) AS bigint)                  AS delta_rows,
            CAST(SUM(temp_read) AS bigint)                   AS temp_blks_read,
            CAST(SUM(temp_written) AS bigint)                AS temp_blks_written,
            CAST(SUM(wal) AS bigint)                         AS wal_bytes,
            CAST(SUM(interval_seconds) AS double precision)  AS interval_seconds,
            CAST(SUM(resets) AS bigint)                      AS counter_resets
        FROM per_snapshot
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="QueryResourceBucketedSql"/> (#12273): one point per bucket holding a differenced snapshot of the statement.</summary>
    public static async Task<List<PgQueryResourceBucket>> GetQueryResourceBucketsAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var points = new List<PgQueryResourceBucket>();
        await using var command = postgres.CreateCommand(QueryResourceBucketedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline (see GetQueryDurationBucketsAsync). */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgQueryResourceBucket(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6)));
        }

        return points;
    }

    public static async Task<List<PgQueryDurationTrendPoint>> GetQueryDurationTrendAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var points = new List<PgQueryDurationTrendPoint>();
        await using var command = postgres.CreateCommand(QueryDurationTrendSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A NULL rate is an unknowable interval (#3540, V128) — every row of the snapshot stored 0, a
               restart or a stats reset — or a pre-V128 first snapshot with nothing to LAG against. The
               point is dropped: its calls and time are the calculator's fabricated zeros, and a point that
               says "0 calls, 0 ms" at the moment of a restart is the lie this column exists to stop. */
            if (reader.IsDBNull(4))
            {
                continue;
            }

            points.Add(new PgQueryDurationTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.GetDouble(4)));
        }

        return points;
    }

    /// <param name="IntervalSeconds">The interval this point covers. Collection cadence is not uniform (75 seconds instead of 60 is
    /// ordinary on a busy sweep), so the rates beside it need it.</param>
    /// <param name="AvgReadMs">Null when nothing was read, and nulled again by the tool when <c>track_io_timing</c> is off, where the
    /// underlying time is 0 and the quotient would claim sub-microsecond I/O.</param>
    /// <param name="WriteCountersTracked">False on Amazon Aurora, where backends do not write data files and the whole write side is
    /// unmeasured, whether the engine reports NULL or 0 (#8092: gated on the registry's engine kind as well as the column). The zeros
    /// beside it then mean unmeasured, not idle.</param>
    /// <param name="BytesMeasured">PostgreSQL 18's measured byte totals are present. <paramref name="BytesEstimable"/> is the pre-18
    /// alternative, <c>op_bytes</c> times the operation count. Exactly one is true on any server, and they differ: 18 moves several blocks
    /// per operation, so the older estimate undercounts there.</param>
    /// <param name="CounterResets">How many of the point's intervals spanned a reset (#3897), summed into the tool's <c>counter_reset_count</c>.</param>
    /// <param name="Intervals">How many differenced intervals the point summarizes (#3897).</param>
    /// <param name="PeakReadsPerSecond">The point's busiest single interval's read rate (#3897).</param>
    /// <param name="PeakReadMs">The point's worst single interval's average read latency (#3897); like
    /// <paramref name="AvgReadMs"/>, nulled by the tool when the server does not time I/O.</param>
    /// <remarks>A <c>sealed record</c>, not a <c>readonly record struct</c>, on the size rule <see cref="DarlingPgIoReader.PgIoRow"/>
    /// follows: a struct this wide is copied whole by every LINQ pass over a thousand-point series. A point is a BUCKET of intervals
    /// (#3897): counts are sums, rates and ratios are recomputed from them, and <see cref="IntervalSeconds"/> is the seconds covered.</remarks>
    public sealed record PgIoTrendPoint(
        DateTime CollectionTimeUtc,
        double IntervalSeconds,
        long Reads,
        double ReadTimeMs,
        long Writes,
        double WriteTimeMs,
        long Extends,
        long Hits,
        long Evictions,
        decimal ReadBytes,
        decimal WriteBytes,
        double? ReadsPerSecond,
        double? WritesPerSecond,
        double? ExtendsPerSecond,
        double? HitsPerSecond,
        double? ReadBytesPerSecond,
        double? WriteBytesPerSecond,
        double? AvgReadMs,
        double? AvgWriteMs,
        double? CacheHitPct,
        bool WriteCountersTracked,
        bool BytesMeasured,
        bool BytesEstimable,
        bool CounterReset,
        long CounterResets = 0,
        long Intervals = 1,
        double? PeakReadsPerSecond = null,
        double? PeakReadMs = null);

    /// <param name="RollbackPct">Null rather than zero for an interval with no completed transactions, since a zero would draw a
    /// healthy-looking floor at exactly the intervals the database was idle.</param>
    /// <param name="CacheHitPct">The hit ratio for THIS interval. <c>pg_stat_database</c>'s counters are cumulative since the last reset,
    /// so the raw ratio is a lifetime average that hides a recent cliff.</param>
    /// <param name="Deadlocks">A COUNT for the interval, not a rate: deadlocks are discrete events, and per-second would render every
    /// real one as a number with four leading zeros.</param>
    /// <param name="CounterResets">How many of the point's intervals spanned a reset (#3897).</param>
    /// <param name="Intervals">How many differenced intervals the point summarizes (#3897).</param>
    /// <param name="IntervalsWithTempFiles">How many of them spilled at least one temp file (#3897).</param>
    /// <param name="PeakTempBytesPerSecond">The point's biggest single-interval spill rate (#3897).</param>
    /// <param name="WorstCacheHitPct">The point's worst single interval's hit ratio (#3897), the cliff the bucket's pooled ratio would soften.</param>
    /// <param name="WorstCacheHitAt">When that worst interval was, the earliest on a tie (#3897).</param>
    /// <param name="SessionTimeMs">Session, active and idle-in-transaction time the point's intervals added, in milliseconds (#12053).
    /// Null, never zero, when no interval carried it: rows stored before V367 and every row of a server below PostgreSQL 14.</param>
    /// <param name="IdleInTransactionPct">The point's idle-in-transaction time over its session time, a ratio of sums. Null when either
    /// is unmeasured or the session time is zero.</param>
    /// <param name="Sessions">Sessions started, and how many ended abandoned, by a fatal error or killed, over the point's intervals
    /// (#12053), null on the same rule.</param>
    /// <remarks>A <c>sealed record</c> for the same reason as <see cref="PgIoTrendPoint"/>. A point is a BUCKET of intervals (#3897).</remarks>
    public sealed record PgDatabaseTrendPoint(
        DateTime CollectionTimeUtc,
        long XactCommit,
        long XactRollback,
        double? RollbackPct,
        double? TransactionsPerSecond,
        long BlksRead,
        long BlksHit,
        double? CacheHitPct,
        long TempFiles,
        long TempBytes,
        double? TempBytesPerSecond,
        long Deadlocks,
        bool CounterReset,
        long CounterResets = 0,
        long Intervals = 1,
        long IntervalsWithTempFiles = 0,
        double? PeakTempBytesPerSecond = null,
        double? WorstCacheHitPct = null,
        DateTime? WorstCacheHitAt = null,
        double? SessionTimeMs = null,
        double? ActiveTimeMs = null,
        double? IdleInTransactionTimeMs = null,
        double? IdleInTransactionPct = null,
        long? Sessions = null,
        long? SessionsAbandoned = null,
        long? SessionsFatal = null,
        long? SessionsKilled = null);

    /// <summary>
    /// Whether <c>stats_reset</c> shows a reset since the previous row of <c>WINDOW series</c>, never NULL. Two stamps compare with each other.
    /// After a NULL stamp only one later than the previous sample counts, because the column can also have just begun to be stored.
    /// </summary>
    private const string StatsResetHereSql =
        "coalesce(CASE WHEN LAG(stats_reset) OVER series IS NOT NULL THEN stats_reset <> LAG(stats_reset) OVER series "
        + "ELSE stats_reset > LAG(collection_time) OVER series END, false)";

    /// <summary>
    /// One (backend_type, context) pair from <c>pg_io_stats</c> over time, summed across object types.
    /// <para>The subject is a PAIR because a hit ratio summed across contexts means nothing: <c>bulkread</c> is a sequential scan using a
    /// small ring buffer so it cannot evict the pool, so averaging its misses with the normal context understates both, and the two have
    /// opposite remedies. Object type IS summed over: WAL rows carry no <c>hits</c>, so folding them in adds write volume without
    /// distorting the ratio.</para>
    /// <para>Differenced with <c>LAG</c> because the collector writes no <c>delta_*</c> columns for this table
    /// (<c>pg_io_stats</c> and <c>pg_database_stats</c> store the cumulative counters only). Where it does, as <c>pg_statement_stats</c>,
    /// those are used, because the collector's delta spans the interval it OBSERVED while LAG spans the gap in the STORED data.</para>
    /// <para>A counter going backwards or a moved <c>stats_reset</c> is a RESET, and the interval takes the new value WHOLE.
    /// <c>GREATEST(delta, 0)</c>, which the single-window read uses because it wants one total, would report a QUIET interval across a
    /// <c>pg_stat_reset_shared('io')</c> or a restart, when the server was not idle. Neither signal sees every reset: the stamp
    /// (<see cref="StatsResetHereSql"/>) catches a counter that climbed back past its old value inside one interval, and the rewind
    /// catches a crash restart, where <c>stats_reset</c> can stay NULL.</para>
    /// <para>A combination first SEEN mid-window contributes zero to the interval it appears in, not its cumulative value (a series
    /// arriving with 5,000,000 reads added 100, not 5,000,100).</para>
    /// <para>Bucketed (#3897): the final SELECT gathers the per-snapshot <c>per_interval</c> rows into buckets of <c>$6</c> minutes. A week
    /// of one pair was 9,984 rows and 3.2 MB of MCP payload.</para>
    /// <para>$1 server_id, $2 backend_type, $3 context, $4/$5 window (naive UTC), $6 bucket width in minutes.</para>
    /// </summary>
    public const string IoTrendSql = $"""
        WITH bounded AS (
            SELECT
                collection_time,
                object_type,
                stats_reset,
                op_bytes,
                reads,
                read_time_ms,
                writes,
                write_time_ms,
                extends,
                hits,
                evictions,
                read_bytes,
                write_bytes
            FROM pg_io_stats
            WHERE server_id = $1
            AND   backend_type = $2
            AND   context = $3
            AND   collection_time >= $4
            AND   collection_time <= $5
        ),
        sampled AS (
            SELECT
                collection_time,
                op_bytes,
                reads,
                read_time_ms,
                writes,
                write_time_ms,
                extends,
                hits,
                evictions,
                read_bytes,
                write_bytes,
                reads         - LAG(reads)         OVER series AS raw_reads,
                read_time_ms  - LAG(read_time_ms)  OVER series AS raw_read_time_ms,
                writes        - LAG(writes)        OVER series AS raw_writes,
                write_time_ms - LAG(write_time_ms) OVER series AS raw_write_time_ms,
                extends       - LAG(extends)       OVER series AS raw_extends,
                hits          - LAG(hits)          OVER series AS raw_hits,
                evictions     - LAG(evictions)     OVER series AS raw_evictions,
                read_bytes    - LAG(read_bytes)    OVER series AS raw_read_bytes,
                write_bytes   - LAG(write_bytes)   OVER series AS raw_write_bytes,
                /* Whether this combination tracks writes AT ALL, as opposed to having written nothing.
                   Aurora reports NULL or 0 here across the board, so the C# gate on the registry's engine
                   kind settles it there; a self-managed target reports numbers. */
                (writes IS NOT NULL)     AS writes_tracked,
                /* read_bytes is the probe for all three byte columns: a WAL row legitimately reports no
                   extend_bytes, so extend_bytes IS NOT NULL would answer "not measured" for a row that
                   simply does not extend. */
                (read_bytes IS NOT NULL) AS bytes_measured,
                (op_bytes IS NOT NULL)   AS bytes_estimable,
                {StatsResetHereSql} AS reset_here
            FROM bounded
            WINDOW series AS (
                PARTITION BY object_type
                ORDER BY collection_time
            )
        ),
        differenced AS (
            SELECT
                collection_time,
                /* The reset rule, per counter: after a reset, or below its predecessor, a value is everything
                   SINCE the reset, so it is taken whole. Clamping to zero here would report an idle interval across a
                   restart. A NULL LAG - the first sample of a series - yields NULL and is coalesced to 0
                   below, which is right: its cumulative value is history, not this interval's work. */
                CASE WHEN reset_here OR raw_reads         < 0 THEN reads         ELSE raw_reads         END AS d_reads,
                CASE WHEN reset_here OR raw_read_time_ms  < 0 THEN read_time_ms  ELSE raw_read_time_ms  END AS d_read_time_ms,
                CASE WHEN reset_here OR raw_writes        < 0 THEN writes        ELSE raw_writes        END AS d_writes,
                CASE WHEN reset_here OR raw_write_time_ms < 0 THEN write_time_ms ELSE raw_write_time_ms END AS d_write_time_ms,
                CASE WHEN reset_here OR raw_extends       < 0 THEN extends       ELSE raw_extends       END AS d_extends,
                CASE WHEN reset_here OR raw_hits          < 0 THEN hits          ELSE raw_hits          END AS d_hits,
                CASE WHEN reset_here OR raw_evictions     < 0 THEN evictions     ELSE raw_evictions     END AS d_evictions,
                /* One byte answer per row, measured where the server measures it and derived from the block
                   size where it does not. Never both and never silently swapped - bytes_measured says which,
                   and on 18 the derivation would UNDERCOUNT because a vectored read covers several blocks. */
                CASE
                    WHEN read_bytes IS NOT NULL
                    THEN CASE WHEN reset_here OR raw_read_bytes < 0 THEN read_bytes ELSE raw_read_bytes END
                    WHEN op_bytes IS NOT NULL
                    THEN (CASE WHEN reset_here OR raw_reads < 0 THEN reads ELSE raw_reads END)::numeric * op_bytes
                    ELSE NULL
                END AS d_read_bytes,
                CASE
                    WHEN write_bytes IS NOT NULL
                    THEN CASE WHEN reset_here OR raw_write_bytes < 0 THEN write_bytes ELSE raw_write_bytes END
                    WHEN op_bytes IS NOT NULL
                    THEN (CASE WHEN reset_here OR raw_writes < 0 THEN writes ELSE raw_writes END)::numeric * op_bytes
                    ELSE NULL
                END AS d_write_bytes,
                writes_tracked,
                bytes_measured,
                bytes_estimable,
                /* LEAST ignores NULLs, so an Aurora target's absent write side does not mask a rewind on the
                   read side, and the first sample of a series - every raw NULL - yields NULL rather than
                   false, which the coalesce below turns into "no reset seen". */
                (reset_here
                 OR LEAST(raw_reads, raw_read_time_ms, raw_writes, raw_write_time_ms,
                          raw_extends, raw_hits, raw_evictions, raw_read_bytes, raw_write_bytes) < 0) AS counter_reset
            FROM sampled
        ),
        /* #5425: one row per collection time (every object_type summed), with the interval to the previous
           collection time taken by a LAG over THESE rows. It used to come from a separate "spans" CTE over the
           DISTINCT collection times of the bounded rows, joined back on collection_time; with a stale or
           missing row estimate for pg_io_stats the planner put that join as a nested loop, re-running the
           whole windowed "sampled" pass once per snapshot - 7.7 s over 24 hours and past the 30 s read
           deadline over 72 (get_pg_io_trend failing "Exception while reading from stream"). With no join
           there is no join order to get wrong. The set of times is the same one - one row per distinct
           collection_time in bounded - so the interval is what the join produced: the interval comes from the
           collection times of the series being followed, not from a LAG inside each object_type's own window.
           Object types do not all appear in every snapshot, so a per-partition interval would differ between
           rows of one snapshot and there would be no single honest denominator for the rates below. */
        snapshot_sums AS (
            SELECT
                d.collection_time,
                CAST(coalesce(SUM(d.d_reads), 0) AS bigint)     AS reads,
                coalesce(SUM(d.d_read_time_ms), 0)              AS read_time_ms,
                CAST(coalesce(SUM(d.d_writes), 0) AS bigint)    AS writes,
                coalesce(SUM(d.d_write_time_ms), 0)             AS write_time_ms,
                CAST(coalesce(SUM(d.d_extends), 0) AS bigint)   AS extends,
                CAST(coalesce(SUM(d.d_hits), 0) AS bigint)      AS hits,
                CAST(coalesce(SUM(d.d_evictions), 0) AS bigint) AS evictions,
                coalesce(SUM(d.d_read_bytes), 0)                AS read_bytes,
                coalesce(SUM(d.d_write_bytes), 0)               AS write_bytes,
                bool_or(d.writes_tracked)                       AS write_counters_tracked,
                bool_or(d.bytes_measured)                       AS bytes_measured,
                bool_or(d.bytes_estimable)                      AS bytes_estimable,
                coalesce(bool_or(d.counter_reset), false)       AS counter_reset
            FROM differenced AS d
            GROUP BY d.collection_time
        ),
        per_snapshot AS (
            SELECT *
            FROM (
                SELECT
                    snapshot_sums.*,
                    CAST(extract(epoch FROM (collection_time - LAG(collection_time) OVER (ORDER BY collection_time)))
                         AS double precision) AS interval_seconds
                FROM snapshot_sums
            ) AS spanned
            /* The first snapshot in the window has nothing to difference against. Dropping it is not a lost
               point: it is the interval's left edge, and reporting it would report the whole uptime as one
               interval. No HAVING beside it - an interval with no I/O is a real reading in a trend, unlike
               in the single-window read, where an all-zero combination is only noise in a ranked grid. */
            WHERE interval_seconds IS NOT NULL
        ),
        per_interval AS (
        SELECT
            collection_time,
            interval_seconds,
            reads,
            read_time_ms,
            writes,
            write_time_ms,
            extends,
            hits,
            evictions,
            read_bytes,
            write_bytes,
            /* Per SECOND, because collection intervals are not uniform - measured on the rig at 60 s and
               75 s within one hour - and a per-interval total renders a slow sweep as a spike in the data
               rather than in the server.

               The arms end at END, not ELSE 0 (#3653; #3540 rule 1, readers NULL-not-0 on unknowable). An
               interval that is not positive has no rate, and a 0 there would be a MEASURED idle second - the
               reading rule 1 forbids for "unknowable". Today the arm cannot run: spans derives
               interval_seconds from the DISTINCT collection times of the series, so it is NULL on the
               window's first snapshot - which per_snapshot's WHERE drops - and strictly positive on every
               other, and the same holds for WaitTrendSql's GROUPED times (DatabaseTrendSql's single series
               states its one caveat). So this is the honest spelling of an arm the guard already keeps
               dead, not a change in what any point reports; the day a guard moves, the point carries NULL
               rather than 0 - the readers below keep the rate fields nullable and read DBNull as null, so
               the C# side does not coerce back to the 0 the SQL stopped fabricating, and get_pg_io_trend
               publishes null the way it already does for an untracked write side. */
            CASE WHEN interval_seconds > 0 THEN reads::double precision / interval_seconds END       AS reads_per_second,
            CASE WHEN interval_seconds > 0 THEN writes::double precision / interval_seconds END      AS writes_per_second,
            CASE WHEN interval_seconds > 0 THEN extends::double precision / interval_seconds END     AS extends_per_second,
            CASE WHEN interval_seconds > 0 THEN hits::double precision / interval_seconds END        AS hits_per_second,
            CASE WHEN interval_seconds > 0 THEN read_bytes::double precision / interval_seconds END  AS read_bytes_per_second,
            CASE WHEN interval_seconds > 0 THEN write_bytes::double precision / interval_seconds END AS write_bytes_per_second,
            CASE WHEN reads  > 0 THEN read_time_ms / reads   ELSE NULL END AS avg_read_ms,
            CASE WHEN writes > 0 THEN write_time_ms / writes ELSE NULL END AS avg_write_ms,
            /* Scoped to this (backend_type, context) pair, which is the only scope where it means anything.
               Null, not zero, when nothing was accessed at all. */
            CASE WHEN hits + reads > 0
                 THEN hits::double precision / (hits + reads) * 100
                 ELSE NULL
            END AS cache_hit_pct,
            write_counters_tracked,
            bytes_measured,
            bytes_estimable,
            counter_reset
        FROM per_snapshot
        )
        /* #3897: the intervals above, gathered into buckets of $6 minutes. Every count is summed; every rate is
           the bucket's summed count over the seconds its intervals covered (interval_seconds, now that sum) and
           every ratio the ratio of the bucket's sums - never an average of the per-interval figures, which would
           weight a nearly idle interval the same as a busy one. The peaks keep the worst single interval, so a
           one-minute burst survives an hour-wide bucket. counter_resets and intervals carry what the tool's
           window figures were counted from, so those figures are the same with or without buckets. Each point is
           stamped at its bucket's start, the first at the window's start. */
        SELECT
            GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $4) AS bucket_start,
            SUM(interval_seconds) AS interval_seconds,
            CAST(SUM(reads) AS bigint) AS reads,
            SUM(read_time_ms) AS read_time_ms,
            CAST(SUM(writes) AS bigint) AS writes,
            SUM(write_time_ms) AS write_time_ms,
            CAST(SUM(extends) AS bigint) AS extends,
            CAST(SUM(hits) AS bigint) AS hits,
            CAST(SUM(evictions) AS bigint) AS evictions,
            SUM(read_bytes) AS read_bytes,
            SUM(write_bytes) AS write_bytes,
            CASE WHEN SUM(interval_seconds) > 0 THEN SUM(reads)::double precision / SUM(interval_seconds) END AS reads_per_second,
            CASE WHEN SUM(interval_seconds) > 0 THEN SUM(writes)::double precision / SUM(interval_seconds) END AS writes_per_second,
            CASE WHEN SUM(interval_seconds) > 0 THEN SUM(extends)::double precision / SUM(interval_seconds) END AS extends_per_second,
            CASE WHEN SUM(interval_seconds) > 0 THEN SUM(hits)::double precision / SUM(interval_seconds) END AS hits_per_second,
            CASE WHEN SUM(interval_seconds) > 0 THEN SUM(read_bytes)::double precision / SUM(interval_seconds) END AS read_bytes_per_second,
            CASE WHEN SUM(interval_seconds) > 0 THEN SUM(write_bytes)::double precision / SUM(interval_seconds) END AS write_bytes_per_second,
            CASE WHEN SUM(reads) > 0 THEN SUM(read_time_ms) / SUM(reads) ELSE NULL END AS avg_read_ms,
            CASE WHEN SUM(writes) > 0 THEN SUM(write_time_ms) / SUM(writes) ELSE NULL END AS avg_write_ms,
            CASE WHEN SUM(hits) + SUM(reads) > 0
                 THEN SUM(hits)::double precision / (SUM(hits) + SUM(reads)) * 100
                 ELSE NULL
            END AS cache_hit_pct,
            bool_or(write_counters_tracked) AS write_counters_tracked,
            bool_or(bytes_measured) AS bytes_measured,
            bool_or(bytes_estimable) AS bytes_estimable,
            bool_or(counter_reset) AS counter_reset,
            COUNT(*) FILTER (WHERE counter_reset) AS counter_resets,
            COUNT(*) AS intervals,
            MAX(reads_per_second) AS peak_reads_per_second,
            MAX(avg_read_ms) AS peak_read_ms
        FROM per_interval
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// One database's <c>pg_stat_database</c> counters over time: temp-file spills, cache hit ratio, deadlocks and the rollback share,
    /// interval by interval.
    /// <para>A counter that fell means the database's counters restarted, so the interval takes every new value whole. A moved
    /// <c>stats_reset</c> alone only sets <c>counter_reset</c>: <c>pg_stat_reset_single_table_counters()</c> moves the database's stamp and
    /// leaves these counters running, so taking them whole would report the database's lifetime as one interval (#12707). One series, so the
    /// WHERE pins one database and no partition is needed.</para>
    /// <para><c>database_name IS NOT DISTINCT FROM $2</c>, not <c>=</c>: PostgreSQL emits one row with a NULL <c>datname</c> for
    /// shared-relation activity, and an equality test would make it the one series this read could never follow.</para>
    /// <para>Bucketed (#3897): the final SELECT gathers the per-snapshot <c>per_interval</c> rows into buckets of <c>$5</c> minutes.</para>
    /// <para>$1 server_id, $2 database_name (NULL = shared relations), $3/$4 window (naive UTC), $5 bucket width in minutes.</para>
    /// </summary>
    public const string DatabaseTrendSql = $"""
        WITH grouped AS (
            /* #12053: the session counters (V367) are filled on one capture in fifteen minutes and NULL on the rest, and a row
           stored before V367 has none. They are differenced between FILLED rows only, in this one pass - no second scan joined
           back on collection_time, because with a stale row estimate the planner makes that join a nested loop and re-runs the
           whole windowed pass once per snapshot (#5425, the 30 s read deadline). tup_returned is NULL on exactly the unfilled
           rows and on no filled one. fill_group counts the filled rows seen so far, so each filled row starts a group and the
           unfilled rows after it share it; first_value over a group is therefore the filled row's own value, and the LAG of that
           over the series on a filled row is the previous filled row's value. The step is stamped at the later filled row. */
            SELECT
                collection_time,
                xact_commit,
                xact_rollback,
                blks_read,
                blks_hit,
                temp_files,
                temp_bytes,
                deadlocks,
                stats_reset,
                tup_returned,
                session_time,
                active_time,
                idle_in_transaction_time,
                sessions,
                sessions_abandoned,
                sessions_fatal,
                sessions_killed,
                COUNT(tup_returned) OVER (ORDER BY collection_time) AS fill_group
            FROM pg_database_stats
            WHERE server_id = $1
            AND   database_name IS NOT DISTINCT FROM $2
            AND   collection_time >= $3
            AND   collection_time <= $4
        ),
        carried AS (
            SELECT
                grouped.*,
                first_value(session_time)             OVER filled AS filled_session_time,
                first_value(active_time)              OVER filled AS filled_active_time,
                first_value(idle_in_transaction_time) OVER filled AS filled_idle_in_transaction_time,
                first_value(sessions)                 OVER filled AS filled_sessions,
                first_value(sessions_abandoned)       OVER filled AS filled_sessions_abandoned,
                first_value(sessions_fatal)           OVER filled AS filled_sessions_fatal,
                first_value(sessions_killed)          OVER filled AS filled_sessions_killed
            FROM grouped
            WINDOW filled AS (
                PARTITION BY fill_group
                ORDER BY collection_time
            )
        ),
        sampled AS (
            SELECT
                collection_time,
                CAST(extract(epoch FROM (collection_time - LAG(collection_time) OVER series))
                     AS double precision) AS interval_seconds,
                xact_commit,
                xact_rollback,
                blks_read,
                blks_hit,
                temp_files,
                temp_bytes,
                deadlocks,
                xact_commit   - LAG(xact_commit)   OVER series AS raw_xact_commit,
                xact_rollback - LAG(xact_rollback) OVER series AS raw_xact_rollback,
                blks_read     - LAG(blks_read)     OVER series AS raw_blks_read,
                blks_hit      - LAG(blks_hit)      OVER series AS raw_blks_hit,
                temp_files    - LAG(temp_files)    OVER series AS raw_temp_files,
                temp_bytes    - LAG(temp_bytes)    OVER series AS raw_temp_bytes,
                deadlocks     - LAG(deadlocks)     OVER series AS raw_deadlocks,
                {StatsResetHereSql} AS stamp_moved,
                /* The rows after one filled row up to and including the next: a session step spans all of them. */
                fill_group - CASE WHEN tup_returned IS NULL THEN 0 ELSE 1 END AS session_segment,
                session_time,
                active_time,
                idle_in_transaction_time,
                sessions,
                sessions_abandoned,
                sessions_fatal,
                sessions_killed,
                CASE WHEN tup_returned IS NOT NULL THEN session_time       - LAG(filled_session_time)       OVER series END AS raw_session_time,
                CASE WHEN tup_returned IS NOT NULL THEN active_time        - LAG(filled_active_time)        OVER series END AS raw_active_time,
                CASE WHEN tup_returned IS NOT NULL THEN idle_in_transaction_time - LAG(filled_idle_in_transaction_time) OVER series END AS raw_idle_in_transaction_time,
                CASE WHEN tup_returned IS NOT NULL THEN sessions           - LAG(filled_sessions)           OVER series END AS raw_sessions,
                CASE WHEN tup_returned IS NOT NULL THEN sessions_abandoned - LAG(filled_sessions_abandoned) OVER series END AS raw_sessions_abandoned,
                CASE WHEN tup_returned IS NOT NULL THEN sessions_fatal     - LAG(filled_sessions_fatal)     OVER series END AS raw_sessions_fatal,
                CASE WHEN tup_returned IS NOT NULL THEN sessions_killed    - LAG(filled_sessions_killed)    OVER series END AS raw_sessions_killed
            FROM carried
            WINDOW series AS (
                ORDER BY collection_time
            )
        ),
        differenced AS (
            SELECT
                collection_time,
                interval_seconds,
                CASE WHEN rewound THEN xact_commit   ELSE raw_xact_commit   END AS d_xact_commit,
                CASE WHEN rewound THEN xact_rollback ELSE raw_xact_rollback END AS d_xact_rollback,
                CASE WHEN rewound THEN blks_read     ELSE raw_blks_read     END AS d_blks_read,
                CASE WHEN rewound THEN blks_hit      ELSE raw_blks_hit      END AS d_blks_hit,
                CASE WHEN rewound THEN temp_files    ELSE raw_temp_files    END AS d_temp_files,
                CASE WHEN rewound THEN temp_bytes    ELSE raw_temp_bytes    END AS d_temp_bytes,
                CASE WHEN rewound THEN deadlocks     ELSE raw_deadlocks     END AS d_deadlocks,
                /* #12053: the same take-it-whole rule per column as the base counters, with a restart on any row since the last
                   filled one. A NULL raw (a server below 14, an unfilled row, a series' first filled row) stays NULL, so a
                   reset invents no value. They are kept OUT of the LEAST below, so a column that never existed cannot flag one. */
                CASE WHEN raw_session_time IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_session_time       < 0) THEN session_time       ELSE raw_session_time       END AS d_session_time,
                CASE WHEN raw_active_time IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_active_time        < 0) THEN active_time        ELSE raw_active_time        END AS d_active_time,
                CASE WHEN raw_idle_in_transaction_time IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_idle_in_transaction_time < 0) THEN idle_in_transaction_time ELSE raw_idle_in_transaction_time END AS d_idle_in_transaction_time,
                CASE WHEN raw_sessions IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_sessions           < 0) THEN sessions           ELSE raw_sessions           END AS d_sessions,
                CASE WHEN raw_sessions_abandoned IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_sessions_abandoned < 0) THEN sessions_abandoned ELSE raw_sessions_abandoned END AS d_sessions_abandoned,
                CASE WHEN raw_sessions_fatal IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_sessions_fatal     < 0) THEN sessions_fatal     ELSE raw_sessions_fatal     END AS d_sessions_fatal,
                CASE WHEN raw_sessions_killed IS NOT NULL AND (bool_or(rewound) OVER segment OR raw_sessions_killed    < 0) THEN sessions_killed    ELSE raw_sessions_killed    END AS d_sessions_killed,
                (stamp_moved OR rewound) AS counter_reset
            FROM sampled
            CROSS JOIN LATERAL (
                SELECT coalesce(LEAST(raw_xact_commit, raw_xact_rollback, raw_blks_read, raw_blks_hit,
                                      raw_temp_files, raw_temp_bytes, raw_deadlocks) < 0, false) AS rewound
            ) AS step
            WHERE interval_seconds IS NOT NULL
            WINDOW segment AS (PARTITION BY session_segment)
        ),
        per_interval AS (
        SELECT
            collection_time,
            interval_seconds,
            coalesce(d_xact_commit, 0)   AS xact_commit,
            coalesce(d_xact_rollback, 0) AS xact_rollback,
            /* Null, not zero, for an interval with no completed transactions - a ratio over nothing is
               absent, and a zero would read as a perfectly healthy minute. */
            CASE WHEN coalesce(d_xact_commit, 0) + coalesce(d_xact_rollback, 0) > 0
                 THEN coalesce(d_xact_rollback, 0)::double precision
                      / (coalesce(d_xact_commit, 0) + coalesce(d_xact_rollback, 0)) * 100
                 ELSE NULL
            END                          AS rollback_pct,
            /* END, not ELSE 0, on both rate arms (#3653; the reasoning is on IoTrendSql's). One series, one LAG:
               interval_seconds is NULL on the first row, which differenced's WHERE drops, and positive on every
               other row the collector writes (one row per database per collection; only a duplicated
               collection time could derive a 0, and that row would now carry NULL rates rather than a
               measured 0). The NULL arm is unreachable today and is the honest spelling. */
            CASE WHEN interval_seconds > 0
                 THEN (coalesce(d_xact_commit, 0) + coalesce(d_xact_rollback, 0))::double precision / interval_seconds
            END                          AS transactions_per_second,
            coalesce(d_blks_read, 0)     AS blks_read,
            coalesce(d_blks_hit, 0)      AS blks_hit,
            /* The interval's OWN hit ratio, which is the point of differencing at all: computed from the
               cumulative counters this is a lifetime average that barely moves, so a database that fell off
               a cliff an hour ago still reports 99%. */
            CASE WHEN coalesce(d_blks_hit, 0) + coalesce(d_blks_read, 0) > 0
                 THEN coalesce(d_blks_hit, 0)::double precision
                      / (coalesce(d_blks_hit, 0) + coalesce(d_blks_read, 0)) * 100
                 ELSE NULL
            END                          AS cache_hit_pct,
            coalesce(d_temp_files, 0)    AS temp_files,
            coalesce(d_temp_bytes, 0)    AS temp_bytes,
            CASE WHEN interval_seconds > 0
                 THEN coalesce(d_temp_bytes, 0)::double precision / interval_seconds
            END                          AS temp_bytes_per_second,
            /* A count, not a rate. Deadlocks are discrete server-recorded events at a few per hour on a bad
               day, and per-second would render every real one as four leading zeros. */
            coalesce(d_deadlocks, 0)     AS deadlocks,
            /* #12053: no coalesce - an interval no sample measured stays NULL, and the bucket's SUM is NULL only when
               none of its intervals measured the column. */
            d_session_time,
            d_active_time,
            d_idle_in_transaction_time,
            d_sessions,
            d_sessions_abandoned,
            d_sessions_fatal,
            d_sessions_killed,
            coalesce(counter_reset, false) AS counter_reset
        FROM differenced
        )
        /* #3897: the intervals above, gathered into buckets of $5 minutes. Counts (commits, rollbacks, block
           accesses, temp files and bytes, deadlocks) are summed; the rates are the bucket's summed counts over the
           seconds its intervals covered and the ratios the ratio of the bucket's sums - never an average of
           per-interval ratios, which would let an interval with two block accesses weigh as much as one with two
           million. worst_cache_hit_pct keeps the bucket's worst single interval (and worst_cache_hit_at when it
           was, the earliest on a tie) and peak_temp_bytes_per_second its biggest spill rate, so the cliff this read
           exists to show survives the bucket. counter_resets, intervals and intervals_with_temp_files carry what
           the tool's window figures were counted from, so those figures are the same with or without buckets.
           Each point is stamped at its bucket's start, the first at the window's start. */
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            CAST(SUM(xact_commit) AS bigint)   AS xact_commit,
            CAST(SUM(xact_rollback) AS bigint) AS xact_rollback,
            CASE WHEN SUM(xact_commit) + SUM(xact_rollback) > 0
                 THEN SUM(xact_rollback)::double precision / (SUM(xact_commit) + SUM(xact_rollback)) * 100
                 ELSE NULL
            END                                AS rollback_pct,
            CASE WHEN SUM(interval_seconds) > 0
                 THEN (SUM(xact_commit) + SUM(xact_rollback))::double precision / SUM(interval_seconds)
            END                                AS transactions_per_second,
            CAST(SUM(blks_read) AS bigint)     AS blks_read,
            CAST(SUM(blks_hit) AS bigint)      AS blks_hit,
            CASE WHEN SUM(blks_hit) + SUM(blks_read) > 0
                 THEN SUM(blks_hit)::double precision / (SUM(blks_hit) + SUM(blks_read)) * 100
                 ELSE NULL
            END                                AS cache_hit_pct,
            CAST(SUM(temp_files) AS bigint)    AS temp_files,
            CAST(SUM(temp_bytes) AS bigint)    AS temp_bytes,
            CASE WHEN SUM(interval_seconds) > 0
                 THEN SUM(temp_bytes)::double precision / SUM(interval_seconds)
            END                                AS temp_bytes_per_second,
            CAST(SUM(deadlocks) AS bigint)     AS deadlocks,
            bool_or(counter_reset)             AS counter_reset,
            COUNT(*) FILTER (WHERE counter_reset)  AS counter_resets,
            COUNT(*)                               AS intervals,
            COUNT(*) FILTER (WHERE temp_files > 0) AS intervals_with_temp_files,
            MAX(temp_bytes_per_second)             AS peak_temp_bytes_per_second,
            MIN(cache_hit_pct)                     AS worst_cache_hit_pct,
            (array_agg(collection_time ORDER BY cache_hit_pct, collection_time)
                FILTER (WHERE cache_hit_pct IS NOT NULL))[1] AS worst_cache_hit_at,
            /* #12053: session time (milliseconds) and connection drops, summed over the bucket's measured intervals.
               NULL, never zero, when no interval of the bucket carried the column. The idle-in-transaction share is
               the bucket's idle time over its session time, a ratio of sums like the others, and NULL when either is. */
            CAST(SUM(d_session_time) AS double precision)             AS session_time_ms,
            CAST(SUM(d_active_time) AS double precision)              AS active_time_ms,
            CAST(SUM(d_idle_in_transaction_time) AS double precision) AS idle_in_transaction_time_ms,
            CASE WHEN SUM(d_session_time) > 0
                 THEN SUM(d_idle_in_transaction_time)::double precision / SUM(d_session_time) * 100
            END                                                       AS idle_in_transaction_pct,
            CAST(SUM(d_sessions) AS bigint)                           AS sessions,
            CAST(SUM(d_sessions_abandoned) AS bigint)                 AS sessions_abandoned,
            CAST(SUM(d_sessions_fatal) AS bigint)                     AS sessions_fatal,
            CAST(SUM(d_sessions_killed) AS bigint)                    AS sessions_killed
        FROM per_interval
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// #12276: the server's transactions and temp bytes per second, bucketed. Every database's counters are differenced on their own
    /// series first, then summed per snapshot, so a database that appears or resets inside the window cannot make the total go
    /// backwards. The shared-relations row (NULL name) is a series like any other. The reset rule is
    /// <see cref="DatabaseTrendSql"/>'s, over the same counters, so the two reads agree on an interval. The first row of each series has no interval, so a
    /// database created inside the window enters the total at its second sample. A snapshot's interval is the SHORTEST any database
    /// reports, the collection cycle, so a database that was away for a while cannot stretch the rate.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 bucket width in minutes. Buckets are cut by the same
    /// <see cref="TrendBucketSql.OriginSql"/> and window start as <see cref="DatabaseTrendSql"/>, so two reads share edges.</para>
    /// </summary>
    public static readonly string ServerTrendSql = $"""
        WITH sampled AS (
            SELECT
                collection_time,
                CAST(extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS double precision) AS interval_seconds,
                xact_commit,
                xact_rollback,
                temp_bytes,
                xact_commit   - LAG(xact_commit)   OVER series AS raw_xact_commit,
                xact_rollback - LAG(xact_rollback) OVER series AS raw_xact_rollback,
                temp_bytes    - LAG(temp_bytes)    OVER series AS raw_temp_bytes,
                blks_read     - LAG(blks_read)     OVER series AS raw_blks_read,
                blks_hit      - LAG(blks_hit)      OVER series AS raw_blks_hit,
                temp_files    - LAG(temp_files)    OVER series AS raw_temp_files,
                deadlocks     - LAG(deadlocks)     OVER series AS raw_deadlocks,
                {StatsResetHereSql} AS stamp_moved
            FROM pg_database_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (PARTITION BY database_name ORDER BY collection_time)
        ),
        per_snapshot AS (
            SELECT
                collection_time,
                MIN(interval_seconds) AS interval_seconds,
                SUM(CASE WHEN rewound THEN xact_commit   ELSE raw_xact_commit   END) AS xact_commit,
                SUM(CASE WHEN rewound THEN xact_rollback ELSE raw_xact_rollback END) AS xact_rollback,
                SUM(CASE WHEN rewound THEN temp_bytes    ELSE raw_temp_bytes    END) AS temp_bytes,
                bool_or(stamp_moved OR rewound) AS counter_reset
            FROM sampled
            CROSS JOIN LATERAL (
                SELECT coalesce(LEAST(raw_xact_commit, raw_xact_rollback, raw_blks_read, raw_blks_hit,
                                      raw_temp_files, raw_temp_bytes, raw_deadlocks) < 0, false) AS rewound
            ) AS step
            WHERE interval_seconds IS NOT NULL
            GROUP BY collection_time
        )
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            CAST(SUM(xact_commit) AS bigint)   AS xact_commit,
            CAST(SUM(xact_rollback) AS bigint) AS xact_rollback,
            CASE WHEN SUM(interval_seconds) > 0
                 THEN (SUM(xact_commit) + SUM(xact_rollback))::double precision / SUM(interval_seconds)
            END                                AS transactions_per_second,
            CAST(SUM(temp_bytes) AS bigint)    AS temp_bytes,
            CASE WHEN SUM(interval_seconds) > 0
                 THEN SUM(temp_bytes)::double precision / SUM(interval_seconds)
            END                                AS temp_bytes_per_second,
            bool_or(counter_reset)             AS counter_reset,
            COUNT(*)                           AS intervals
        FROM per_snapshot
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>One bucket of <see cref="ServerTrendSql"/>.</summary>
    public sealed record PgServerTrendPoint(
        DateTime CollectionTimeUtc, long XactCommit, long XactRollback, double? TransactionsPerSecond,
        long TempBytes, double? TempBytesPerSecond, bool CounterReset, long Intervals);

    /// <summary>#12276: the server-wide transaction and temp-byte trend, one point per bucket (empty when fewer than two snapshots fall in the window).</summary>
    public static async Task<List<PgServerTrendPoint>> GetServerTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var points = new List<PgServerTrendPoint>();
        await using var command = postgres.CreateCommand(ServerTrendSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgServerTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? (double?)null : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? (double?)null : reader.GetDouble(5),
                !reader.IsDBNull(6) && reader.GetBoolean(6),
                reader.GetInt64(7)));
        }

        return points;
    }

    /// <summary>
    /// The (backend_type, context) pair that moved the most I/O in the window, so a caller that has not chosen one gets the combination
    /// that dominates this server.
    /// <para>Ranked on OPERATIONS, not read time: <c>track_io_timing</c> is off by default in PostgreSQL, so every <c>read_time_ms</c> is
    /// usually 0.0 and a ranking on it falls to the tiebreak, picking a name alphabetically. Reads plus writes plus extends is always populated.</para>
    /// <para>Nothing is excluded from the choice, unlike <see cref="DominantWaitEventSql"/>, which skips the CPU class because
    /// <c>Running</c> means the backend was NOT waiting. Every <c>pg_stat_io</c> combination is real device work, and a checkpointer flushing
    /// hard IS the finding on a server whose <c>max_wal_size</c> is too small.</para>
    /// <para>Buffer hits QUALIFY a pair but do not rank it. A fully cached workload is the healthy state and every combination has hits and no
    /// operations, so a filter over operations alone answered "nothing to follow". Hits also break the tie ahead of the name, or a window
    /// where nothing touched a disk falls to alphabetical order.</para>
    /// <para><c>GREATEST(delta, 0)</c> here rather than the take-it-whole rule, because this is a RANKING: clamping bounds a reset's
    /// contribution instead of letting one restart hand the default to whichever combination was reset.</para>
    /// <para>NULL backend_type and context rows are filtered out because the trend matches them with <c>=</c>.</para>
    /// <para>$4 and $5 CONSTRAIN the choice: either half of the subject can be named alone and the other is chosen within it. The nulls are
    /// cast explicitly so a prepared statement can infer their type, and the filter is spelled inline so the shipped text stays valid on
    /// its own, as the parse-analysis pin requires.</para>
    /// </summary>
    public const string DominantIoSubjectSql = """
        WITH sampled AS (
            SELECT
                backend_type,
                context,
                GREATEST(reads   - LAG(reads)   OVER series, 0) AS d_reads,
                GREATEST(writes  - LAG(writes)  OVER series, 0) AS d_writes,
                GREATEST(extends - LAG(extends) OVER series, 0) AS d_extends,
                GREATEST(hits    - LAG(hits)    OVER series, 0) AS d_hits
            FROM pg_io_stats
            WHERE server_id = $1
            AND   backend_type IS NOT NULL
            AND   context IS NOT NULL
            AND   collection_time >= $2
            AND   collection_time <= $3
            AND   ($4::text IS NULL OR backend_type = $4)
            AND   ($5::text IS NULL OR context = $5)
            WINDOW series AS (
                PARTITION BY backend_type, object_type, context
                ORDER BY collection_time
            )
        )
        SELECT
            backend_type,
            context
        FROM sampled
        GROUP BY backend_type, context
        /* Buffer HITS qualify a pair as active, even though they rank below operations. A fully cached
           workload is the HEALTHY state, and on one every combination has hits and no physical I/O at all -
           so a HAVING over operations alone answered "nothing to follow" for a server that is perfectly
           observable, and refused to draw the most reassuring chart there is. Measured: a six-hour window
           on the rig's quieter target had 0 operations and thousands of hits. */
        HAVING coalesce(SUM(d_reads), 0) + coalesce(SUM(d_writes), 0)
             + coalesce(SUM(d_extends), 0) + coalesce(SUM(d_hits), 0) > 0
        ORDER BY
            coalesce(SUM(d_reads), 0) + coalesce(SUM(d_writes), 0) + coalesce(SUM(d_extends), 0) DESC,
            /* Hits break the tie BEFORE the name does. Without this line a window where nothing touched a
               disk falls straight through to alphabetical order, which is the same defect ranking on
               read_time_ms would have caused - a name picked by sorting and presented as the busiest thing
               on the server. */
            coalesce(SUM(d_hits), 0) DESC,
            backend_type,
            context
        LIMIT 1
        """;

    /// <summary>
    /// <see cref="DominantIoSubjectSql"/>'s choice, read from each series' ENDPOINTS instead of differencing every row (#3961).
    /// TimescaleDB stores only, because <c>first()</c> / <c>last()</c> are TimescaleDB's.
    /// <para>The LAG form sorts every (backend_type, object_type, context) row of the window before its window function can run: over
    /// a week that is slow for a choice the trend answers far faster, with the store's collation
    /// already C. For a counter that never goes backwards the summed increase IS last minus first, with
    /// identical sums on the busiest pairs.</para>
    /// <para>It also returns <c>any_rewound</c>: whether ANY series shows a sign it went backwards (its <c>stats_reset</c> moved, which
    /// PostgreSQL stamps on <c>pg_stat_reset_shared('io')</c> and crash recovery alike, a counter dipped below its first value or ended below
    /// its peak, or a counter is NULL on some rows but not others). Then the caller discards this answer and runs
    /// <see cref="DominantIoSubjectSql"/>. A counter NULL on EVERY row is not a rewind. The one rewind this cannot see moves no
    /// <c>stats_reset</c>, never dips below the first value and regrows past its old peak. It only affects which pair a call without
    /// backend_type / context follows, never a figure.</para>
    /// <para>The HAVING / ORDER BY tail is the LAG form's, whitespace aside (pinned), so the two cannot rank differently. One row always:
    /// the choice (both NULL when nothing qualifies) and the flag. $1 server_id, $2/$3 window (naive UTC), $4 backend_type filter,
    /// $5 context filter (NULL = free).</para>
    /// </summary>
    public const string DominantIoSubjectEndpointsSql = """
        WITH series AS (
            SELECT
                backend_type,
                object_type,
                context,
                last(reads, collection_time)   - first(reads, collection_time)   AS d_reads,
                last(writes, collection_time)  - first(writes, collection_time)  AS d_writes,
                last(extends, collection_time) - first(extends, collection_time) AS d_extends,
                last(hits, collection_time)    - first(hits, collection_time)    AS d_hits,
                MIN(stats_reset) IS DISTINCT FROM MAX(stats_reset)
                OR (bool_or(stats_reset IS NULL) AND bool_or(stats_reset IS NOT NULL))
                OR (bool_or(reads IS NULL)   AND bool_or(reads IS NOT NULL))
                OR (bool_or(writes IS NULL)  AND bool_or(writes IS NOT NULL))
                OR (bool_or(extends IS NULL) AND bool_or(extends IS NOT NULL))
                OR (bool_or(hits IS NULL)    AND bool_or(hits IS NOT NULL))
                OR coalesce(MIN(reads)   < first(reads, collection_time)   OR last(reads, collection_time)   < MAX(reads), false)
                OR coalesce(MIN(writes)  < first(writes, collection_time)  OR last(writes, collection_time)  < MAX(writes), false)
                OR coalesce(MIN(extends) < first(extends, collection_time) OR last(extends, collection_time) < MAX(extends), false)
                OR coalesce(MIN(hits)    < first(hits, collection_time)    OR last(hits, collection_time)    < MAX(hits), false)
                AS rewound
            FROM pg_io_stats
            WHERE server_id = $1
            AND   backend_type IS NOT NULL
            AND   context IS NOT NULL
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text IS NULL OR backend_type = $4)
            AND   ($5::text IS NULL OR context = $5)
            GROUP BY backend_type, object_type, context
        ),
        sampled AS (
            SELECT backend_type, context, d_reads, d_writes, d_extends, d_hits
            FROM series
        )
        SELECT
            chosen.backend_type,
            chosen.context,
            flag.any_rewound
        FROM (SELECT coalesce(bool_or(rewound), false) AS any_rewound FROM series) AS flag
        LEFT JOIN LATERAL (
            SELECT
                backend_type,
                context
            FROM sampled
            GROUP BY backend_type, context
            /* Buffer HITS qualify a pair as active, even though they rank below operations. A fully cached
               workload is the HEALTHY state, and on one every combination has hits and no physical I/O at all -
               so a HAVING over operations alone answered "nothing to follow" for a server that is perfectly
               observable, and refused to draw the most reassuring chart there is. Measured: a six-hour window
               on the rig's quieter target had 0 operations and thousands of hits. */
            HAVING coalesce(SUM(d_reads), 0) + coalesce(SUM(d_writes), 0)
                 + coalesce(SUM(d_extends), 0) + coalesce(SUM(d_hits), 0) > 0
            ORDER BY
                coalesce(SUM(d_reads), 0) + coalesce(SUM(d_writes), 0) + coalesce(SUM(d_extends), 0) DESC,
                /* Hits break the tie BEFORE the name does. Without this line a window where nothing touched a
                   disk falls straight through to alphabetical order, which is the same defect ranking on
                   read_time_ms would have caused - a name picked by sorting and presented as the busiest thing
                   on the server. */
                coalesce(SUM(d_hits), 0) DESC,
                backend_type,
                context
            LIMIT 1
        ) AS chosen ON true
        """;

    /// <summary>
    /// The database worth following: the biggest temp-file spiller, or the busiest by block access when nothing spilled. Same ordering
    /// as the single-window read.
    /// <para>The NULL-<c>datname</c> shared-relations row is excluded from the CHOICE only: it never spills and is never the answer to
    /// "which database is in trouble", but it stays followable by name.</para>
    /// </summary>
    public const string TopDatabaseSql = """
        WITH sampled AS (
            SELECT
                database_name,
                GREATEST(temp_bytes - LAG(temp_bytes) OVER series, 0) AS d_temp_bytes,
                GREATEST(blks_read  - LAG(blks_read)  OVER series, 0) AS d_blks_read,
                GREATEST(blks_hit   - LAG(blks_hit)   OVER series, 0) AS d_blks_hit
            FROM pg_database_stats
            WHERE server_id = $1
            AND   database_name IS NOT NULL
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (
                PARTITION BY database_name
                ORDER BY collection_time
            )
        )
        SELECT database_name
        FROM sampled
        GROUP BY database_name
        HAVING coalesce(SUM(d_temp_bytes), 0) + coalesce(SUM(d_blks_read), 0) + coalesce(SUM(d_blks_hit), 0) > 0
        ORDER BY
            coalesce(SUM(d_temp_bytes), 0) DESC,
            coalesce(SUM(d_blks_read), 0) DESC,
            coalesce(SUM(d_blks_hit), 0) DESC,
            database_name
        LIMIT 1
        """;

    /// <summary>
    /// Whether the target measures I/O TIME at all, from the configuration the server reported.
    /// <para><c>track_io_timing</c> is off by default, so a zero <c>read_time_ms</c> is the ordinary case, and <c>read_time_ms / reads</c>
    /// over it is 0.000 ms, which reads as sub-microsecond I/O.</para>
    /// <para>Bounded by the window's end rather than the newest value, so an <c>as_of</c> read of last week sees the setting THEN. Null when
    /// the configuration has not been collected, which the caller reports as unknown rather than off.</para>
    /// <para>$1 server_id, $2 window end (naive UTC).</para>
    /// </summary>
    public const string IoTimingSettingSql = """
        SELECT setting
        FROM pg_server_config
        WHERE server_id = $1
        AND   name = 'track_io_timing'
        AND   collection_time <= $2
        /* V138 (#3691): the SERVER's track_io_timing, not one database's or one role's override of it.
           pg_server_config also holds pg_db_role_setting's rows now, and this read takes ONE row by
           ORDER BY collection_time DESC LIMIT 1 - with two rows sharing the newest collection_time the
           choice between them is arbitrary, so an override could decide whether the whole trend read
           publishes I/O times or suppresses them. track_io_timing is overridable per database (it is
           superuser-context, not postmaster), which makes this a real collision. This read has no inner
           MAX(collection_time) subquery to consider - the ORDER BY is its anchor. */
        AND   database_name IS NULL
        AND   role_name IS NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// A text parameter that may be NULL: PostgreSQL's shared-relations database name, and the "leave this half of the subject free"
    /// filters below. Typed explicitly because <c>DBNull</c> carries no type for Npgsql to infer.
    /// </summary>
    private static NpgsqlParameter TextOrNull(string? value) => new()
    {
        NpgsqlDbType = NpgsqlDbType.Text,
        Value = (object?)value ?? DBNull.Value,
    };

    /// <param name="backendTypeFilter">Constrains the choice to one backend type; null leaves it free.</param>
    /// <param name="contextFilter">Constrains the choice to one context; null leaves it free.</param>
    /// <param name="fromEndpoints">True on a TimescaleDB store: read the choice through <see cref="DominantIoSubjectEndpointsSql"/> (#3961),
    /// and through <see cref="DominantIoSubjectSql"/> only when that says a series rewound. A plain-PostgreSQL store has no <c>first()</c> /
    /// <c>last()</c>. Callers get this from <see cref="IsTimescaleDbStoreAsync"/>.</param>
    public static async Task<(string BackendType, string Context)?> GetDominantIoSubjectAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        string? backendTypeFilter = null, string? contextFilter = null, bool fromEndpoints = false,
        CancellationToken cancellationToken = default)
    {
        if (fromEndpoints)
        {
            await using var endpoints = SubjectCommand(postgres, DominantIoSubjectEndpointsSql, serverId, startUtc, endUtc, backendTypeFilter, contextFilter);
            await using var fast = await endpoints.ExecuteReaderAsync(cancellationToken);
            if (await fast.ReadAsync(cancellationToken) && !fast.GetBoolean(2))
            {
                return fast.IsDBNull(0) || fast.IsDBNull(1) ? null : (fast.GetString(0), fast.GetString(1));
            }
        }

        await using var command = SubjectCommand(postgres, DominantIoSubjectSql, serverId, startUtc, endUtc, backendTypeFilter, contextFilter);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.IsDBNull(1))
        {
            return null;
        }

        return (reader.GetString(0), reader.GetString(1));
    }

    /// <summary>Either subject read, bound: $1 server_id, $2/$3 window (naive UTC), $4/$5 the two filters.</summary>
    private static NpgsqlCommand SubjectCommand(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc,
        string? backendTypeFilter, string? contextFilter)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(TextOrNull(backendTypeFilter));
        command.Parameters.Add(TextOrNull(contextFilter));
        return command;
    }

    /// <summary>
    /// Whether the timescaledb extension is installed AND created in this database, the question
    /// <see cref="TimescaleSupport.DetectAsync"/> asks of a live connection. Repeated here because that method takes an
    /// <c>NpgsqlConnection</c> and every read in this file holds a data source.
    /// </summary>
    public const string TimescaleExtensionPresentSql = "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')";

    /// <summary>
    /// Is TimescaleDB's extension present in this store? <see cref="DominantIoSubjectEndpointsSql"/>'s <c>first()</c> / <c>last()</c> are
    /// TimescaleDB hyperfunctions, so a plain-PostgreSQL store (#3913) must never be routed to it: they fail at parse time with an
    /// undefined-function error. One indexed lookup, asked fresh on every call.
    /// </summary>
    public static async Task<bool> IsTimescaleDbStoreAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TimescaleExtensionPresentSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// The busiest database, and whether the read found one at all. NULL is a legitimate database name here (shared relations), so a plain
    /// <c>string?</c> could not tell "nothing to follow" from "follow the shared-relations row".
    /// </summary>
    public static async Task<string?> GetTopDatabaseAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TopDatabaseSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value as string;
    }

    /// <summary>
    /// True / false from the target's own <c>track_io_timing</c>, or null when the configuration has not been collected. Null is NOT
    /// folded into false: "unknown" and "the server does not measure it" license different readings of a zero latency.
    /// </summary>
    public static async Task<bool?> GetIoTimingTrackedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(IoTimingSettingSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        var value = await command.ExecuteScalarAsync(cancellationToken);

        return value is string setting
            ? string.Equals(setting, "on", StringComparison.OrdinalIgnoreCase)
            : null;
    }

    public static async Task<List<PgIoTrendPoint>> GetIoTrendAsync(
        NpgsqlDataSource postgres, int serverId, string backendType, string context,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var points = new List<PgIoTrendPoint>();
        await using var command = postgres.CreateCommand(IoTrendSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(backendType);
        command.Parameters.AddWithValue(context);
        /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then converts these naive columns at the store session's
           TimeZone, which silently empties the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgIoTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0m : reader.GetDecimal(9),
                reader.IsDBNull(10) ? 0m : reader.GetDecimal(10),
                /* Null-preserving, unlike the counts above (#3653): the six rates are NULL when the SQL had
                   no positive interval to rate over, and a null here means exactly that, which is a
                   different statement from a measured 0 per second. The counts stay coalesced: a NULL
                   count is the first sample of a series and its interval's work is genuinely 0. */
                reader.IsDBNull(11) ? (double?)null : reader.GetDouble(11),
                reader.IsDBNull(12) ? (double?)null : reader.GetDouble(12),
                reader.IsDBNull(13) ? (double?)null : reader.GetDouble(13),
                reader.IsDBNull(14) ? (double?)null : reader.GetDouble(14),
                reader.IsDBNull(15) ? (double?)null : reader.GetDouble(15),
                reader.IsDBNull(16) ? (double?)null : reader.GetDouble(16),
                /* Null-preserving too: a null here means the quotient was not defined, which is a different
                   statement from a latency of zero. */
                reader.IsDBNull(17) ? (double?)null : reader.GetDouble(17),
                reader.IsDBNull(18) ? (double?)null : reader.GetDouble(18),
                reader.IsDBNull(19) ? (double?)null : reader.GetDouble(19),
                !reader.IsDBNull(20) && reader.GetBoolean(20),
                !reader.IsDBNull(21) && reader.GetBoolean(21),
                !reader.IsDBNull(22) && reader.GetBoolean(22),
                !reader.IsDBNull(23) && reader.GetBoolean(23),
                /* #3897: the bucket's own counts and peaks, appended after the pre-bucketing ordinals. */
                reader.IsDBNull(24) ? 0 : reader.GetInt64(24),
                reader.IsDBNull(25) ? 0 : reader.GetInt64(25),
                reader.IsDBNull(26) ? (double?)null : reader.GetDouble(26),
                reader.IsDBNull(27) ? (double?)null : reader.GetDouble(27)));
        }

        /* #8092: on an Aurora target the write side is unmeasured whatever the engine wrote into the counter, the
           same gate GetPgIoPageAsync applies to its rows. */
        return points.Count > 0 && await DarlingPgIoReader.IsAuroraTargetAsync(postgres, serverId, cancellationToken)
            ? points.Select(p => p with { WriteCountersTracked = false }).ToList()
            : points;
    }

    public static async Task<List<PgDatabaseTrendPoint>> GetDatabaseTrendAsync(
        NpgsqlDataSource postgres, int serverId, string? databaseName,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var points = new List<PgDatabaseTrendPoint>();
        await using var command = postgres.CreateCommand(DatabaseTrendSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.Add(TextOrNull(databaseName));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgDatabaseTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? (double?)null : reader.GetDouble(3),
                /* The two rates carry the SQL's NULL (#3653), as the ratios beside them always have. */
                reader.IsDBNull(4) ? (double?)null : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? (double?)null : reader.GetDouble(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? (double?)null : reader.GetDouble(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                !reader.IsDBNull(12) && reader.GetBoolean(12),
                /* #3897: the bucket's own counts, peak and worst, appended after the pre-bucketing ordinals. */
                reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                reader.IsDBNull(16) ? (double?)null : reader.GetDouble(16),
                reader.IsDBNull(17) ? (double?)null : reader.GetDouble(17),
                reader.IsDBNull(18) ? (DateTime?)null : reader.GetDateTime(18),
                /* #12053: null stays null - an unmeasured column is not a quiet one. */
                reader.IsDBNull(19) ? (double?)null : reader.GetDouble(19),
                reader.IsDBNull(20) ? (double?)null : reader.GetDouble(20),
                reader.IsDBNull(21) ? (double?)null : reader.GetDouble(21),
                reader.IsDBNull(22) ? (double?)null : reader.GetDouble(22),
                reader.IsDBNull(23) ? (long?)null : reader.GetInt64(23),
                reader.IsDBNull(24) ? (long?)null : reader.GetInt64(24),
                reader.IsDBNull(25) ? (long?)null : reader.GetInt64(25),
                reader.IsDBNull(26) ? (long?)null : reader.GetInt64(26)));
        }

        return points;
    }
}
