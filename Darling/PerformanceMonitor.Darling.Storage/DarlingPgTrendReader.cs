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
/// Time-series reads for PostgreSQL (#2663). Each series differences consecutive snapshots.
/// A counter going backwards (<c>pg_wait_sampling_reset_profile()</c>, a restart) is a reset, not negative work: the
/// interval takes the new value whole and the point says so.
/// </summary>
public static class DarlingPgTrendReader
{
    /// <param name="EstimatedWaitMsPerSecond">Samples times <c>profile_period_ms</c> over the interval's length, per second
    /// because intervals are not uniform. NULL means no rate (#3653), not 0, which is a measured idle interval. The same holds
    /// for every <c>*PerSecond</c> field on <see cref="PgIoTrendPoint"/> and <see cref="PgDatabaseTrendPoint"/>.</param>
    /// <param name="BackendCount">#7428: the snapshot's stored <c>backend_count</c>, null where the interval had no samples.
    /// On the extension tier it only rises until a reset. On the service sampler it is the last window's.</param>
    /// <param name="CounterReset">The profile was reset inside this interval, so the point covers only the time since the reset.</param>
    /// <param name="PeakEstimatedWaitMsPerSecond">#8319: the bucket's highest single-interval rate, null where none was rated.</param>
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

    /// <param name="MeanExecMs">The interval's total execution time over its calls.</param>
    /// <param name="PeakMeanExecMs">#3960: the bucket's costliest single interval's mean, null where no interval ran.</param>
    /// <param name="FirstMeanExecMs">#3960: the mean of the bucket's first interval that ran. The tool reads its window
    /// ends from this and <paramref name="LastMeanExecMs"/>.</param>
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
    /// #13292: CTEs <c>drops</c> and <c>resets</c> over a CTE <c>series</c> (<c>collection_time</c>, <c>sample_count</c>,
    /// <c>prev_count</c>, <c>prev_at</c>). After one restart each series drops at the capture that first holds it again. A drop
    /// counts as a new reset only when its series had a row at or after the last counted one, so each step needs the one before.
    /// </summary>
    private const string ResetCapturesCtes = """
        drops AS (
            SELECT collection_time, MAX(prev_at) AS last_base_at
            FROM series
            WHERE sample_count < prev_count
            GROUP BY collection_time
        ),
        resets AS (
            WITH RECURSIVE counted AS (
                SELECT MIN(collection_time) AS collection_time FROM drops
                UNION ALL
                SELECT (SELECT MIN(d.collection_time) FROM drops AS d WHERE d.last_base_at >= c.collection_time)
                FROM counted AS c
                WHERE c.collection_time IS NOT NULL
            )
            SELECT collection_time FROM counted
        )
        """;

    /// <summary>
    /// #12233: the sampler arm's CTE chain for one event (<c>$2</c>; <c>$1</c> server, <c>$3</c>/<c>$4</c> window), to follow
    /// <c>WITH</c>. Difference each series (event type, event, query id) alone, never the capture's total: the collector writes
    /// a series only when its tally moved, so a total would read a sat-out heavy series as a reset.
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
                   LAG(w.collection_time) OVER (PARTITION BY w.event_type, w.event, w.query_id ORDER BY w.collection_time) AS prev_at,
                   f.first_at
            FROM per_series AS w
            CROSS JOIN first_snapshot AS f
            CROSS JOIN lookback AS l
        ),
        {{ResetCapturesCtes}},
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
                   EXISTS (SELECT 1 FROM resets AS r WHERE r.collection_time = c.collection_time) AS counter_reset,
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
    /// #13893: CTEs <c>per_collection</c>, <c>counted</c> and <c>event_collections</c>: one row per collection of the server for event
    /// <c>$2</c>, 0 where it has no row, because the collector writes none for an event with no new wait. The seconds are the shortest
    /// measured interval of all the server's rows (a row back after a skipped cycle carries a longer one). A collection where the
    /// event has only unmeasured rows is left out, and so is a window with no row of the event at all.
    /// </summary>
    private const string EngineEventCollectionsCtes = """
        per_collection AS (
            SELECT
                collection_time,
                MIN(sample_interval_seconds) FILTER (WHERE sample_interval_seconds > 0) AS cadence_seconds,
                coalesce(SUM(delta_waits) FILTER (WHERE wait_event = $2 AND sample_interval_seconds > 0), 0) AS delta_waits,
                coalesce(SUM(delta_wait_time_us) FILTER (WHERE wait_event = $2 AND sample_interval_seconds > 0), 0) / 1000.0 AS wait_ms,
                COUNT(*) FILTER (WHERE wait_event = $2) AS event_rows,
                COUNT(*) FILTER (WHERE wait_event = $2 AND sample_interval_seconds > 0) AS measured_event_rows
            FROM pg_wait_stats
            WHERE server_id = $1
            AND   collection_time > $3
            AND   collection_time <= $4
            GROUP BY collection_time
        ),
        counted AS (
            SELECT *, SUM(event_rows) OVER () AS window_event_rows
            FROM per_collection
        ),
        event_collections AS (
            SELECT collection_time, delta_waits, wait_ms, cadence_seconds
            FROM counted
            WHERE cadence_seconds IS NOT NULL
            AND   window_event_rows > 0
            AND   (event_rows = 0 OR measured_event_rows > 0)
        )
        """;

    /// <summary>
    /// #8074: the engine_cumulative arm of the wait trend, over <c>pg_wait_stats</c>, one point per collection from the
    /// collector's deltas (<see cref="EngineEventCollectionsCtes"/>). $1 server_id, $2 wait_event, $3/$4 window (naive UTC).
    /// </summary>
    public const string WaitTrendEngineSql = $"""
        WITH {EngineEventCollectionsCtes}
        SELECT
            collection_time,
            CAST(delta_waits AS bigint) AS delta_waits,
            CAST(wait_ms / NULLIF(cadence_seconds, 0) AS double precision) AS wait_ms_per_second
        FROM event_collections
        ORDER BY collection_time
        """;

    /// <summary>
    /// #8074: the engine_cumulative arm's automatic event: most wait time in the window, ranked on the collector's deltas.
    /// The generic <c>Extension</c>/<c>Extension</c> event is skipped (#8916): background workers sleep in it and the counters
    /// have no backend type. A caller who names it still gets it. Unnamed events are skipped. $1 server_id, $2/$3 window.
    /// </summary>
    public const string DominantWaitEventEngineSql = $"""
        SELECT wait_event
        FROM pg_wait_stats
        WHERE server_id = $1
        AND   wait_event IS NOT NULL
        AND   {PgIdleWaits.EngineNotIdleSql}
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
    /// #8319: <see cref="WaitTrendSql"/>'s intervals in buckets of <c>$5</c> minutes. A bucket rates its summed estimated wait
    /// over its summed watched seconds, never an average of rates, and <c>backend_count</c> is the highest, never a sum.
    /// Points are stamped at the bucket start, the first at the window start.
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
    /// wait time of its collections and rates the sum over their summed cadences (see <see cref="EngineEventCollectionsCtes"/>), so the
    /// rate is time-weighted, never an average of rates. The peak is the busiest single collection. No point spans a reset, because
    /// the collector re-baselines.
    /// <para>$1 server_id, $2 wait_event, $3/$4 window (naive UTC), $5 bucket width in minutes.</para>
    /// </summary>
    public const string WaitTrendEngineBucketedSql = $"""
        WITH {EngineEventCollectionsCtes}
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            CAST(SUM(delta_waits) AS bigint)        AS delta_waits,
            CAST(SUM(wait_ms) / NULLIF(SUM(cadence_seconds), 0) AS double precision) AS estimated_wait_ms_per_second,
            COUNT(*)                                AS intervals,
            CAST(MAX(wait_ms / NULLIF(cadence_seconds, 0)) AS double precision) AS peak_estimated_wait_ms_per_second
        FROM event_collections
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// One statement over time, by <c>queryid</c>. Reads the collector's <c>delta_*</c> columns and
    /// <c>sample_interval_seconds</c> (#3540): idle rows are skipped at the write, so a LAG would span a different gap.
    /// A snapshot's interval is the MAX over its rows. 0 means unknowable (restart, reset) and becomes NULL, dropping the rate.
    /// A NULL interval (pre-V128 row) falls back to LAG, with no <c>ELSE 0</c>.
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
    /// One statement over time, bucketed (#3960, #7566). A bucket's call rate divides by the seconds of every collector run in
    /// it, not only runs with a row, because idle rows are skipped at the write.
    /// <para>The axis is SUCCESS runs in <c>collect.collection_log</c> (#5449). A run is logged after it finishes and its rows
    /// are stamped at its start, so a snapshot belongs to the nearest run logged at or after it, within ten minutes. A run with
    /// no snapshot is a zero-call point, unless the server's rows of that time are gone (#13304). A gap over <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>, or all
    /// intervals 0, is unrated, never zero calls. A snapshot no run claims uses its stored interval, else the gap.</para>
    /// <para>The mean is summed time over summed calls, the peak the costliest run's mean. Points are stamped at the bucket
    /// start, the first at the window start. $1 server_id, $2 queryid, $3/$4 window (naive UTC), $5 bucket minutes.</para>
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
        /* #13304: collection_log outlives this table, so a run logged before the server's oldest stored row has lost its rows. A run is
           logged after its rows are stamped, so the run that stored the oldest row is kept. */
        held AS (
            SELECT collection_time AS oldest_row
            FROM pg_statement_stats
            WHERE server_id = $1
            AND   collection_time <= $4
            ORDER BY collection_time
            LIMIT 1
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
                r.logged_at,
                COALESCE(o.snapshot_time, r.logged_at - r.duration_ms * INTERVAL '1 millisecond') AS point_time,
                COALESCE(o.calls, 0)          AS calls,
                COALESCE(o.total_exec_ms, 0)  AS total_exec_ms,
                o.stored_interval             AS stored_interval,
                o.snapshot_time IS NOT NULL   AS has_rows
            FROM runs AS r
            LEFT JOIN owned AS o ON o.run_logged_at = r.logged_at
        ),
        run_gaps AS (
            SELECT logged_at, point_time, calls, total_exec_ms, stored_interval, has_rows,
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
            WHERE logged_at >= (SELECT oldest_row FROM held)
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
    /// The wait event with the most samples in the window, null when nothing was sampled. Ranked on per-interval differences
    /// with the reset rule of <see cref="WaitTrendSql"/> (#7205), not the newest cumulative value or MAX minus MIN.
    /// <para><c>event_type = 'CPU'</c> (not waiting) and the generic <c>Extension</c>/<c>Extension</c> event (#8916, background
    /// workers sleep in it) are excluded from the choice only. Both stay askable by name.</para>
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
            AND   {{PgIdleWaits.SampledNotIdleSql}}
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
    /// #12276: server-wide wait load by wait class from <c>pg_wait_stats</c>, in <c>$4</c>-minute buckets on
    /// <see cref="TrendBucketSql.OriginSql"/> so other trend reads share edges. Rates as <see cref="WaitTrendEngineBucketedSql"/>
    /// does. Skips <c>Extension</c>/<c>Extension</c> (#8916).
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 bucket minutes. One row per (bucket, class), and one with a NULL class
    /// for a bucket where nothing waited.</para>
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
            AND   {PgIdleWaits.EngineNotIdleSql}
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
    /// #12276: <see cref="WaitLoadEngineSql"/> on the sampler (<c>pg_wait_sampling</c>). Each series is differenced by
    /// <c>DarlingPgWaitSamplingReader.PrevCountSql</c>. A bucket divides by the seconds the profiler watched in all its
    /// captures, whether or not a class moved. Points are the captures after the window's first. <c>CPU</c> and
    /// <c>Extension</c>/<c>Extension</c> are left out.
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
            AND   {{PgIdleWaits.SampledNotIdleSql}}
            AND   {{PgWaitSamplingLookback.ScanFrom}}
            AND   collection_time <= $3
            GROUP BY event_type, event, query_id, collection_time
        ),
        series AS (
            SELECT w.collection_time, w.event_type, w.sample_count, w.profile_period_ms,
                   {{DarlingPgWaitSamplingReader.PrevCountSql}} AS prev_count,
                   LAG(w.collection_time) OVER (PARTITION BY w.event_type, w.event, w.query_id ORDER BY w.collection_time) AS prev_at,
                   f.first_at
            FROM per_series AS w
            CROSS JOIN first_snapshot AS f
            CROSS JOIN lookback AS l
        ),
        {{ResetCapturesCtes}},
        gains AS (
            SELECT collection_time, event_type,
                   /* The new value is taken WHOLE across a reset, as WaitTrendSql takes it. */
                   CASE WHEN prev_count IS NULL THEN 0
                        WHEN sample_count < prev_count THEN sample_count
                        ELSE sample_count - prev_count
                   END AS delta_samples,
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
                   EXISTS (SELECT 1 FROM resets AS r WHERE r.collection_time = d.collection_time) AS is_reset
            FROM (
                SELECT collection_time, sampled_ms,
                       extract(epoch FROM (collection_time - LAG(collection_time) OVER (ORDER BY collection_time))) AS interval_seconds
                FROM captures
            ) AS d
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
    /// #12273: one statement's rows, temp block and WAL increments over time, bucketed. Each series (database, user, toplevel)
    /// uses the increment rule of <c>DarlingPgStatementReader.PgTopQueriesSql</c> (#7909), so the two reads agree. WAL stays
    /// NULL where the store holds none. The sampler's own <c>pg_sleep</c> is out (#12088). Series sharing a snapshot time share
    /// its interval, so it is the MAX, not a sum, excluding steps that measured nothing.
    /// $1 server_id, $2 queryid, $3/$4 window (naive UTC), $5 bucket minutes.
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

    /// <param name="IntervalSeconds">The interval this point covers, not uniform, so the rates need it.</param>
    /// <param name="AvgReadMs">Over the reads that the server timed, and null without one (#13450).</param>
    /// <param name="WriteCountersTracked">False on Amazon Aurora, whose backends do not write data files, so the write zeros
    /// mean unmeasured (#8092: gated on the engine kind as well as the column).</param>
    /// <param name="BytesMeasured">PostgreSQL 18's measured read bytes are present. <paramref name="BytesEstimable"/> is the
    /// pre-18 estimate, <c>op_bytes</c> times operations, which undercounts on 18.</param>
    /// <param name="WriteBytesMeasured">The same for the write bytes, which the checkpointer has without read bytes (#13527).</param>
    /// <param name="CoveredFromUtc">The snapshot the point's first interval starts at. Its last one ends at <paramref name="CoveredToUtc"/>.</param>
    /// <param name="DataFilesTimed">A time was recorded for something other than WAL, so <c>track_io_timing</c> was on for a part.</param>
    /// <param name="CounterResets">How many of the point's intervals spanned a reset (#3897).</param>
    /// <param name="Intervals">How many differenced intervals the point summarizes (#3897).</param>
    /// <param name="PeakReadsPerSecond">The busiest single interval's read rate (#3897).</param>
    /// <param name="PeakReadMs">The worst single interval's average read latency (#3897), nulled like
    /// <paramref name="AvgReadMs"/> when I/O is not timed.</param>
    /// <remarks>A <c>sealed record</c> because a struct this wide is copied by every LINQ pass. A point is a bucket (#3897):
    /// counts are sums, rates and ratios are recomputed, and <see cref="IntervalSeconds"/> is the seconds covered.</remarks>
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
        double? PeakReadMs = null,
        bool WriteBytesMeasured = false,
        DateTime? CoveredFromUtc = null,
        DateTime? CoveredToUtc = null,
        bool DataFilesTimed = false);

    /// <param name="RollbackPct">Null, not zero, for an interval with no completed transactions.</param>
    /// <param name="CacheHitPct">This interval's hit ratio, not the cumulative lifetime ratio of <c>pg_stat_database</c>.</param>
    /// <param name="Deadlocks">A count for the interval, not a rate.</param>
    /// <param name="CounterResets">How many of the point's intervals spanned a reset (#3897).</param>
    /// <param name="Intervals">How many differenced intervals the point summarizes (#3897).</param>
    /// <param name="IntervalsWithTempFiles">How many of them spilled at least one temp file (#3897).</param>
    /// <param name="PeakTempBytesPerSecond">The biggest single-interval spill rate (#3897).</param>
    /// <param name="WorstCacheHitPct">The worst single interval's hit ratio (#3897).</param>
    /// <param name="WorstCacheHitAt">When that worst interval was, the earliest on a tie (#3897).</param>
    /// <param name="SessionTimeMs">Session, active and idle-in-transaction milliseconds added (#12053). Null, never zero, when
    /// no interval carried it (rows before V367, servers below PostgreSQL 14).</param>
    /// <param name="IdleInTransactionPct">Idle-in-transaction over session time, a ratio of sums. Null when either is
    /// unmeasured or session time is zero.</param>
    /// <param name="Sessions">Sessions started, and how many ended abandoned, by fatal error or killed (#12053), null likewise.</param>
    /// <remarks>A <c>sealed record</c> like <see cref="PgIoTrendPoint"/>. A point is a bucket (#3897).</remarks>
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
    internal const string StatsResetHereSql =
        "coalesce(CASE WHEN LAG(stats_reset) OVER series IS NOT NULL THEN stats_reset <> LAG(stats_reset) OVER series "
        + "ELSE stats_reset > LAG(collection_time) OVER series END, false)";

    /// <summary>
    /// Whether two rows carry the same <c>stats_reset</c>, so nothing was reset between them. A counter that fell all the same came back
    /// from an older saved copy, as AlloyDB's do at a restart (#13294), so its value is history and the interval counts no growth for it.
    /// </summary>
    public const string StampHeldSql = "coalesce(stats_reset = LAG(stats_reset) OVER series, false)";

    /// <summary>Whether the row came from another node than the row before it (<see cref="PostmasterRestart.OtherNodeByStampSql"/>).</summary>
    private static readonly string OtherNodeSql = PostmasterRestart.OtherNodeByStampSql("stats_reset");

    /// <summary>
    /// One (backend_type, context) pair of <c>pg_io_stats</c> over time, summed across object types. A hit ratio summed across
    /// contexts means nothing (<c>bulkread</c> uses a small ring buffer).
    /// <para>Differenced with <c>LAG</c> because the collector writes no <c>delta_*</c> columns for this table. A counter going
    /// backwards (crash restart, where <c>stats_reset</c> can stay NULL) or a moved <c>stats_reset</c>
    /// (<see cref="StatsResetHereSql"/>) is a reset and the interval takes the new value whole, never clamped to zero, unless <see cref="StampHeldSql"/> says that nothing
    /// was reset. A step to another node of a cluster counts nothing and still flags <c>counter_reset</c> (#13421).</para>
    /// <para>A combination first seen mid-window contributes zero to that interval, not its cumulative value.</para>
    /// <para>Bucketed (#3897). $1 server_id, $2 backend_type, $3 context, $4/$5 window (naive UTC), $6 bucket minutes,
    /// $7/$8 the stretches (<see cref="DarlingPgIoTiming.TimedSpans"/>) in which a recorded time counts.</para>
    /// </summary>
    public static readonly string IoTrendSql = $"""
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
                /* The checkpointer writes and never reads, so its read_bytes is NULL beside a real write_bytes (#13527). */
                (write_bytes IS NOT NULL) AS write_bytes_measured,
                (op_bytes IS NOT NULL)   AS bytes_estimable,
                object_type,
                LAG(collection_time) OVER series AS previous_time,
                {StatsResetHereSql} AS reset_here,
                {StampHeldSql} AS stamp_held,
                {OtherNodeSql} AS other_node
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
                   restart. StampHeldSql is the exception. A NULL LAG - the first sample of a series - yields NULL and is coalesced to 0
                   below, which is right: its cumulative value is history, not this interval's work. */
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_reads < 0 AND NOT stamp_held) THEN reads WHEN raw_reads < 0 THEN 0 ELSE raw_reads END AS d_reads,
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_read_time_ms < 0 AND NOT stamp_held) THEN read_time_ms WHEN raw_read_time_ms < 0 THEN 0 ELSE raw_read_time_ms END AS d_read_time_ms,
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_writes < 0 AND NOT stamp_held) THEN writes WHEN raw_writes < 0 THEN 0 ELSE raw_writes END AS d_writes,
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_write_time_ms < 0 AND NOT stamp_held) THEN write_time_ms WHEN raw_write_time_ms < 0 THEN 0 ELSE raw_write_time_ms END AS d_write_time_ms,
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_extends < 0 AND NOT stamp_held) THEN extends WHEN raw_extends < 0 THEN 0 ELSE raw_extends END AS d_extends,
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_hits < 0 AND NOT stamp_held) THEN hits WHEN raw_hits < 0 THEN 0 ELSE raw_hits END AS d_hits,
                CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_evictions < 0 AND NOT stamp_held) THEN evictions WHEN raw_evictions < 0 THEN 0 ELSE raw_evictions END AS d_evictions,
                /* One byte answer per row, measured where the server measures it and derived from the block
                   size where it does not. Never both and never silently swapped - bytes_measured says which,
                   and on 18 the derivation would UNDERCOUNT because a vectored read covers several blocks. */
                CASE
                    WHEN read_bytes IS NOT NULL
                    THEN CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_read_bytes < 0 AND NOT stamp_held) THEN read_bytes WHEN raw_read_bytes < 0 THEN 0 ELSE raw_read_bytes END
                    WHEN op_bytes IS NOT NULL
                    THEN (CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_reads < 0 AND NOT stamp_held) THEN reads WHEN raw_reads < 0 THEN 0 ELSE raw_reads END)::numeric * op_bytes
                    ELSE NULL
                END AS d_read_bytes,
                CASE
                    WHEN write_bytes IS NOT NULL
                    THEN CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_write_bytes < 0 AND NOT stamp_held) THEN write_bytes WHEN raw_write_bytes < 0 THEN 0 ELSE raw_write_bytes END
                    WHEN op_bytes IS NOT NULL
                    THEN (CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_writes < 0 AND NOT stamp_held) THEN writes WHEN raw_writes < 0 THEN 0 ELSE raw_writes END)::numeric * op_bytes
                    ELSE NULL
                END AS d_write_bytes,
                writes_tracked,
                bytes_measured,
                write_bytes_measured,
                bytes_estimable,
                object_type = 'wal' AS is_wal,
                /* #13450: whether a time recorded over this step counts. WAL has a setting of its own (track_wal_io_timing), so only
                   its time can say. The others also need the whole step inside a stretch, else a change could lie in it. */
                (object_type = 'wal' OR EXISTS (
                    SELECT 1
                    FROM unnest($7::timestamp[], $8::timestamp[]) AS span(from_time, to_time)
                    WHERE {DarlingPgIoTiming.StepInSpanSql})) AS time_counts,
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
                /* The latency's own sums: operations without a time were not timed, and would only water it down. */
                SUM(d.d_reads)         FILTER (WHERE d.time_counts AND d.d_read_time_ms > 0)  AS timed_reads,
                SUM(d.d_read_time_ms)  FILTER (WHERE d.time_counts AND d.d_read_time_ms > 0)  AS timed_read_time_ms,
                SUM(d.d_writes)        FILTER (WHERE d.time_counts AND d.d_write_time_ms > 0) AS timed_writes,
                SUM(d.d_write_time_ms) FILTER (WHERE d.time_counts AND d.d_write_time_ms > 0) AS timed_write_time_ms,
                coalesce(bool_or(d.time_counts AND NOT d.is_wal AND (d.d_read_time_ms > 0 OR d.d_write_time_ms > 0)), false) AS data_files_timed,
                CAST(coalesce(SUM(d.d_extends), 0) AS bigint)   AS extends,
                CAST(coalesce(SUM(d.d_hits), 0) AS bigint)      AS hits,
                CAST(coalesce(SUM(d.d_evictions), 0) AS bigint) AS evictions,
                coalesce(SUM(d.d_read_bytes), 0)                AS read_bytes,
                coalesce(SUM(d.d_write_bytes), 0)               AS write_bytes,
                bool_or(d.writes_tracked)                       AS write_counters_tracked,
                bool_or(d.bytes_measured)                       AS bytes_measured,
                bool_or(d.write_bytes_measured)                 AS write_bytes_measured,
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
                    LAG(collection_time) OVER (ORDER BY collection_time) AS previous_time,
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
            timed_reads,
            timed_read_time_ms,
            timed_writes,
            timed_write_time_ms,
            data_files_timed,
            timed_read_time_ms / NULLIF(timed_reads, 0)::double precision AS avg_read_ms,
            /* Scoped to this (backend_type, context) pair, which is the only scope where it means anything.
               Null, not zero, when nothing was accessed at all. */
            CASE WHEN hits + reads > 0
                 THEN hits::double precision / (hits + reads) * 100
                 ELSE NULL
            END AS cache_hit_pct,
            write_counters_tracked,
            bytes_measured,
            write_bytes_measured,
            bytes_estimable,
            counter_reset,
            previous_time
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
            SUM(timed_read_time_ms) / NULLIF(SUM(timed_reads), 0)::double precision AS avg_read_ms,
            SUM(timed_write_time_ms) / NULLIF(SUM(timed_writes), 0)::double precision AS avg_write_ms,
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
            MAX(avg_read_ms) AS peak_read_ms,
            bool_or(write_bytes_measured) AS write_bytes_measured,
            MIN(previous_time) AS covered_from,
            MAX(collection_time) AS covered_to,
            bool_or(data_files_timed) AS data_files_timed
        FROM per_interval
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// One database's <c>pg_stat_database</c> counters over time, bucketed (#3897).
    /// <para>Only a fallen counter takes new values whole. A moved <c>stats_reset</c> alone just sets <c>counter_reset</c>,
    /// because <c>pg_stat_reset_single_table_counters()</c> moves the stamp while these counters keep running (#12707). A counter that
    /// fell under an unmoved stamp counts nothing (<see cref="StampHeldSql"/>), and so does a step to another node (#13421).</para>
    /// <para><c>database_name IS NOT DISTINCT FROM $2</c>: shared-relation activity has a NULL <c>datname</c>.</para>
    /// <para>$1 server_id, $2 database_name (NULL = shared relations), $3/$4 window (naive UTC), $5 bucket minutes.</para>
    /// </summary>
    public static readonly string DatabaseTrendSql = $"""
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
                postmaster_start_time,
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
                {StampHeldSql} AS stamp_held,
                {PostmasterRestart.OtherNodeDatabaseSql} AS other_node,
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
                CASE WHEN other_node THEN 0 WHEN rewound THEN xact_commit   WHEN raw_xact_commit < 0 THEN 0 ELSE raw_xact_commit END AS d_xact_commit,
                CASE WHEN other_node THEN 0 WHEN rewound THEN xact_rollback WHEN raw_xact_rollback < 0 THEN 0 ELSE raw_xact_rollback END AS d_xact_rollback,
                CASE WHEN other_node THEN 0 WHEN rewound THEN blks_read     WHEN raw_blks_read < 0 THEN 0 ELSE raw_blks_read END AS d_blks_read,
                CASE WHEN other_node THEN 0 WHEN rewound THEN blks_hit      WHEN raw_blks_hit < 0 THEN 0 ELSE raw_blks_hit END AS d_blks_hit,
                CASE WHEN other_node THEN 0 WHEN rewound THEN temp_files    WHEN raw_temp_files < 0 THEN 0 ELSE raw_temp_files END AS d_temp_files,
                CASE WHEN other_node THEN 0 WHEN rewound THEN temp_bytes    WHEN raw_temp_bytes < 0 THEN 0 ELSE raw_temp_bytes END AS d_temp_bytes,
                CASE WHEN other_node THEN 0 WHEN rewound THEN deadlocks     WHEN raw_deadlocks < 0 THEN 0 ELSE raw_deadlocks END AS d_deadlocks,
                /* #12053: the same take-it-whole rule per column as the base counters, with a restart on any row since the last
                   filled one. A NULL raw (a server below 14, an unfilled row, a series' first filled row) stays NULL, so a
                   reset invents no value. They are kept OUT of the LEAST below, so a column that never existed cannot flag one. */
                CASE WHEN raw_session_time IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_session_time < 0 AND NOT bool_and(stamp_held) OVER segment) THEN session_time WHEN raw_session_time < 0 THEN 0 ELSE raw_session_time END AS d_session_time,
                CASE WHEN raw_active_time IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_active_time < 0 AND NOT bool_and(stamp_held) OVER segment) THEN active_time WHEN raw_active_time < 0 THEN 0 ELSE raw_active_time END AS d_active_time,
                CASE WHEN raw_idle_in_transaction_time IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_idle_in_transaction_time < 0 AND NOT bool_and(stamp_held) OVER segment) THEN idle_in_transaction_time WHEN raw_idle_in_transaction_time < 0 THEN 0 ELSE raw_idle_in_transaction_time END AS d_idle_in_transaction_time,
                CASE WHEN raw_sessions IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_sessions < 0 AND NOT bool_and(stamp_held) OVER segment) THEN sessions WHEN raw_sessions < 0 THEN 0 ELSE raw_sessions END AS d_sessions,
                CASE WHEN raw_sessions_abandoned IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_sessions_abandoned < 0 AND NOT bool_and(stamp_held) OVER segment) THEN sessions_abandoned WHEN raw_sessions_abandoned < 0 THEN 0 ELSE raw_sessions_abandoned END AS d_sessions_abandoned,
                CASE WHEN raw_sessions_fatal IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_sessions_fatal < 0 AND NOT bool_and(stamp_held) OVER segment) THEN sessions_fatal WHEN raw_sessions_fatal < 0 THEN 0 ELSE raw_sessions_fatal END AS d_sessions_fatal,
                CASE WHEN raw_sessions_killed IS NULL THEN NULL WHEN bool_or(other_node) OVER segment THEN 0 WHEN bool_or(rewound) OVER segment OR (raw_sessions_killed < 0 AND NOT bool_and(stamp_held) OVER segment) THEN sessions_killed WHEN raw_sessions_killed < 0 THEN 0 ELSE raw_sessions_killed END AS d_sessions_killed,
                (stamp_moved OR fell) AS counter_reset
            FROM sampled
            CROSS JOIN LATERAL (
                SELECT coalesce(LEAST(raw_xact_commit, raw_xact_rollback, raw_blks_read, raw_blks_hit,
                                      raw_temp_files, raw_temp_bytes, raw_deadlocks) < 0, false) AS fell
            ) AS counters
            CROSS JOIN LATERAL (SELECT fell AND NOT stamp_held AS rewound) AS step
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
    /// #12276: the server's transactions and temp bytes per second, bucketed. Each database is differenced on its own series,
    /// then summed, so one appearing or resetting cannot make the total go backwards. The shared-relations row (NULL name) is a
    /// series too. Reset rule as <see cref="DatabaseTrendSql"/>. A snapshot's interval is the shortest any database reports.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 bucket minutes. Buckets share edges with <see cref="DatabaseTrendSql"/>.</para>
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
                {StatsResetHereSql} AS stamp_moved,
                {StampHeldSql} AS stamp_held,
                {PostmasterRestart.OtherNodeDatabaseSql} AS other_node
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
                SUM(CASE WHEN other_node THEN 0 WHEN rewound THEN xact_commit   WHEN raw_xact_commit < 0 THEN 0 ELSE raw_xact_commit END) AS xact_commit,
                SUM(CASE WHEN other_node THEN 0 WHEN rewound THEN xact_rollback WHEN raw_xact_rollback < 0 THEN 0 ELSE raw_xact_rollback END) AS xact_rollback,
                SUM(CASE WHEN other_node THEN 0 WHEN rewound THEN temp_bytes    WHEN raw_temp_bytes < 0 THEN 0 ELSE raw_temp_bytes END) AS temp_bytes,
                bool_or(stamp_moved OR fell) AS counter_reset
            FROM sampled
            CROSS JOIN LATERAL (
                SELECT coalesce(LEAST(raw_xact_commit, raw_xact_rollback, raw_blks_read, raw_blks_hit,
                                      raw_temp_files, raw_temp_bytes, raw_deadlocks) < 0, false) AS fell
            ) AS counters
            CROSS JOIN LATERAL (SELECT fell AND NOT stamp_held AS rewound) AS step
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
    /// The (backend_type, context) pair that moved the most I/O in the window.
    /// <para>Ranked on operations, not read time, which is usually 0 because <c>track_io_timing</c> is off by default. Hits
    /// qualify a pair and break ties, or a fully cached workload would return nothing or an alphabetical pick.</para>
    /// <para><c>GREATEST(delta, 0)</c> bounds a reset's contribution to a ranking. NULL pairs are filtered because the trend
    /// matches with <c>=</c>. $4/$5 constrain either half (NULL = free), cast explicitly so a prepared statement infers
    /// their type, and spelled inline because the parse-analysis pin needs the text to stay valid alone.</para>
    /// </summary>
    public const string DominantIoSubjectSql = $"""
        WITH sampled AS (
            SELECT
                backend_type,
                context,
                CASE WHEN {PostmasterRestart.OtherNodeByStatsResetSql} THEN 0 ELSE GREATEST(reads   - LAG(reads)   OVER series, 0) END AS d_reads,
                CASE WHEN {PostmasterRestart.OtherNodeByStatsResetSql} THEN 0 ELSE GREATEST(writes  - LAG(writes)  OVER series, 0) END AS d_writes,
                CASE WHEN {PostmasterRestart.OtherNodeByStatsResetSql} THEN 0 ELSE GREATEST(extends - LAG(extends) OVER series, 0) END AS d_extends,
                CASE WHEN {PostmasterRestart.OtherNodeByStatsResetSql} THEN 0 ELSE GREATEST(hits    - LAG(hits)    OVER series, 0) END AS d_hits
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
    /// <see cref="DominantIoSubjectSql"/>'s choice from each series' endpoints, without differencing every row (#3961).
    /// TimescaleDB stores only (<c>first()</c>/<c>last()</c>).
    /// <para>Returns <c>any_rewound</c> when any series shows it went backwards (moved <c>stats_reset</c>, a dip, or a counter
    /// NULL on only some rows), and the caller then runs <see cref="DominantIoSubjectSql"/>. An undetectable rewind only
    /// changes which pair is followed, never a figure.</para>
    /// <para>The HAVING / ORDER BY tail is the LAG form's (pinned). Always one row, NULL choice when nothing qualifies.
    /// $1 server_id, $2/$3 window (naive UTC), $4 backend_type filter, $5 context filter (NULL = free).</para>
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
    public const string TopDatabaseSql = $"""
        WITH sampled AS (
            SELECT
                database_name,
                CASE WHEN {PostmasterRestart.OtherNodeDatabaseSql} THEN 0 ELSE GREATEST(temp_bytes - LAG(temp_bytes) OVER series, 0) END AS d_temp_bytes,
                CASE WHEN {PostmasterRestart.OtherNodeDatabaseSql} THEN 0 ELSE GREATEST(blks_read  - LAG(blks_read)  OVER series, 0) END AS d_blks_read,
                CASE WHEN {PostmasterRestart.OtherNodeDatabaseSql} THEN 0 ELSE GREATEST(blks_hit   - LAG(blks_hit)   OVER series, 0) END AS d_blks_hit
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

    /// <summary>The trend with a settings read of its own. A caller that also states the setting passes its <see cref="DarlingPgIoTiming"/>.</summary>
    public static async Task<List<PgIoTrendPoint>> GetIoTrendAsync(
        NpgsqlDataSource postgres, int serverId, string backendType, string context,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default) =>
        await GetIoTrendAsync(postgres, serverId, backendType, context, startUtc, endUtc, bucketMinutes,
            await DarlingPgIoTiming.ReadAsync(postgres, serverId, startUtc, endUtc, cancellationToken), cancellationToken);

    public static async Task<List<PgIoTrendPoint>> GetIoTrendAsync(
        NpgsqlDataSource postgres, int serverId, string backendType, string context,
        DateTime startUtc, DateTime endUtc, int bucketMinutes, DarlingPgIoTiming timing, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(timing);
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
        timing.AddTimedSpans(command.Parameters);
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
                reader.IsDBNull(27) ? (double?)null : reader.GetDouble(27),
                !reader.IsDBNull(28) && reader.GetBoolean(28),
                reader.IsDBNull(29) ? null : reader.GetDateTime(29),
                reader.IsDBNull(30) ? null : reader.GetDateTime(30),
                !reader.IsDBNull(31) && reader.GetBoolean(31)));
        }

        await reader.CloseAsync(); // #13139: the next read takes its own connection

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
