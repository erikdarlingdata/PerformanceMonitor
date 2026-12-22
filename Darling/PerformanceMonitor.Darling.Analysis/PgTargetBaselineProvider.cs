/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Baselines for a PostgreSQL target (#3542): <see cref="PgBaselineProvider"/> with its bucket SQL, clock (#3691), keyed
/// member read (#3901) and daily cache tier (#4298) swapped.
/// <para><b>Clock.</b> Arms key on <c>BaselineLocalClock.LocalCollectionTimeSql</c> (<c>$4..$6</c>) from the
/// <c>TimeZone</c> setting at or before the window end, else UTC (#3691).</para>
/// <para><b>Retention (D10).</b> The arms read raw tables that are not in <c>TimescaleSupport.RawTierCoverage</c> (#1757),
/// so purge is floored at the baseline window (<c>DarlingRetentionHorizons.BaselineServingRawCollectors</c>). Tiering them
/// to short raw retention needs baseline CAGGs first. <c>BaselineSupplyTests</c> fails an arm without a floor.</para>
/// <para><c>pg_sampled_wait_ms_per_sec</c> (#3691) is separate from <c>pg_wait_ms_per_sec</c>: sampled counts and measured
/// time must not share a bucket.</para>
/// </summary>
public sealed partial class PgTargetBaselineProvider : PgBaselineProvider
{
    public PgTargetBaselineProvider(NpgsqlDataSource postgres, ILogger? logger = null, BaselineCache? sharedCache = null)
        : base(postgres, logger, sharedCache)
    {
    }

    /* The per-database difference, verbatim from DarlingPgDatabaseReader.PgDatabaseSql through the PG_TPS fact's
       read (PgTargetFactCollector.Database.cs) — the sixth site of the shape, and it must agree with the other
       five or the baseline a rate is judged against is not the rate the fact states. Per-series LAG under
       PARTITION BY database_name; GREATEST(raw, 0) so a rewound counter adds nothing; the explicit reset recorded
       as ROW_NUMBER() > 1 AND stats_reset IS DISTINCT FROM its LAG (the NULL → timestamp first-reset trap that
       read documents, not re-derived here). The interval is the series' own gap — LAG(collection_time) — taken
       as MAX per collection so every database's row in one collection shares one denominator; a collection
       whose predecessor is missing (the window's first, or a database's first sighting) has a NULL gap and
       drops out of clean, so the first row after a collector outage is rated over the whole outage (a correct
       per-second rate) and the first row of a series is never rated at all. */
    private const string DatabaseCounterDeltasCte = @"
WITH sampled AS (
    SELECT database_name,
           collection_time,
           (xact_commit + xact_rollback) - LAG(xact_commit + xact_rollback) OVER series AS raw_xacts,
           deadlocks - LAG(deadlocks) OVER series AS raw_deadlocks,
           extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER series))) AS interval_sec,
           (ROW_NUMBER() OVER series > 1
            AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series) AS reset_here
    FROM pg_database_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    WINDOW series AS (
        PARTITION BY database_name
        ORDER BY collection_time
    )
),
per_collection AS (
    SELECT collection_time,
           SUM(GREATEST(raw_xacts, 0))::DOUBLE PRECISION AS xacts,
           SUM(GREATEST(raw_deadlocks, 0))::DOUBLE PRECISION AS deadlocks,
           MAX(interval_sec) AS interval_sec
    FROM sampled
    WHERE raw_xacts IS NOT NULL
    GROUP BY collection_time
),";

    /// <summary>
    /// Metric to SQL map (internal for tests): each arm ends in <c>clean(collection_time, v)</c> plus
    /// <see cref="PgBaselineProvider.RobustTierScaffold"/>. Bounds are <c>&gt;= $2 AND &lt; $3</c> parameters, never
    /// <c>now()</c>, so an anchored pass (#2506) works. Arms reference only <c>$1..$3</c> (unused <c>$4..$6</c> are fine,
    /// #3749) and never <c>$7</c> (<see cref="GetPgTargetKeyedBaselineQuery"/>).
    /// </summary>
    internal static string? GetPgTargetBaselineQuery(string metricName) => metricName switch
    {
        /* Transactions per second: the summed per-database difference over the collection's own gap. The
           ::DOUBLE PRECISION cast is the io-arm rule — STDDEV_SAMP over numeric can overflow System.Decimal at
           materialization. No restart-signature exclusion (the SQL Server batch-request arm drops the first 0
           after a >1000 sample): the PostgreSQL counters are differenced with the reset recorded explicitly and
           a rewind clamped to 0, so a restart reads as ONE zero-or-small interval, which a median/MAD frame
           absorbs — the classical arm needed the exclusion because a restart poisoned a mean. */
        MetricNames.PgTps => DatabaseCounterDeltasCte + @"
clean AS (
    SELECT collection_time, xacts / interval_sec AS v
    FROM per_collection
    WHERE interval_sec > 0
)," + RobustTierScaffold,

        /* Deadlocks per HOUR per collection, so the bucket mean is directly comparable to the window's
           deadlocks / observed hours (the PG_DEADLOCK_RATE fact's unit) and the ratio is unit-free. Mostly zeros
           on a healthy server, which is the point: the median and MAD sit at 0, EffectiveRobustSigma reads 0,
           and the detector judges the RATIO against the mean — the event-family shape — rather than a modified
           z against a collapsed frame. */
        MetricNames.PgDeadlockRate => DatabaseCounterDeltasCte + @"
clean AS (
    SELECT collection_time, deadlocks * 3600.0 / interval_sec AS v
    FROM per_collection
    WHERE interval_sec > 0
)," + RobustTierScaffold,

        /* The instance-wide session count of each capture: MAX(total_sessions) per collection_time is a PICK,
           not an aggregate — pg_session_states repeats the instance totals on every stored row so any one row
           answers "out of how many" (PgTargetFactCollector.Sessions.cs states the V86 design). The same read
           the PG_CONNECTION_SATURATION fact takes its peak from, so the anomaly and the fact it folds into
           count the same thing. Two properties of the source ride into the baseline and the detector's doc
           says them: it is an EXCEPTION table, storing a capture only when some session was over the
           collector's floors, so quiet minutes are ABSENT and the buckets describe the captures that had
           something to report (the median sits high of the true median; the detector's peak-vs-bucket
           comparison is like-for-like because the window read has the same gap); and total_sessions counts
           PostgreSQL's own background processes (backend_type redacts), a few points high on every row alike. */
        MetricNames.PgSessionCount => @"
WITH clean AS (
    SELECT collection_time, MAX(total_sessions)::DOUBLE PRECISION AS v
    FROM pg_session_states
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   total_sessions IS NOT NULL
    GROUP BY collection_time
)," + RobustTierScaffold,

        /* The Aurora all-types wait rate, ms per second, CPU excluded — PgAnomalyDetector.WaitRateWindowSql's
           per_collection over pg_wait_stats with the wait partial's three-state interval
           (PgTargetFactCollector.Waits.cs): the collection's positive-interval deltas over its CADENCE, the shortest
           stored sample_interval_seconds any row measured (#8106), so a restart collection (every row 0) is NOT a
           sample and a returning event's longer interval never divides its siblings; a pre-V128 NULL falls back to LAG(collection_time). Never ELSE 0. `CPU` is a wait TYPE on
           Aurora (on-CPU time under the same function) and is excluded here exactly as the wait facts' share
           denominator excludes it, so the window's rate and its baseline agree on what "waiting" is. Only
           pg_wait_stats: stock's pg_wait_sampling estimate has no arm in v1 (class summary). */
        MetricNames.PgWaitMsPerSec => @"
WITH per_collection AS (
    SELECT collection_time,
           CAST(SUM(GREATEST(delta_wait_time_us, 0)) FILTER (WHERE lower(wait_type) IS DISTINCT FROM 'cpu') AS DOUBLE PRECISION) / 1000.0 AS total_wait_ms,
           /* #8106: each (wait_type, wait_event) row carries its own sample_interval_seconds, the seconds since that
              event's previous sighting, so the collection credits every row measured over a positive interval whole
              and rates the sum over its cadence, the shortest interval any of its rows measured (the total then equals
              the sum of its parts). A row whose interval is 0 adds nothing; a collection whose every row is 0 (a
              restart) has no cadence and is not a sample; a pre-V128 collection (no stored interval) rates its total
              over the LAG. */
           CASE WHEN MAX(sample_interval_seconds) IS NULL
                THEN coalesce(CAST(SUM(GREATEST(delta_wait_time_us, 0)) FILTER (WHERE lower(wait_type) IS DISTINCT FROM 'cpu') AS DOUBLE PRECISION), 0) / 1000.0 / NULLIF(extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))), 0)
                ELSE coalesce(CAST(SUM(GREATEST(delta_wait_time_us, 0)) FILTER (WHERE lower(wait_type) IS DISTINCT FROM 'cpu' AND sample_interval_seconds > 0) AS DOUBLE PRECISION), 0) / 1000.0
                     / MIN(NULLIF(sample_interval_seconds, 0))
           END AS ms_per_sec
    FROM pg_wait_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY collection_time
),
clean AS (
    SELECT collection_time, ms_per_sec AS v
    FROM per_collection
    WHERE ms_per_sec IS NOT NULL
)," + RobustTierScaffold,

        /* Percent of the CONFIGURED capacity ceiling — acu_utilization_percent, never cpu_percent (#3281: on the
           db.serverless class the whole measured fleet runs, cpu_percent is percent of the capacity CURRENTLY
           ALLOCATED, which is re-sized continuously, so a one-vCPU minute reads 100 while the instance sits at a
           third of its ceiling; the fleet card bands on the ACU reading for the same reason). Rows with no
           capacity sample contribute nothing rather than a percentage of an unknown denominator; a provisioned
           instance (ACU always NULL) therefore has no CPU baseline and its PG_CPU_PERCENT fact says the reading
           is not graded — "Unknown, never Healthy", the card's own rule (#3271). Raw hypertable at the
           collector's five-minute grain, the same precedent the SQL Server CPU arm argues. */
        MetricNames.PgCpu => @"
WITH clean AS (
    SELECT collection_time, acu_utilization_percent::DOUBLE PRECISION AS v
    FROM pg_cpu_utilization
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   acu_utilization_percent IS NOT NULL
)," + RobustTierScaffold,

        /* v2 (#3691): one arm per new metric, each to a partial in its own file (PgTargetBaselineProvider.{Io,
           Replication,Wal}.cs) so lanes 11 / 12 / 15 never edit this switch. A stub answers null — the same
           "no arm for this metric" the default below gives — so the shared reader reports no baseline for the
           metric rather than a bucket built from nothing. */
        MetricNames.PgIoReadLatency => IoReadLatencyBaselineQuery(),
        MetricNames.PgReplayLagBytes => ReplayLagBaselineQuery(),
        MetricNames.PgWalBytesPerSec => WalBytesPerSecBaselineQuery(),
        /* wave 3 (#3691, between waves): the blocking family's arm, null until lane 17 fills its partial. */
        MetricNames.PgBlockedSessions => BlockedSessionsBaselineQuery(),
        /* lane 24 (#3691): stock's SAMPLED wait rate over sampled_ms (V133) — its own metric, never pooled with the
           Aurora pg_wait_ms_per_sec arm above (PgTargetBaselineProvider.WaitsSampled.cs). */
        MetricNames.PgSampledWaitMsPerSec => SampledWaitBaselineQuery(),
        /* v3 (#3691 plumbing): the plan and kernel families' arms, null until lanes 27 / 28 fill their partials
           (PgTargetBaselineProvider.Plans.cs / .Kernel.cs). */
        MetricNames.PgStatementMeanMs => StatementMeanMsBaselineQuery(),
        MetricNames.PgCpuBurnCores => CpuBurnCoresBaselineQuery(),
        /* lane 38 (#3691): the instance total's growth in bytes per day per collection over pg_database_size_stats
           (PgTargetBaselineProvider.Growth.cs). */
        MetricNames.PgDatabaseGrowthBytesPerDay => DatabaseGrowthBytesPerDayBaselineQuery(),
        /* #12132: the busy share of the autovacuum worker slots per readable sample (PgTargetBaselineProvider.Maintenance.cs). */
        MetricNames.PgAutovacuumWorkers => AutovacuumWorkersShareBaselineQuery(),

        _ => null,
    };

    private static partial string? IoReadLatencyBaselineQuery();
    private static partial string? ReplayLagBaselineQuery();
    private static partial string? WalBytesPerSecBaselineQuery();
    private static partial string? BlockedSessionsBaselineQuery();
    private static partial string? SampledWaitBaselineQuery();
    private static partial string? StatementMeanMsBaselineQuery();
    private static partial string? CpuBurnCoresBaselineQuery();
    private static partial string? DatabaseGrowthBytesPerDayBaselineQuery();
    private static partial string? AutovacuumWorkersShareBaselineQuery();

    /// <summary>
    /// Keyed metric to SQL map (#3691): <c>$7</c> is a <c>text[]</c> of member keys cast to the column type, the table is read
    /// once, and each arm ends in <see cref="PgBaselineProvider.PerMemberScaffold"/> (#3901). Keyed arms reference exactly
    /// <c>$1..$7</c>, unkeyed <c>$1..$6</c> (<c>LocalClockBucketKeyTests</c>). No keyed shape gives null, never the unkeyed arm.
    /// </summary>
    internal static string? GetPgTargetKeyedBaselineQuery(string metricName) => metricName switch
    {
        MetricNames.PgStatementShare => StatementShareKeyedBaselineQuery(),
        MetricNames.PgStatementMeanMs => StatementMeanMsKeyedBaselineQuery(),

        _ => null,
    };

    private static partial string? StatementShareKeyedBaselineQuery();
    private static partial string? StatementMeanMsKeyedBaselineQuery();

    protected override string? ResolveBaselineQuery(string metricName) => GetPgTargetBaselineQuery(metricName);

    protected override string? ResolveKeyedBaselineQuery(string metricName) => GetPgTargetKeyedBaselineQuery(metricName);

    /// <summary>The fourth seam (#4298): every arm reads a raw PostgreSQL-target hypertable at full grain over the 30-day window, so every
    /// metric name is a daily-cache arm without being named, unlike the base class where only Cpu and IoLatency are.</summary>
    protected override bool IsDailyCacheArm(string metricName) => true;
}
