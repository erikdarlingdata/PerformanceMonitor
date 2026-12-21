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
/// Baselines for a PostgreSQL-target pass (#3542): <see cref="PgBaselineProvider"/> with four things swapped. Which SQL
/// computes a metric's hour×day-of-week buckets, where the target's clock is read from
/// (<c>PgTargetBaselineProvider.Clock.cs</c>, #3691), which SQL computes buckets for the members of a keyed population
/// (<c>PgTargetBaselineProvider.Statements.cs</c>, #3901), and that every arm belongs in the daily cache tier (#4298),
/// because each reads a raw PostgreSQL-target hypertable at full grain over 30 days (up to 2.45 s and 262 MB of temp
/// for keyed <c>pg_statement_mean_ms</c>). The seams are <see cref="PgBaselineProvider.ResolveBaselineQuery"/>,
/// <see cref="PgBaselineProvider.ReadServerClockAsync"/>, <see cref="PgBaselineProvider.ResolveKeyedBaselineQuery"/> and
/// <see cref="PgBaselineProvider.IsDailyCacheArm"/>. The bucket cache, parameter binding, the eight-column robust
/// reader and the timeout classification (<see cref="PgBaselineProvider.IsCommandTimeout"/>,
/// <c>BaselineTimeoutIsNamedTests</c>) are inherited.
///
/// <para><b>The clock the buckets key on (#3749, #3691).</b> The base binds six parameters: <c>$1</c> server_id,
/// <c>$2</c> window start, <c>$3</c> analysis time, then <c>$4..$6</c> (the one offset transition inside the window and
/// the offset minutes before and after it). <see cref="PgBaselineProvider.RobustTierScaffold"/> keys hour, day-of-week
/// and distinct-day date on <c>BaselineLocalClock.LocalCollectionTimeSql</c>, so arms inherit the target-local key
/// without naming it. <c>LocalClockBucketKeyTests</c> forbids any other key. The clock comes from the <c>TimeZone</c>
/// setting in the latest <c>pg_server_config</c> snapshot at or before the window end, and falls back to UTC when no
/// snapshot carries a server-scoped one.</para>
///
/// <para>Each metric's SQL is one <c>WITH clean AS (SELECT collection_time, &lt;value&gt; AS v FROM &lt;raw
/// table&gt; WHERE server_id = $1 AND collection_time &gt;= $2 AND collection_time &lt; $3 …)</c> CTE followed by
/// <see cref="PgBaselineProvider.RobustTierScaffold"/>.</para>
///
/// <para><b>Retention (D10).</b> Every table the arms read is purged service-side at
/// <c>CollectorScheduleDefaults.All[table].RetentionDays</c> and none is in <c>TimescaleSupport.RawTierCoverage</c>, the
/// 4-day raw tier that #1757 found under the SQL Server baselines (<c>PgTargetAnomalyTests</c> pins both halves). The
/// supply is exactly the 30-day window. Retention is user-editable, so
/// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> floors the purge horizon at the baseline window, and
/// <c>BaselineSupplyTests</c> derives the floored set from the arms' query text, so an arm without a floor fails there.
/// If these tables are ever tiered to 4-day raw, PostgreSQL baseline CAGGs become a prerequisite.</para>
///
/// <para><b>Metrics.</b> <c>pg_tps</c>: transactions per second per collection, the reset-aware per-database difference
/// the <c>PG_TPS</c> fact takes. <c>pg_session_count</c>: the denormalised <c>total_sessions</c> of each capture.
/// <c>pg_deadlock_rate</c>: deadlocks per hour per collection. <c>pg_wait_ms_per_sec</c>: the Aurora all-types wait
/// rate under the three-state interval, CPU excluded. <c>pg_cpu</c>: percent of the configured capacity ceiling
/// (Aurora only). <c>pg_sampled_wait_ms_per_sec</c> (#3691): stock PostgreSQL's sampled wait rate over the time the
/// sampler was watching (<c>sampled_ms</c>, V133). It is a separate metric name because a sample count quantised at
/// <c>profile_period</c> has a different noise distribution from a measured microsecond sum, and mixing the two would
/// be a unit error.</para>
/// </summary>
public sealed partial class PgTargetBaselineProvider : PgBaselineProvider
{
    public PgTargetBaselineProvider(NpgsqlDataSource postgres, ILogger? logger = null, BaselineCache? sharedCache = null)
        : base(postgres, logger, sharedCache)
    {
    }

    /* The per-database difference, verbatim from DarlingPgDatabaseReader.PgDatabaseSql through the PG_TPS fact's read
       (PgTargetFactCollector.Database.cs). It must agree with the other five sites or the baseline is not the rate the
       fact states. Per-series LAG under PARTITION BY database_name, GREATEST(raw, 0) so a rewound counter adds nothing,
       and the explicit reset as ROW_NUMBER() > 1 AND stats_reset IS DISTINCT FROM its LAG (the NULL to timestamp
       first-reset trap that read documents). The interval is the series' own gap, taken as MAX per collection so every
       database's row shares one denominator. A collection with no predecessor has a NULL gap and drops out of clean, so
       the first row after a collector outage is rated over the whole outage and the first row of a series is never rated. */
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
    /// The PostgreSQL-target metric to SQL map. Internal so Darling.Tests can pin every query's table and shape ungated.
    /// One arm per metric, each a CTE chain ending in <c>clean(collection_time, v)</c> followed by the one
    /// <see cref="PgBaselineProvider.RobustTierScaffold"/>. Window bounds are <c>&gt;= $2 AND &lt; $3</c> and every bound
    /// is a parameter, never a bare <c>now()</c>, so an anchored pass (#2506) baselines the 30 days before its window.
    /// An arm's text references only <c>$1..$3</c>, because the scaffold reads <c>$4..$6</c> (#3749) and neither
    /// PostgreSQL nor Npgsql objects to unused parameters. An arm here never names <c>$7</c>, the member key of the keyed
    /// map (<see cref="GetPgTargetKeyedBaselineQuery"/>).
    /// </summary>
    internal static string? GetPgTargetBaselineQuery(string metricName) => metricName switch
    {
        /* Transactions per second: the summed per-database difference over the collection's own gap. The ::DOUBLE
           PRECISION cast is the io-arm rule, because STDDEV_SAMP over numeric can overflow System.Decimal at
           materialization. No restart-signature exclusion (the SQL Server batch-request arm drops the first 0 after a
           >1000 sample): resets are recorded explicitly and a rewind is clamped to 0, so a restart is one small interval
           that a median/MAD frame absorbs. */
        MetricNames.PgTps => DatabaseCounterDeltasCte + @"
clean AS (
    SELECT collection_time, xacts / interval_sec AS v
    FROM per_collection
    WHERE interval_sec > 0
)," + RobustTierScaffold,

        /* Deadlocks per hour per collection, so the bucket mean compares with the PG_DEADLOCK_RATE fact's unit. Mostly
           zeros on a healthy server: the median and MAD sit at 0, EffectiveRobustSigma reads 0, and the detector judges
           the ratio against the mean rather than a modified z against a collapsed frame. */
        MetricNames.PgDeadlockRate => DatabaseCounterDeltasCte + @"
clean AS (
    SELECT collection_time, deadlocks * 3600.0 / interval_sec AS v
    FROM per_collection
    WHERE interval_sec > 0
)," + RobustTierScaffold,

        /* The instance-wide session count of each capture. MAX(total_sessions) per collection_time is a pick, not an
           aggregate, because pg_session_states repeats the instance totals on every stored row (PgTargetFactCollector.
           Sessions.cs, V86). It is the read the PG_CONNECTION_SATURATION fact takes its peak from. The source is an
           exception table that stores a capture only when some session was over the collector's floors, so quiet minutes
           are absent and the median sits high of the true one. The detector's window read has the same gap, so the
           comparison is like for like. total_sessions also counts PostgreSQL's background processes (backend_type
           redacts), a few points high on every row alike. */
        MetricNames.PgSessionCount => @"
WITH clean AS (
    SELECT collection_time, MAX(total_sessions)::DOUBLE PRECISION AS v
    FROM pg_session_states
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   total_sessions IS NOT NULL
    GROUP BY collection_time
)," + RobustTierScaffold,

        /* The Aurora all-types wait rate, ms per second, CPU excluded: PgAnomalyDetector.WaitRateWindowSql's
           per_collection over pg_wait_stats with the wait partial's three-state interval (PgTargetFactCollector.Waits.cs).
           `CPU` is a wait type on Aurora and is excluded exactly as the wait facts' share denominator excludes it. Only
           pg_wait_stats: stock's pg_wait_sampling estimate has its own arm (pg_sampled_wait_ms_per_sec). */
        MetricNames.PgWaitMsPerSec => @"
WITH per_collection AS (
    SELECT collection_time,
           CAST(SUM(GREATEST(delta_wait_time_us, 0)) FILTER (WHERE lower(wait_type) IS DISTINCT FROM 'cpu') AS DOUBLE PRECISION) / 1000.0 AS total_wait_ms,
           /* #8106: each (wait_type, wait_event) row carries its own sample_interval_seconds, the seconds since that
              event's previous sighting. The collection credits every row measured over a positive interval whole and
              rates the sum over its cadence, the shortest interval any row measured. A row whose interval is 0 adds
              nothing. A collection whose every row is 0 (a restart) has no cadence and is not a sample. A pre-V128
              collection (no stored interval) rates its total over the LAG. */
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

        /* Percent of the configured capacity ceiling: acu_utilization_percent, never cpu_percent (#3281). On the
           db.serverless class cpu_percent is percent of the capacity currently allocated, which is re-sized continuously,
           so a one-vCPU minute reads 100 at a third of the ceiling. Rows with no capacity sample contribute nothing. A
           provisioned instance (ACU always NULL) has no CPU baseline and its PG_CPU_PERCENT fact says the reading is not
           graded (#3271). */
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
    /// The keyed metric to SQL map (#3691): the arms <see cref="PgBaselineProvider.GetBaselinesAsync"/> (and the
    /// five-argument <see cref="PgBaselineProvider.GetBaselineAsync(int, string, string?, DateTime, CancellationToken)"/>)
    /// resolve through <see cref="PgBaselineProvider.ResolveKeyedBaselineQuery"/>. Internal so Darling.Tests can pin every
    /// query. A keyed arm is the unkeyed contract plus the member set: <c>$7</c> is a <c>text[]</c> cast to the column's
    /// type (<c>($7::BIGINT[])[slot]</c>), the table is read once for all members, and it ends in
    /// <see cref="PgBaselineProvider.PerMemberScaffold"/> (#3901). A keyed arm references exactly <c>$1..$7</c> and an
    /// unkeyed one exactly <c>$1..$6</c> (<c>LocalClockBucketKeyTests</c>). The family is statements keyed by
    /// <c>queryid</c> (<c>PgTargetBaselineProvider.Statements.cs</c>). A metric with no keyed shape answers null, never
    /// the unkeyed arm under a member's key.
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

    /// <summary>The fourth seam (#4298): every arm, keyed or not, reads a raw hypertable at full grain over 30 days, so
    /// every metric here is a daily-cache arm without being named. A new arm is daily-cache from its first commit.</summary>
    protected override bool IsDailyCacheArm(string metricName) => true;
}
