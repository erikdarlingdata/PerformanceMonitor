/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_database</c> — the per-database counter facts from the one <c>pg_database_stats</c> read (lane 6 of
/// #3542, which owns that read): <c>PG_TPS</c> is context (0); <c>PG_DEADLOCK_RATE</c> grades deadlocks per
/// observed hour. <c>PG_HIT_RATIO</c> is declared and never emitted — the hit ratio is an arm of
/// <c>PG_BUFFER_CACHE_PRESSURE</c> — and scores 0 here should a row ever carry the key.
///
/// <para><b>The deadlock tiers are the alert band's, and the lineage is MEASURED.</b> The two bars below are
/// <c>ServerHealthThresholds.DeadlockWarnPerHourDefault</c> / <c>DeadlockCriticalPerHourDefault</c>
/// (<c>PerformanceMonitor.Common/ServerHealthBands.cs</c>, #3368): the 99.94th percentile of deadlocks per
/// server-hour over 14 days × 43 servers of the dogfood fleet (2,722 deadlocks over 14,448 server-hours), and
/// a critical line placed inside the measured empty interval [16, 89] between the routine mode and the storms.
/// The fleet card already bands a PostgreSQL server's <c>FleetPgDeadlockSql</c> difference on exactly these
/// tiers (<c>DarlingFleetReader</c>), so the analysis rate and the card a reader is sent to agree by
/// construction — the D9 argument for the vacuum family, applied to the one rate the alerting layer measured.
/// The values are repeated rather than bound because this assembly references nothing (see
/// <c>PostgresOutagePredictorThresholds</c> for why); <c>PgTargetTempTests</c> pins the two pairs equal, the
/// way <c>FactScorerTests</c> pins the SQL Server <c>DEADLOCKS</c> arm to the same constants. This is not a
/// SQL Server constant reused by value: it is the alerting layer's measured tier, which PostgreSQL targets
/// are already banded on. The #3691 fleet calibration (2026-09-19) then read the PostgreSQL side directly —
/// 14 days × 50 Aurora PostgreSQL clusters of the dogfood fleet: 40 of 50 had zero deadlocks in 14 days, the
/// other 10 had 1 – 4 in total with at most 2 in any hour, so both tiers sit in that population's measured
/// empty interval and the first-occurrence anomaly (<c>ANOMALY_PG_DEADLOCK_RATE</c>, floor 1/h) is the
/// detector that fires there. Measured on Aurora; the stock-PostgreSQL population is not yet measured.</para>
///
/// <para><b>What the alert's <c>pg_count_threshold</c> is NOT.</b> The PostgreSQL deadlock ALERT counts
/// <c>pg_deadlocks</c> rows with a threshold of 1 — a different instrument on a different source (the log
/// capture), and the evaluator's own comment argues the surfaces differ. It is deliberately not shared here:
/// the rate is the counter's, and the advice says how the two can disagree.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* ── metadata keys the collector stamps and the advice reads ── */

    public const string TpsCommitsKey = "xact_commit";
    public const string TpsRollbacksKey = "xact_rollback";
    public const string TpsRollbackShareKey = "rollback_share";
    /// <summary>Transactions per observed second over the first / second half of the window, and their difference
    /// (second minus first). A READER's figure, stamped on <c>PG_TPS</c> for whoever pulls the fact: nothing in the
    /// engine reads it since #3747 — the offered-vs-delivered co-fire (<c>PgTargetScorer.Sessions.cs</c>) it was
    /// stamped for reads the anomaly PAIR instead, the raw in-window trend having measured as noise on every
    /// cluster in the 2026-09-19 calibration. Absent when only one half of the window was observed.</summary>
    public const string TpsFirstHalfKey = "tps_first_half";
    public const string TpsSecondHalfKey = "tps_second_half";
    public const string TpsTrendKey = "tps_trend";

    /// <summary>The COUNTER's deadlocks in the window — the number the rate is derived from.</summary>
    public const string DeadlockCounterCountKey = "counter_count";
    /// <summary>How many deadlock reports the LOG capture holds for the window; absent when that read failed
    /// (the store has no <c>pg_deadlocks</c>, or the read timed out).</summary>
    public const string DeadlockExemplarCountKey = "exemplar_count";
    /// <summary>The rate again, under the <c>_per_hour</c> key the #3538 A7 pin recognises as a rate.</summary>
    public const string DeadlocksPerHourKey = "deadlocks_per_hour";
    public const string DeadlockObservedHoursKey = "observed_hours";
    /// <summary>The counter's deadlocks in the database that had the most (named as <see cref="Fact.DatabaseName"/>).</summary>
    public const string DeadlockTopDatabaseCountKey = "top_database_count";

    /* measured: p99.94 of deadlocks per server-hour over 14 days × 43 servers of the dogfood fleet (#3368; 2,722
       deadlocks over 14,448 server-hours) — ServerHealthThresholds.DeadlockWarnPerHourDefault, repeated here because
       this assembly references nothing; PgTargetTempTests pins the pair equal. Re-read on the PostgreSQL side over
       14 days × 50 Aurora PostgreSQL clusters of the dogfood fleet, 2026-09-19: above the fleet maximum of 2
       deadlocks in any hour (40 clusters had none; 10 had 1 – 4 in 14 days) — the measured empty interval. */
    public const double DeadlockWarnPerHour = 5.0;

    /* measured: the same 14-day distribution — bimodal, the routine mode topping out at 15 and the next observation
       at 90 — with the critical line placed inside the empty interval [16, 89]; ServerHealthThresholds.
       DeadlockCriticalPerHourDefault, repeated and pinned equal for the same reason. On the 50 Aurora PostgreSQL
       clusters read 2026-09-19 the line was never approached (fleet maximum 2 in any hour). */
    public const double DeadlockCriticalPerHour = 20.0;

    /// <summary>
    /// CRITICAL band for <c>PG_CHECKSUM_FAILURES</c> (#12130). 1.5 is the house scale's CRITICAL floor and notify floor
    /// (<c>FactScorer</c>), the same band the durability posture facts use for a setting that can corrupt the cluster.
    /// Engine-defined and categorical: the counter moves only when a page read failed verification.
    /// </summary>
    public const double ChecksumFailuresBand = 1.5;

    /* unmeasured: chosen, not measured (#12134). A fifth of the workers queries asked for not starting is a pool that is regularly out of
       workers rather than one that missed on a single busy moment, and 50 unlaunched workers keeps a quiet server that planned a
       handful of workers (one missed worker in three planned is a 33 percent share of nothing) from reading as starved. Neither bar
       was read from a fleet: calibrate them against pg_database_stats before the next release. */
    public const double ParallelWorkerStarvationShare = 0.2;
    public const double ParallelWorkerStarvationMinimumUnlaunched = 50;

    /// <summary>
    /// <c>PG_PARALLEL_WORKER_STARVATION</c> (#12134): graded 1.0 when the window's unlaunched share is at least
    /// <see cref="ParallelWorkerStarvationShare"/> and at least <see cref="ParallelWorkerStarvationMinimumUnlaunched"/> workers went
    /// unlaunched, 0 below either bar. <c>threshold_lineage = 0</c>: both bars are chosen, not measured.
    /// </summary>
    private static double ScoreParallelWorkerStarvation(Fact fact)
    {
        fact.Metadata["threshold_lineage"] = 0;
        var unlaunched = fact.Metadata.GetValueOrDefault("workers_unlaunched");
        return fact.Value >= ParallelWorkerStarvationShare && unlaunched >= ParallelWorkerStarvationMinimumUnlaunched ? 1.0 : 0.0;
    }

    /// <summary>
    /// CRITICAL band for <c>PG_CORRUPTION_LOG_EVENTS</c> (#12130), the checksum counter's band: the server wrote a data_corrupted or
    /// index_corrupted error, and one is enough.
    /// </summary>
    public const double CorruptionLogEventsBand = 1.5;

    /// <summary>
    /// CRITICAL band for the four exhaustion classes of #12187 (<c>PG_LOG_DISK_FULL</c>, <c>PG_LOG_OUT_OF_MEMORY</c>,
    /// <c>PG_LOG_TOO_MANY_CONNECTIONS</c>, <c>PG_LOG_FORK_FAILED</c>): the server refused work because a resource ran out, and the
    /// engine's own error is the evidence, so one event in the window is the finding. Engine-defined, no measured bar.
    /// </summary>
    public const double LogExhaustionBand = 1.5;

    /// <summary>WARNING band for <c>PG_LOG_AUTH_BURST</c> (#12187): a burst is a client or an attacker, not a lost resource.</summary>
    public const double LogAuthBurstBand = 1.0;

    /// <summary>
    /// The 28P01 burst bar of #12187: at least this many failures inside any one minute. UNMEASURED: it is the issue's own number,
    /// not read off a fleet, so the fact stamps <c>threshold_lineage = 0</c> and the advice says so.
    /// </summary>
    public const long LogAuthBurstPerMinute = 20;

    /// <summary>Metadata key: the most 28P01 events inside any one minute of the window.</summary>
    public const string LogAuthMaxPerMinuteKey = "max_per_minute";

    /// <summary>Metadata keys of the #12187 exhaustion facts that carry a setting's current value from the config snapshot (kB for memory and the temp file limit, -1 = unlimited for the limit).</summary>
    public const string LogSettingTempFileLimitKbKey = "set_temp_file_limit_kb";
    public const string LogSettingWorkMemKbKey = "set_work_mem_kb";
    public const string LogSettingHashMemMultiplierKey = "set_hash_mem_multiplier";
    public const string LogSettingMaintenanceWorkMemKbKey = "set_maintenance_work_mem_kb";
    public const string LogSettingMaxConnectionsKey = "set_max_connections";
    public const string LogSettingReservedConnectionsKey = "set_superuser_reserved_connections";
    /// <summary><c>reserved_connections</c>, PostgreSQL 16 and later: slots held back for <c>pg_use_reserved_connections</c> members, taken off the application's share too. Absent below 16.</summary>
    public const string LogSettingReservedConnectionsPg16Key = "set_reserved_connections";

    /// <summary>
    /// <c>PG_DEADLOCK_RATE</c> through the shared formula on the alert band's two tiers; <c>PG_TPS</c> and any
    /// other <c>pg_database</c> key are context (0). Stamps <c>threshold_lineage = 1</c>: both bars are measured
    /// (the alert band's #3368 read and the 2026-09-19 PostgreSQL-side re-read). Since #3691 the stamp is a verdict
    /// wherever a family states lineage — 0 means at least one chosen bar decided, 1 means every bar that decided is
    /// measured or engine-defined — so a reader of <c>get_analysis_facts</c> sees the verdict on this fact instead of
    /// inferring it from an absent key. Context facts (<c>PG_TPS</c>) are not graded and carry no stamp.
    /// </summary>
    private static partial double ScoreDatabaseFact(Fact fact)
    {
        if (fact.Key == PgTargetFactKeys.ChecksumFailures)
        {
            /* #12130, engine-defined: a page that failed its checksum is silent corruption the engine detected, and the
               documented counter only moves on such a failure. Any increase is the finding, so there is no ramp. */
            fact.Metadata["threshold_lineage"] = 1;
            return fact.Value > 0 ? ChecksumFailuresBand : 0.0;
        }

        if (fact.Key == PgTargetFactKeys.ParallelWorkerStarvation) return ScoreParallelWorkerStarvation(fact);
        if (fact.Key is PgTargetFactKeys.PgLogDiskFull or PgTargetFactKeys.PgLogOutOfMemory
            or PgTargetFactKeys.PgLogTooManyConnections or PgTargetFactKeys.PgLogForkFailed)
        {
            /* #12187, engine-defined: the SQLSTATE (or the postmaster's own LOG line) is the finding, so there is no ramp. An
               unmeasured class (unavailable = 1) carries no events and scores 0. */
            fact.Metadata["threshold_lineage"] = 1;
            return fact.Value > 0 ? LogExhaustionBand : 0.0;
        }

        if (fact.Key == PgTargetFactKeys.PgLogAuthBurst)
        {
            /* #12187: the bar of 20 in one minute is the issue's number and unmeasured, so the lineage stamp is 0. */
            fact.Metadata["threshold_lineage"] = 0;
            return fact.Metadata.GetValueOrDefault(LogAuthMaxPerMinuteKey) >= LogAuthBurstPerMinute ? LogAuthBurstBand : 0.0;
        }

        if (fact.Key == PgTargetFactKeys.CorruptionLogEvents)
        {
            /* #12130, engine-defined: SQLSTATE XX001 and XX002 are the server's own corruption codes. Any event is the finding. */
            fact.Metadata["threshold_lineage"] = 1;
            return fact.Value > 0 ? CorruptionLogEventsBand : 0.0;
        }

        if (fact.Key != PgTargetFactKeys.DeadlockRate) return 0.0;

        fact.Metadata["threshold_lineage"] = 1;
        /* measured: DeadlockWarnPerHour / DeadlockCriticalPerHour (see the constants). Value is per observed hour. */
        return FactScorer.ApplyThresholdFormula(fact.Value, DeadlockWarnPerHour, DeadlockCriticalPerHour);
    }
}
