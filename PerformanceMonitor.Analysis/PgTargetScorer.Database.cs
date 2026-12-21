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
/// <c>pg_database</c>: the per-database counter facts from the one <c>pg_database_stats</c> read. <c>PG_TPS</c> is
/// context (0), and <c>PG_DEADLOCK_RATE</c> grades deadlocks per observed hour. <c>PG_HIT_RATIO</c> is declared and never
/// emitted (the hit ratio is an arm of <c>PG_BUFFER_CACHE_PRESSURE</c>) and scores 0 should a row carry the key.
///
/// <para>The two deadlock bars are the alert band's, and the lineage is MEASURED:
/// <c>ServerHealthThresholds.DeadlockWarnPerHourDefault</c> / <c>DeadlockCriticalPerHourDefault</c>
/// (<c>PerformanceMonitor.Common/ServerHealthBands.cs</c>, #3368). The fleet card bands a PostgreSQL server's
/// <c>FleetPgDeadlockSql</c> difference on the same tiers (<c>DarlingFleetReader</c>), so the analysis rate and the card
/// a reader is sent to agree. The values are repeated rather than bound because this assembly references nothing (see
/// <c>PostgresOutagePredictorThresholds</c>), and <c>PgTargetTempTests</c> pins the two pairs equal, as
/// <c>FactScorerTests</c> does for the SQL Server <c>DEADLOCKS</c> arm. The #3691 calibration on Aurora PostgreSQL found
/// both tiers inside that population's empty interval, so the first-occurrence anomaly
/// (<c>ANOMALY_PG_DEADLOCK_RATE</c>) is the detector that fires there. The stock-PostgreSQL population is not yet
/// measured.</para>
///
/// <para>The alert's <c>pg_count_threshold</c> is a different instrument on a different source: the PostgreSQL deadlock
/// ALERT counts <c>pg_deadlocks</c> rows (the log capture). It is not shared here, and the advice says how the two can
/// disagree.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* ── metadata keys the collector stamps and the advice reads ── */

    public const string TpsCommitsKey = "xact_commit";
    public const string TpsRollbacksKey = "xact_rollback";
    public const string TpsRollbackShareKey = "rollback_share";
    /// <summary>Transactions per observed second over the first and second half of the window, and their difference
    /// (second minus first). A reader's figure stamped on <c>PG_TPS</c>. The offered-vs-delivered co-fire
    /// (<c>PgTargetScorer.Sessions.cs</c>) reads the anomaly PAIR instead (#3747), because the raw in-window trend is noise.
    /// Absent when only one half of the window was observed.</summary>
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
    /// CRITICAL band for <c>PG_CHECKSUM_FAILURES</c> (#12130): the house scale's CRITICAL and notify floor (<c>FactScorer</c>).
    /// Engine-defined and categorical, since the counter moves only when a page read failed verification.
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
    /// <see cref="ParallelWorkerStarvationShare"/> and at least <see cref="ParallelWorkerStarvationMinimumUnlaunched"/>
    /// workers went unlaunched, 0 below either bar. <c>threshold_lineage = 0</c>: both bars are chosen.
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
    /// <c>PG_LOG_TOO_MANY_CONNECTIONS</c>, <c>PG_LOG_FORK_FAILED</c>): the engine refused work because a resource ran out,
    /// so one event in the window is the finding. Engine-defined, no measured bar.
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
    /// <c>PG_DEADLOCK_RATE</c> through the shared formula on the alert band's two tiers. <c>PG_TPS</c> and any other
    /// <c>pg_database</c> key are context (0) and carry no stamp. Stamps <c>threshold_lineage = 1</c>: 0 means at least one
    /// chosen bar decided and 1 means every deciding bar is measured or engine-defined (#3691), so a reader of
    /// <c>get_analysis_facts</c> sees the verdict instead of inferring it from an absent key.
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
