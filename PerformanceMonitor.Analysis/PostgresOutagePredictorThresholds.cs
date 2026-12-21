/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The bars the three Tier-0 PostgreSQL outage predictors grade on (transaction-ID wraparound, xmin horizon, replication-slot
/// WAL retention), declared once and read by the alert evaluator (<c>PostgresAlertEvaluator</c>, which pages) and the
/// analysis scorer (<see cref="PgTargetScorer"/>, which narrates), so the surfaces agree (#3542). A source pin
/// (<c>PgTargetVacuumTests</c>) holds that neither consumer retypes a literal from this file.
/// <para>It lives here because <c>PerformanceMonitor.Analysis</c> references nothing, and a <c>Common</c> reference would drag
/// <c>ModelContextProtocol</c> and <c>CredentialManagement</c> into its closure. Alerting reaches this assembly transitively.
/// The evaluator's names are aliases of these constants.</para>
/// <para>Every value is derived from PostgreSQL's own mechanics, so there is no knob.</para>
/// </summary>
public static class PostgresOutagePredictorThresholds
{
    /* Wraparound. The wall is 2 billion transactions, but the number that matters first is the server's
       OWN autovacuum_freeze_max_age: at that age autovacuum force-starts a wraparound-prevention vacuum
       whether or not a table is otherwise due, so crossing it means the server has begun defending itself.
       Critical fires at 2x it, which on a stock 200-million setting is 400 million: comfortably clear of
       the 2-billion stop, but far enough past the engine's own line to mean its defence is not keeping up.
       Both are ratios of a setting the row carries, so a cluster tuned to 1.5 billion gets thresholds
       scaled to its own configuration rather than to a constant that would never fire for it.

       #2689: Warning used to fire at 90% of freeze_max_age unconditionally, and that is a ROUTINE operating
       point — every healthy database climbs to ~that age on every freeze cycle and is reset, the expected
       sawtooth. Firing there paged on essentially every healthy database, permanently (one fleet database
       re-fired the identical alert every ~5-minute cycle at 9% of the way to actual wraparound). The real
       risk is not "approaching freeze_max_age", it is "age has REACHED freeze_max_age and autovacuum is not
       bringing it back down" - i.e. the forced vacuum this crossing itself triggers is not winning. So the
       relative Warning arm now sits AT the setting (1.0x, the crossing point itself) and is gated by
       FreezingIsKeepingUp: a database sitting above its own setting but coming back down each cycle does not
       warn; one stuck at or above it, never seen lower within the window, does. */

    /// <summary>The relative Warning arm: age at (1.0×) <c>autovacuum_freeze_max_age</c>, gated on the
    /// counter NOT having come down from its window peak and on its having stayed at or over the line for
    /// <see cref="WraparoundWarningSustainedMinutes"/> — the crossing point itself, held, not an approach.</summary>
    public const double WraparoundWarningFractionOfFreezeMaxAge = 1.0;

    /// <summary>
    /// Minutes a counter must have stayed at or over its setting before the relative Warning fires. The forced anti-wraparound
    /// vacuum starts at the setting and on a healthy server brings the age back under the line within the hour, so the first sample
    /// over it is normal work. Measured from the first sample over the line after the last one under it. Shared by the alert and
    /// the scorer.
    /// </summary>
    public const int WraparoundWarningSustainedMinutes = 60;

    /// <summary>The relative Critical arm: age at twice the setting — far enough past the engine's own
    /// line to mean the forced vacuum it triggered is not keeping up.</summary>
    public const double WraparoundCriticalMultipleOfFreezeMaxAge = 2.0;

    /// <summary>
    /// The 32-bit comparison space both counters age within — the same denominator the collector stores its
    /// percentages against, so the alert and <c>pct_toward_wraparound</c> can never disagree.
    /// </summary>
    public const long WraparoundCeiling = 2_147_483_648L;

    /// <summary>
    /// The absolute Critical arm, as a fraction of <see cref="WraparoundCeiling"/>: PostgreSQL's <c>vacuum_failsafe_age</c>
    /// (1.6B by default) is about 74.5% of the space. Matches the ladder <c>DarlingMcpPgWraparoundTools</c> classifies against.
    /// <para>The relative arm alone leaves Critical unreachable once the setting passes about 1.07B, because 2 x setting exceeds
    /// the 2^31 wall.</para>
    /// </summary>
    public const double WraparoundCriticalFractionOfCeiling = 0.745;

    /// <summary>
    /// #2689: an absolute early-Warning arm, one severity below <see cref="WraparoundCriticalFractionOfCeiling"/>. Past a setting
    /// of about 1.07B the relative Warning arm lands at or beyond the Critical arm. Unconditional (no FreezingIsKeepingUp gate):
    /// half the wraparound space is high enough that no healthy database reaches it.
    /// </summary>
    public const double WraparoundWarningFractionOfCeiling = 0.5;

    /* xmin horizon. 50 million transactions of held-back horizon is roughly where bloat becomes visible
       rather than theoretical on a busy database. The persistence gate is what makes it actionable: a
       holder seen in a majority of the window's observations is chronic, while one seen once is a query
       that ran long, and only the first is worth waking anyone for. */

    /// <summary>The held-back age at which an xmin holder becomes a finding, given persistence.</summary>
    public const long XminAgeWarningThreshold = 50_000_000;

    /// <summary>
    /// The majority fraction both persistence arms apply (#3537), over two denominators: the identity arm over collections that
    /// recorded any holder, the horizon arm over the window's real captures. No mechanics-derived number under 0.5 exists to
    /// anchor a lower line.
    /// </summary>
    public const double XminPersistenceFraction = 0.5;

    /// <summary>
    /// #3537: the floor under both persistence denominators. Below 5 observations one or two sightings clear 50%, which would
    /// fire the identity arm on a single sample after quiet hours. At the 1-minute cadence three sightings span minutes.
    /// </summary>
    public const int XminMinimumObservations = 5;

    /* Replication slots. No byte threshold for the terminal states — `lost` and `unreserved` are failures
       that have already happened, at any size. For a slot merely retaining WAL, 10 GB is the point where
       an unbounded pile stops being noise on any volume worth monitoring; growth is what escalates it,
       since max_slot_wal_keep_size defaults to -1 and nothing will stop it. */

    /// <summary>Retained WAL behind a slot at which it becomes a finding; the terminal
    /// <c>wal_status</c> values fire at any size.</summary>
    public const long SlotRetainedWalWarningBytes = 10L * 1024 * 1024 * 1024;

    /* Standby replay lag (#12303). The stalled-standby fact (<c>StandbyStalledFinding</c>) and the Replication Lag alert judge the same standby on the same
       age and the same consecutive-sample count, so both aliases point here and neither copies a number. */

    /// <summary>The replay age, in seconds, past which a standby with WAL waiting to be applied counts as lagging. CHOSEN, not measured: five minutes is longer than a replay
    /// conflict wait (<c>max_standby_streaming_delay</c> defaults to 30 seconds) and a checkpoint on the standby, and short enough that a reader on it already sees stale data.
    /// A standby's <c>recovery_min_apply_delay</c> is added to it.</summary>
    public const double StandbyReplayLagSeconds = 300;

    /// <summary>How many consecutive samples a standby must stand over its bars before it counts: one sample can catch a few bytes of in-flight WAL on an idle primary or a
    /// receiver between restarts, and is not a stall. Fewer stored samples than this is no verdict.</summary>
    public const int StandbyPersistSamples = 3;
}
