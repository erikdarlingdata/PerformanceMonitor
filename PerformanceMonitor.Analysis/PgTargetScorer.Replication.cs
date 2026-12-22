/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_replication</c>: replication lag and slot retention (#3691). <c>PG_REPLICATION_LAG</c> comes from
/// <c>pg_replication_stats</c>, <c>PG_SLOT_RETENTION</c> / <c>PG_SLOT_XMIN</c> from <c>pg_replication_slot_stats</c>.
///
/// <para>Every Tier-0 slot alert bar comes from <see cref="PostgresOutagePredictorThresholds"/>, so alert and scorer agree.
/// <c>SlotRetainedWalWarningBytes</c> is also the absolute lag arm: unreplayed WAL is WAL a slotted primary retains.
/// A terminal <c>wal_status</c> is Critical at any size, and the slot-xmin bars are the xmin family's
/// (<c>PgTargetScorer.Vacuum.cs</c>). The drift arm (<see cref="ReplayLagDriftMultiple"/>) is unmeasured, so a fact that
/// consults it carries <c>threshold_lineage = 0</c>. The noise floor under it and the anomaly detector is PostgreSQL's
/// default <c>wal_segment_size</c>.</para>
///
/// <para>The replication collectors run every five minutes, so every fact states its own
/// <c>samples_in_window</c> / <c>collections_in_window</c>, never the one-minute <c>pg_database_stats</c> coverage.</para>
///
/// <para>The metadata keys below are the whole interface with <c>PgTargetFactCollector.Replication.cs</c> and the advice
/// partial. A missing key reads as 0, so every gate here does not fire.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* ── PG_REPLICATION_LAG ── */

    /// <summary>Metadata key: the worst standby's window peak <c>replay_bytes_behind</c> — the fact's Value.</summary>
    public const string LagPeakBytesKey = "replay_bytes_behind_peak";
    /// <summary>Metadata key: the same standby's LATEST <c>replay_bytes_behind</c>.</summary>
    public const string LagLatestBytesKey = "replay_bytes_behind_latest";
    /// <summary>Metadata key: mean <c>replay_bytes_behind</c> over the first half of the window's span (by the
    /// series' own timestamps, not the nominal window). Absent when the drift is not computable.</summary>
    public const string LagFirstHalfMeanBytesKey = "replay_bytes_first_half_mean";
    /// <summary>Metadata key: mean <c>replay_bytes_behind</c> over the second half of the span.</summary>
    public const string LagSecondHalfMeanBytesKey = "replay_bytes_second_half_mean";
    /// <summary>Metadata key: 1 when both half-means exist (the span held samples on both sides of its midpoint),
    /// 0 when the window was one collection wide or the standby appeared in one half only.</summary>
    public const string LagDriftComputableKey = "drift_computable";
    /// <summary>Metadata key: the drift ratio the scorer graded — second-half mean over first-half mean, or over
    /// <see cref="ReplayLagNoiseFloorBytes"/> when the first half was caught up (see <see cref="ScoreReplicationLag"/>).</summary>
    public const string LagDriftRatioKey = "drift_ratio";
    /// <summary>Metadata key: 1 when the drift arm fired (the design's "drifting", against "steady").</summary>
    public const string LagDriftingKey = "lag_drifting";
    /// <summary>Metadata key: which stage is furthest behind at the latest sample — <see cref="LagStageSent"/> …
    /// <see cref="LagStageReplay"/>. A gap that is largest at <c>sent</c> is the network or the primary's sender;
    /// at <c>replay</c> it is the standby's apply path (the D7 delivered-vs-offered reading).</summary>
    public const string LagStageKey = "stage_behind";
    /// <summary>Metadata key: the bytes behind at <see cref="LagStageKey"/>'s stage.</summary>
    public const string LagStageBytesKey = "stage_behind_bytes";
    /// <summary>Metadata key: <c>sync_state</c> encoded by <see cref="SyncStateCode"/>.</summary>
    public const string LagSyncStateKey = "sync_state";
    /// <summary>Metadata key: 1 when the standby's latest <c>state</c> is <c>streaming</c>; 0 for catchup / startup
    /// / backup / stopping.</summary>
    public const string LagStandbyStreamingKey = "standby_streaming";
    /// <summary>Metadata key: 1 when the engine reported <c>replay_lag_ms</c> on at least one sample. The measured
    /// managed flavour reports bytes only (<c>replay_lag_ms</c> NULL on every row, 2026-09-19), so bytes are the
    /// primary quantity and milliseconds ride as metadata when present.</summary>
    public const string LagMsReportedKey = "lag_ms_reported";
    /// <summary>Metadata key: latest <c>replay_lag_ms</c>; present only when reported.</summary>
    public const string LagReplayMsLatestKey = "replay_lag_ms_latest";
    /// <summary>Metadata key: window peak <c>replay_lag_ms</c>; present only when reported.</summary>
    public const string LagReplayMsPeakKey = "replay_lag_ms_peak";
    /// <summary>Metadata key: rows the worst standby had in the window (its own sample count).</summary>
    public const string LagSamplesKey = "samples_in_window";
    /// <summary>Metadata key: distinct collection times the replication collector wrote in the window.</summary>
    public const string LagCollectionsKey = "collections_in_window";
    /// <summary>Metadata key: distinct standbys seen in the window (the fact names the worst).</summary>
    public const string LagStandbysKey = "standbys_in_window";
    /// <summary>Metadata key: hours from the first to the last replication sample in the window.</summary>
    public const string LagSpanHoursKey = "span_hours";
    /// <summary>Metadata key: distinct slots the SLOT collector observed in the window — stamped by the slot read
    /// so the lag advice can say "no slot state was observed" (0: a standby without a slot, or the slot collector
    /// not running) rather than leave the absence of the slot facts ambiguous.</summary>
    public const string LagSlotsObservedKey = "slots_observed_in_window";
    /// <summary>Metadata key (#4759): 1 when the fact's standby was GONE by the window's end — its last row older than
    /// twice the replication table's cadence before it (the collector's read decides) — so its state, latest gap and
    /// sync weighting describe the past, not now; 0 for a standby still reporting.</summary>
    public const string LagStandbyGoneKey = "standby_gone";
    /// <summary>Metadata key (#4759): minutes from the fact's standby's LAST row to the window's end — the age of every
    /// "latest" figure on the fact (<see cref="XminMinutesSinceLastHolderKey"/> is the same measure for the holder).</summary>
    public const string LagMinutesSinceLastSeenKey = "minutes_since_last_seen";
    /// <summary>Metadata key (#4761): 1 when the slot's last row is older than twice the slot table's cadence before the
    /// window's end (the same rule as <see cref="LagStandbyGoneKey"/>) — the slot was dropped or is no longer reported, so
    /// its retained WAL and horizon describe the past and it grades nothing.</summary>
    public const string SlotGoneKey = "slot_gone";
    /// <summary>Metadata key (#4761): minutes from the slot's last row to the window's end.</summary>
    public const string SlotMinutesSinceLastSeenKey = "minutes_since_last_seen";

    /// <summary><see cref="LagStageKey"/> codes: the four stages <c>pg_stat_replication</c> reports, in pipeline order.</summary>
    public const int LagStageSent = 0;
    public const int LagStageWrite = 1;
    public const int LagStageFlush = 2;
    public const int LagStageReplay = 3;

    /// <summary>
    /// The noise floor under the drift arm and the anomaly detector's magnitude floor: PostgreSQL's default
    /// <c>wal_segment_size</c>, 16 MB. engine-defined: WAL is shipped and replayed a segment at a time. The segment
    /// size is an <c>initdb</c> option this fact does not read.
    /// </summary>
    public const long ReplayLagNoiseFloorBytes = 16L * 1024 * 1024;

    /// <summary>
    /// The drift arm's CONCERNING multiple: the second-half mean of <c>replay_bytes_behind</c> more than twice the
    /// first-half mean, with the second half at least <see cref="ReplayLagNoiseFloorBytes"/>. unmeasured: chosen,
    /// the measured fleet has too few standbys to calibrate (#3691). A fact graded through it carries
    /// <c>threshold_lineage = 0</c>.
    /// </summary>
    public const double ReplayLagDriftMultiple = 2.0;

    /// <summary>
    /// The drift arm's CRITICAL multiple: ten times within one window. Lineage: <b>unmeasured</b> — chosen, not
    /// measured; calibrate against <c>pg_replication_stats</c> before the next release (n = 1 today).
    /// </summary>
    public const double ReplayLagDriftCriticalMultiple = 10.0;

    /// <summary>
    /// The <c>ANOMALY_PG_REPLICATION_LAG</c> detector's magnitude floor on the trusted (z) path, an alias of
    /// <see cref="ReplayLagNoiseFloorBytes"/> so the anomaly and its fact share one floor. Declared here because
    /// <c>AnomalyThresholds</c>' PostgreSQL block is pinned by a hand list (<c>PgTargetAnomalyTests</c>). engine-defined.
    /// </summary>
    public const double PgReplayLagBytesFloor = ReplayLagNoiseFloorBytes;

    /// <summary>
    /// The detector's absolute-fallback bar on an untrustworthy baseline: the slot alert's
    /// <see cref="PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes"/> by reference, so a young store's
    /// lag anomaly fires where the alert would page. engine-defined by reference (#3691 D9).
    /// </summary>
    public const double PgReplayLagBytesFallback = PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes;

    /* ── PG_SLOT_RETENTION ── */

    /// <summary>Metadata key: latest <c>retained_wal_bytes</c> of the worst slot — the fact's Value.</summary>
    public const string SlotRetainedBytesKey = "retained_wal_bytes";
    /// <summary>Metadata key: the same slot's earliest <c>retained_wal_bytes</c> in the window.</summary>
    public const string SlotFirstRetainedBytesKey = "first_retained_wal_bytes";
    /// <summary>Metadata key: latest minus earliest — the alert's <c>RetainedWalGrowthBytes</c>; positive is growing.</summary>
    public const string SlotGrowthBytesKey = "retained_growth_bytes";
    /// <summary>Metadata key: growth per hour over the slot's own span; absent when the span is zero.</summary>
    public const string SlotGrowthBytesPerHourKey = "retained_growth_bytes_per_hour";
    /// <summary>Metadata key: hours from the slot's first to last sample in the window.</summary>
    public const string SlotSpanHoursKey = "span_hours";
    /// <summary>Metadata key: 1 when <c>is_active</c> at the latest sample.</summary>
    public const string SlotActiveKey = "slot_active";
    /// <summary>Metadata key: 1 when <c>inactive_since</c> was reported (PostgreSQL 17+ column; NULL on older majors
    /// and on an active slot).</summary>
    public const string SlotInactiveSinceKnownKey = "inactive_since_known";
    /// <summary>Metadata key: hours from <c>inactive_since</c> to the window end; present only when known.</summary>
    public const string SlotInactiveHoursKey = "inactive_hours";
    /// <summary>Metadata key: <c>wal_status</c> encoded by <see cref="WalStatusCode"/>.</summary>
    public const string SlotWalStatusKey = "wal_status";
    /// <summary>Metadata key: 1 when <c>max_slot_wal_keep_size</c> is set (the store's <c>safe_wal_size_bytes</c> is
    /// not the −1 sentinel); 0 means retention is unbounded, the shipped default.</summary>
    public const string SlotKeepSizeSetKey = "max_slot_wal_keep_size_set";
    /// <summary>Metadata key: <c>safe_wal_size_bytes</c> — WAL the slot may still retain before invalidation;
    /// present only when <see cref="SlotKeepSizeSetKey"/> is 1.</summary>
    public const string SlotSafeWalBytesKey = "safe_wal_size_bytes";
    /// <summary>Metadata key: 1 for a logical slot, 0 for physical.</summary>
    public const string SlotLogicalKey = "slot_logical";
    /// <summary>Metadata key: 1 when the slot's <c>conflicting</c> flag was set (a logical slot invalidated by a
    /// recovery conflict, PostgreSQL 16+).</summary>
    public const string SlotConflictingKey = "slot_conflicting";
    /// <summary>Metadata key: the arm that graded the slot — 0 none, 1 over the byte bar (Warning), 2 inactive AND
    /// growing over the bar (Critical, the disk-fill emergency), 3 a terminal <c>wal_status</c> (Critical, any size).</summary>
    public const string SlotArmKey = "graded_arm";
    /// <summary>Metadata key: distinct slots in the window (the fact names the worst).</summary>
    public const string SlotsInWindowKey = "slots_in_window";
    /// <summary>Metadata key: how many of them graded above 0.</summary>
    public const string SlotsGradedKey = "slots_graded";
    /// <summary>Metadata key: rows the worst slot had in the window.</summary>
    public const string SlotSamplesKey = "samples_in_window";

    /// <summary><see cref="SlotWalStatusKey"/> codes, in the engine's own order of alarm.</summary>
    public const int WalStatusUnknown = 0;
    public const int WalStatusReserved = 1;
    public const int WalStatusExtended = 2;
    public const int WalStatusUnreserved = 3;
    public const int WalStatusLost = 4;

    /* ── PG_SLOT_DECODING_SPILL (#12755) ── */

    /// <summary>Spilled bytes in the window below which a slot grades nothing. unmeasured: chosen, not measured.</summary>
    public const long SlotSpillFloorBytes = 1L << 30;
    /// <summary>Spilled bytes over decoded bytes below which a slot grades nothing. unmeasured: chosen, not measured.</summary>
    public const double SlotSpillShareFloor = 0.25;

    public const string SlotSpillBytesKey = "spill_bytes";
    public const string SlotDecodedBytesKey = "decoded_bytes";
    public const string SlotStreamedBytesKey = "streamed_bytes";
    public const string SlotSpillShareKey = "spilled_share";
    public const string SlotSpillTxnsKey = "spill_txns";
    public const string SlotTotalTxnsKey = "total_txns";
    public const string SlotSpillResetsKey = "counter_resets";
    /// <summary>Metadata key: <c>logical_decoding_work_mem</c> in kB from the newest config snapshot; absent when none was read.</summary>
    public const string SlotDecodingWorkMemKbKey = "logical_decoding_work_mem_kb";

    /// <summary>Whether a slot's window spill is both a real amount and a clear share of what it decoded.</summary>
    public static bool IsSlotSpill(double spilledBytes, double share) =>
        spilledBytes >= SlotSpillFloorBytes && share >= SlotSpillShareFloor;

    private static double ScoreSlotDecodingSpill(Fact fact) =>
        IsSlotSpill(fact.Metadata.GetValueOrDefault(SlotSpillBytesKey, fact.Value), fact.Metadata.GetValueOrDefault(SlotSpillShareKey))
            ? 0.5
            : 0.0;

    /* ── PG_SLOT_XMIN ── */

    /// <summary>Metadata key: the greater of the slot's <c>xmin_age</c> and <c>catalog_xmin_age</c> at the latest
    /// sample — the fact's Value.</summary>
    public const string SlotXminAgeKey = "xmin_age";
    /// <summary>Metadata key: the slot's <c>xmin_age</c> (physical slots, and logical ones with feedback).</summary>
    public const string SlotXminPhysicalAgeKey = "slot_xmin_age";
    /// <summary>Metadata key: the slot's <c>catalog_xmin_age</c> (logical decoding's catalog horizon).</summary>
    public const string SlotXminCatalogAgeKey = "catalog_xmin_age";
    /// <summary>Metadata key: 1 when the catalog horizon is the older of the two (the CDC / logical-subscriber shape).</summary>
    public const string SlotXminArmIsCatalogKey = "xmin_arm_is_catalog";
    /// <summary>Metadata key: rows the slot had in the window — the persistence denominator.</summary>
    public const string SlotXminSamplesKey = "samples_in_window";
    /// <summary>Metadata key: rows in which the slot's older horizon sat at or above the shared xmin bar.</summary>
    public const string SlotXminObservationsAboveKey = "observations_above_threshold";
    /// <summary>Metadata key: 1 when the identity arm held (age at the bar, majority of the slot's own samples above
    /// it, at least the minimum observations) — the xmin alert's chronic-holder shape applied to a slot.</summary>
    public const string SlotXminIdentityArmKey = "identity_arm";

    /// <summary>
    /// Layer-1 base severity for the replication family. One arm per key; an unknown key under this source is 0.
    /// </summary>
    private static partial double ScoreReplicationFact(Fact fact) => fact.Key switch
    {
        PgTargetFactKeys.ReplicationLag => ScoreReplicationLag(fact),
        PgTargetFactKeys.SlotRetention => ScoreSlotRetention(fact),
        PgTargetFactKeys.SlotXmin => ScoreSlotXmin(fact),
        PgTargetFactKeys.SlotDecodingSpill => ScoreSlotDecodingSpill(fact),
        _ => 0.0,
    };

    /// <summary>
    /// Two arms, the worse taken. Absolute: the window peak at or past the slot alert's byte bar scores 0.5 flat. Drift:
    /// second-half mean over first-half mean at <see cref="ReplayLagDriftMultiple"/> scores 0.5, ramping to 1.0 at
    /// <see cref="ReplayLagDriftCriticalMultiple"/>, only when the second half is at least one WAL segment. A first-half mean
    /// of 0 makes the ratio the second-half mean in segments. <c>ANOMALY_PG_REPLICATION_LAG</c> judges against baseline.
    /// </summary>
    private static double ScoreReplicationLag(Fact fact)
    {
        var peak = fact.Metadata.GetValueOrDefault(LagPeakBytesKey, fact.Value);

        /* engine-defined (shared with the slot alert, D9): PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes
           by reference — unreplayed WAL on a standby is retained WAL on its primary; 0.5 is the alert's Warning. */
        var absolute = peak >= PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes ? 0.5 : 0.0;

        var drift = 0.0;
        fact.Metadata[LagDriftingKey] = 0;
        if (fact.Metadata.GetValueOrDefault(LagDriftComputableKey) >= 1)
        {
            var first = fact.Metadata.GetValueOrDefault(LagFirstHalfMeanBytesKey);
            var second = fact.Metadata.GetValueOrDefault(LagSecondHalfMeanBytesKey);
            /* engine-defined: ReplayLagNoiseFloorBytes (one default WAL segment) is the floor and the caught-up
               denominator. unmeasured: ReplayLagDriftMultiple / ReplayLagDriftCriticalMultiple grade the ratio —
               the fact carries threshold_lineage = 0 whenever this arm was consulted. */
            var ratio = first > 0 ? second / first : second / ReplayLagNoiseFloorBytes;
            fact.Metadata[LagDriftRatioKey] = ratio;
            fact.Metadata["threshold_lineage"] = 0;
            if (second >= ReplayLagNoiseFloorBytes && ratio > ReplayLagDriftMultiple)
            {
                fact.Metadata[LagDriftingKey] = 1;
                drift = FactScorer.ApplyThresholdFormula(ratio, ReplayLagDriftMultiple, ReplayLagDriftCriticalMultiple);
            }
        }

        return Math.Max(absolute, drift);
    }

    /// <summary>
    /// The same walk as <c>PostgresAlertEvaluator.EvaluateSlot</c>: a terminal <c>wal_status</c> is Critical at any size,
    /// over the byte bar and inactive and growing is Critical (disk fill), else over the bar is Warning. Public for the
    /// collector's slot choice, and <c>PgTargetReplicationTests</c> pins it against the evaluator.
    /// </summary>
    public static (double Severity, int Arm) GradeSlotRetention(long retainedWalBytes, int walStatus, bool isActive, long growthBytes)
    {
        var terminal = walStatus is WalStatusUnreserved or WalStatusLost;
        /* engine-defined (shared with the slot alert, D9): PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes by reference. */
        var overBytes = retainedWalBytes >= PostgresOutagePredictorThresholds.SlotRetainedWalWarningBytes;

        if (terminal)
            return (1.0, 3);
        if (!overBytes)
            return (0.0, 0);
        /* engine-defined: the alert's Critical condition — inactive, growing, over the bar. */
        if (!isActive && growthBytes > 0)
            return (1.0, 2);
        return (0.5, 1);
    }

    /// <summary>One fact per server carrying the worst slot; graded through <see cref="GradeSlotRetention"/>.</summary>
    private static double ScoreSlotRetention(Fact fact)
    {
        /* #4761: a slot whose rows stopped well before the window's end is gone (dropped): the pile it once retained is
           not a disk-fill emergency now, so it never grades Critical (or anything) from its last row. */
        if (fact.Metadata.GetValueOrDefault(SlotGoneKey) >= 1)
        {
            fact.Metadata[SlotArmKey] = 0;
            return 0.0;
        }

        var (severity, arm) = GradeSlotRetention(
            (long)fact.Metadata.GetValueOrDefault(SlotRetainedBytesKey, fact.Value),
            (int)fact.Metadata.GetValueOrDefault(SlotWalStatusKey),
            fact.Metadata.GetValueOrDefault(SlotActiveKey) >= 1,
            (long)fact.Metadata.GetValueOrDefault(SlotGrowthBytesKey));
        fact.Metadata[SlotArmKey] = arm;
        return severity;
    }

    /// <summary>
    /// The xmin alert's identity arm on a slot's horizon: the older of <c>xmin_age</c> and <c>catalog_xmin_age</c> at the
    /// warning bar in a majority of enough samples, since one high sample is only a lagging consumer. Base 0.5, ramping to
    /// 1.0 at <c>autovacuum_freeze_max_age</c> (flat 0.5 when unknown), the same ramp as <c>PG_XMIN_HOLD</c>.
    /// </summary>
    private static double ScoreSlotXmin(Fact fact)
    {
        /* #4761: a gone slot pins no horizon now. */
        if (fact.Metadata.GetValueOrDefault(SlotGoneKey) >= 1)
        {
            fact.Metadata[SlotXminIdentityArmKey] = 0;
            return 0.0;
        }

        var age = (long)fact.Metadata.GetValueOrDefault(SlotXminAgeKey, fact.Value);
        var samples = fact.Metadata.GetValueOrDefault(SlotXminSamplesKey);
        var above = fact.Metadata.GetValueOrDefault(SlotXminObservationsAboveKey);

        /* engine-defined: the three gates are the shared PostgresOutagePredictorThresholds symbols the xmin alert's
           identity arm applies (age bar, majority fraction, minimum observations). */
        var identityArm = age >= PostgresOutagePredictorThresholds.XminAgeWarningThreshold
            && samples >= PostgresOutagePredictorThresholds.XminMinimumObservations
            && samples > 0
            && above / samples >= PostgresOutagePredictorThresholds.XminPersistenceFraction;

        fact.Metadata[SlotXminIdentityArmKey] = identityArm ? 1 : 0;
        if (!identityArm)
            return 0.0;

        /* engine-defined: concerning = the shared xmin warning age; critical = the server's own
           autovacuum_freeze_max_age when known and above it. Flat 0.5 otherwise. */
        var freezeMaxAge = fact.Metadata.GetValueOrDefault(XminFreezeMaxAgeKey);
        if (freezeMaxAge <= PostgresOutagePredictorThresholds.XminAgeWarningThreshold)
            return 0.5;

        return FactScorer.ApplyThresholdFormula(age, PostgresOutagePredictorThresholds.XminAgeWarningThreshold, freezeMaxAge);
    }

    /// <summary>Encodes <c>pg_replication_slots.wal_status</c>; anything unrecognised is <see cref="WalStatusUnknown"/>.</summary>
    public static int WalStatusCode(string? walStatus) => walStatus?.Trim().ToLowerInvariant() switch
    {
        "reserved" => WalStatusReserved,
        "extended" => WalStatusExtended,
        "unreserved" => WalStatusUnreserved,
        "lost" => WalStatusLost,
        _ => WalStatusUnknown,
    };

    /// <summary>Decodes <see cref="WalStatusCode"/> for prose.</summary>
    public static string WalStatusName(double code) => (int)code switch
    {
        WalStatusReserved => "reserved",
        WalStatusExtended => "extended",
        WalStatusUnreserved => "unreserved",
        WalStatusLost => "lost",
        _ => "unknown",
    };

    /// <summary><see cref="LagSyncStateKey"/> codes for <c>pg_stat_replication.sync_state</c>.</summary>
    public const int SyncStateUnknown = -1;
    public const int SyncStateAsync = 0;
    public const int SyncStateSync = 1;
    public const int SyncStateQuorum = 2;
    public const int SyncStatePotential = 3;

    /// <summary>Encodes <c>sync_state</c>; anything unrecognised is <see cref="SyncStateUnknown"/>.</summary>
    public static int SyncStateCode(string? syncState) => syncState?.Trim().ToLowerInvariant() switch
    {
        "async" => SyncStateAsync,
        "sync" => SyncStateSync,
        "quorum" => SyncStateQuorum,
        "potential" => SyncStatePotential,
        _ => SyncStateUnknown,
    };

    /// <summary>Decodes <see cref="SyncStateCode"/> for prose.</summary>
    public static string SyncStateName(double code) => (int)code switch
    {
        SyncStateAsync => "async",
        SyncStateSync => "sync",
        SyncStateQuorum => "quorum",
        SyncStatePotential => "potential",
        _ => "unknown",
    };

    /// <summary>Decodes <see cref="LagStageKey"/> for prose.</summary>
    public static string LagStageName(double code) => (int)code switch
    {
        LagStageSent => "sent",
        LagStageWrite => "write",
        LagStageFlush => "flush",
        _ => "replay",
    };

    /// <summary>
    /// Layer-2 amplifiers for the replication family, each a co-fire read from the fact set. Boost values are chosen, not
    /// measured. Every predicate reads the sibling's <see cref="Fact.BaseSeverity"/>, never its <see cref="Fact.Severity"/>.
    ///
    /// <para>The WAL-volume co-fire reads <c>ANOMALY_PG_WAL_VOLUME</c>, not <c>PG_WAL_VOLUME_SHIFT</c>: the shift is a
    /// context fact with base severity 0, so <c>BaseSeverity &gt; 0</c> on it is never true.</para>
    /// </summary>
    private static partial List<AmplifierDefinition> ReplicationAmplifiers(string key) => key switch
    {
        PgTargetFactKeys.ReplicationLag => ReplicationLagAmplifiers(),
        PgTargetFactKeys.SlotRetention => SlotRetentionAmplifiers(),
        PgTargetFactKeys.SlotXmin => SlotXminAmplifiers(),
        _ => [],
    };

    private static List<AmplifierDefinition> ReplicationLagAmplifiers() =>
    [
        new()
        {
            Description = "PG_SLOT_RETENTION co-fired: the primary is retaining the WAL this standby has not replayed; the lag is also a disk-fill path",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.SlotRetention, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "ANOMALY_PG_REPLICATION_LAG co-fired, against this server's own hour-of-week baseline the lag is anomalous, not this standby's routine distance",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AnomalyReplicationLag, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "The standby is SYNCHRONOUS (sync_state sync or quorum): its lag is commit latency on the primary, not only staleness on the replica",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            /* #4759: a standby that already left holds no commit back, so its old sync_state adds nothing. */
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.ReplicationLag, out var f)
                && f.Metadata.GetValueOrDefault(LagStandbyGoneKey) < 1
                && f.Metadata.GetValueOrDefault(LagSyncStateKey, SyncStateUnknown) is SyncStateSync or SyncStateQuorum,
        },
        new()
        {
            Description = "ANOMALY_PG_WAL_VOLUME co-fired: the primary is writing more WAL than its own hour-of-week baseline; the standby is being offered more than it can apply",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AnomalyWalVolume, out var f) && f.BaseSeverity > 0,
        },
    ];

    private static List<AmplifierDefinition> SlotRetentionAmplifiers() =>
    [
        new()
        {
            Description = "PG_SLOT_XMIN co-fired, a slot is pinning the xmin horizon as well as the disk: the two independent ways an abandoned slot takes a server down, both present",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.SlotXmin, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "PG_REPLICATION_LAG co-fired: a connected standby is behind too; the retained WAL has a consumer that is not keeping up rather than none at all",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.ReplicationLag, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "ANOMALY_PG_WAL_VOLUME co-fired: the primary is writing more WAL than its own hour-of-week baseline, so the pile behind this slot grows faster than its history says",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AnomalyWalVolume, out var f) && f.BaseSeverity > 0,
        },
    ];

    private static List<AmplifierDefinition> SlotXminAmplifiers() =>
    [
        new()
        {
            Description = "PG_XMIN_HOLD co-fired with a replication-slot holder: the vacuum family's own read attributes the cluster's horizon to a slot",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.XminHold, out var f) && f.BaseSeverity > 0
                && PgTargetAdvice.HolderSourceName(f.Metadata.GetValueOrDefault(XminHolderSourceKey)) is "replication_slot" or "replication_slot_catalog",
        },
        new()
        {
            Description = "PG_AUTOVACUUM_BACKLOG co-fired, tables are past their trigger line and staying there: dead tuples newer than the slot's horizon cannot be removed",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "PG_WRAPAROUND_TREND co-fired: the held horizon is already showing as a freeze age autovacuum cannot bring down",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.WraparoundTrend, out var f) && f.BaseSeverity > 0,
        },
    ];
}
