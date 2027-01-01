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
/// <c>pg_sessions</c>: connection saturation (#3542). PostgreSQL refuses the connection (<c>too many clients</c>) where SQL Server
/// queues a worker, so the top band is 1.0. The ceiling is engine-defined, the bands measured (#3691).
/// <para>The numerator is <c>numbackends</c> (V133), or the exception-capture peak where rows lack the column.
/// The score is 0 below the warning band, since <see cref="FactScorer.ApplyThresholdFormula"/> would grade any positive value
/// and sibling predicates read <c>BaseSeverity &gt; 0</c> as fired.</para>
/// <para><c>PG_MONITORING_PERMISSIONS</c> replaces the ratio when most session rows are redacted.</para>
/// <para><c>PG_IDLE_IN_TRANSACTION</c> (#3691) grades duration only. A horizon age at or above
/// <see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/> escalates one band.
/// <c>horizon_age = -1</c> means pins nothing and must never escalate (V86). A redacted-majority window emits no idle fact
/// and stamps <c>idle_in_transaction_unobservable</c>.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>Metadata key: the longest <c>xact_duration_ms</c> of any idle-in-transaction row in the window — the
    /// number <see cref="IdleInTransactionWarningMs"/> grades (<see cref="Fact.Value"/> carries the same figure in
    /// seconds for the reader).</summary>
    public const string IdleInTransactionDurationMsKey = "max_xact_duration_ms";

    /// <summary>Metadata key: the longest holder's <c>horizon_age</c> as the V86 collector stored it — the age of
    /// the xid / xmin the session pins, or <c>-1</c> when it pins nothing (a READ COMMITTED reader, an UPDATE that
    /// matched no rows). The escalation asks for
    /// <see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/>, so the sentinel never escalates.</summary>
    public const string IdleInTransactionHolderHorizonAgeKey = "holder_horizon_age";

    /// <summary>Metadata key: how long ONE transaction of the longest holder's identity was seen with a horizon age, from its first
    /// to its last sighting. It is the identity's newest hold. Absent when the identity never held.</summary>
    public const string IdleInTransactionHorizonHoldMsKey = "horizon_hold_ms";

    /// <summary>Metadata key: seconds from that hold's last sighting to the window's end. Absent when the identity never held.</summary>
    public const string IdleInTransactionHorizonHoldLastSeenAgeKey = "horizon_hold_last_seen_age_s";

    /// <summary>Metadata key: the most captures in the window any ONE holder identity (<c>application_name</c> +
    /// <c>username</c> + <c>database_name</c>) was seen over the duration floor in — the chronic-holder witness the
    /// recurrence amplifier reads.</summary>
    public const string IdleInTransactionRecurringCapturesKey = "recurring_captures";

    /// <summary>Metadata stamp (0 / 1) the scorer writes: whether the horizon age lifted the grade one band.</summary>
    public const string IdleInTransactionHorizonEscalatedKey = "horizon_escalated";

    /// <summary>Metadata stamp on <see cref="PgTargetFactKeys.MonitoringPermissions"/>: the idle-in-transaction
    /// read was NOT attempted because the window's stored rows were majority-redacted (state is a privileged
    /// column) — the family's silence on parked transactions is the login's, not the server's.</summary>
    public const string IdleInTransactionUnobservableKey = "idle_in_transaction_unobservable";

    /// <summary>
    /// Idle-in-transaction duration bars: CONCERNING at 60 s, CRITICAL at 10 min. measured: inside the empty interval (#3691),
    /// so stock PostgreSQL reads the same bar. The collector passes the warning value as the read's floor (<c>$4</c>).
    /// </summary>
    public const double IdleInTransactionWarningMs = 60_000;
    public const double IdleInTransactionCriticalMs = 600_000;

    /// <summary>
    /// Added to the duration grade when the longest holder's horizon age reaches
    /// <see cref="PostgresOutagePredictorThresholds.XminAgeWarningThreshold"/>, clamped at 1.0. A band, not an amplifier,
    /// because a parked transaction holding vacuum back is a worse fact.
    /// </summary>
    public const double IdleInTransactionHorizonEscalation = 0.5;

    /// <summary>
    /// Captures one holder identity must be over the floor in for the recurrence amplifier. unmeasured: chosen (#3691).
    /// An amplifier gate, not a base bar, so <c>threshold_lineage</c> does not move.
    /// </summary>
    public const double IdleInTransactionRecurrenceCaptures = 3;

    /// <summary>The boost recurrence adds (×1.2). unmeasured: chosen, not measured — calibrate against
    /// analysis_findings co-fire rates before the next release; not a bar, lineage unaffected.</summary>
    public const double IdleInTransactionRecurrenceBoost = 0.2;

    /// <summary>
    /// Saturation ratio bars: CONCERNING at 0.8, CRITICAL at 0.9. engine-defined denominator. measured: above the fleet maximum,
    /// in the empty interval (#3691). Aurora only, stock PostgreSQL not yet measured. <c>threshold_lineage = 1</c>.
    /// </summary>
    public const double ConnectionSaturationWarning = 0.8;
    public const double ConnectionSaturationCritical = 0.9;

    /// <summary>Metadata: which numerator the collector used (#3691). The capture peak is the fallback when the V133 column
    /// is missing or covers under <see cref="NumbackendsCoverageFloor"/> of samples (see <see cref="NumbackendsPartialKey"/>).
    /// Absent reads as 0.</summary>
    public const string SaturationNumeratorSourceKey = "numerator_source";

    /// <summary><see cref="SaturationNumeratorSourceKey"/> value: the numerator is <c>numbackends</c>.</summary>
    public const int SaturationNumeratorNumbackends = 1;

    /// <summary><see cref="SaturationNumeratorSourceKey"/> value: the numerator is the session captures' peak
    /// <c>total_sessions</c> — exception-driven, and biased a few points HIGH by the database-less background
    /// processes it counts.</summary>
    public const int SaturationNumeratorCapturePeak = 0;

    /// <summary>Metadata: the window's peak of <c>SUM(numbackends)</c> over the databases at one <c>collection_time</c>
    /// — the server's backends attached to a database at that instant. Present whenever at least one instant in the
    /// window carried the column, INCLUDING the partial-coverage fallback, so both readings are visible side by side
    /// with <c>peak_total_sessions</c>; absent when no row in the window has it (a pre-V133 store).</summary>
    public const string PeakNumbackendsKey = "peak_numbackends";

    /// <summary>Metadata: how many seconds before the window's end the <see cref="PeakNumbackendsKey"/> instant was
    /// — a different instant from <c>peak_age_s</c>, which stays the CAPTURE peak's age (the breakdown's instant).</summary>
    public const string NumbackendsPeakAgeKey = "numbackends_peak_age_s";

    /// <summary>Metadata: the distinct <c>collection_time</c>s in the window at which at least one database row carried
    /// a non-NULL <c>numbackends</c> (the shared-relations row is always NULL and does not count against an instant).</summary>
    public const string NumbackendsSamplesKey = "numbackends_samples";

    /// <summary>Metadata: the distinct <c>collection_time</c>s the window's <c>pg_database_stats</c> holds at all — the
    /// denominator <see cref="NumbackendsSamplesKey"/> is a coverage of.</summary>
    public const string DatabaseStatsSamplesKey = "database_stats_samples";

    /// <summary>Metadata stamp (0 / 1): 1 when the window had SOME <c>numbackends</c> instants but fewer than
    /// <see cref="NumbackendsCoverageFloor"/> of its samples — a store mid-migration, or a collector restarted onto the
    /// rung part-way through the window — so the collector fell back to the capture peak rather than call the
    /// window's peak off a series that covers less than half of it. 0 otherwise (full coverage, or none at all).</summary>
    public const string NumbackendsPartialKey = "numbackends_partial";

    /// <summary>
    /// The share of the window's <c>pg_database_stats</c> instants that must carry <c>numbackends</c> for it to be the
    /// saturation numerator, else the collector uses the capture peak and stamps <see cref="NumbackendsPartialKey"/>.
    /// One half is a definitional majority (the <see cref="RedactedShareMajority"/> shape): the column arrives with a
    /// rung and every later row has it, and a peak over half a window is the capture-peak undercount again.
    /// </summary>
    public const double NumbackendsCoverageFloor = 0.5;

    /// <summary>
    /// Share of redacted session rows at which <see cref="PgTargetFactKeys.MonitoringPermissions"/> replaces the ratio.
    /// A definitional majority: redaction is ownership-based, so the share sits near 1.0 or 0 with <c>pg_read_all_stats</c>.
    /// </summary>
    public const double RedactedShareMajority = 0.5;

    /// <summary>
    /// The base severity of <see cref="PgTargetFactKeys.MonitoringPermissions"/>: the story line
    /// (<c>InferenceEngine.MinimumSeverityThreshold</c>, 0.5, private so repeated here). Below it (the 0.4 advisory
    /// shape) a card roots only for <see cref="PgTargetFactKeys.ConfigAdvisoryRoots"/>, and this key is not in that
    /// list. At the line it roots a WARNING-band card and, with no amplifiers, never pages.
    /// </summary>
    public const double MonitoringPermissionsBase = 0.5;

    /// <summary>The boost a co-firing sibling adds to a saturation fact — see <see cref="SessionsAmplifiers"/>.
    /// unmeasured: chosen, not measured — calibrate against analysis_findings co-fire rates before the next
    /// release. A boost is not a bar the base was graded on, so it does not move the fact's threshold_lineage (1, off the
    /// measured bars above).</summary>
    public const double ConnectionSaturationCoFireBoost = 0.25;

    /// <summary>Metadata stamp (0 / 1) the offered-vs-delivered amplifier writes on
    /// <see cref="PgTargetFactKeys.ConnectionSaturation"/>: 1 when <c>ANOMALY_PG_SESSION_SPIKE</c> fired this pass and
    /// <c>ANOMALY_PG_TPS</c> did not. Stamped on every fired saturation fact, absent when the amplifier pass never
    /// reached it (base 0).</summary>
    public const string OfferedVsDeliveredKey = "offered_vs_delivered";

    /// <summary>Metadata: the session-count anomaly's peak over its bucket's robust centre (median when the bucket
    /// has one, else mean) — "connections rose to N× this hour's norm" in the advice. 0 when the anomaly is absent
    /// or did not fire, or when the bucket's centre is 0 (no ratio to state).</summary>
    public const string SessionSpikeRatioKey = "session_spike_ratio";

    /// <summary>Metadata: the TPS anomaly's peak over its bucket's robust centre, on the same terms as
    /// <see cref="SessionSpikeRatioKey"/>. 0 when no TPS anomaly fired — which is the shape the amplifier fires on.</summary>
    public const string TpsAnomalyRatioKey = "tps_anomaly_ratio";

    /// <summary>
    /// Boost on a fired saturation fact when the session anomaly fires but the TPS anomaly does not. Reads the baselined
    /// anomalies, not raw TPS, since routine bursts would amplify every batch job (#3691, #3584). unmeasured: chosen.
    /// </summary>
    public const double OfferedVsDeliveredBoost = 0.3;

    /// <summary>
    /// The share of the peak capture's sessions that were <c>idle in transaction</c> at or above which the pool is
    /// filled by parked connections rather than work. Read off the fact's own state breakdown. measured: above the
    /// fleet maximum idle-in-transaction share, in the empty interval (#3691). Aurora population, the stock-PostgreSQL
    /// population is not yet measured. The boost it applies is a separate, unmeasured constant.
    /// </summary>
    public const double IdleInTransactionShareBar = 0.25;

    /// <summary>The fewest abandoned, fatal and killed sessions in a window that make <c>PG_SESSIONS_DROPPED</c> (#12769). Unmeasured: chosen.</summary>
    public const long DroppedSessionsMinimum = 20;

    /// <summary>The share of the window's sessions they must also reach. Unmeasured: chosen.</summary>
    public const double DroppedSessionsShare = 0.05;

    /// <summary>
    /// Layer-1 base severity: saturation and idle-in-transaction duration graded between their bands, the horizon lift and the
    /// permissions base. Stamps <c>threshold_lineage = 1</c> even on 0 grades, never on the permissions fact.
    /// </summary>
    private static partial double ScoreSessionsFact(Fact fact)
    {
        switch (fact.Key)
        {
            case PgTargetFactKeys.ConnectionSaturation:
            {
                if (!fact.Metadata.TryGetValue("saturation_ratio", out var ratio) || ratio <= 0)
                    return 0.0;

                /* engine-defined ceiling, measured bands: both are the constants declared above with their
                   2026-09-19 lineage; the fact carries threshold_lineage = 1. Below the warning band the fact is
                   context (0), never a fraction of the bar — see the class summary on self-gating. */
                fact.Metadata["threshold_lineage"] = 1;
                if (ratio < ConnectionSaturationWarning)
                    return 0.0;

                return FactScorer.ApplyThresholdFormula(ratio, ConnectionSaturationWarning, ConnectionSaturationCritical);
            }

            case PgTargetFactKeys.SessionsDropped:
            {
                /* Info at the bar (0.5), warning at most (1.0 once half the sessions ended badly), and no amplifier (#12769).
                   With no new session there is no share, and the count alone scores 0.5. */
                if (!fact.Metadata.TryGetValue("dropped_sessions", out var dropped) || dropped < DroppedSessionsMinimum)
                    return 0.0;
                var droppedShare = fact.Metadata.GetValueOrDefault("dropped_share");
                fact.Metadata["threshold_lineage"] = 0;
                return 0.5 + 0.5 * Math.Clamp((droppedShare - DroppedSessionsShare) / (0.5 - DroppedSessionsShare), 0.0, 1.0);
            }

            case PgTargetFactKeys.IdleInTransaction:
            {
                if (!fact.Metadata.TryGetValue(IdleInTransactionDurationMsKey, out var heldMs) || heldMs <= 0)
                    return 0.0;

                /* measured duration bars (2026-09-19, the empty interval — see the constants); the fact carries
                   threshold_lineage = 1. Below the warning floor the fact is context (0), never a fraction of the
                   bar — the collector's read floor makes this arm unreachable in practice, and the guard is what
                   makes it true for a fact built elsewhere. */
                fact.Metadata["threshold_lineage"] = 1;
                if (heldMs < IdleInTransactionWarningMs)
                    return 0.0;

                var graded = FactScorer.ApplyThresholdFormula(heldMs, IdleInTransactionWarningMs, IdleInTransactionCriticalMs);

                /* The bar PG_XMIN_HOLD grades on: almost every open transaction that wrote has an age above 0.
                   -1 (pins nothing, V86) and an absent key never escalate. */
                var horizonAge = fact.Metadata.GetValueOrDefault(IdleInTransactionHolderHorizonAgeKey, -1);
                if (horizonAge >= PostgresOutagePredictorThresholds.XminAgeWarningThreshold)
                {
                    fact.Metadata[IdleInTransactionHorizonEscalatedKey] = 1;
                    return Math.Min(1.0, graded + IdleInTransactionHorizonEscalation);
                }

                fact.Metadata[IdleInTransactionHorizonEscalatedKey] = 0;
                return graded;
            }

            case PgTargetFactKeys.MonitoringPermissions:
                /* The collector emits this only past RedactedShareMajority; the guard here is against a fact
                   built elsewhere with no share at all — a blank claim scores nothing. */
                return fact.Metadata.TryGetValue("rows_redacted_share", out var share) && share >= RedactedShareMajority
                    ? MonitoringPermissionsBase
                    : 0.0;

            default:
                return 0.0;
        }
    }

    /// <summary>
    /// Layer-2 amplifiers. Saturation: parked connections (idle share at <see cref="IdleInTransactionShareBar"/>, absent share is
    /// never 0 %), <see cref="PgTargetFactKeys.CpuPercent"/> fired, and offered vs delivered (#3691). The last writes metadata
    /// purely from the fact set. Idle-in-transaction: recurrence only, so an unmeasured count can only lift a finding.
    /// <para>No <c>PG_IDLE_IN_TRANSACTION</c> co-fire: parked connections already counts the same sessions.</para>
    /// </summary>
    private static partial List<AmplifierDefinition> SessionsAmplifiers(string key)
    {
        if (key == PgTargetFactKeys.SessionsDropped)
            return [];

        if (key == PgTargetFactKeys.IdleInTransaction)
        {
            return
            [
                new()
                {
                    Description = "The same holder (application, role and database) was parked past the floor in three or more captures of the window: a code path, not one forgotten session",
                    /* unmeasured: IdleInTransactionRecurrenceBoost and the capture gate, chosen, not measured — see the declarations. */
                    Boost = IdleInTransactionRecurrenceBoost,
                    Predicate = facts =>
                        facts.TryGetValue(key, out var self)
                        && self.Metadata.GetValueOrDefault(IdleInTransactionRecurringCapturesKey) >= IdleInTransactionRecurrenceCaptures,
                },
            ];
        }

        return SaturationAmplifiers(key);
    }

    private static List<AmplifierDefinition> SaturationAmplifiers(string key) =>
    [
        new()
        {
            Description = "Parked connections fill the pool: idle-in-transaction sessions were a quarter or more of the peak capture",
            /* unmeasured: ConnectionSaturationCoFireBoost, chosen, not measured — see its declaration. */
            Boost = ConnectionSaturationCoFireBoost,
            Predicate = facts =>
                facts.TryGetValue(key, out var self)
                /* The key, then the bar: a level-only card carries no share, and "not measured" must not read as 0. */
                && self.Metadata.TryGetValue("peak_idle_in_transaction_share", out var parkedShare)
                && parkedShare >= IdleInTransactionShareBar,
        },
        new()
        {
            Description = "Instance CPU is elevated while the connection pool is near its ceiling: arrivals are queueing on CPU, not just on slots",
            /* unmeasured: ConnectionSaturationCoFireBoost, chosen, not measured — see its declaration. */
            Boost = ConnectionSaturationCoFireBoost,
            Predicate = facts =>
                facts.TryGetValue(PgTargetFactKeys.CpuPercent, out var cpu) && cpu.BaseSeverity > 0,
        },
        new()
        {
            Description = "ANOMALY_PG_SESSION_SPIKE fired while ANOMALY_PG_TPS did not, more connections than this hour usually carries, doing no more work than usual: arrivals are queueing at the cliff, not working",
            /* unmeasured: OfferedVsDeliveredBoost, chosen, not measured — see its declaration. */
            Boost = OfferedVsDeliveredBoost,
            Predicate = facts => OfferedVsDeliveredFired(facts, key),
        },
        /* v2 — the raw-trend offered-vs-delivered hook lane 3 parked here (PG_TPS's TpsTrendKey, second half − first
           half of the window's rate, gated on peak_is_late) is RETIRED, not merely still parked: the 2026-09-19
           calibration (§A1) showed the in-window TPS trend is noise on every cluster, and the anomaly-pair arm above
           is its replacement. Do not resurrect it — see OfferedVsDeliveredBoost's declaration for the argument.
           PG_IDLE_IN_TRANSACTION fired (the fact exists since lane 14 of #3691): a duration-qualified parked
           claim. Left parked because the self-metadata share arm above already counts the same sessions —
           enabling this would be the same evidence boosted twice (see the summary); the story-level join is the
           graph edge, gated on IdleInTransactionShareBar. If the share arm is ever retired, this replaces it:
        new()
        {
            Description = "Long idle-in-transaction sessions are holding the slots the pool is short of",
            Boost = ConnectionSaturationCoFireBoost,
            Predicate = facts =>
                facts.TryGetValue(PgTargetFactKeys.IdleInTransaction, out var parked) && parked.BaseSeverity > 0,
        }, */
    ];

    /// <summary>
    /// Stamps and returns whether the session spike fired while the TPS anomaly did not, or peaked at or under its centre
    /// (covers a future two-sided detector). A set without the saturation fact stamps nothing and returns false.
    /// </summary>
    public static bool OfferedVsDeliveredFired(IReadOnlyDictionary<string, Fact> facts, string key)
    {
        ArgumentNullException.ThrowIfNull(facts);
        if (!facts.TryGetValue(key, out var self)) return false;

        var sessionRatio = facts.TryGetValue(PgTargetFactKeys.AnomalySessionSpike, out var spike) && spike.BaseSeverity > 0
            ? AnomalyPeakOverCentre(spike)
            : 0.0;
        var tpsFired = facts.TryGetValue(PgTargetFactKeys.AnomalyTps, out var tps) && tps.BaseSeverity > 0;
        var tpsRatio = tpsFired ? AnomalyPeakOverCentre(tps!) : 0.0;

        /* Sessions HIGH: the anomaly fired (presence is the gate; the ratio is the reader's figure and may be 0 on
           a zero-centred bucket). Throughput NOT high: no TPS anomaly, or one whose computable ratio is at or under
           1.0 — a fired anomaly with no computable ratio (centre 0) is high by construction (peak > 0 = centre). */
        var sessionsHigh = spike is not null && spike.BaseSeverity > 0;
        var throughputHigh = tpsFired && !(tpsRatio > 0 && tpsRatio <= 1.0);
        var fired = sessionsHigh && !throughputHigh;

        self.Metadata[SessionSpikeRatioKey] = sessionRatio;
        self.Metadata[TpsAnomalyRatioKey] = tpsRatio;
        self.Metadata[OfferedVsDeliveredKey] = fired ? 1 : 0;
        return fired;
    }

    /// <summary>
    /// A z-score anomaly's peak (<see cref="Fact.Value"/>) over its bucket's robust centre: <c>baseline_median</c> when
    /// the bucket carries one, else <c>baseline_mean</c>, so the advice's "N times this hour's norm" and its sigma
    /// figure share one centre. 0 when the centre is 0 or negative, because a metadata double must stay finite (the
    /// finding is persisted as JSON).
    /// </summary>
    public static double AnomalyPeakOverCentre(Fact anomaly)
    {
        ArgumentNullException.ThrowIfNull(anomaly);
        var median = anomaly.Metadata.GetValueOrDefault("baseline_median");
        var centre = median > 0 ? median : anomaly.Metadata.GetValueOrDefault("baseline_mean");
        return centre > 0 ? anomaly.Value / centre : 0.0;
    }
}
