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
/// <c>pg_sessions</c>: connection saturation (#3542), <c>peak_sessions / (max_connections - superuser_reserved_connections)</c>.
/// PostgreSQL refuses the connection outright (<c>FATAL: too many clients already</c>) where SQL Server queues a
/// worker (THREADPOOL), so a refused connection is an outage for the caller and the ratio's top band is a full 1.0.
///
/// <para>The collector composes the ratio (<c>PgTargetFactCollector.Sessions.cs</c>): the window's peak backend count
/// over the ceiling from the <c>CONFIG_PG_MAX_CONNECTIONS</c> / <c>CONFIG_PG_SUPERUSER_RESERVED</c> context facts
/// (Config is emitted before Sessions). The numerator is <c>pg_stat_database.numbackends</c> (V133), summed per
/// <c>collection_time</c>, a one-minute LEVEL sampled whether or not a capture rule tripped. The exception-capture
/// peak (<c>pg_session_states.total_sessions</c>) is the FALLBACK for a store whose rows lack the column. The
/// deciding source rides the fact as <see cref="SaturationNumeratorSourceKey"/> and both readings stay in the
/// metadata (<c>peak_total_sessions</c> for #3713's compare banding, <see cref="PeakNumbackendsKey"/> for the level).
/// A window with no capture still composes the fact when the level decided (the level-only card):
/// <c>numerator_source = 1</c>, <c>captures_with_rows = 0</c>, none of the capture-derived keys. The parked-share
/// amplifier and the graph's saturation to idle gate ask for the share's key and so cannot match. This arm grades
/// <c>saturation_ratio</c> the same from either numerator and never re-reads the config snapshot.</para>
///
/// <para>Lineage: the ceiling is engine-defined (<c>max_connections</c> less the reserved carve-out). The bands
/// (0.8 gives 0.5, 0.9 gives 1.0) are fractions of that line and sit deep in the measured empty interval
/// (#3691), so every saturation fact carries <c>threshold_lineage = 1</c>. The bars do not move with the numerator.</para>
///
/// <para>The score is 0 below the warning band and 0.5 at it. <see cref="FactScorer.ApplyThresholdFormula"/> would
/// grade any positive value below the concerning bar as a fraction of it, which would read as "fired" to every
/// sibling predicate that asks <c>BaseSeverity &gt; 0</c>. A fired saturation fact therefore always means the pool is
/// near its cliff, and the amplifier predicate is presence, not a second bar.</para>
///
/// <para><c>PG_MONITORING_PERMISSIONS</c> is emitted instead of a ratio when the monitoring login could not see
/// session state (the redacted share of stored rows reached the majority line). It is a measured blindness, not a
/// threshold finding, roots a WARNING-band card at the story line, and has no amplifiers.</para>
///
/// <para><c>PG_IDLE_IN_TRANSACTION</c> (#3691, design 3.10) is the longest transaction any session held open while
/// <c>idle in transaction</c> in the window, from <c>pg_session_states</c>, graded on duration alone. Such a session
/// holds its snapshot (the xmin horizon), its locks, and its connection slot. The horizon claim escalates the grade
/// one band (<c>horizon_age &gt; 0</c>, the engine's <c>backend_xmin</c>/<c>backend_xid</c> age). <c>-1</c> is the
/// collector's "pins nothing" sentinel and must never escalate (V86). Recurrence of one holder identity across
/// captures is an amplifier, never a bar. A redacted-majority window emits no idle fact and stamps the permissions
/// advisory <c>idle_in_transaction_unobservable = 1</c> in place of a false zero.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>Metadata key: the longest <c>xact_duration_ms</c> of any idle-in-transaction row in the window — the
    /// number <see cref="IdleInTransactionWarningMs"/> grades (<see cref="Fact.Value"/> carries the same figure in
    /// seconds for the reader).</summary>
    public const string IdleInTransactionDurationMsKey = "max_xact_duration_ms";

    /// <summary>Metadata key: the longest holder's <c>horizon_age</c> as the V86 collector stored it — the age of
    /// the xid / xmin the session pins, or <c>-1</c> when it pins nothing (a READ COMMITTED reader, an UPDATE that
    /// matched no rows). The escalation asks <c>&gt; 0</c>, so the sentinel never escalates.</summary>
    public const string IdleInTransactionHolderHorizonAgeKey = "holder_horizon_age";

    /// <summary>Metadata key: the most captures in the window any ONE holder identity (<c>application_name</c> +
    /// <c>username</c> + <c>database_name</c>) was seen over the duration floor in — the chronic-holder witness the
    /// recurrence amplifier reads.</summary>
    public const string IdleInTransactionRecurringCapturesKey = "recurring_captures";

    /// <summary>Metadata stamp (0 / 1) the scorer writes: whether the horizon claim lifted the grade one band.</summary>
    public const string IdleInTransactionHorizonEscalatedKey = "horizon_escalated";

    /// <summary>Metadata stamp on <see cref="PgTargetFactKeys.MonitoringPermissions"/>: the idle-in-transaction
    /// read was NOT attempted because the window's stored rows were majority-redacted (state is a privileged
    /// column) — the family's silence on parked transactions is the login's, not the server's.</summary>
    public const string IdleInTransactionUnobservableKey = "idle_in_transaction_unobservable";

    /// <summary>
    /// The idle-in-transaction DURATION (longest <c>xact_duration_ms</c> of any <c>idle in transaction</c> session in
    /// the window, from <c>pg_session_states</c>) at which <see cref="PgTargetFactKeys.IdleInTransaction"/> is
    /// CONCERNING (60 s gives 0.5) and CRITICAL (10 min gives 1.0). One minute is past any deliberate
    /// statement-to-statement pause and past the collector's storage floors. measured: inside the empty interval,
    /// no such row at or over 60 s on the measured population (#3691). An empty interval is a measurement. The
    /// quantity is a duration, so stock PostgreSQL reads the same bar. The fact carries threshold_lineage = 1. The
    /// collector passes the WARNING value as the read's floor (<c>$4</c>), so the scorer never grades a fraction of
    /// the bar.
    /// </summary>
    public const double IdleInTransactionWarningMs = 60_000;
    public const double IdleInTransactionCriticalMs = 600_000;

    /// <summary>
    /// One band of <see cref="FactScorer.ApplyThresholdFormula"/>'s scale (CONCERNING 0.5 to CRITICAL 1.0), added to
    /// the duration grade when the longest holder pins the horizon (<c>horizon_age &gt; 0</c>), clamped at 1.0.
    /// engine-defined gate: the horizon is PostgreSQL's <c>backend_xmin</c> / <c>backend_xid</c> (V86 stores the age,
    /// <c>-1</c> pins nothing and never escalates). The step is the formula's band width, so threshold_lineage stays
    /// 1. A band and not an amplifier because a parked transaction holding vacuum back is a worse fact, and
    /// amplifiers multiply and cap at 2.0 across the co-fires.
    /// </summary>
    public const double IdleInTransactionHorizonEscalation = 0.5;

    /// <summary>
    /// The number of captures in the window one holder identity (role, database, application) must have been seen
    /// over the floor in for the RECURRENCE amplifier to fire (<c>recurring_captures &gt;= 3</c>): three separate
    /// five-minute captures is a code path, not an incident. unmeasured: chosen, no holder recurred over the floor on
    /// the measured fleet (#3691). An amplifier gate, not a bar the base is graded on, so threshold_lineage does not
    /// move (the rule <see cref="ConnectionSaturationCoFireBoost"/> rests on).
    /// </summary>
    public const double IdleInTransactionRecurrenceCaptures = 3;

    /// <summary>The boost recurrence adds (×1.2). unmeasured: chosen, not measured — calibrate against
    /// analysis_findings co-fire rates before the next release; not a bar, lineage unaffected.</summary>
    public const double IdleInTransactionRecurrenceBoost = 0.2;

    /// <summary>
    /// The saturation ratio (peak sessions over usable connections) at which the pool is CONCERNING (0.5, the story
    /// threshold) and CRITICAL (1.0). Eight tenths of the usable slots at the window's peak leaves one burst of
    /// headroom, nine tenths leaves none. The denominator is engine-defined (max_connections less
    /// superuser_reserved_connections). The bands are measured: above the measured fleet maximum
    /// sessions-over-ceiling, in the empty interval (#3691), for both numerators. Aurora population, the
    /// stock-PostgreSQL population is not yet measured. The fact carries threshold_lineage = 1.
    /// </summary>
    public const double ConnectionSaturationWarning = 0.8;
    public const double ConnectionSaturationCritical = 0.9;

    /// <summary>Metadata key on <see cref="PgTargetFactKeys.ConnectionSaturation"/> (#3691): which numerator the
    /// collector divided by the ceiling. <see cref="SaturationNumeratorNumbackends"/> (1) is the window's peak of
    /// <c>SUM(numbackends)</c> per <c>collection_time</c> over <c>pg_database_stats</c>.
    /// <see cref="SaturationNumeratorCapturePeak"/> (0) is the exception-capture peak <c>total_sessions</c> from
    /// <c>pg_session_states</c>, the fallback for a store without the V133 column or with it on fewer than
    /// <see cref="NumbackendsCoverageFloor"/> of the window's samples (see <see cref="NumbackendsPartialKey"/>).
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
    /// The share of stored <c>pg_session_states</c> rows that came back <c>state_is_redacted</c> at or above which the
    /// session picture is the monitoring login's blindness, and the collector emits
    /// <see cref="PgTargetFactKeys.MonitoringPermissions"/> in place of a saturation ratio. One half is the definitional
    /// majority, not a tuned bar: redaction is per-backend and ownership-based, so the share sits near 1.0 without
    /// <c>pg_read_all_stats</c> and at 0 with it.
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
    /// The boost the offered-vs-delivered pair adds to a fired saturation fact (x1.3): the session-count anomaly fired
    /// against this server's own hour-of-week baseline while the transaction-rate anomaly did not. A raw in-window TPS
    /// trend is not used because routine 20 to 50 times TPS bursts (#3691 calibration) would amplify every batch job.
    /// Larger than the sibling co-fires' 0.25 because two baselined instruments agree, and 1.0 x 1.3 leaves the second
    /// co-fire to carry a CRITICAL pool to the 1.5 notify line (#3584: one corroborator is WARNING, two page).
    /// unmeasured: chosen. A boost does not move threshold_lineage (see <see cref="ConnectionSaturationCoFireBoost"/>).
    /// </summary>
    public const double OfferedVsDeliveredBoost = 0.3;

    /// <summary>
    /// The share of the peak capture's sessions that were <c>idle in transaction</c> at or above which the pool is
    /// filled by parked connections rather than work. Read off the fact's own state breakdown. measured: above the
    /// fleet maximum idle-in-transaction share, in the empty interval (#3691). Aurora population, the stock-PostgreSQL
    /// population is not yet measured. The boost it applies is a separate, unmeasured constant.
    /// </summary>
    public const double IdleInTransactionShareBar = 0.25;

    /// <summary>
    /// Layer-1 base severity for the <c>pg_sessions</c> source: the saturation ratio graded between its two bands and
    /// zero below the warning line, the idle-in-transaction duration graded between its two bands, zero below the
    /// floor and lifted one band when the holder pins the horizon, and the permissions advisory at its fixed base.
    /// Any other fact scores 0. Stamps <c>threshold_lineage = 1</c> on every saturation and idle-in-transaction fact
    /// it sees, including ones graded 0, and never on the permissions fact, whose only line is definitional.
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

                /* engine-defined gate: horizon_age > 0 is PostgreSQL's own statement that this backend's xmin / xid
                   is holding the horizon back; -1 (pins nothing, V86) and an absent key never escalate. One band
                   (IdleInTransactionHorizonEscalation), clamped at CRITICAL. */
                var horizonAge = fact.Metadata.GetValueOrDefault(IdleInTransactionHolderHorizonAgeKey, -1);
                if (horizonAge > 0)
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
    /// Layer-2 amplifiers for <see cref="PgTargetFactKeys.ConnectionSaturation"/>. Each asks whether a sibling fired or
    /// reads the saturation fact's own breakdown, never a bar of another family's.
    /// <list type="bullet">
    /// <item><description><b>Parked connections</b>: the peak capture's idle-in-transaction share reached
    /// <see cref="IdleInTransactionShareBar"/>, so the lever is transaction scoping, not capacity. Partial redaction
    /// under-reports the count, so this can only fail to fire. On the level-only card (#3691, no capture) the share is
    /// absent and the predicate asks for the key before it compares, so absence is never read as 0 %.</description></item>
    /// <item><description><b><see cref="PgTargetFactKeys.CpuPercent"/> fired</b> (Aurora / Performance Insights only,
    /// inert on stock): the instance is CPU-bound while the pool is near its ceiling, and a pooler will not buy back
    /// the CPU.</description></item>
    /// <item><description><b>Offered vs delivered</b> (#3691, D7): <c>ANOMALY_PG_SESSION_SPIKE</c> fired while
    /// <c>ANOMALY_PG_TPS</c> did not. Reads the two anomaly facts, never a raw in-window trend (see
    /// <see cref="OfferedVsDeliveredBoost"/>). Both firing is a load surge, not queueing, so the arm stays quiet. This
    /// is the one amplifier whose predicate writes metadata (<see cref="OfferedVsDeliveredKey"/> and the two ratios),
    /// because the verdict needs the fact set, which only this seam has. The stamp is a pure function of the set, so
    /// evaluating it twice writes the same values.</description></item>
    /// </list>
    /// <para>The one amplifier on <see cref="PgTargetFactKeys.IdleInTransaction"/> is RECURRENCE: one holder identity
    /// over the duration floor in <see cref="IdleInTransactionRecurrenceCaptures"/> or more captures
    /// (<see cref="IdleInTransactionRecurringCapturesKey"/>), x1.2. It is an amplifier and not a bar so the measured
    /// duration alone grades and the unmeasured capture count can only lift an existing finding.</para>
    ///
    /// <para>The <c>PG_IDLE_IN_TRANSACTION</c> co-fire is not enabled here: the parked-connections arm already fires on
    /// the same sessions, and a second +0.25 would double-count. The idle fact reaches the saturation story through the
    /// graph edge (<c>PgTargetRelationshipGraph.Saturation.cs</c>) on the same share bar. Nothing here reads
    /// <see cref="TpsTrendKey"/>, which the database family stamps on <c>PG_TPS</c> as a reader's figure.</para>
    /// </summary>
    private static partial List<AmplifierDefinition> SessionsAmplifiers(string key)
    {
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
    /// The offered-vs-delivered verdict for the saturation fact under <paramref name="key"/>, stamped on it and
    /// returned: <see cref="PgTargetFactKeys.AnomalySessionSpike"/> fired while <see cref="PgTargetFactKeys.AnomalyTps"/>
    /// did not fire, or fired with its peak at or under its bucket's centre. The second clause is vacuous today
    /// (<c>AnomalyGate</c> fires only on <c>peak - centre &gt;= threshold x dispersion</c>) and keeps a future two-sided
    /// TPS detector (a throughput drop) reading as offered-vs-delivered. Writes <see cref="OfferedVsDeliveredKey"/>,
    /// <see cref="SessionSpikeRatioKey"/> and <see cref="TpsAnomalyRatioKey"/> every time it runs. A set without the
    /// saturation fact stamps nothing and returns false.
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
