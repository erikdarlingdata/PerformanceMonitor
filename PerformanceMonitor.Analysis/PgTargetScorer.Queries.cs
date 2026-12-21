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
/// <c>pg_queries</c>: top statements, keyed through <see cref="PgTargetFactKeys.BadActorKey"/>. Pattern:
/// <c>FactScorer.ScoreBadActorFact</c>, with one decision variable: the statement's SHARE of the window's total
/// execution time, computed over the window (the collector's <c>SUM(...) OVER ()</c>, #3541 A7), never over the
/// returned page of rows.
///
/// <para>Share replaces the SQL Server pair (execution-count tier x per-execution impact) because
/// <c>pg_stat_statements</c> has no CPU and its block counts are not logical reads, and no SQL Server constant may be
/// reused by value (#3538 A5). The per-call figures (<c>mean_exec_ms</c>, <c>calls_per_sec</c>) are advice material,
/// not the gate.</para>
///
/// <para><c>window_busy_fraction</c> (the window's total statement time over
/// <see cref="AnalysisContext.ObservedDurationMs"/>, summed over backends so it may exceed 1.0) is the idle-server
/// gate. It is a fraction of observed time (#3538 A7), so a server reads the same at every <c>hours_back</c>.</para>
///
/// <para>Lineage (#3691 calibration): no engine-defined line exists for "too large a share", and on the measured
/// workloads a single dominant statement in a busy hour is the normal shape. So the busy floor is measured and the
/// share bars are context only. An admitted fact lands in a CONTEXT band (half to all of
/// <see cref="BadActorContextBand"/>, linear in share, keeping share order for the alias in
/// <c>PgTargetRelationshipGraph.ResolveBadActor</c>) under the 0.5 story line, so no statement roots a card on its
/// share alone.</para>
///
/// <para>The grade is deviation from the statement's own hour-of-week share baseline:
/// <c>PgTargetAnomalyDetector.Queries.cs</c> emits <c>ANOMALY_PG_BAD_ACTOR_SHARE</c> for the statement furthest
/// beyond its normal. That anomaly roots the story with this card as its leaf (the alias edge in
/// <c>PgTargetRelationshipGraph.Query.cs</c>), and <see cref="QueriesAmplifiers"/>'s own-normal arm lifts the named
/// card past the story line. Layer 1 sees one fact, never the fact set, so the deviation is a detector fact and an
/// amplifier predicate. A statement with no trustworthy own-normal gets no anomaly and stays in the context band.</para>
///
/// <para>Lineage stamp: a fact the floor zeroes carries <c>threshold_lineage = 1</c> (a measured bar decided). A fact
/// the floor admits carries 0, because its severity band is chosen and the anomaly's shared sigma cutoffs
/// (<c>DefaultDeviationThreshold</c>, <c>ModifiedZThresholdFor</c>) are not measured for statement share.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>
    /// The share bars, context only: <c>share_band</c> is 1 at or above the first, 2 at or above the second. They
    /// are named in the advice, never the grade, because on the measured workloads both fire on most busy hours
    /// (#3691). The first also serves as the peak magnitude floor the share anomaly requires.
    /// </summary>
    public const double BadActorShareConcerning = 0.25;
    public const double BadActorShareCritical = 0.60;

    /// <summary>
    /// The floor on <c>window_busy_fraction</c> below which no statement can be a bad actor: under this fraction of
    /// one backend's worth of observed time, a large share is a large share of nearly nothing. Measured as about
    /// the p97 of hourly busy fractions on Aurora (#3691). The stock-PostgreSQL population is not yet measured. A
    /// fact the floor zeroes carries threshold_lineage = 1.
    /// </summary>
    public const double BadActorBusyFloor = 0.05;

    /// <summary>
    /// The CONTEXT band an admitted bad actor lands in: base severity runs linearly from half of this (a vanishing
    /// share) to this (the whole window), 0.3 x (0.5 + 0.5 x share). Every admitted card stays under the 0.5 story
    /// line in share order, and none roots on its share alone. The half-band floor keeps the lifted card of a small
    /// deviant statement above every un-lifted card (see <see cref="BadActorOwnNormalBoost"/>). unmeasured: chosen,
    /// no fleet distribution places a severity level below the story line. The fact carries threshold_lineage = 0.
    /// </summary>
    public const double BadActorContextBand = 0.3;

    /// <summary>The boost a co-firing workload symptom adds to a bad actor — see <see cref="QueriesAmplifiers"/>.
    /// unmeasured: chosen, not measured — calibrate against analysis_findings co-fire rates before the next
    /// release. A boost is not a bar the base was graded on, so it does not move the fact's threshold_lineage.</summary>
    public const double BadActorCoFireBoost = 0.25;

    /// <summary>
    /// The boost the own-normal anomaly adds to the card of the statement it names: base x (1 + this). The smallest
    /// admissible share (0.15 base) reads at least 0.525, so the named card always clears the 0.5 story line and
    /// outranks every un-named context card (ceiling 0.3 x 1.5 = 0.45 with both co-fires). The alias then resolves
    /// to the named statement. The graded severity is the anomaly's. unmeasured: chosen. A boost does not move
    /// threshold_lineage.
    /// </summary>
    public const double BadActorOwnNormalBoost = 2.5;

    /// <summary>
    /// #12213: the extra statement time, in seconds per hour read, a flagged database must reach before
    /// <c>PG_SLOWER_DATABASE</c> exists or scores: 36, one percent of an hour's wall time. Extra time is
    /// <c>(mean - median mean) x calls</c>. measured: about the 94th percentile of each flagged server's worst
    /// database over a 4 hour window (#12213). The rate is an average over the hours read, so a short burst counts for
    /// less on a longer window. A fact under it scores 0 and carries threshold_lineage = 1.
    /// </summary>
    public const double SlowerDatabaseFloorSecondsPerHour = 36;

    /// <summary>
    /// #12213: the extra statement time, in seconds per hour, at which <c>PG_SLOWER_DATABASE</c> reaches severity
    /// 1.0: 3,600, one whole session's time for every hour. unmeasured: chosen. The ramp from the floor (0.5) to
    /// here is <c>FactScorer.ApplyThresholdFormula</c>'s own.
    /// </summary>
    public const double SlowerDatabaseCeilingSecondsPerHour = 3_600;

    /// <summary>
    /// Layer-1 base severity for a <c>PG_BAD_ACTOR_*</c> fact: the busy floor gates admission (measured) and an
    /// admitted fact lands in the CONTEXT band, with the share bars stamped as <c>share_band</c> context. Zero for
    /// anything under <c>pg_queries</c> that is neither a bad-actor key nor <see cref="PgTargetFactKeys.SlowerDatabase"/>
    /// (graded on extra statement time per hour, from <see cref="SlowerDatabaseFloorSecondsPerHour"/> to
    /// <see cref="SlowerDatabaseCeilingSecondsPerHour"/>, 0 under the floor or without the figure), for a fact with no
    /// share, and for an idle window. Stamps <c>threshold_lineage = 1</c> when the measured floor zeroes a fact and 0
    /// when the chosen band grades it. The deviation grade lives on <c>ANOMALY_PG_BAD_ACTOR_SHARE</c>.
    /// </summary>
    private static partial double ScoreQueriesFact(Fact fact)
    {
        /* #12213: the grade is the database's extra statement time per hour. Under the floor, or without the figure, the fact is 0. */
        if (fact.Key == PgTargetFactKeys.SlowerDatabase)
        {
            if (!fact.Metadata.TryGetValue(SlowerDatabaseFinding.ExtraSecondsPerHourKey, out var extra))
                return 0.0;

            /* measured: the floor decided (SlowerDatabaseFloorSecondsPerHour); an admitted fact is graded on a chosen ceiling and flagged by chosen bars, so 0. */
            if (extra < SlowerDatabaseFloorSecondsPerHour)
            {
                fact.Metadata["threshold_lineage"] = 1;
                return 0.0;
            }

            fact.Metadata["threshold_lineage"] = 0;
            return FactScorer.ApplyThresholdFormula(extra, SlowerDatabaseFloorSecondsPerHour, SlowerDatabaseCeilingSecondsPerHour);
        }
        if (!fact.Key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
            return 0.0;
        if (!fact.Metadata.TryGetValue("share_of_window_time", out var share) || share <= 0)
            return 0.0;

        var busy = fact.Metadata.GetValueOrDefault("window_busy_fraction");
        if (busy < BadActorBusyFloor)
        {
            /* measured: the floor is the constant declared above with its 2026-09-19 lineage (≈ fleet p97 of hourly
               busy fractions) — the bar that decided this fact is measured. */
            fact.Metadata["threshold_lineage"] = 1;
            return 0.0;
        }

        /* measured-routine context, never the grade: the two share bars (2026-09-19; conditioned 2026-09-20 §C4). */
        fact.Metadata["share_band"] = share >= BadActorShareCritical ? 2 : share >= BadActorShareConcerning ? 1 : 0;
        /* unmeasured: BadActorContextBand (see its declaration) sets the severity of every admitted fact — a chosen
           number decided, so the flag is 0; the anomaly that grades the deviation stamps its own. */
        fact.Metadata["threshold_lineage"] = 0;

        /* The band's shape (half at a vanishing share, whole at the whole window) is the declaration's; 0.5 is the
           halving, not a bar. */
        return BadActorContextBand * (0.5 + 0.5 * Math.Min(share, 1.0));
    }

    /// <summary>
    /// Layer-2 amplifiers for a bad actor: server-level symptoms that make one statement's share urgent. Each
    /// predicate asks only whether the sibling fact fired and, where the statement's metadata can corroborate,
    /// whether it does. Never a bar of this arm's own.
    /// <list type="bullet">
    /// <item><description><see cref="PgTargetFactKeys.TempSpill"/> fired and this statement wrote temp blocks
    /// (<c>temp_blks_written &gt; 0</c>).</description></item>
    /// <item><description><see cref="PgTargetFactKeys.CpuPercent"/> fired (Aurora / Performance Insights only, so
    /// inert on stock). <c>pg_stat_statements</c> measures elapsed, not CPU, so this is corroboration, not
    /// attribution, and the advice says so.</description></item>
    /// <item><description><see cref="PgTargetFactKeys.AnomalyBadActorShare"/> fired and names this statement
    /// (<see cref="Fact.ObjectName"/> is the <c>queryid</c>). The boost is <see cref="BadActorOwnNormalBoost"/>. Read
    /// through <see cref="OwnNormalAnomalyNames"/> so the graph's alias edge asks the same question.</description></item>
    /// </list>
    /// </summary>
    private static partial List<AmplifierDefinition> QueriesAmplifiers(string key) =>
    [
        new()
        {
            Description = "The server is spilling to temp files and this statement wrote temp blocks in the window",
            /* unmeasured: BadActorCoFireBoost, chosen, not measured — see its declaration. */
            Boost = BadActorCoFireBoost,
            Predicate = facts =>
                facts.TryGetValue(PgTargetFactKeys.TempSpill, out var spill) && spill.BaseSeverity > 0
                && facts.TryGetValue(key, out var self) && self.Metadata.GetValueOrDefault("temp_blks_written") > 0,
        },
        new()
        {
            Description = "Instance CPU is elevated while this statement holds the window's execution time",
            /* unmeasured: BadActorCoFireBoost, chosen, not measured — see its declaration. */
            Boost = BadActorCoFireBoost,
            Predicate = facts =>
                facts.TryGetValue(PgTargetFactKeys.CpuPercent, out var cpu) && cpu.BaseSeverity > 0,
        },
        new()
        {
            Description = "ANOMALY_PG_BAD_ACTOR_SHARE fired for this statement: its share of the window is beyond its own hour-of-week normal",
            /* unmeasured: BadActorOwnNormalBoost, chosen, not measured — see its declaration. */
            Boost = BadActorOwnNormalBoost,
            Predicate = facts => OwnNormalAnomalyNames(facts, key),
        },
    ];

    /// <summary>
    /// Whether <see cref="PgTargetFactKeys.AnomalyBadActorShare"/> fired (base severity above zero) and names the
    /// statement behind <paramref name="badActorKey"/>. The anomaly's <see cref="Fact.ObjectName"/> is the
    /// <c>queryid</c> as an invariant string and the key is the prefix plus that string
    /// (<see cref="PgTargetFactKeys.BadActorKey"/>), so the comparison is on text, never a double. The amplifier and
    /// the graph's alias edge share this one predicate.
    /// </summary>
    public static bool OwnNormalAnomalyNames(IReadOnlyDictionary<string, Fact> facts, string badActorKey) =>
        facts.TryGetValue(PgTargetFactKeys.AnomalyBadActorShare, out var anomaly)
        && anomaly.BaseSeverity > 0
        && !string.IsNullOrEmpty(anomaly.ObjectName)
        && string.Equals(badActorKey, PgTargetFactKeys.BadActorKeyPrefix + anomaly.ObjectName, StringComparison.Ordinal);
}
