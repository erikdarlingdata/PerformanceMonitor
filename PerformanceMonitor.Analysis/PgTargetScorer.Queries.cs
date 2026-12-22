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
/// <c>pg_queries</c>: top statements, keyed through <see cref="PgTargetFactKeys.BadActorKey"/> (pattern:
/// <c>FactScorer.ScoreBadActorFact</c>). The decision variable is the statement's SHARE of the window's total
/// execution time, computed over the window (<c>SUM(...) OVER ()</c>, #3541 A7), never over the returned page.
/// <para><c>pg_stat_statements</c> has no CPU or logical reads, and no SQL Server constant is reused by value
/// (#3538 A5). <c>window_busy_fraction</c> (total statement time over
/// <see cref="AnalysisContext.ObservedDurationMs"/>, may exceed 1.0) is the idle-server gate (#3538 A7).</para>
/// <para>The share bars are context only (#3691). An admitted fact lands in <see cref="BadActorContextBand"/>,
/// linear in share, under the 0.5 story line. The grade is <c>ANOMALY_PG_BAD_ACTOR_SHARE</c>
/// (<c>PgTargetAnomalyDetector.Queries.cs</c>) with <see cref="QueriesAmplifiers"/>'s own-normal arm.</para>
/// <para>A fact the floor zeroes carries <c>threshold_lineage = 1</c>, an admitted one 0.</para>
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
    /// The CONTEXT band of an admitted bad actor: base = this x (0.5 + 0.5 x share), so every card stays under the
    /// 0.5 story line in share order. The half-band floor keeps a lifted small deviant statement above every
    /// un-lifted card (<see cref="BadActorOwnNormalBoost"/>). unmeasured: chosen. threshold_lineage = 0.
    /// </summary>
    public const double BadActorContextBand = 0.3;

    /// <summary>The boost a co-firing workload symptom adds to a bad actor — see <see cref="QueriesAmplifiers"/>.
    /// unmeasured: chosen, not measured — calibrate against analysis_findings co-fire rates before the next
    /// release. A boost is not a bar the base was graded on, so it does not move the fact's threshold_lineage.</summary>
    public const double BadActorCoFireBoost = 0.25;

    /// <summary>
    /// The own-normal anomaly's boost to the named statement's card: base x (1 + this). The smallest admissible
    /// share still clears the 0.5 story line and outranks every un-named card (ceiling 0.45 with both co-fires).
    /// unmeasured: chosen. A boost does not move threshold_lineage.
    /// </summary>
    public const double BadActorOwnNormalBoost = 2.5;

    /// <summary>
    /// #12213: extra statement time, <c>(mean - median mean) x calls</c>, in seconds per hour read, that a flagged
    /// database needs before <c>PG_SLOWER_DATABASE</c> exists or scores. measured (#12213). Averaged over the hours
    /// read, so a short burst counts for less on a longer window. Under it: score 0, threshold_lineage = 1.
    /// </summary>
    public const double SlowerDatabaseFloorSecondsPerHour = 36;

    /// <summary>
    /// #12213: the extra statement time, in seconds per hour, at which <c>PG_SLOWER_DATABASE</c> reaches severity
    /// 1.0: 3,600, one whole session's time for every hour. unmeasured: chosen. The ramp from the floor (0.5) to
    /// here is <c>FactScorer.ApplyThresholdFormula</c>'s own.
    /// </summary>
    public const double SlowerDatabaseCeilingSecondsPerHour = 3_600;

    /// <summary>
    /// Layer-1 base severity for <c>PG_BAD_ACTOR_*</c>: the measured busy floor gates admission, then the CONTEXT
    /// band, with the share bars stamped as <c>share_band</c>. <see cref="PgTargetFactKeys.SlowerDatabase"/> ramps from
    /// <see cref="SlowerDatabaseFloorSecondsPerHour"/> to <see cref="SlowerDatabaseCeilingSecondsPerHour"/>. Zero for
    /// other <c>pg_queries</c> keys, under the floor, without a share or the figure, and for an idle window.
    /// <c>threshold_lineage</c> is 1 when the floor zeroes a fact, 0 when the band grades it.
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
    /// Layer-2 amplifiers for a bad actor: server-level symptoms, never a bar of this arm's own.
    /// <list type="bullet">
    /// <item><description><see cref="PgTargetFactKeys.TempSpill"/> fired and this statement wrote temp blocks.</description></item>
    /// <item><description><see cref="PgTargetFactKeys.CpuPercent"/> fired (Aurora / Performance Insights only). Statement
    /// time is elapsed, not CPU, so this is corroboration, not attribution.</description></item>
    /// <item><description><see cref="PgTargetFactKeys.AnomalyBadActorShare"/> fired and names this statement
    /// (<see cref="OwnNormalAnomalyNames"/>): boost <see cref="BadActorOwnNormalBoost"/>.</description></item>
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
    /// Whether <see cref="PgTargetFactKeys.AnomalyBadActorShare"/> fired and names <paramref name="badActorKey"/>'s
    /// statement. Compares text (<c>queryid</c> as invariant string), never a double. Shared by the amplifier and the
    /// graph's alias edge.
    /// </summary>
    public static bool OwnNormalAnomalyNames(IReadOnlyDictionary<string, Fact> facts, string badActorKey) =>
        facts.TryGetValue(PgTargetFactKeys.AnomalyBadActorShare, out var anomaly)
        && anomaly.BaseSeverity > 0
        && !string.IsNullOrEmpty(anomaly.ObjectName)
        && string.Equals(badActorKey, PgTargetFactKeys.BadActorKeyPrefix + anomaly.ObjectName, StringComparison.Ordinal);
}
