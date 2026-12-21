/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The <c>ANOMALY_PG_*</c> arm: the membership predicates the shared anomaly scorer routes on, the ratio ramp, and the
/// load-family co-fire table (#3542).
///
/// <para>The shared scorer must ask this class first (#3584). <c>FactScorer.IsDeviationScoredAnomalyKey</c> is a
/// literal list of the SQL Server z-score families, so an <c>ANOMALY_PG_*</c> key would score 0 without <c>ratio</c>
/// metadata, and <c>IsTuningClassKey</c> would hold it under the 1.49 cap forever.</para>
///
/// <para>The z-score families (<see cref="PgTargetFactKeys.AnomalyTps"/>, <see cref="PgTargetFactKeys.AnomalySessionSpike"/>,
/// <see cref="PgTargetFactKeys.AnomalyCpuSpike"/>) grade on the metadata the shared <c>AnomalyGate</c> writes, through
/// the shared ramp and extremity escape. The ratio families need their own ramp because the SQL Server one matches
/// <c>ANOMALY_BLOCKING_SPIKE</c> / <c>ANOMALY_DEADLOCK_SPIKE</c> / <c>ANOMALY_WAIT_PROFILE</c> by literal prefix:
/// <see cref="PgTargetFactKeys.AnomalyDeadlockRate"/> and <see cref="PgTargetFactKeys.AnomalyWaitProfile"/>. Neither is
/// released from the cap, because their impact lives in the never-capped facts they fold into (<c>PG_DEADLOCK_RATE</c>
/// and the <c>PG_WAIT_*</c> standouts).</para>
///
/// <para>A first occurrence (<c>is_new</c>) carries <c>fallback_exceedance</c> and no ratio. The ramp grades the
/// exceedance, 0.5 at the bar and 1.0 at twice it, and the advice says "first occurrence, no baseline yet".</para>
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>The PostgreSQL z-score families — graded off <c>deviation_sigma</c> against
    /// <c>fire_threshold</c> by the shared ramp, and eligible for the extremity escape from the cap.</summary>
    public static bool IsDeviationScoredAnomalyKey(string? key) =>
        key is PgTargetFactKeys.AnomalyTps
            or PgTargetFactKeys.AnomalySessionSpike
            or PgTargetFactKeys.AnomalyCpuSpike
            /* #3691 v2 plumbing: registered by detector SHAPE ahead of their lanes (11, 12, 15) — each is a
               peak-vs-own-baseline z-score on one series (read latency ms, replay lag bytes, WAL bytes/sec),
               so the shared deviation ramp and the extremity escape grade them off AnomalyGate's metadata
               the day their detector lands. Membership is vocabulary, not a bar; the lanes write no ramp. */
            or PgTargetFactKeys.AnomalyIoLatency
            or PgTargetFactKeys.AnomalyReplicationLag
            or PgTargetFactKeys.AnomalyWalVolume
            /* #3691 wave-3 plumbing (between waves): the blocking anomaly is a peak-vs-own-baseline z-score on one
               series (blocked sessions per capture) — registered by shape ahead of lane 17, as the v2 three were. */
            or PgTargetFactKeys.AnomalyBlocking
            /* #3691 v3 plumbing: the plan-regression and CPU-burn anomalies are each a peak-vs-own-baseline z-score on
               one series (a statement's mean ms; cores busy) — registered by shape ahead of lanes 27 and 28. */
            or PgTargetFactKeys.AnomalyPlanRegression
            or PgTargetFactKeys.AnomalyCpuBurn
            /* lane 34 (#3691, ruled 2026-09-20): one statement's window share against its OWN hour-of-week share bucket
               (lane 33's keyed pg_statement_share arm) — a peak-AND-mean z-score on one keyed series, graded by the
               shared deviation ramp off AnomalyGate's metadata like every z family here. The membership is the one edit
               this lane makes to a scorer root; the detector, the card's context band and the advice are the family's. */
            or PgTargetFactKeys.AnomalyBadActorShare
            /* #3691 lane 38: the database-growth anomaly is a peak-vs-own-baseline z-score on one series (the instance
               total's growth in bytes per day per collection) — registered by shape with the family that fills it. */
            or PgTargetFactKeys.AnomalyDatabaseGrowth
            /* #12132: the autovacuum worker busy share is a peak-and-mean z-score on one series (share of worker slots busy per readable sample). */
            or PgTargetFactKeys.MaintenanceShapeShift;

    /// <summary>The PostgreSQL ratio-vs-own-baseline families — <see cref="ScoreRatioAnomaly"/> grades these.</summary>
    public static bool IsPgRatioAnomalyKey(string? key) =>
        key is PgTargetFactKeys.AnomalyDeadlockRate
            or PgTargetFactKeys.AnomalyWaitProfile
            /* lane 24 (#3691): the stock SAMPLED wait profile — the Aurora profile's shape (modified z when robust,
               ratio otherwise) on another instrument, so it is a ratio family and never deviation-scored. */
            or PgTargetFactKeys.AnomalySampledWaitProfile;

    /// <summary>
    /// The ratio at which a PostgreSQL ratio-family anomaly saturates at 1.0: three times
    /// <see cref="AnomalyThresholds.PgRatioAnomalyThreshold"/>. unmeasured: chosen, not measured. Calibrate the top of the
    /// ramp against the distributions behind the firing multiple before the next release. The fact carries
    /// threshold_lineage = 0.
    /// </summary>
    public const double RatioAnomalySaturation = 3.0 * AnomalyThresholds.PgRatioAnomalyThreshold;

    /// <summary>
    /// The wait profile's robust ramp span: sigmas above <see cref="AnomalyThresholds.HeavyTailModifiedZThreshold"/> at
    /// which it saturates (0.5 at the cutoff, 1.0 ten sigmas past it). unmeasured: chosen, not measured. Calibrate against
    /// the modified-z distribution of pg_wait_stats peaks before the next release. The fact carries threshold_lineage = 0.
    /// </summary>
    public const double WaitProfileModifiedZSpan = 10.0;

    /// <summary>
    /// Whether an <see cref="PgTargetFactKeys.AnomalyWaitProfile"/> fact's deviation is extreme enough to leave the
    /// tuning-class cap on its own evidence (#3691). It routes off the same metadata <see cref="ScoreRatioAnomaly"/>
    /// grades from, so a fact cannot be extreme on one statistic and scored on another. Never for <c>is_new</c>.
    /// Robust bucket (<c>modified_z &gt; 0</c>): <paramref name="extremeMultiple"/> ×
    /// <see cref="AnomalyThresholds.HeavyTailModifiedZThreshold"/>. Otherwise <paramref name="extremeMultiple"/> ×
    /// <see cref="AnomalyThresholds.PgRatioAnomalyThreshold"/>. The SAMPLED profile
    /// (<see cref="PgTargetFactKeys.AnomalySampledWaitProfile"/>) takes the same door, matched by
    /// <see cref="PgTargetFactKeys.IsWaitProfileAnomaly"/>.
    /// </summary>
    public static bool IsExtremeWaitProfileAnomaly(Fact fact, double extremeMultiple)
    {
        ArgumentNullException.ThrowIfNull(fact);
        if (!PgTargetFactKeys.IsWaitProfileAnomaly(fact.Key)) return false;
        if (fact.Metadata.GetValueOrDefault("is_new") > 0) return false;

        var modifiedZ = fact.Metadata.GetValueOrDefault("modified_z");
        if (modifiedZ > 0)
            return modifiedZ >= extremeMultiple * AnomalyThresholds.HeavyTailModifiedZThreshold;
        return fact.Metadata.GetValueOrDefault("ratio") >= extremeMultiple * AnomalyThresholds.PgRatioAnomalyThreshold;
    }

    /// <summary>
    /// The first-occurrence (<c>is_new</c>) ratio ramp: <c>fallback_exceedance</c> of 1.0 scores 0.5 and saturates at 1.0
    /// at 1 + this span. It restates <c>FactScorer.LowQualityFallbackSpan</c>, which is private. unmeasured: chosen, not
    /// measured. Calibrate against first-occurrence exceedances in analysis_findings before the next release.
    /// </summary>
    public const double FirstOccurrenceExceedanceSpan = 1.0;

    /// <summary>
    /// The boost a corroborating sibling adds to a PostgreSQL load-family anomaly. unmeasured: derived from the notify
    /// floor (1.5) and the deviation ramp's 1.0 ceiling. An extreme anomaly with ONE corroborator reads 1.3 (WARNING) and
    /// with TWO reads 1.6 (pages), per #3584's two-corroborator rule for CRITICAL. The SQL Server load arm uses the same
    /// figure but is not an alias, so the two can move apart.
    /// </summary>
    public const double LoadAnomalyCoFireBoost = 0.3;

    /// <summary>
    /// Base severity for a ratio-family PostgreSQL anomaly, routed off the metadata the detector wrote:
    /// <list type="bullet">
    /// <item><description><c>is_new</c>: the first-occurrence ramp off <c>fallback_exceedance</c>.</description></item>
    /// <item><description>Either wait profile (Aurora or sampled) with a robust bucket (<c>modified_z &gt; 0</c>): the modified-z ramp.</description></item>
    /// <item><description>Otherwise: the ratio ramp, 0.5 at <see cref="AnomalyThresholds.PgRatioAnomalyThreshold"/>
    /// and 1.0 at <see cref="RatioAnomalySaturation"/>.</description></item>
    /// </list>
    /// Stamps <c>threshold_lineage = 0</c> on every fact it grades. It does not multiply by <c>confidence</c>, because a
    /// ratio family's trust gate is binary (trustworthy bucket or <c>is_new</c>).
    /// </summary>
    public static double ScoreRatioAnomaly(Fact fact)
    {
        ArgumentNullException.ThrowIfNull(fact);
        if (!IsPgRatioAnomalyKey(fact.Key)) return 0.0;

        fact.Metadata["threshold_lineage"] = 0;

        if (fact.Metadata.GetValueOrDefault("is_new") >= 1.0)
        {
            var exceedance = fact.Metadata.GetValueOrDefault("fallback_exceedance");
            if (exceedance < 1.0) return 0.0;
            /* unmeasured: FirstOccurrenceExceedanceSpan, chosen, not measured — see its declaration. Floored at
               0.5 so a fact the detector fired on its bar is always rootable (InferenceEngine's 0.5 line). */
            return Math.Max(0.5, 0.5 + 0.5 * Math.Min((exceedance - 1.0) / FirstOccurrenceExceedanceSpan, 1.0));
        }

        if (PgTargetFactKeys.IsWaitProfileAnomaly(fact.Key))
        {
            var modifiedZ = fact.Metadata.GetValueOrDefault("modified_z");
            if (modifiedZ > 0)
            {
                /* unmeasured: the heavy-tail cutoff by reference and WaitProfileModifiedZSpan — see its declaration. */
                if (modifiedZ < AnomalyThresholds.HeavyTailModifiedZThreshold) return 0.0;
                return 0.5 + 0.5 * Math.Min((modifiedZ - AnomalyThresholds.HeavyTailModifiedZThreshold) / WaitProfileModifiedZSpan, 1.0);
            }
        }

        var ratio = fact.Metadata.GetValueOrDefault("ratio");
        /* measured (2026-09-20, per family): PgRatioAnomalyThreshold; unmeasured: RatioAnomalySaturation — see their
           declarations. The span is why the stamp above stays 0 even where the multiple is well placed. */
        if (ratio < AnomalyThresholds.PgRatioAnomalyThreshold) return 0.0;
        return 0.5 + 0.5 * Math.Min(
            (ratio - AnomalyThresholds.PgRatioAnomalyThreshold) / (RatioAnomalySaturation - AnomalyThresholds.PgRatioAnomalyThreshold), 1.0);
    }

    /// <summary>
    /// Layer-2 amplifiers for the <c>ANOMALY_PG_*</c> keys. The LOAD family (TPS, session count, CPU capacity on Aurora,
    /// CPU burn from <c>pg_stat_kcache</c>) corroborates itself (a real surge moves more than one, and the root's own key is
    /// omitted) and is confirmed by the MEASURED <c>PG_CPU_PERCENT</c> fact at the capacity warning bar. The confirmer reads
    /// the capacity-measured flag first, because a raw percent-of-allocated value confirms nothing (#3281). On stock
    /// PostgreSQL there is no CPU capacity fact, so that arm is inert.
    ///
    /// <para>CPU burn joins the load family because on stock PostgreSQL both CPU confirmers were Aurora-only, so an extreme
    /// TPS or session anomaly had one corroborator and never reached the 1.5 notify line. The burn anomaly is the second
    /// independent corroborator (#3584's two-corroborator bar). <c>PgTargetFactKeys.AnomalyToFamilies</c> folds it onto
    /// <c>PG_CPU_DECOMPOSITION</c> beside the base-0 <c>PG_CPU_BURN_CORES</c>, so the fold has a positive-base parent.</para>
    ///
    /// <para>The wait profile is corroborated by the load family moving and by a <c>PG_WAIT_*</c> standout crossing its own
    /// threshold. The deadlock-rate anomaly has no arm: it folds into <c>PG_DEADLOCK_RATE</c> through the reconciler.</para>
    /// </summary>
    private static partial List<AmplifierDefinition> AnomalyAmplifiers(string key)
    {
        if (key is PgTargetFactKeys.AnomalyTps or PgTargetFactKeys.AnomalySessionSpike or PgTargetFactKeys.AnomalyCpuSpike
            or PgTargetFactKeys.AnomalyCpuBurn)
            return LoadAnomalyAmplifiers(key);

        /* Both wait profiles (Aurora exact; lane 24's stock sampled) take the load arms plus the named-standout arm:
           on stock the CPU confirmer is inert (no PG_CPU_PERCENT fact) and the standout arm reads sampled facts. */
        if (PgTargetFactKeys.IsWaitProfileAnomaly(key))
        {
            var amplifiers = LoadAnomalyAmplifiers(key);
            amplifiers.Add(new()
            {
                Description = "A named PostgreSQL wait crossed its own threshold in the same window: the profile shift is a nameable wait, not diffuse noise",
                /* unmeasured: LoadAnomalyCoFireBoost, derived, not measured — see its declaration. */
                Boost = LoadAnomalyCoFireBoost,
                Predicate = facts =>
                {
                    foreach (var (factKey, fact) in facts)
                    {
                        if (factKey.StartsWith(PgTargetFactKeys.WaitKeyPrefix, StringComparison.Ordinal) && fact.BaseSeverity > 0)
                            return true;
                    }
                    return false;
                },
            });
            return amplifiers;
        }

        return [];
    }

    /// <summary>A sibling anomaly family fired in the same window against its own baseline (its scorer put its
    /// base above zero). The callers skip the self-key.</summary>
    private static bool AnomalyCoFired(Dictionary<string, Fact> facts, string siblingKey) =>
        facts.TryGetValue(siblingKey, out var sibling) && sibling.BaseSeverity > 0;

    private static List<AmplifierDefinition> LoadAnomalyAmplifiers(string selfKey)
    {
        var amplifiers = new List<AmplifierDefinition>();
        void Sibling(string siblingKey, string description)
        {
            if (selfKey == siblingKey) return;
            amplifiers.Add(new()
            {
                Description = description,
                /* unmeasured: LoadAnomalyCoFireBoost, derived, not measured — see its declaration. */
                Boost = LoadAnomalyCoFireBoost,
                Predicate = facts => AnomalyCoFired(facts, siblingKey),
            });
        }

        Sibling(PgTargetFactKeys.AnomalySessionSpike, "Session-count anomaly co-fired: the surge is visible in connections too");
        Sibling(PgTargetFactKeys.AnomalyTps, "Transaction-rate anomaly co-fired: the surge is visible in throughput too");
        Sibling(PgTargetFactKeys.AnomalyCpuSpike, "Capacity anomaly co-fired: the surge is consuming CPU far above this instance's norm");
        /* The stock confirmer (lane 36's measurement): cores busy from pg_stat_kcache against this server's own
           hour-of-week routine — the same surge statement as the capacity anomaly, available where there is no
           Performance Insights. See the summary above for why it joined. */
        Sibling(PgTargetFactKeys.AnomalyCpuBurn, "CPU-burn anomaly co-fired: cores busy ran far above this server's own routine for the hour, so the surge is burning real CPU");
        amplifiers.Add(new()
        {
            Description = "Instance CPU at or past the capacity warning bar (Aurora, percent of the configured ceiling): the surge is consuming real capacity, not just moving a counter",
            /* unmeasured: LoadAnomalyCoFireBoost (derived) and CpuCapacityWarningPercent (the fleet ladder, repeated) — see their declarations. */
            Boost = LoadAnomalyCoFireBoost,
            Predicate = facts =>
                facts.TryGetValue(PgTargetFactKeys.CpuPercent, out var cpu)
                && cpu.Metadata.GetValueOrDefault(CpuCapacityMeasuredKey) >= 1.0
                && cpu.Value >= CpuCapacityWarningPercent,
        });
        return amplifiers;
    }
}
