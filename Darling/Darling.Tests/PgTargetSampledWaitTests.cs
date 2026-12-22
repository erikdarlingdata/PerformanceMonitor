/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Stock PostgreSQL's SAMPLED wait profile (#3691 lane 24): the <c>pg_sampled_wait_ms_per_sec</c> baseline arm and
/// the <c>ANOMALY_PG_SAMPLED_WAIT_PROFILE</c> detector — their SQL's shape (the V133 <c>sampled_ms</c> denominator with
/// NULL read as the whole interval, the reader's reset rule, CPU/Running excluded, the other source's cross-count),
/// the key's routing through every shared switch (ratio family, the modified-z ramp, the extremity escape, the
/// wait-profile amplifiers, the reconciler's per-story fold onto the dominant wait, the advice arm, the tool
/// recommendation), the bar's lineage (unmeasured, stated, not an alias of the Aurora bar), and the retention floor.
/// The collector half of the lane (the honest fraction on the wait facts) is pinned in <c>PgTargetWaitTests</c>; the
/// live half (31 days of sampler rows, the real <c>analyze_server</c>) in <c>PgTargetSampledWaitLiveTests</c>.
/// </summary>
public sealed class PgTargetSampledWaitTests
{
    /* ── the baseline arm ── */

    [Fact]
    public void TheSampledArm_IsItsOwnMetric_OverPgWaitSampling_DividingBySampledMsWithNullAsTheWholeInterval_EndingInTheScaffold()
    {
        Assert.Equal("pg_sampled_wait_ms_per_sec", MetricNames.PgSampledWaitMsPerSec);
        Assert.NotEqual(MetricNames.PgWaitMsPerSec, MetricNames.PgSampledWaitMsPerSec);
        Assert.Null(PgBaselineProvider.GetBaselineQuery(MetricNames.PgSampledWaitMsPerSec));

        var sql = PgTargetBaselineProvider.GetPgTargetBaselineQuery(MetricNames.PgSampledWaitMsPerSec);
        Assert.NotNull(sql);
        Assert.Contains("FROM pg_wait_sampling", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("FROM pg_wait_stats", sql, StringComparison.Ordinal);   /* never pooled with the measured series */
        /* #12233: the scan starts a lookback before $2 (bases for each series' first difference), so the window's start is the collections filter. */
        Assert.Contains("server_id = $1 AND ", sql, StringComparison.Ordinal);
        Assert.Contains("AND collection_time < $3", sql, StringComparison.Ordinal);
        Assert.Contains("WHERE collection_time >= $2", sql, StringComparison.Ordinal);
        Assert.EndsWith(PgBaselineProvider.RobustTierScaffold, sql, StringComparison.Ordinal);
        Assert.Contains("clean AS (", sql, StringComparison.Ordinal);
        /* The reader's reset rule (newest whole, never GREATEST), the CPU exclusion, the V133 denominator. The series identity of the LAG
           is not asserted by spelling (#12055 moved it onto the aliased table): PgTargetSampledWaitLiveTests and
           PgTargetSampledWaitFirstSeenLiveTests difference real series. */
        Assert.Contains("WHEN sample_count < prev_count THEN sample_count", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("GREATEST(", sql, StringComparison.Ordinal);
        Assert.Contains("FILTER (WHERE lower(event_type) IS DISTINCT FROM 'cpu')", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(sampled_ms) AS sampled_ms", sql, StringComparison.Ordinal);
        Assert.Contains("coalesce(sampled_ms / 1000.0, interval_sec)", sql, StringComparison.Ordinal);
        Assert.Contains("AS DOUBLE PRECISION", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("now(", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("30000", sql, StringComparison.Ordinal);   /* never a guessed 30 s */
        Assert.DoesNotContain("ELSE 0", sql, StringComparison.Ordinal);
    }

    /// <summary>D10: the arm reads <c>pg_wait_sampling</c> directly, so its purge horizon is floored at the window.</summary>
    [Fact]
    public void PgWaitSampling_JoinsTheBaselineServingFlooredSet()
    {
        Assert.Contains("pg_wait_sampling", DarlingRetention.BaselineServingRawCollectors);
        Assert.Equal(BaselineMath.BaselineWindowDays, DarlingRetention.EffectivePurgeRetentionDays("pg_wait_sampling", 7));
    }

    /* ── the detector ── */



    /* ── the bar ── */


    /* ── the shared switches ── */

    [Fact]
    public void TheKey_IsARatioFamily_GradesOnTheProfileRamps_EscapesWhenExtreme_AndTakesTheProfileAmplifiers()
    {
        var key = PgTargetFactKeys.AnomalySampledWaitProfile;
        Assert.Equal("ANOMALY_PG_SAMPLED_WAIT_PROFILE", key);
        Assert.True(PgTargetFactKeys.IsPgAnomalyKey(key));
        Assert.True(PgTargetFactKeys.IsWaitProfileAnomaly(key));
        Assert.True(PgTargetFactKeys.IsWaitProfileAnomaly(PgTargetFactKeys.AnomalyWaitProfile));
        Assert.False(PgTargetFactKeys.IsWaitProfileAnomaly(PgTargetFactKeys.AnomalyDeadlockRate));
        Assert.False(PgTargetFactKeys.IsWaitProfileAnomaly("ANOMALY_WAIT_PROFILE"));
        Assert.False(PgTargetFactKeys.IsWaitProfileAnomaly(null));

        Assert.True(PgTargetScorer.IsPgRatioAnomalyKey(key));
        Assert.False(PgTargetScorer.IsDeviationScoredAnomalyKey(key));

        /* The three readings, the Aurora profile's exactly: first occurrence off the exceedance; robust off modified z
           (0.5 at 5σ, 1.0 at 15σ); classical off the ratio (0.5 at 3×, 1.0 at 9×). Every graded fact says lineage 0. */
        var isNew = Anomaly(key, ("is_new", 1), ("fallback_exceedance", 1.5));
        Assert.Equal(0.75, PgTargetScorer.ScoreRatioAnomaly(isNew), precision: 9);
        Assert.Equal(0, isNew.Metadata["threshold_lineage"]);
        Assert.Equal(0.0, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("modified_z", 4.9))));
        Assert.Equal(0.5, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("modified_z", 5.0))), precision: 9);
        Assert.Equal(0.75, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("modified_z", 10.0))), precision: 9);
        Assert.Equal(1.0, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("modified_z", 15.0))), precision: 9);
        Assert.Equal(0.0, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("ratio", 2.9))));
        Assert.Equal(0.5, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("ratio", 3.0))), precision: 9);
        Assert.Equal(1.0, PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("ratio", 9.0))), precision: 9);
        Assert.Equal(
            PgTargetScorer.ScoreRatioAnomaly(Anomaly(PgTargetFactKeys.AnomalyWaitProfile, ("modified_z", 8.0))),
            PgTargetScorer.ScoreRatioAnomaly(Anomaly(key, ("modified_z", 8.0))), precision: 9);

        /* The extremity escape, on the same statistic the ramp grades from. */
        Assert.True(PgTargetScorer.IsExtremeWaitProfileAnomaly(Anomaly(key, ("modified_z", 15.0)), 3.0));
        Assert.False(PgTargetScorer.IsExtremeWaitProfileAnomaly(Anomaly(key, ("modified_z", 14.9)), 3.0));
        Assert.True(PgTargetScorer.IsExtremeWaitProfileAnomaly(Anomaly(key, ("ratio", 9.0)), 3.0));
        Assert.False(PgTargetScorer.IsExtremeWaitProfileAnomaly(Anomaly(key, ("modified_z", 40.0), ("is_new", 1)), 3.0));

        /* Reachable through the shared scorer: extreme + a fired sampled standout + a load sibling → past 1.49. */
        var profile = Anomaly(key, ("modified_z", 40.0), ("ratio", 60.0));
        var sampledStandout = new Fact
        {
            Source = PgTargetSources.WaitsSource, Key = PgTargetFactKeys.WaitKey("Lock", "relation"), Value = 0.5,
            Metadata = { ["wait_fraction"] = 0.5, ["is_standout"] = 1, [PgTargetScorer.WaitIsSampledKey] = 1, [PgTargetScorer.WaitDeltaSamplesKey] = 5_000, [PgTargetScorer.WaitSourceObservedMsKey] = 1_440_000 },
        };
        var set = new List<Fact>
        {
            profile, sampledStandout,
            Anomaly(PgTargetFactKeys.AnomalySessionSpike, ("deviation_sigma", 4.0), ("fire_threshold", 3.5)),
        };
        new FactScorer().ScoreAll(set);
        Assert.Equal(1.0, profile.BaseSeverity, precision: 9);
        Assert.Equal(2, profile.AmplifierResults.Count(r => r.Matched));
        Assert.True(profile.Severity > 1.49, $"an extreme, corroborated sampled profile must leave the tuning-class cap; scored {profile.Severity}");

        /* Un-extreme: capped, however corroborated. */
        var modest = Anomaly(key, ("modified_z", 14.0));
        var modestSet = new List<Fact> { modest, sampledStandout, Anomaly(PgTargetFactKeys.AnomalySessionSpike, ("deviation_sigma", 4.0), ("fire_threshold", 3.5)) };
        new FactScorer().ScoreAll(modestSet);
        Assert.Equal(1.49, modest.Severity, precision: 9);

        /* The same seven amplifiers as the Aurora profile (the capacity confirmer is inert on stock — no PG_CPU_PERCENT fact;
           the CPU-burn anomaly, the load family's stock confirmer since the third between-waves batch of #3691, is not). */
        var amplifiers = typeof(PgTargetScorer).GetMethod("Amplifiers", BindingFlags.Static | BindingFlags.NonPublic)!;
        Assert.Equal(7, ((System.Collections.IEnumerable)amplifiers.Invoke(null, [key])!).Cast<object>().Count());
    }

    [Fact]
    public void TheStory_FoldsOntoTheDominantSampledWait_NotAStaticFamily_AndHasAToolRow()
    {
        var key = PgTargetFactKeys.AnomalySampledWaitProfile;
        Assert.False(PgTargetFactKeys.AnomalyToFamilies.ContainsKey(key));
        Assert.Equal(
            new[] { PgTargetFactKeys.WaitKey("IO", "DataFileRead"), PgTargetFactKeys.WaitKey("IO", null) },
            PgTargetFactKeys.WaitProfileFamilies(new Dictionary<string, double> { ["contrib_IO:DataFileRead"] = 900_000, ["contrib_Lock:relation"] = 100 }));

        var standout = Story(PgTargetFactKeys.WaitKey("IO", "DataFileRead"), "inc-standout", 0.8);
        var profile = Story(key, "inc-profile", 0.6);
        profile.RootFactMetadata = new Dictionary<string, double>(StringComparer.Ordinal) { ["contrib_IO:DataFileRead"] = 900_000, ["contrib_Lock:relation"] = 100 };
        AnomalyIncidentReconciler.Reconcile([standout, profile]);
        Assert.Equal("inc-standout", profile.IncidentId);

        var bare = Story(key, "inc-bare", 0.6);
        AnomalyIncidentReconciler.Reconcile([Story(PgTargetFactKeys.WaitKey("IO", "DataFileRead"), "inc-x", 0.8), bare]);
        Assert.Equal("inc-bare", bare.IncidentId);

        var tools = PgTargetToolRecommendations.GetForKey(key);
        Assert.NotNull(tools);
        Assert.Contains(tools!, t => t.Tool == "get_pg_wait_sampling");
    }

    /* ── the advice ── */

    [Fact]
    public void TheAdvice_SaysEstimatedFromSampling_StatesTheDutyCycleAndTheMean_AndNeverClaimsTheEngineMeasured()
    {
        var key = PgTargetFactKeys.AnomalySampledWaitProfile;
        var staticBlock = PgTargetAdvice.Static(key);
        Assert.NotNull(staticBlock);
        Assert.Equal(staticBlock, FactAdvice.GetForFactKey(key));
        Assert.Contains("estimated from sampling", staticBlock!.Headline, StringComparison.Ordinal);
        Assert.Contains("get_pg_wait_sampling", staticBlock.Remediation, StringComparison.Ordinal);

        var fact = Anomaly(key,
            ("current_ms_per_sec", 1_200.0), ("mean_ms_per_sec", 1_100.0), ("baseline_mean", 60.0), ("modified_z", 22.4), ("ratio", 20.0),
            (PgTargetScorer.WaitSourceObservedMsKey, 1_440_000), (PgTargetScorer.WaitSourceIntervalMsKey, 14_400_000), (PgTargetScorer.WaitSampledMsKnownKey, 1),
            ("contrib_Lock:relation", 1_500_000), ("contrib_IO:DataFileRead", 200_000), ("contrib_LWLock:WALWrite", 50));
        var composed = PgTargetAdvice.Compose(key, new[] { fact }.ToFactLookup())!;
        var text = composed.Headline + "\n" + composed.Investigation + "\n" + composed.Remediation;
        Assert.Contains("1200 ms/sec", composed.Headline, StringComparison.Ordinal);
        Assert.Contains("22.4 times its usual variation above its normal level", composed.Headline, StringComparison.Ordinal);
        Assert.Contains("(estimated from sampling)", composed.Headline, StringComparison.Ordinal);
        Assert.Contains("mean 1100 ms/sec, also above the bar", composed.Investigation, StringComparison.Ordinal);
        Assert.Contains("led by Lock:relation, IO:DataFileRead, LWLock:WALWrite", composed.Investigation, StringComparison.Ordinal);
        Assert.Contains("The sampler watched 24 min of the 4 h between collections", composed.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("did not record how long the sampler watched", composed.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("the engine measured", text, StringComparison.Ordinal);
        Assert.DoesNotContain("spent", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("aurora", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("synchronous_commit", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("CREATE INDEX", text, StringComparison.OrdinalIgnoreCase);

        /* The pre-V133 caveat when the denominator was partly blind; the first-occurrence rendering with no sigma. */
        var blind = Anomaly(key, ("current_ms_per_sec", 600.0), ("mean_ms_per_sec", 550.0), ("is_new", 1), ("fallback_exceedance", 1.2),
            (PgTargetScorer.WaitSourceObservedMsKey, 14_400_000), (PgTargetScorer.WaitSourceIntervalMsKey, 14_400_000), (PgTargetScorer.WaitSampledMsKnownKey, 0));
        var first = PgTargetAdvice.Compose(key, new[] { blind }.ToFactLookup())!;
        Assert.Contains("no baseline yet", first.Headline, StringComparison.Ordinal);
        Assert.DoesNotContain("σ", first.Headline, StringComparison.Ordinal);
        Assert.Contains("did not record how long the sampler watched", first.Investigation, StringComparison.Ordinal);
        Assert.Contains("the baseline was built the same way", first.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("The sampler watched", first.Investigation, StringComparison.Ordinal);
        Assert.Contains("first look", first.Investigation, StringComparison.Ordinal);

        /* The shared composer routes the key here and not to the SQL Server "Anomalous spike" block. */
        Assert.Equal(composed, FactAdvice.Compose(key, new[] { fact }.ToFactLookup()));
    }

    /* ── helpers ── */

    private static Fact Anomaly(string key, params (string Name, double Value)[] metadata)
    {
        var fact = new Fact { Source = PgTargetAnomalyDetector.AnomalySource, Key = key, Value = 1, ServerId = 1 };
        foreach (var (name, value) in metadata)
            fact.Metadata[name] = value;
        return fact;
    }

    private static AnalysisStory Story(string rootKey, string incidentId, double severity) => new()
    {
        RootFactKey = rootKey,
        Path = [rootKey],
        StoryPath = rootKey,
        Severity = severity,
        IncidentId = incidentId,
    };
}
