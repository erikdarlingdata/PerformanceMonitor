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

namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>
/// The store-agnostic baseline math shared by Lite <c>BaselineProvider</c> and Darling <c>PgBaselineProvider</c>: tier-selection thresholds, tier selection with
/// hysteresis (<see cref="SelectBucket"/>), the pooled-statistics collapse and the bounded-metric dispersion floor. Each provider keeps only its dialect-specific
/// baseline SQL and parameter binding, so the two cannot drift.
/// </summary>
public static class BaselineMath
{
    /// <summary>Rolling window for baseline computation.</summary>
    public const int BaselineWindowDays = 30;

    /// <summary>Collapse to hour-only when full bucket has fewer than this many samples.</summary>
    public const int CollapseThreshold = 10;

    /// <summary>Restore to full bucket when sample count reaches this level (hysteresis).</summary>
    public const int RestoreThreshold = 15;

    /// <summary>
    /// The most specific bucket for (hour, day-of-week), collapsing Full, Hour-only, Flat as samples thin, with hysteresis. Stored sentinel
    /// tiers
    /// (hour, -1) and (-1, -1) beat pooled synthesis because medians cannot be pooled (#1743). Only an <see cref="BaselineBucket.IsYoung"/>
    /// pick
    /// walks to a trustworthy COARSER tier (#3653): a young Full bucket can lack distinct dates for weeks. Zero-history, thin and
    /// zero-dispersion
    /// buckets stay put.
    /// </summary>
    public static BaselineBucket SelectBucket(
        IReadOnlyDictionary<(int HourOfDay, int DayOfWeek), BaselineBucket> baselines,
        int hourOfDay,
        int dayOfWeek)
    {
        var chosen = SelectBucketBySampleCount(baselines, hourOfDay, dayOfWeek, out var chosenTier);

        if (!chosen.IsYoung)
            return chosen;

        if (chosenTier == BaselineTier.Full)
        {
            var hourOnly = BuildHourOnlyTier(baselines, hourOfDay);
            if (hourOnly != null && hourOnly.IsTrustworthy)
                return hourOnly;
        }

        if (chosenTier != BaselineTier.Flat)
        {
            var flat = BuildFlatTier(baselines);
            if (flat != null && flat.IsTrustworthy)
                return flat;
        }

        return chosen;
    }

    /// <summary>
    /// The tier-by-sample-count selection, factored out so <see cref="SelectBucket"/> can build the same coarser tiers for the trustworthy-fallback walk.
    /// </summary>
    private static BaselineBucket SelectBucketBySampleCount(
        IReadOnlyDictionary<(int HourOfDay, int DayOfWeek), BaselineBucket> baselines,
        int hourOfDay,
        int dayOfWeek,
        out BaselineTier tier)
    {
        // Try full bucket (hour + day-of-week)
        var fullKey = (hourOfDay, dayOfWeek);
        if (baselines.TryGetValue(fullKey, out var fullBucket) && fullBucket.SampleCount >= RestoreThreshold)
        {
            tier = BaselineTier.Full;
            return fullBucket;
        }

        // If full bucket exists but below restore threshold, check if it's above collapse threshold
        // (hysteresis: don't collapse if we're between 10-14 samples and were previously using full)
        if (fullBucket != null && fullBucket.SampleCount >= CollapseThreshold)
        {
            tier = BaselineTier.Full;
            return fullBucket;
        }

        var hourOnly = BuildHourOnlyTier(baselines, hourOfDay);
        if (hourOnly != null)
        {
            tier = BaselineTier.HourOnly;
            return hourOnly;
        }

        var flat = BuildFlatTier(baselines);
        if (flat != null)
        {
            tier = BaselineTier.Flat;
            return flat;
        }

        tier = BaselineTier.Flat;
        return BaselineBucket.Empty;
    }

    /// <summary>
    /// Hour-only tier: the provider's exact (GROUPING SETS) bucket when present, else pooled. Null when the tier does not clear <see cref="CollapseThreshold"/> samples.
    /// </summary>
    private static BaselineBucket? BuildHourOnlyTier(
        IReadOnlyDictionary<(int HourOfDay, int DayOfWeek), BaselineBucket> baselines,
        int hourOfDay)
    {
        if (baselines.TryGetValue((hourOfDay, -1), out var exactHourOnly))
        {
            return exactHourOnly.SampleCount >= CollapseThreshold ? exactHourOnly : null;
        }

        /* Pooled synthesis over the REAL full buckets only — sentinel entries must not
           contribute or the tier would double-count itself. */
        var hourBuckets = baselines
            .Where(kvp => kvp.Key.HourOfDay == hourOfDay && kvp.Key.DayOfWeek >= 0)
            .Select(kvp => kvp.Value)
            .ToList();

        if (hourBuckets.Count == 0)
            return null;

        var collapsed = CollapseToHourOnly(hourBuckets);
        return collapsed.SampleCount >= CollapseThreshold ? collapsed : null;
    }

    /// <summary>
    /// Flat tier: the provider's exact (GROUPING SETS) bucket when present, else pooled. Null when the tier does not clear the 3-sample minimum-viable floor.
    /// </summary>
    private static BaselineBucket? BuildFlatTier(
        IReadOnlyDictionary<(int HourOfDay, int DayOfWeek), BaselineBucket> baselines)
    {
        if (baselines.TryGetValue((-1, -1), out var exactFlat))
        {
            return exactFlat.SampleCount >= 3 ? exactFlat : null; // Minimum viable baseline
        }

        var allBuckets = baselines
            .Where(kvp => kvp.Key.HourOfDay >= 0 && kvp.Key.DayOfWeek >= 0)
            .Select(kvp => kvp.Value)
            .ToList();

        if (allBuckets.Count == 0)
            return null;

        var flat = CollapseToFlat(allBuckets);
        return flat.SampleCount >= 3 ? flat : null; // Minimum viable baseline
    }

    /// <summary>
    /// #1743: the modified z-score, (value - Median) / EffectiveRobustSigma, the 0.6745 consistency constant being folded into EffectiveRobustSigma's scaling.
    /// Returns 0 when the bucket reports zero-activity robust dispersion, so callers gate on <c>&gt; 0</c> as they do the classical z on EffectiveStdDev.
    /// </summary>
    public static double ModifiedZScore(BaselineBucket bucket, double value)
    {
        var sigma = bucket.EffectiveRobustSigma;
        if (sigma <= 0) return 0;
        return (value - bucket.Median) / sigma;
    }

    /// <summary>
    /// Absolute dispersion floor for bounded metrics, 0 for server-relative ones. A flat percentage has near-zero variance, so one ordinary
    /// point
    /// reads as a huge sigma event. PostgreSQL CPU shares the SQL Server floor: same 0-100 unit (#3691).
    /// </summary>
    public static double AbsStdDevFloorFor(string metricName) => metricName switch
    {
        MetricNames.Cpu => 5.0,        // CPU utilization %
        MetricNames.PgCpu => 5.0,      // percent of the capacity ceiling — same unit as Cpu, same floor (#3691, see the summary)
        MetricNames.Memory => 4.0,     // memory pressure %
        MetricNames.IoLatency or MetricNames.IoWriteLatency or MetricNames.IoLatencyChart => 2.5,  // I/O latency ms (read, write and the chart-unit read share the unit, so the floor)
        _ => 0.0,                       // batch/query-duration/sessions/waits/blocking/deadlock — server-relative (PG tps/sessions/deadlock/wait too)
    };

    /// <summary>
    /// Collapses the day-of-week buckets of one hour into a single hour-only bucket using pooled statistics.
    /// </summary>
    private static BaselineBucket CollapseToHourOnly(List<BaselineBucket> hourBuckets)
    {
        var totalSamples = hourBuckets.Sum(b => b.SampleCount);
        if (totalSamples == 0)
            return BaselineBucket.Empty;

        // Weighted mean across all day-of-week buckets for this hour
        var weightedMean = hourBuckets.Sum(b => b.Mean * b.SampleCount) / totalSamples;

        // Pooled standard deviation
        var pooledVariance = PoolVariance(hourBuckets, weightedMean);

        return new BaselineBucket
        {
            HourOfDay = hourBuckets[0].HourOfDay,
            DayOfWeek = -1, // Indicates hour-only
            Mean = weightedMean,
            StdDev = Math.Sqrt(pooledVariance),
            SampleCount = totalSamples,
            // Each calendar day lands in exactly one day-of-week bucket, so summing distinct-days
            // across the dow buckets for this hour is exact (no double-count).
            DistinctDays = hourBuckets.Sum(b => b.DistinctDays),
            AbsStdDevFloor = hourBuckets[0].AbsStdDevFloor,
            Tier = BaselineTier.HourOnly
        };
    }

    /// <summary>
    /// Collapses all buckets into a single flat baseline (equivalent to old 24h behavior).
    /// </summary>
    private static BaselineBucket CollapseToFlat(List<BaselineBucket> allBuckets)
    {
        var totalSamples = allBuckets.Sum(b => b.SampleCount);
        if (totalSamples == 0)
            return BaselineBucket.Empty;

        var weightedMean = allBuckets.Sum(b => b.Mean * b.SampleCount) / totalSamples;
        var pooledVariance = PoolVariance(allBuckets, weightedMean);

        return new BaselineBucket
        {
            HourOfDay = -1,
            DayOfWeek = -1,
            Mean = weightedMean,
            StdDev = Math.Sqrt(pooledVariance),
            SampleCount = totalSamples,
            // A calendar day recurs across the 24 hour buckets, so summing would double-count. MAX is a ~5 ceiling (each (hour, dow) bucket holds at most ~5 same-weekday
            // dates in 30 days), a cheap proxy that avoids a global DISTINCT-days query. #3859: the three AddBaselineContext bodies stamp baseline_distinct_days_is_proxy = 1
            // on the Flat tier beside it, and go with this proxy if it is replaced by a real read. SharedBaselineModelPinTests holds the three in agreement.
            DistinctDays = allBuckets.Max(b => b.DistinctDays),
            AbsStdDevFloor = allBuckets[0].AbsStdDevFloor,
            Tier = BaselineTier.Flat
        };
    }

    /// <summary>
    /// Pooled variance from several buckets, covering within-bucket variance and between-bucket mean differences.
    /// </summary>
    private static double PoolVariance(List<BaselineBucket> buckets, double grandMean)
    {
        var totalSamples = buckets.Sum(b => b.SampleCount);
        if (totalSamples <= 1) return 0;

        double totalSumSq = 0;
        foreach (var b in buckets)
        {
            if (b.SampleCount <= 0) continue;
            // Within-bucket variance contribution
            totalSumSq += (b.StdDev * b.StdDev) * (b.SampleCount - 1);
            // Between-bucket mean difference contribution
            totalSumSq += b.SampleCount * (b.Mean - grandMean) * (b.Mean - grandMean);
        }

        return totalSumSq / (totalSamples - 1);
    }
}
