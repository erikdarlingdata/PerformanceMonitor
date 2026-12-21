/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

// Sub-namespace ON PURPOSE: the deprecated Full Dashboard keeps its OWN BaselineBucket/BaselineTier in PerformanceMonitorDashboard.Analysis,
// and `using PerformanceMonitor.Analysis;` does not pull in this sub-namespace, which avoids a CS0104 ambiguous reference there.
// Do NOT hoist these types up to PerformanceMonitor.Analysis.
namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>
/// The computed baseline statistics for a single time bucket, shared by Lite <c>BaselineProvider</c> and Darling <c>PgBaselineProvider</c>
/// so the model and its z-score floor semantics cannot drift. The baseline SQL stays per-provider.
/// </summary>
public class BaselineBucket
{
    public int HourOfDay { get; init; }
    public int DayOfWeek { get; init; }
    public double Mean { get; init; }
    public double StdDev { get; init; }
    public long SampleCount { get; init; }
    public BaselineTier Tier { get; init; }

    /// <summary>
    /// Robust center (#1743): the bucket's median, which burst history does not drag the way it drags <see cref="Mean"/>.
    /// Medians cannot be pooled from per-bucket medians, so collapsed tiers carry values the provider computed exactly per tier
    /// (GROUPING SETS), never a synthesis. See BaselineMath.SelectBucket.
    /// </summary>
    public double Median { get; init; }

    /// <summary>
    /// Robust dispersion (#1743): the RAW (unscaled) median absolute deviation around <see cref="Median"/>. Consumers scale it through
    /// <see cref="EffectiveRobustSigma"/>. Same per-tier exactness rule as Median.
    /// </summary>
    public double Mad { get; init; }

    /// <summary>
    /// Distinct calendar days observed in this bucket, the baseline-QUALITY signal (many samples on few days is one busy day, not a trend).
    /// CollapseToHourOnly sums it (each day lands in exactly one day-of-week bucket) and CollapseToFlat takes the MAX, a ~5 ceiling and a cheap
    /// proxy for the true pooled count.
    /// </summary>
    public long DistinctDays { get; init; }

    /// <summary>
    /// Absolute dispersion floor for BOUNDED metrics (CPU %, memory %, I/O ms) so a variance-collapsed baseline cannot manufacture a giant
    /// z-score. 0 for server-relative metrics, which rely on the detector magnitude floors and the quality gate instead. Set per metric by the provider.
    /// </summary>
    public double AbsStdDevFloor { get; init; }

    // Baseline-quality tier gates (see IsTrustworthy). A Full (hour x dow) bucket sees only ~5 same-weekday dates in 30 days, so its day-min is 3.
    // The Flat tier's DistinctDays is a MAX proxy (CollapseToFlat) capped at that same ~5, so a day-min of 15 was unreachable and left the
    // Flat trust branch dead. Sample-mins mirror the provider's per-tier selection floors.
    private const long FullSampleMin = 10;
    private const long FullDayMin = 3;
    private const long HourOnlySampleMin = 10;
    private const long HourOnlyDayMin = 10;
    private const long FlatSampleMin = 3;
    private const long FlatDayMin = 3;

    public static BaselineBucket Empty => new()
    {
        HourOfDay = -1, DayOfWeek = -1, Mean = 0, StdDev = 0,
        SampleCount = 0, DistinctDays = 0, Tier = BaselineTier.Flat
    };

    /// <summary>
    /// The effective stddev with a proportional minimum floor plus, for bounded metrics, an absolute floor, so a variance-collapsed baseline
    /// cannot produce a giant z-score. Returns 0 when both mean and stddev are 0 (zero activity): callers skip scoring or fall back to the absolute bar.
    /// <para>
    /// #3859: the absolute floor is NOT consulted on zero activity. The zero-activity arm runs first so <see cref="IsZeroHistory"/> stays reachable
    /// for bounded metrics (memory 4.0, CPU 5.0): a floor consulted first would hand the gate a dispersion no sample ever showed.
    /// Pinned in <c>RobustBaselineTests</c>.
    /// </para>
    /// </summary>
    public double EffectiveStdDev
    {
        get
        {
            if (Mean == 0 && StdDev <= 0) return 0; // Zero activity — skip scoring
            return Math.Max(Math.Max(StdDev, Mean * 0.01), AbsStdDevFloor);
        }
    }

    /// <summary>
    /// The robust twin of <see cref="EffectiveStdDev"/> (#1743): MAD scaled to sigma units through the 0.6745 consistency constant, with the same floor
    /// semantics (1%-of-center minimum, plus the absolute floor for bounded metrics). Returns 0 for zero-activity buckets, so callers skip scoring.
    /// <para>
    /// #3859: like the classical twin, the absolute floor is skipped on zero activity so the zero-history arm (#3849) reads the bucket.
    /// </para>
    /// </summary>
    public double EffectiveRobustSigma
    {
        get
        {
            if (Median == 0 && Mad <= 0) return 0; // Zero activity — skip scoring
            return Math.Max(Math.Max(Mad / 0.6745, Median * 0.01), AbsStdDevFloor);
        }
    }

    /// <summary>
    /// Baseline confidence (#1743) from the tier the selection collapsed to (Flat rests on a coarser claim than Full) and how close the bucket
    /// is to its tier's trust floors. An untrustworthy bucket scores 0 because its verdicts route to the absolute-fallback path, which ignores confidence.
    /// <para>
    /// #3691 lane 41: a ZERO-HISTORY bucket (<see cref="IsZeroHistory"/>) scores the confidence its tier and density earn although it is not trustworthy.
    /// A month of zeros is the most confident statement a baseline can make about a metric bounded below by zero, and the scorer multiplies this number into
    /// the extremity's severity, so 0 would zero the finding the zero-history arm exists to raise.
    /// </para>
    /// </summary>
    public double Confidence
    {
        get
        {
            if (!IsTrustworthy && !IsZeroHistory) return 0.0;
            var tierFactor = Tier switch
            {
                BaselineTier.Full => 1.0,
                BaselineTier.HourOnly => 0.85,
                _ => 0.7,
            };
            /* Density: saturates at 2x the tier's sample floor, so a just-trustworthy bucket
               reads ~0.5 density and a comfortably-dense one reads 1.0. */
            var (sampleMin, _) = TrustFloors;
            var density = Math.Min(1.0, SampleCount / (2.0 * sampleMin));
            return tierFactor * density;
        }
    }

    private (long SampleMin, long DayMin) TrustFloors => Tier switch
    {
        BaselineTier.Full => (FullSampleMin, FullDayMin),
        BaselineTier.HourOnly => (HourOnlySampleMin, HourOnlyDayMin),
        _ => (FlatSampleMin, FlatDayMin),
    };

    /// <summary>
    /// The QUANTITY half of baseline quality (#3691 lane 41): enough samples over enough DISTINCT days for the tier's claim to be a trend, not one
    /// busy afternoon. Shared by <see cref="IsTrustworthy"/> and <see cref="IsZeroHistory"/> so they cannot drift. The dispersion half separates them.
    /// </summary>
    private bool ClearsTierFloors
    {
        get
        {
            var (sampleMin, dayMin) = TrustFloors;
            return SampleCount >= sampleMin && DistinctDays >= dayMin;
        }
    }

    /// <summary>
    /// #3691 lane 41: a bucket whose tier floors are cleared and whose every statistic is zero, a month of samples in which this metric was never non-zero.
    /// <para>
    /// <see cref="EffectiveStdDev"/> returns 0 for such a bucket, so <see cref="IsTrustworthy"/> is false however many samples it holds. Without this flag a
    /// clean month routed to the absolute fallback and read "first occurrence, no baseline yet", which understated a spike against it. A month of
    /// zeros is the strongest statement a baseline can make about a metric bounded below by zero.
    /// </para>
    /// <para>
    /// Mutually exclusive with <see cref="IsTrustworthy"/> (trustworthy needs <c>EffectiveStdDev &gt; 0</c>). Too few samples AND all zero is neither,
    /// a young store that keeps the absolute-fallback path.
    /// </para>
    /// <para>
    /// BOTH frames must be zero (mean/stddev AND median/MAD): a bucket whose classical statistics collapsed while its median/MAD did not is a rollup
    /// artefact, not a quiet hour. <c>&lt;= 0</c> on the dispersions mirrors <see cref="EffectiveStdDev"/>, since a single-sample variance can be negative.
    /// </para>
    /// </summary>
    public bool IsZeroHistory =>
        ClearsTierFloors && Mean == 0 && StdDev <= 0 && Median == 0 && Mad <= 0;

    /// <summary>
    /// Whether this baseline is dense enough to trust a z-score or ratio against: real dispersion, the tier's sample floor, AND enough DISTINCT days.
    /// A low-quality baseline is not silenced, the detector falls back to an absolute bar. This gate and the #1486 magnitude floors are complementary,
    /// never AND-ed into blindness on a young store.
    /// </summary>
    public bool IsTrustworthy
    {
        get
        {
            if (EffectiveStdDev <= 0) return false;
            return ClearsTierFloors;
        }
    }

    /// <summary>
    /// #3653 A8 option B: true ONLY for the YOUNG-target case the tier walk in <see cref="BaselineMath.SelectBucket"/> exists for: real dispersion and
    /// enough samples but too few DISTINCT days. Never true for a trustworthy bucket, a zero-dispersion bucket (walking it away from zero would
    /// manufacture a z-score) or a thin bucket (too few samples, nothing to walk to).
    /// </summary>
    public bool IsYoung
    {
        get
        {
            var (sampleMin, dayMin) = TrustFloors;
            return EffectiveStdDev > 0 && SampleCount >= sampleMin && DistinctDays < dayMin;
        }
    }
}

public enum BaselineTier
{
    Full,     // hour + day-of-week (168 buckets)
    HourOnly, // hour only (24 buckets)
    Flat      // global mean/stddev
}
