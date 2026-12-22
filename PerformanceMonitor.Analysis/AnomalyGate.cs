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
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The z-score anomaly gate shared by every anomaly detector, so their decisions cannot drift. The magnitude floors
/// (#1486) and the baseline-quality gate are not AND-ed, which would blind a young store.
/// <list type="bullet">
///   <item>Trustworthy baseline: z on peak and mean, magnitude floor on the peak only.</item>
///   <item>Untrustworthy: the peak clears the fallback bar and the mean clears the magnitude floor.</item>
///   <item>Zero history (#3691): a well-sampled, never non-zero bucket, so any peak over the floor fires.</item>
/// </list>
/// The mean is judged too (#3653): a peak alone rises with the sample count.
/// <para>Reported <c>Sigma</c> is the peak's. Peak-only overloads have no mean clause and a null <c>MeanSigma</c>.</para>
/// </summary>
public static class AnomalyGate
{
    /// <summary>Outcome of a z-vs-absolute-fallback decision.</summary>
    /// <param name="Fire">Whether the anomaly should be emitted.</param>
    /// <param name="Sigma">The window PEAK's capped deviation, for display (0 with no dispersion, #3653).</param>
    /// <param name="LowQualityBaseline">The decision took the absolute-fallback path (thin baseline).</param>
    /// <param name="FallbackExceedance">Peak over the fallback bar, set only on that path: the real z there is too small,
    /// so <c>FactScorer.ScoreAnomalyFact</c> grades this instead.</param>
    /// <param name="ThresholdUsed">#1743: the cutoff judged against. The scorer anchors its severity ramp here.</param>
    /// <param name="MeanSigma">#3653: the window mean's capped deviation. <c>null</c>, never 0, when no mean was
    /// supplied.</param>
    /// <param name="ZeroHistory">#3691: the zero-history arm. Excludes <paramref name="LowQualityBaseline"/>, and both
    /// sigmas are the display cap, not measurements.</param>
    public readonly record struct ZDecision(bool Fire, double Sigma, bool LowQualityBaseline, double FallbackExceedance, double ThresholdUsed = 0, double? MeanSigma = null, bool ZeroHistory = false);

    /// <summary>The z-gate on the window PEAK alone (prefer the pair overload). <paramref name="effectiveStdDev"/> is
    /// already floored. It takes primitives because BaselineBucket is triplicated.</summary>
    /// <param name="magnitudeFloor">#1486 sanity ceiling: on the z-path the peak must also clear this.</param>
    /// <param name="absoluteFallbackBar">The bar for an untrustworthy baseline. Should be strictly above
    /// <paramref name="magnitudeFloor"/>.</param>
    /// <param name="sigmaCap">Display cap for the reported sigma (#1486).</param>
    /// <param name="isZeroHistory">#3691: the bucket's <c>IsZeroHistory</c>, passed in because this overload has no
    /// bucket.</param>
    public static ZDecision EvaluateZScore(
        double mean,
        double effectiveStdDev,
        bool isTrustworthy,
        double peak,
        double deviationThreshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap,
        bool isZeroHistory = false)
        => Decide(mean, effectiveStdDev, isTrustworthy, peak, windowMean: null,
            deviationThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap, isZeroHistory);

    /// <summary>#3653: the pair gate, classical frame: <paramref name="peak"/> AND <paramref name="windowMean"/> must both
    /// clear. <paramref name="mean"/> is the baseline's.</summary>
    /// <param name="window">The analysis window's length. When set, the peak clause alone is Šidák-corrected by
    /// <c>AnomalyThresholds.NAwarePeakCutoff</c>.</param>
    public static ZDecision EvaluateZScore(
        double mean,
        double effectiveStdDev,
        bool isTrustworthy,
        double peak,
        double windowMean,
        double deviationThreshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap,
        bool isZeroHistory = false,
        TimeSpan? window = null)
        => Decide(mean, effectiveStdDev, isTrustworthy, peak, windowMean,
            deviationThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap, isZeroHistory, window);

    /// <summary>#1743: the robust-first gate on the PEAK alone (prefer the pair overload). A modified z-score against the
    /// median catches sustained deviations that a burst-inflated stddev masks. A bucket without robust statistics
    /// degrades to the classical gate. The bucket overloads read <c>IsZeroHistory</c> (#3691).</summary>
    public static ZDecision EvaluateZScore(
        BaselineBucket baseline,
        double peak,
        double classicalDeviationThreshold,
        double modifiedZThreshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap)
        => DecideRobustFirst(baseline, peak, windowMean: null,
            classicalDeviationThreshold, modifiedZThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap);

    /// <summary>#3653: the pair gate, robust-first: peak and window mean are both judged at
    /// <paramref name="modifiedZThreshold"/>, or by the classical pair gate without robust statistics.</summary>
    /// <param name="window">As in the classical pair overload: corrects the peak clause only.</param>
    public static ZDecision EvaluateZScore(
        BaselineBucket baseline,
        double peak,
        double windowMean,
        double classicalDeviationThreshold,
        double modifiedZThreshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap,
        TimeSpan? window = null)
        => DecideRobustFirst(baseline, peak, windowMean,
            classicalDeviationThreshold, modifiedZThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap, window);

    /// <summary>#3653: one tile's verdict from <see cref="EvaluateTiles"/>, with the tile and bucket it was scored on.</summary>
    /// <param name="Decision">The worst tile's <see cref="ZDecision"/>, its applied cutoff in <c>ThresholdUsed</c>.</param>
    /// <param name="Tile">The worst tile. The finding reports its <c>Peak</c> and <c>Mean</c>.</param>
    /// <param name="Bucket">The bucket the worst tile was scored against, for <c>AddBaselineContext</c>.</param>
    /// <param name="TilesScored">Tiles scored. 0 on the non-firing verdict for a window with too little coverage.</param>
    /// <param name="TilesFired">How many scored tiles fired.</param>
    public readonly record struct TileVerdict(ZDecision Decision, WindowTile Tile, BaselineBucket Bucket, int TilesScored, int TilesFired);

    /// <summary>
    /// #3653: scores every tile against its own (hour, dow) bucket. Returns the worst firing tile (ties to the later hour),
    /// else the highest-sigma tile with <c>Fire = false</c>. <c>null</c> only when no tile could be scored although the
    /// window is well covered: the caller then uses the whole-window pair rather than go silent.
    /// <para>#8293: a tile needs <see cref="AnomalyThresholds.MinTileCoverage"/> of its hour, or a short all-burst sliver
    /// makes the verdict depend on when the pass runs. If every tile fails and the window is thinly covered, the verdict
    /// is non-firing, not <c>null</c>. The mean clause uses the same raised cutoff as the peak.</para>
    /// </summary>
    /// <param name="tiles">One entry per target-local hour. Thin or poorly covered tiles are skipped.</param>
    /// <param name="map">The (hour, dow) baseline map, looked up through <see cref="BaselineBucketMap.For"/>, so tiles can
    /// land on different tiers and trust states.</param>
    /// <param name="window">The analysis window's length, for <c>AnomalyThresholds.NAwarePeakCutoff</c>. One cutoff covers
    /// every tile.</param>
    /// <param name="minTileSamples">The minimum-samples edge rule. Defaults to
    /// <see cref="AnomalyThresholds.MinTileSamples"/>.</param>
    public static TileVerdict? EvaluateTiles(
        IReadOnlyList<WindowTile> tiles,
        BaselineBucketMap map,
        double classicalDeviationThreshold,
        double modifiedZThreshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap,
        TimeSpan window,
        int minTileSamples = AnomalyThresholds.MinTileSamples)
    {
        // #8293: the collector's cadence, measured from the tiles' own collection instants, prices each tile's
        // coverage below; null when no tile holds enough instants to measure one, which leaves coverage unknown.
        var cadence = WindowTiles.CollectionCadence(tiles, minTileSamples);

        var scored = new List<(ZDecision Decision, WindowTile Tile, BaselineBucket Bucket)>(tiles.Count);
        WindowTile? underCovered = null;

        foreach (var tile in tiles)
        {
            // Design §1's minimum-samples edge rule: a tile under the floor holds too few samples for a peak and a
            // mean to mean anything — not scored at all, skipped before its bucket is even looked up.
            if (tile.Samples < minTileSamples)
                continue;

            // #8293: a tile's collection must cover at least MinTileCoverage of its hour. Leading and trailing partial hours and an
            // hour the collector mostly missed fail it. Unknown coverage (no cadence, or a row without the coverage columns) fails
            // it too. The highest-peak failing tile is kept for the under-covered window's verdict below.
            if (cadence is not { } tileCadence || WindowTiles.CoveredTime(tile, tileCadence) < AnomalyThresholds.MinTileCoverage)
            {
                if (underCovered is null || tile.Peak > underCovered.Value.Peak)
                    underCovered = tile;
                continue;
            }

            var bucket = map.For(tile.LocalHour.Hour, (int)tile.LocalHour.DayOfWeek);
            // Design §1's missing-bucket rule: SelectBucket's own empty sentinel (SampleCount == 0) means this
            // tile's hour has no history at all yet — skipped, not scored against nothing.
            if (bucket.SampleCount == 0)
                continue;

            // Lone-spike guard (#3653, #3724): the mean clause is judged on the tile's mean WITHOUT its own peak sample (`gateMean`),
            // so one hot sample cannot lift the clause that must corroborate it. At a coarse cadence (small n) the (peak - mean)/n
            // lift alone clears the mean threshold. `gateMean` goes in beside `tile.Mean`: the reported MeanSigma and avg_* metadata
            // keep the tile's full mean (see `Decide`), and only the clause's pass/fail comparison uses the rest-mean.
            var gateMean = tile.Samples > 1
                ? (tile.Mean * tile.Samples - tile.Peak) / (tile.Samples - 1)
                : tile.Mean;

            var decision = DecideRobustFirst(
                bucket, tile.Peak, tile.Mean,
                classicalDeviationThreshold, modifiedZThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap,
                window, correctMean: true, gateMean: gateMean);

            scored.Add((decision, tile, bucket));
        }

        if (scored.Count == 0)
        {
            // #8293: a window whose collection covers under half of the window — a collector that was away and
            // returned into a burst — has only that sliver to build a whole-window mean from, so the fallback would
            // reach the verdict the coverage rule removes. The gate answers for it: a verdict that does not fire,
            // over the highest-peak under-covered tile and its own bucket, scored 0 and fired 0.
            if (cadence is { } windowCadence && underCovered is { } sliver && WindowTiles.CoveredTime(tiles, windowCadence) < window / 2)
            {
                return new TileVerdict(
                    new ZDecision(Fire: false, Sigma: 0.0, LowQualityBaseline: false, FallbackExceedance: 0.0),
                    sliver, map.For(sliver.LocalHour.Hour, (int)sliver.LocalHour.DayOfWeek), TilesScored: 0, TilesFired: 0);
            }

            // Design §1's never-blind rule: no tile scored at all → null, caller falls back to EvaluateZScore.
            return null;
        }

        var firing = scored.Where(s => s.Decision.Fire).ToList();
        var tilesFired = firing.Count;
        // ≥ 1 tile fires → the worst tile is the firing one with the largest Sigma, ties to the later LocalHour;
        // nothing fires → the highest-Sigma tile among every tile that was scored (still reported, Fire stays
        // false because that tile's own Decision.Fire is false).
        var candidates = tilesFired > 0 ? firing : scored;
        var worst = candidates
            .OrderByDescending(s => s.Decision.Sigma)
            .ThenByDescending(s => s.Tile.LocalHour)
            .First();

        return new TileVerdict(worst.Decision, worst.Tile, worst.Bucket, scored.Count, tilesFired);
    }

    /// <param name="correctMean">#3653: when true, the trustworthy path's mean clause is judged against the same
    /// Šidák-raised <c>peakThreshold</c> as the peak clause (H tile means are H chances under the null, as for the peak).
    /// False keeps the whole-window pair overloads unchanged. The untrustworthy and zero-history paths ignore it, since
    /// neither compares the mean against a Šidák-corrected threshold (see <see cref="Decide"/>).</param>
    private static ZDecision DecideRobustFirst(
        BaselineBucket baseline,
        double peak,
        double? windowMean,
        double classicalDeviationThreshold,
        double modifiedZThreshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap,
        TimeSpan? window = null,
        bool correctMean = false,
        double? gateMean = null)
    {
        var robustSigma = baseline.EffectiveRobustSigma;
        if (robustSigma <= 0)
        {
            return Decide(
                baseline.Mean, baseline.EffectiveStdDev, baseline.IsTrustworthy, peak, windowMean,
                classicalDeviationThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap, baseline.IsZeroHistory, window, correctMean, gateMean);
        }

        /* A zero-history bucket cannot reach here: IsZeroHistory requires Mad <= 0, which is EffectiveRobustSigma
           0 (absent an absolute floor, which only bounded metrics carry and which is itself dispersion the bucket
           does have). The flag is threaded anyway so the two calls read the same and neither can silently drop it. */
        return Decide(
            baseline.Median, robustSigma, baseline.IsTrustworthy, peak, windowMean,
            modifiedZThreshold, magnitudeFloor, absoluteFallbackBar, sigmaCap, baseline.IsZeroHistory, window, correctMean, gateMean);
    }

    /// <summary>The decision body both frames share: classical (mean, floored stddev) or robust (median, MAD sigma). A null
    /// <paramref name="windowMean"/> makes every mean clause true, giving the peak-only verdict.</summary>
    private static ZDecision Decide(
        double center,
        double dispersion,
        bool isTrustworthy,
        double peak,
        double? windowMean,
        double threshold,
        double magnitudeFloor,
        double absoluteFallbackBar,
        double sigmaCap,
        bool isZeroHistory = false,
        TimeSpan? window = null,
        bool correctMean = false,
        double? gateMean = null)
    {
        // #3653 A8 slice 1: the Sidák-corrected peak cutoff, applied to the PEAK clause only (the mean clause
        // below keeps judging against `threshold` unchanged — it is already sample-count-neutral, see the
        // AnomalyThresholds.NAwarePeakCutoff and class remarks). `window` null, or at/under the 4-hour reference
        // window, returns `threshold` itself — byte-identical to the pre-#3653/pre-A8 verdict.
        var peakThreshold = window is { } w ? AnomalyThresholds.NAwarePeakCutoff(threshold, w) : threshold;

        /* #3691 lane 41: the ZERO-HISTORY arm, ONE `if` at the very top, so every verdict for every other
           baseline shape is structurally untouched — nothing runs before this test, nothing below it changed.

           A bucket that cleared its tier's sample AND distinct-day floors and held nothing but zeros (the
           BaselineBucket.IsZeroHistory contract) was reaching the untrustworthy path below, because an
           all-zero bucket has no dispersion and so can never be trustworthy. That routed a month of MEASURED
           quiet to the absolute-fallback bar — a bar deliberately sized for a peak on a young store, where the
           honest answer really is "we do not know your normal yet". Here we do know it, exactly: for a metric
           bounded below by zero, thirty days of zeros across enough distinct days is the strongest statement a
           baseline can make about this hour. Measured consequence, the face of this lane: ANOMALY_PG_BLOCKING
           with 92 blocked sessions against a clean month read 0.5, "first occurrence, no baseline yet".

           So the peak is judged as an EXTREMITY, not as a deviation: any peak clearing the magnitude floor is
           categorically outside a history with no non-zero sample in it. peakSigma is pinned at sigmaCap — a
           CAP, not a measurement (the true quantity is unbounded: (peak - 0) / 0), which is why the advice for
           this arm prints no σ figure and says "beyond any σ" instead.

           THE MAGNITUDE FLOOR IS THE ONLY NOISE GUARD HERE, DELIBERATELY. The #3653 pair gate cannot
           discriminate on this arm: against a zero centre with zero dispersion, ANY non-zero window mean is
           infinitely far out, so a mean clause would either be vacuous (every non-zero mean passes) or an
           arbitrary new bar this lane has no measurement for. MeanSigma therefore carries the same cap when
           the caller supplied a mean and stays null when it did not — never 0, which would read as "the mean
           sat at baseline". The floor is what keeps the single lock handoff caught mid-flight (1 blocked
           session against PgBlockedSessionsFloor = 3) out, and it is the bar these families' floors were
           chosen as: the lowest value that is not trivial. A peak UNDER the floor does not fire, exactly as
           today.

           LowQualityBaseline stays FALSE here and ZeroHistory says which arm ran, so the detectors stamp
           baseline_low_quality = 0 / baseline_zero_history = 1 and the scorer grades the capped sigma on its
           normal deviation ramp (FactScorer.ScoreAnomalyFact) rather than the young-store fallback ramp that
           floors at 0.5. FallbackExceedance is 0: no absolute bar was used, and the scorer must not grade one. */
        if (isZeroHistory)
        {
            var zeroHistorySigma = sigmaCap;
            return new ZDecision(
                peak >= magnitudeFloor,
                zeroHistorySigma,
                LowQualityBaseline: false,
                FallbackExceedance: 0.0,
                ThresholdUsed: threshold,
                MeanSigma: windowMean is null ? null : zeroHistorySigma,
                ZeroHistory: true);
        }

        var peakSigma = dispersion > 0
            ? Math.Min((peak - center) / dispersion, sigmaCap)
            : 0.0;
        double? meanSigma = windowMean is null
            ? null
            : dispersion > 0 ? Math.Min((windowMean.Value - center) / dispersion, sigmaCap) : 0.0;

        if (isTrustworthy)
        {
            // dispersion > 0 is guaranteed when trustworthy (IsTrustworthy requires EffectiveStdDev > 0;
            // the robust frame arrives here only when EffectiveRobustSigma > 0).
            var peakDeviation = (peak - center) / dispersion;
            // #3653 A8 slice 1: the peak clears the (possibly N-aware-raised) peakThreshold; the floor is
            // unchanged. ThresholdUsed carries peakThreshold, not threshold, so fire_threshold reports what was
            // actually applied to the peak (class remarks; the scorer anchors its severity ramp here).
            var peakClears = peakDeviation >= peakThreshold && peak >= magnitudeFloor;
            // #3653: the mean's deviation clears the SAME (un-corrected) cutoff; the floor stays on the peak.
            // #3653 A8 option B (lane L1a): `correctMean` raises that bar to the SAME peakThreshold the peak
            // clause was just judged against — tile mode's own correction (design §1); every whole-window caller
            // leaves it false and keeps `threshold` exactly as before.
            var meanThreshold = correctMean ? peakThreshold : threshold;
            // #3653 A8 option B (lane L1d): the lone-spike guard. The clause's pass/fail comparison uses
            // `gateMean ?? windowMean` — in tile mode the caller supplies the tile's mean WITHOUT its own peak
            // sample, so a single hot sample cannot corroborate itself. MeanSigma above stays computed from the
            // FULL `windowMean`, so the reported mean and its deviation are unaffected.
            var meanClears = windowMean is null || ((gateMean ?? windowMean.Value) - center) / dispersion >= meanThreshold;
            return new ZDecision(peakClears && meanClears, Math.Min(peakDeviation, sigmaCap), LowQualityBaseline: false, FallbackExceedance: 0.0, ThresholdUsed: peakThreshold, MeanSigma: meanSigma);
        }

        // Untrustworthy baseline → absolute-threshold fallback (NOT silence). The exceedance (>= 1.0 on a
        // fire) is carried so the scorer can grade it off the absolute bar instead of the untrustworthy z.
        // #3653: the mean clears the magnitude FLOOR (the lower, "not trivial" bar — class remarks); the
        // exceedance stays the peak's, since that is what the scorer grades and the finding reports.
        var peakClearsBar = peak >= absoluteFallbackBar;
        // #3653 A8 option B (lane L1d): the same lone-spike guard on the untrustworthy path's floor comparison.
        var meanClearsFloor = windowMean is null || (gateMean ?? windowMean.Value) >= magnitudeFloor;
        return new ZDecision(
            peakClearsBar && meanClearsFloor,
            peakSigma,
            LowQualityBaseline: true,
            FallbackExceedance: absoluteFallbackBar > 0 ? peak / absoluteFallbackBar : 0.0,
            ThresholdUsed: threshold,
            MeanSigma: meanSigma);
    }
}
