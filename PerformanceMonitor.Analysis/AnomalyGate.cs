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
/// The shared z-score anomaly gate for Lite <c>AnomalyDetector</c>, Darling <c>PgAnomalyDetector</c>, Dashboard
/// <c>SqlServerAnomalyDetector</c> and <c>PgTargetAnomalyDetector</c>, so their decisions cannot drift.
/// <para>
/// The #1486 magnitude floors and the baseline-quality gate (BaselineBucket.IsTrustworthy) are complementary, not AND-ed:
/// ANDing them blinds a young store (untrustworthy z, and a trivial value clears no floor).
/// </para>
/// <list type="bullet">
///   <item>Trustworthy baseline: trust z, with the magnitude floor as a sanity ceiling.</item>
///   <item>Untrustworthy baseline: z is meaningless, so fire only on the higher absolute-fallback bar.</item>
///   <item>Zero history (#3691): a bucket that cleared its tier's sample and distinct-day floors and was never non-zero
///     (<c>BaselineBucket.IsZeroHistory</c>) is the strongest baseline statement, not the weakest. Any peak clearing the
///     magnitude floor fires. See <c>Decide</c> for why the floor is the only noise guard there.</item>
/// </list>
/// The displayed sigma uses whatever dispersion the baseline has (capped).
/// <para>
/// #3653: the gate judges the window peak AND the window mean. A peak-only test rose with the sample count (the max of
/// N draws), so a 24-hour pass reported more anomalies than a 4-hour pass on identical behaviour. The mean is
/// sample-count-neutral.
/// </para>
/// <list type="bullet">
///   <item>Trustworthy: z on both peak and mean, with the magnitude floor on the peak only (it is sized for a peak, and a
///     sustained shift is not trivial just because its mean sits under that floor).</item>
///   <item>Untrustworthy: the peak clears the fallback bar AND the mean clears the magnitude floor. The fallback bar is
///     sized for a young-store peak, so holding the mean to it would give up new-deployment coverage.</item>
/// </list>
/// <para>
/// Reported <c>Sigma</c> stays the peak's (the scorer grades it) and <c>ZDecision.MeanSigma</c> rides beside it. The
/// peak-only overloads are transitional: no mean clause and <c>MeanSigma</c> null, so callers without a window mean
/// (PostgreSQL-target families, the frozen Dashboard twin) inherit the gate until they switch to the pair overload.
/// </para>
/// </summary>
public static class AnomalyGate
{
    /// <summary>Outcome of a z-vs-absolute-fallback decision.</summary>
    /// <param name="Fire">Whether the anomaly should be emitted.</param>
    /// <param name="Sigma">Capped deviation-in-sigmas of the window PEAK for display (0 when the baseline has no
    /// dispersion). Always the peak's, since #3653 added the mean to the decision only.</param>
    /// <param name="LowQualityBaseline">True when the decision took the absolute-fallback path (thin baseline).</param>
    /// <param name="FallbackExceedance">Peak divided by the absolute-fallback bar, set only on the low-quality path (0
    /// otherwise). There the stored <c>Sigma</c> is the real (small) z, which the scorer's 2σ gate would zero out, so
    /// <c>FactScorer.ScoreAnomalyFact</c> grades the fire off this exceedance instead.</param>
    /// <param name="ThresholdUsed">#1743: the firing cutoff this decision was judged against (knob-scaled classical, or
    /// modified-z on the robust path). The scorer anchors its severity ramp here.</param>
    /// <param name="MeanSigma">#3653: the window MEAN's capped deviation-in-sigmas in the same frame as
    /// <paramref name="Sigma"/>. <c>null</c> when the caller supplied no window mean, never 0, which would read as
    /// "the mean sat at baseline".</param>
    /// <param name="ZeroHistory">#3691: the decision took the zero-history extremity arm. Mutually exclusive with
    /// <paramref name="LowQualityBaseline"/> (detectors stamp <c>baseline_low_quality = 0</c>, <c>baseline_zero_history = 1</c>).
    /// <c>Sigma</c> and <c>MeanSigma</c> are the display cap on this arm, not measurements.</param>
    public readonly record struct ZDecision(bool Fire, double Sigma, bool LowQualityBaseline, double FallbackExceedance, double ThresholdUsed = 0, double? MeanSigma = null, bool ZeroHistory = false);

    /// <summary>
    /// Decides whether a z-score anomaly fires on the window PEAK alone. Transitional: prefer the pair overload (see the
    /// class remarks). Callers pass the baseline's <paramref name="mean"/>, its <paramref name="effectiveStdDev"/> (already
    /// floored) and its <paramref name="isTrustworthy"/> flag. It takes primitives because BaselineBucket is triplicated.
    /// </summary>
    /// <param name="magnitudeFloor">#1486 sanity ceiling: in the z-path the observed peak must also clear this.</param>
    /// <param name="absoluteFallbackBar">The higher bar the peak must clear when the baseline is untrustworthy. Should be
    /// strictly above <paramref name="magnitudeFloor"/>.</param>
    /// <param name="sigmaCap">Display cap for the reported sigma (#1486's 25σ cap).</param>
    /// <param name="isZeroHistory">#3691: the bucket's <c>IsZeroHistory</c>. Defaults false because this primitive frame
    /// has no bucket to ask. The frozen Dashboard twin passes its own bucket's primitives here.</param>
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

    /// <summary>
    /// #3653: the pair gate on the classical frame. Fires only when the window <paramref name="peak"/> AND the window
    /// <paramref name="windowMean"/> both clear the class-remarks rules. <paramref name="mean"/> is the BASELINE's mean and
    /// <paramref name="windowMean"/> is the analysis window's. <c>Sigma</c> is the peak's, <c>MeanSigma</c> the mean's.
    /// </summary>
    /// <param name="window">The analysis window's length (<c>context.TimeRangeEnd - context.TimeRangeStart</c>). <c>null</c>
    /// judges the peak clause against <paramref name="deviationThreshold"/> unchanged. When supplied, the peak clause alone
    /// is judged against the Šidák-corrected <c>AnomalyThresholds.NAwarePeakCutoff(deviationThreshold, window)</c>, a no-op
    /// at the 4-hour reference window or shorter. The mean clause and magnitude floor are unaffected.</param>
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

    /// <summary>
    /// #1743: the robust-first gate on the window PEAK alone. Transitional: prefer the pair overload beside it. When the
    /// bucket carries robust statistics, the deviation is the modified z-score against median/EffectiveRobustSigma at
    /// <paramref name="modifiedZThreshold"/>, which catches sustained deviations a burst-inflated stddev masks. The same
    /// magnitude floors, trust gate and fallback interplay apply. A bucket without robust statistics (rollup-bound metrics,
    /// pooled-synthesis fallback tiers) reports EffectiveRobustSigma 0 and degrades to the classical gate at
    /// <paramref name="classicalDeviationThreshold"/>.
    /// <para>#3691: the two bucket overloads read <c>baseline.IsZeroHistory</c> themselves, so every caller that passes a
    /// bucket inherits the zero-history arm.</para>
    /// </summary>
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

    /// <summary>
    /// #3653: the pair gate on the robust-first frame. The window <paramref name="windowMean"/> is judged beside the window
    /// <paramref name="peak"/>, both as modified z-scores at <paramref name="modifiedZThreshold"/> on the robust path. A
    /// bucket without robust statistics degrades both to the classical pair gate at
    /// <paramref name="classicalDeviationThreshold"/>. <c>Sigma</c> is the peak's, <c>MeanSigma</c> the mean's.
    /// </summary>
    /// <param name="window">See the classical pair overload: <c>null</c> changes nothing, and supplied it Šidák-corrects the
    /// peak clause only, on whichever frame the bucket degrades to.</param>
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

    /// <summary>
    /// #3653: one tile's verdict from <see cref="EvaluateTiles"/>, plus the tile and bucket it was scored against so the
    /// caller can build a finding (<c>tile_local_hour</c>, <c>tile_day_of_week</c>, <c>tile_start_ticks</c>).
    /// </summary>
    /// <param name="Decision">The worst tile's own <see cref="ZDecision"/>. <c>Sigma</c> is that tile's peak deviation and
    /// <c>ThresholdUsed</c> is the k_W applied to it.</param>
    /// <param name="Tile">The worst tile. Its <c>Peak</c> and <c>Mean</c> are what the finding reports in place of the
    /// whole-window statistics.</param>
    /// <param name="Bucket">The baseline bucket the worst tile was scored against, for <c>AddBaselineContext</c>.</param>
    /// <param name="TilesScored">How many tiles cleared <c>minTileSamples</c> and the coverage rule and had a non-empty
    /// bucket (<c>tiles_scored</c>). 0 on the non-firing verdict for a window whose own collection covers under half of it.</param>
    /// <param name="TilesFired">How many scored tiles had <c>Decision.Fire</c> true (<c>tiles_fired</c>).</param>
    public readonly record struct TileVerdict(ZDecision Decision, WindowTile Tile, BaselineBucket Bucket, int TilesScored, int TilesFired);

    /// <summary>
    /// #3653: scores every tile in <paramref name="tiles"/> against its own (hour, dow) bucket in <paramref name="map"/> and
    /// returns the window's verdict. Fires when at least one tile fires (the worst firing tile, largest <c>Sigma</c>, ties to
    /// the later <c>LocalHour</c>). When every scored tile is judged and none fires, it still returns a verdict with
    /// <c>Decision.Fire = false</c>, the highest-<c>Sigma</c> scored tile and <c>TilesFired = 0</c>. Returns <c>null</c> only
    /// when no tile could be scored and the window's own collection covers at least half of it, and the caller then falls
    /// back to the whole-window <see cref="EvaluateZScore(BaselineBucket,
    /// double,double,double,double,double,double,TimeSpan?)"/> pair against the start bucket rather than go silent.
    /// <para>#8293: a tile is scored only once its collection covers at least <see cref="AnomalyThresholds.MinTileCoverage"/>
    /// of its hour: its distinct collection instants (<see cref="WindowTile.Collections"/>) each count one cadence
    /// (<see cref="WindowTiles.CollectionCadence"/>). The sample floor alone lets a one-minute collector score a three-minute
    /// sliver, and a tile that is all burst has no quiet minutes to dilute it, so its verdict would depend on when the pass
    /// runs. When every tile fails the rule and the window's collection covers under half of it, the gate returns a
    /// non-firing verdict (<c>TilesScored</c> 0) instead of <c>null</c>, so the caller does not fall back to a mean built
    /// from the same sliver.</para>
    /// <para>Each tile is decided through <see cref="DecideRobustFirst"/> with <c>correctMean: true</c>, so the tile's mean
    /// clause is judged against the same Šidák-raised k_W as its peak clause.</para>
    /// </summary>
    /// <param name="tiles">One entry per target-local hour the window's SQL grouped by. A tile below
    /// <paramref name="minTileSamples"/>, or whose collection covers under half its hour, is skipped before its bucket is
    /// looked up.</param>
    /// <param name="map">The precomputed (hour, dow) baseline map. Each tile is looked up through
    /// <see cref="BaselineBucketMap.For"/>, so each can land on a different tier with its own trust state.</param>
    /// <param name="window">The analysis window's length, fed to <c>AnomalyThresholds.NAwarePeakCutoff</c> as in the
    /// whole-window pair overload. The same k_W applies to every tile's peak and mean clause (anchored at the 4-hour
    /// reference, not at 1 tile-hour).</param>
    /// <param name="minTileSamples">The minimum-samples edge rule. Defaults to <see cref="AnomalyThresholds.MinTileSamples"/>.</param>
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

    /// <summary>
    /// The one decision body both frames share. Classical (<paramref name="center"/> = baseline mean,
    /// <paramref name="dispersion"/> = floored stddev) and robust (median, MAD-derived sigma) differ only in what they pass
    /// in. A null <paramref name="windowMean"/> is the transitional peak-only call, and every mean clause is vacuously true
    /// for it, which keeps the pre-#3653 verdict (the <c>RobustBaselineTests</c> calibration pins hold).
    /// </summary>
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
