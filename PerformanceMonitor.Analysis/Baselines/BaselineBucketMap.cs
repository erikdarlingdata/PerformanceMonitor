/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>
/// #3653 A8 option B: the precomputed (hour, dow) baseline map bundled with the window clock it is looked up against, for
/// <c>AnomalyGate.EvaluateTiles</c> scoring a window split into per-target-local-hour tiles.
/// <para>
/// The keys are LOCAL (hour, dow), the same key the provider's baseline SQL wrote (see <c>BaselineLocalClock</c>). A tile's own
/// <c>WindowTile.LocalHour</c> is already local, so <see cref="For"/> does not resolve anything. <see cref="WindowClock"/> is for a caller that
/// converts a tile's local hour back to a UTC instant.
/// </para>
/// <para>
/// The providers (<c>PgBaselineProvider.GetBucketMapAsync</c>, <c>Lite/Analysis/BaselineProvider.cs</c>) re-resolve <see cref="BaselineLocalClock.Resolve"/>
/// over the ANALYSIS window rather than the cached 30-day window, because a DST step can fall inside one and not the other. This type only carries the result.
/// </para>
/// </summary>
public sealed record BaselineBucketMap(
    IReadOnlyDictionary<(int HourOfDay, int DayOfWeek), BaselineBucket> Buckets,
    LocalClockWindow WindowClock)
{
    /// <summary>
    /// The bucket for one tile's (local hour, local day-of-week) key through <see cref="BaselineMath.SelectBucket"/>'s Full, HourOnly, Flat selection.
    /// Each tile is looked up independently, so each can land on a different tier with its own trust and zero-history state.
    /// </summary>
    public BaselineBucket For(int hour, int dow) => BaselineMath.SelectBucket(Buckets, hour, dow);

    /// <summary>
    /// The empty map (no buckets, UTC keying) for a caller with nothing computed yet. <paramref name="end"/> is the window clock's anchor,
    /// as <c>LocalClockWindow.Utc</c> takes it.
    /// </summary>
    public static BaselineBucketMap Empty(DateTime end) =>
        new(new Dictionary<(int, int), BaselineBucket>(), LocalClockWindow.Utc(end));
}

/// <summary>
/// #3653 A8 option B: one target-local hour's slice of an analysis window, as the tiled window SQL returns it
/// (<c>local_hour, peak, mean, samples</c>, plus <c>peak_time</c> where the family has one). <see cref="LocalHour"/> is Kind Unspecified like every
/// other local time here, and its <c>Hour</c> and <c>DayOfWeek</c> key <see cref="BaselineBucketMap.For"/>.
/// </summary>
/// <param name="LocalHour">The tile's target-local hour boundary. Kind Unspecified.</param>
/// <param name="Peak">The tile's MAX for the family's statistic, judged by <c>AnomalyGate</c>'s peak clause.</param>
/// <param name="Mean">The tile's MEAN, judged by the mean clause under the same corrected cutoff as the peak.</param>
/// <param name="Samples">Samples observed in this tile. Below <c>AnomalyThresholds.MinTileSamples</c> the tile is not scored.</param>
/// <param name="PeakTimeUtc">The UTC instant the peak was observed at, or <c>null</c> for families with no per-tile peak time.</param>
/// <param name="Collections">#8293: distinct collector instants in this tile (the <c>tile_collections</c> column of <see cref="WindowTiles.CoverageColumnsSql"/>),
/// idle ones included. Instants, not rows: the I/O families carry several file rows per collection. A tile under
/// <c>AnomalyThresholds.MinTileCoverage</c> is not scored. 0 when the row carries no coverage columns, which also leaves the tile unscored.</param>
/// <param name="CollectionSpan">#8293: the tile's first collection instant to its last (<c>tile_span_seconds</c>). Zero for a single instant.</param>
public readonly record struct WindowTile(
    DateTime LocalHour,
    double Peak,
    double Mean,
    long Samples,
    DateTime? PeakTimeUtc = null,
    long Collections = 0,
    TimeSpan CollectionSpan = default);
