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
/// #3653: the (hour, dow) baseline map plus the window clock, for <c>AnomalyGate.EvaluateTiles</c>.
/// <para>Keys are target-LOCAL (hour, dow), as the baseline SQL wrote them (<c>BaselineLocalClock</c>).
/// <see cref="WindowClock"/> converts a tile's local hour back to UTC.</para>
/// <para>The providers (<c>PgBaselineProvider.GetBucketMapAsync</c>, <c>Lite/Analysis/BaselineProvider.cs</c>) resolve the
/// clock over the ANALYSIS window, not the cached baseline window, because a DST step can fall in one and not the other.</para>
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
/// #3653: one target-local hour of an analysis window, as the tiled window SQL returns it. <see cref="LocalHour"/>'s hour and
/// day of week key <see cref="BaselineBucketMap.For"/>.
/// </summary>
/// <param name="LocalHour">The tile's target-local hour boundary. Kind Unspecified.</param>
/// <param name="Peak">MAX of the family's statistic, judged by <c>AnomalyGate</c>'s peak clause.</param>
/// <param name="Mean">The MEAN, judged by the mean clause under the same corrected cutoff as the peak.</param>
/// <param name="Samples">Below <c>AnomalyThresholds.MinTileSamples</c> the tile is not scored.</param>
/// <param name="PeakTimeUtc">The UTC instant of the peak, or <c>null</c> for families with no per-tile peak time.</param>
/// <param name="Collections">#8293: distinct collector instants, idle ones included (instants, not rows: I/O families have
/// several rows each). Under <c>AnomalyThresholds.MinTileCoverage</c>, or 0 (no coverage columns), the tile is not scored.</param>
/// <param name="CollectionSpan">#8293: first to last collection instant (<c>tile_span_seconds</c>). Zero for one instant.</param>
public readonly record struct WindowTile(
    DateTime LocalHour,
    double Peak,
    double Mean,
    long Samples,
    DateTime? PeakTimeUtc = null,
    long Collections = 0,
    TimeSpan CollectionSpan = default);
