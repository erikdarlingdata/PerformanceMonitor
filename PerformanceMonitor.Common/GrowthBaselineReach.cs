/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>
/// How far a nominal growth window's baseline snapshot may sit from the span its name promises. get_table_index_sizes reads
/// each baseline as the index snapshot nearest the window's cutoff within <see cref="Tolerance"/> either side, the rule
/// get_storage_growth applies to database baselines, so a daily collector that missed its run at the mark resolves to the
/// snapshot a day inside it. A store with a gap wider than the tolerance on both sides of a cutoff has no baseline there.
/// A figure then stands only when the span from the baseline to the latest snapshot, rounded to the nearest whole day, is within
/// the tolerance of the window (6 to 8 days for 7, 29 to 31 for 30). The rounding keeps early or late run drift from flipping
/// the guard at the edges, and the guard refuses a stale latest snapshot whose "7-day" baseline is only a day or two before it.
/// Both products judge their baselines here.
/// </summary>
public static class GrowthBaselineReach
{
    /// <summary>How far from its cutoff a baseline snapshot may sit: one day either side, the storage-growth reader's rule.</summary>
    public static readonly TimeSpan Tolerance = TimeSpan.FromDays(1);

    /// <summary>The shorter nominal window, in days.</summary>
    public const int ShortWindowDays = 7;

    /// <summary>The longer nominal window, in days.</summary>
    public const int LongWindowDays = 30;

    /// <summary>The shortest span a figure for <paramref name="windowDays"/> may cover.</summary>
    public static TimeSpan ShortestSpan(int windowDays) => TimeSpan.FromDays(windowDays) - Tolerance;

    /// <summary>The longest span a figure for <paramref name="windowDays"/> may cover.</summary>
    public static TimeSpan LongestSpan(int windowDays) => TimeSpan.FromDays(windowDays) + Tolerance;

    /// <summary>
    /// True when a baseline snapshot exists and the span from it to the latest snapshot, to the nearest whole day, is within
    /// reach of the window: the figure measured from it may carry the window's name.
    /// </summary>
    public static bool Covers(DateTime? baselineSnapshot, DateTime latestSnapshot, int windowDays)
    {
        if (baselineSnapshot is not { } baseline) return false;
        var wholeDays = Math.Round((latestSnapshot - baseline).TotalDays, MidpointRounding.AwayFromZero);
        return wholeDays >= ShortestSpan(windowDays).TotalDays && wholeDays <= LongestSpan(windowDays).TotalDays;
    }

    /// <summary>
    /// True when the store's span (whole calendar days between its earliest and latest snapshots) is too short to hold any
    /// snapshot within the tolerance of the window's cutoff: nothing is that old, which is not a gap.
    /// </summary>
    public static bool StoreYoungerThan(int daysOfData, int windowDays) => daysOfData < ShortestSpan(windowDays).TotalDays;

    /// <summary>The range a figure for <paramref name="windowDays"/> may span, for a sentence: "6 to 8 days".</summary>
    public static string DescribeRange(int windowDays) =>
        string.Create(CultureInfo.InvariantCulture, $"{ShortestSpan(windowDays).TotalDays:0.#} to {LongestSpan(windowDays).TotalDays:0.#} days");

    /// <summary>The tolerance, for a sentence: "a day".</summary>
    public static string ToleranceWords =>
        Tolerance == TimeSpan.FromDays(1) ? "a day" : string.Create(CultureInfo.InvariantCulture, $"{Tolerance.TotalDays:0.#} days");

    /// <summary>
    /// Why a store old enough to hold a baseline has none for the window: no snapshot lies within the tolerance of the cutoff
    /// on either side (a gap in the snapshots). "no snapshot lies within a day of 7 days ago".
    /// </summary>
    public static string NoneWithinToleranceClause(int windowDays) =>
        string.Create(CultureInfo.InvariantCulture, $"no snapshot lies within {ToleranceWords} of {windowDays} days ago");

    /// <summary>
    /// Why an existing baseline snapshot is out of reach of its window, for the history note: the snapshot, how far it sits from the
    /// latest, and the range the figure may span. Null when the baseline covers the window or there is no snapshot at all.
    /// </summary>
    public static string? OutOfReachClause(DateTime? baselineSnapshot, DateTime latestSnapshot, int windowDays)
    {
        if (baselineSnapshot is not { } baseline || Covers(baseline, latestSnapshot, windowDays)) return null;
        var spanDays = (latestSnapshot - baseline).TotalDays;
        return string.Create(CultureInfo.InvariantCulture,
            $"the snapshot nearest {windowDays} days ago is from {baseline:o}, {spanDays:0.#} days before the latest snapshot and outside the {DescribeRange(windowDays)} a {windowDays}-day figure may span");
    }
}
