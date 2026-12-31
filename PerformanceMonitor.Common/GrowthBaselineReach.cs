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
/// How far a growth window's baseline snapshot may sit from the span its name promises. get_table_index_sizes takes each
/// baseline as the index snapshot nearest 7 or 30 days before the latest one,
/// within <see cref="SearchTolerance"/> either side, the Storage Growth rule, so a daily collector that missed a run resolves a day inside. A wider gap on both sides means no baseline.
/// A figure stands only when baseline-to-latest, rounded to whole days (so run drift cannot flip it), is within the
/// tolerance of the window. Both products judge baselines here.
/// </summary>
public static class GrowthBaselineReach
{
    /// <summary>How far a measured span, in whole days, may be from its window: one day either side. The search for a baseline looks
    /// <see cref="SearchTolerance"/> from the mark.</summary>
    public static readonly TimeSpan Tolerance = TimeSpan.FromDays(1);

    /// <summary>How far from its mark the search looks. After a missed daily run the snapshots on both sides are a day from the mark, give or take the
    /// drift of the runs, so the search reaches an hour further.</summary>
    public static readonly TimeSpan SearchTolerance = Tolerance + TimeSpan.FromHours(1);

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
    /// snapshot within the tolerance of the window's mark: nothing is that old, which is not a gap.
    /// </summary>
    public static bool StoreYoungerThan(int daysOfData, int windowDays) => daysOfData < ShortestSpan(windowDays).TotalDays;

    /// <summary>The range a figure for <paramref name="windowDays"/> may span, for a sentence: "6 to 8 days".</summary>
    public static string DescribeRange(int windowDays) =>
        string.Create(CultureInfo.InvariantCulture, $"{ShortestSpan(windowDays).TotalDays:0.#} to {LongestSpan(windowDays).TotalDays:0.#} days");

    /// <summary>The tolerance, for a sentence: "a day".</summary>
    public static string ToleranceWords =>
        Tolerance == TimeSpan.FromDays(1) ? "a day" : string.Create(CultureInfo.InvariantCulture, $"{Tolerance.TotalDays:0.#} days");

    /// <summary>
    /// Why a store younger than the window has no baseline: "no snapshot is 7+ days older than the newest".
    /// </summary>
    public static string NoneThatOldClause(int windowDays) =>
        string.Create(CultureInfo.InvariantCulture, $"no snapshot is {windowDays}+ days older than the newest");

    /// <summary>
    /// Why a store old enough to hold a baseline has none for the window: no snapshot lies within the tolerance of the mark
    /// on either side (a gap in the snapshots). "no snapshot lies within a day of 7 days before the newest".
    /// </summary>
    public static string NoneWithinToleranceClause(int windowDays) =>
        string.Create(CultureInfo.InvariantCulture, $"no snapshot lies within {ToleranceWords} of {windowDays} days before the newest");

    /// <summary>
    /// Why an existing baseline snapshot is out of reach of its window, for the history note: the snapshot, how far it sits from the
    /// latest, and the range the figure may span. Null when the baseline covers the window or there is no snapshot at all.
    /// </summary>
    public static string? OutOfReachClause(DateTime? baselineSnapshot, DateTime latestSnapshot, int windowDays)
    {
        if (baselineSnapshot is not { } baseline || Covers(baseline, latestSnapshot, windowDays)) return null;
        var spanDays = (latestSnapshot - baseline).TotalDays;
        return string.Create(CultureInfo.InvariantCulture,
            $"the snapshot nearest {windowDays} days before the newest is from {baseline:o}, {spanDays:0.#} days before the latest snapshot and outside the {DescribeRange(windowDays)} a {windowDays}-day figure may span");
    }
}
