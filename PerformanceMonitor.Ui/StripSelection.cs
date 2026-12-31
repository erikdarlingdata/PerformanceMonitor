/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>The part of a time-range strip's selection a press takes hold of.</summary>
public enum StripGrip { None, Start, End, Middle }

/// <summary>
/// #13506: the arithmetic of the selection on a time-range strip, shared by the Viewer's and Lite's <c>TimeRangeSlicerControl</c>.
/// Positions are parts of the strip in [0, 1].
/// </summary>
public static class StripSelection
{
    /// <summary>The narrowest selection a gesture makes. One that is narrower already keeps its own width as the limit.</summary>
    public const double MinRange = 0.02;

    /// <summary>
    /// What a press at <paramref name="x"/> takes, all in pixels. A handle reaches <paramref name="reach"/> outward, and inward no more
    /// than a third of the selection, so both handles and the middle of a small selection stay within reach.
    /// </summary>
    public static StripGrip GripAt(double x, double left, double right, double reach)
    {
        var inward = Math.Min(reach, (right - left) / 3);
        if (x >= left - reach && x <= left + inward) return StripGrip.Start;
        if (x >= right - inward && x <= right + reach) return StripGrip.End;
        return x > left && x < right ? StripGrip.Middle : StripGrip.None;
    }

    /// <summary>The start after its handle moved by <paramref name="delta"/> from a selection of [start, end].</summary>
    public static double DragStart(double start, double end, double delta) =>
        Math.Clamp(start + delta, 0, Math.Max(0, end - Math.Min(MinRange, end - start)));

    /// <summary>The end after its handle moved by <paramref name="delta"/> from a selection of [start, end].</summary>
    public static double DragEnd(double start, double end, double delta) =>
        Math.Clamp(end + delta, Math.Min(1, start + Math.Min(MinRange, end - start)), 1);

    /// <summary>A selection of [start, end] made <paramref name="factor"/> times as wide around <paramref name="pivot"/>, inside the strip.</summary>
    public static (double Start, double End) Zoom(double start, double end, double pivot, double factor)
    {
        var span = end - start;
        if (span <= 0) return (start, end);

        var newSpan = Math.Clamp(span * factor, Math.Min(MinRange, span), 1);
        var newStart = Math.Clamp(pivot - (pivot - start) / span * newSpan, 0, 1 - newSpan);
        return (newStart, Math.Min(1, newStart + newSpan));
    }

    /// <summary>
    /// The whole buckets that hold a selection, cut to the window: the one range that the caption, the highlight and the grid show.
    /// </summary>
    public static (DateTime StartUtc, DateTime EndUtc) Snap(double start, double end, DateTime windowStartUtc, DateTime windowEndUtc, int bucketMinutes)
    {
        var windowStart = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Utc);
        var windowEnd = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Utc);
        if (windowEnd <= windowStart) return (windowStart, windowEnd);

        var span = windowEnd.Ticks - windowStart.Ticks;
        /* A bucket edge that went through a position can come back a tick off, so a time this near an edge is that edge. */
        var near = TimeSpan.FromMilliseconds(1);
        var first = SlicerBuckets.Floor(windowStart.AddTicks((long)(span * start)) + near, bucketMinutes);
        var last = SlicerBuckets.Ceiling(windowStart.AddTicks((long)(span * end)) - near, bucketMinutes);

        var newestBucket = SlicerBuckets.Floor(windowEnd.AddTicks(-1), bucketMinutes);
        if (first > newestBucket) first = newestBucket;
        if (last <= first) last = first.AddMinutes(bucketMinutes);
        return (first < windowStart ? windowStart : first, last > windowEnd ? windowEnd : last);
    }

    /// <summary>A snapped selection moved by the nearest whole number of buckets. It keeps its number of buckets and stays in the window.</summary>
    public static (DateTime StartUtc, DateTime EndUtc) Move(
        DateTime startUtc, DateTime endUtc, TimeSpan by, DateTime windowStartUtc, DateTime windowEndUtc, int bucketMinutes)
    {
        var width = TimeSpan.FromMinutes(bucketMinutes);
        var first = SlicerBuckets.Floor(startUtc, bucketMinutes);
        var last = SlicerBuckets.Ceiling(endUtc, bucketMinutes);
        var back = (first - SlicerBuckets.Floor(windowStartUtc, bucketMinutes)).Ticks / width.Ticks;
        var ahead = (SlicerBuckets.Ceiling(windowEndUtc, bucketMinutes) - last).Ticks / width.Ticks;
        /* An origin from before a reload can lie outside the window: the limits then carry it in. */
        var shift = width * Math.Clamp((long)Math.Round(by / width), -back, Math.Max(-back, ahead));
        first += shift;
        last += shift;
        return (first < windowStartUtc ? windowStartUtc : first, last > windowEndUtc ? windowEndUtc : last);
    }

    /// <summary>The end of the strip over a picked range: a range that reaches past <paramref name="nowUtc"/> ends there, so no selection asks for the future.</summary>
    public static DateTime WindowEnd(DateTime startUtc, DateTime endUtc, DateTime nowUtc) =>
        endUtc > nowUtc && nowUtc > startUtc ? DateTime.SpecifyKind(nowUtc, endUtc.Kind) : endUtc;

    /// <summary>The length of a selection for the caption: "37m", "1h", "1h 37m".</summary>
    public static string SpanText(TimeSpan span)
    {
        var minutes = Math.Max(1, (long)Math.Round(span.TotalMinutes));
        var (hours, rest) = (minutes / 60, minutes % 60);
        return hours == 0 ? string.Create(CultureInfo.InvariantCulture, $"{rest}m")
            : rest == 0 ? string.Create(CultureInfo.InvariantCulture, $"{hours}h")
            : string.Create(CultureInfo.InvariantCulture, $"{hours}h {rest}m");
    }
}
