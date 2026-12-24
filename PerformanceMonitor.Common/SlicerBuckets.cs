/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The width of a time-range strip's buckets, chosen from the window it shows: a minute up to two hours,
/// otherwise an hour. The read that groups the rows and the strip that draws them take the width from here,
/// so their bucket stamps agree. Both widths divide a day, so a grid from any midnight lands on the same starts.
/// </summary>
public static class SlicerBuckets
{
    /// <summary>The bucket width, in minutes, for a strip over [<paramref name="startUtc"/>, <paramref name="endUtc"/>].</summary>
    public static int MinutesFor(DateTime startUtc, DateTime endUtc) => MinutesFor(endUtc - startUtc);

    /// <summary>The bucket width, in minutes, for a strip over a window of <paramref name="window"/>: a minute up to two hours, else an hour.</summary>
    public static int MinutesFor(TimeSpan window) => window.TotalHours <= 2 ? 1 : 60;

    /// <summary>The start of the <paramref name="minutes"/>-wide bucket <paramref name="at"/> falls in; the kind is kept.</summary>
    public static DateTime Floor(DateTime at, int minutes)
    {
        var width = minutes * TimeSpan.TicksPerMinute;
        return new DateTime(at.Ticks - at.Ticks % width, at.Kind);
    }

    /// <summary>The end of the bucket <paramref name="at"/> falls in, or <paramref name="at"/> itself when it sits on a bucket boundary.</summary>
    public static DateTime Ceiling(DateTime at, int minutes)
    {
        var floored = Floor(at, minutes);
        return floored == at ? at : floored.AddMinutes(minutes);
    }
}
