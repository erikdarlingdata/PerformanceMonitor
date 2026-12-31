/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// #13950: the note of the Query Store duration trend chart, on the web, in the Viewer and in Lite, that counts the points that were read only in part.
/// An interval that is still running, or that ended a short while ago, can be partial with no pause at all, so it is not counted.
/// </summary>
public static class QueryStorePartialPoints
{
    /// <summary>What <see cref="ManyText"/> holds in place of the number.</summary>
    public const string CountMark = "{count}";

    public const string OneText = "1 point was read only in part, because collection paused, failed or runs less than once an hour. Its work can be too low or miss a database.";

    public const string ManyText = CountMark + " points were read only in part, because collection paused, failed or runs less than once an hour. Their work can be too low or miss a database.";

    /// <summary>What a desktop chart's hover says at a partial point.</summary>
    public const string PointText = "Read only in part";

    /// <summary>What a desktop chart says in place of its line when it has partial points and none of them has a rate.</summary>
    public const string NoRateText = "No point has a rate\nin this window";

    /// <summary>
    /// How long after its end an interval is given for the run that reads it whole. A collection every 30 minutes and a long run fit in it.
    /// </summary>
    private static readonly TimeSpan ReadAfterEnd = TimeSpan.FromMinutes(90);

    /// <summary>The latest end of a point that is counted. <paramref name="nowUtc"/> defaults to this process's clock, also for a range in the past:
    /// a point is partial by every run until now, not only by the runs until the range's end.</summary>
    public static DateTime EndedBy(DateTime? nowUtc = null) => (nowUtc ?? DateTime.UtcNow) - ReadAfterEnd;

    /// <summary>Whether a point is counted and marked: it has covered seconds and ended by <paramref name="endedByUtc"/>.</summary>
    public static bool IsPartial(DateTime start, DateTime? end, double? coveredSeconds, DateTime endedByUtc) =>
        coveredSeconds is not null && (end ?? start) <= endedByUtc;

    /// <summary>
    /// The partial points (<see cref="IsPartial"/>). The web page counts the same way
    /// (queryStorePartialCaption), over the points it draws.
    /// </summary>
    public static int Count(IEnumerable<(DateTime Start, DateTime? End, double? CoveredSeconds)> points, DateTime endedByUtc)
    {
        ArgumentNullException.ThrowIfNull(points);
        return points.Count(p => IsPartial(p.Start, p.End, p.CoveredSeconds, endedByUtc));
    }

    /// <summary>The note's first words, for the desktop charts, which show the whole <see cref="Note"/> as a tooltip. "" for none.
    /// <paramref name="marked"/>: the chart has a ring on at least one of them.</summary>
    public static string ShortNote(int count, bool marked = false) => count <= 0 ? ""
        : (count == 1 ? "1 point was" : count.ToString(CultureInfo.InvariantCulture) + " points were") + " read only in part" + (marked ? " (rings)." : ".");

    /// <summary>The note for that many partial points, "" for none. <paramref name="marked"/> as in <see cref="ShortNote"/>.</summary>
    public static string Note(int count, bool marked = false) => count <= 0 ? ""
        : (count == 1 ? OneText : ManyText.Replace(CountMark, count.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal))
            + (marked ? " Rings mark the ones on the line." : "");
}
