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
/// The newest interval is still running and nearly always partial, so it is not counted.
/// </summary>
public static class QueryStorePartialPoints
{
    /// <summary>What <see cref="ManyText"/> holds in place of the number.</summary>
    public const string CountMark = "{count}";

    public const string OneText = "1 point was read only in part, because collection paused or failed. Its work can be too low or miss a database.";

    public const string ManyText = CountMark + " points were read only in part, because collection paused or failed. Their work can be too low or miss a database.";

    /// <summary>
    /// The partial points, those with covered seconds, that ended by the start of the newest point. An interval that ends later runs beside the newest one:
    /// databases can have different interval lengths. The web page counts the same way (queryStorePartialCaption), over the points it draws.
    /// </summary>
    public static int Count(IReadOnlyCollection<(DateTime Start, DateTime? End, double? CoveredSeconds)> points)
    {
        ArgumentNullException.ThrowIfNull(points);
        if (points.Count == 0)
        {
            return 0;
        }

        var newest = points.Max(p => p.Start);
        return points.Count(p => p.CoveredSeconds is not null && !(p.End > newest));
    }

    /// <summary>The note for that many partial points, "" for none.</summary>
    public static string Note(int count) => count switch
    {
        <= 0 => "",
        1 => OneText,
        _ => ManyText.Replace(CountMark, count.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal),
    };
}
