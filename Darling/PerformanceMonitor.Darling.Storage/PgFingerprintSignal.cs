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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12050: the "one database runs the same statement many times slower than its siblings" signal. A database (one server and database entry of
/// <c>get_query_fleet_summary</c>'s PostgreSQL arm) is flagged when its mean execution time over the window is at least
/// <see cref="MinRatio"/> times the median mean of every entry of the fingerprint, and the entry and every entry the median is taken over ran the
/// statement at least <see cref="MinCalls"/> times in the window. An entry with fewer calls has too noisy a mean to be the slow one or to set the median.
///
/// <para>The bars are a judgement, not a measurement: 50 calls keeps one slow call from moving a mean by more than 2%, and 2 times is a gap a plan
/// difference, stale statistics or bloat produces and ordinary load variation between databases does not. Two entries cannot flag (the median of two
/// is their average, which neither reaches twice), so a flag needs at least three entries with enough calls.</para>
/// </summary>
public static class PgFingerprintSignal
{
    /// <summary>Calls in the window an entry needs, to be flagged and to count towards the median.</summary>
    public const int MinCalls = 50;

    /// <summary>How many times the median mean an entry's mean must reach to be flagged.</summary>
    public const double MinRatio = 2.0;

    /// <summary>What the signal saw: the median mean of the entries with enough calls (NULL when none) and how many entries that is.</summary>
    public sealed record Result(double? MedianMeanMs, int ComparedEntries, IReadOnlyList<double?> SlowerThanMedianX);

    /// <summary>
    /// For each entry, in order, its mean over the median as a ratio when it is flagged and NULL when it is not. <paramref name="entries"/> are
    /// (calls, total execution time in ms) of every entry of the fingerprint, not only the ones a response lists.
    /// </summary>
    public static Result Evaluate(IReadOnlyList<(long Calls, long TotalExecTimeMs)> entries)
    {
        ArgumentNullException.ThrowIfNull(entries);

        var compared = entries
            .Where(e => e.Calls >= MinCalls)
            .Select(e => (double)e.TotalExecTimeMs / e.Calls)
            .OrderBy(mean => mean)
            .ToList();

        double? median = null;
        if (compared.Count > 0)
        {
            var mid = compared.Count / 2;
            median = compared.Count % 2 == 1 ? compared[mid] : (compared[mid - 1] + compared[mid]) / 2;
        }

        var ratios = new double?[entries.Count];
        if (median is > 0)
        {
            for (var i = 0; i < entries.Count; i++)
            {
                var entry = entries[i];
                if (entry.Calls < MinCalls)
                {
                    continue;
                }

                var ratio = (double)entry.TotalExecTimeMs / entry.Calls / median.Value;
                if (ratio >= MinRatio)
                {
                    ratios[i] = Math.Round(ratio, 1);
                }
            }
        }

        return new Result(median, compared.Count, ratios);
    }
}
