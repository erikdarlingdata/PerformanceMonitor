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

namespace PerformanceMonitor.Ui;

/// <summary>
/// Breaks a time series' line across collection gaps, so charts draw no line where nothing was collected (#1944, #1936).
/// <para>The threshold is three times the median positive point spacing, since collectors run from minutes to a day. The median
/// keeps outage gaps from inflating it (#1743).</para>
/// <para>The break is a <see cref="double.NaN"/> Y between the gap's endpoints: ScottPlot 5 breaks the line, keeps markers and
/// ignores it in axis limits. Series under three points, or with no measurable spacing, pass through.</para>
/// </summary>
public static class TimeSeriesGaps
{
    /// <summary>Gap threshold multiplier over the median positive inter-point spacing. Three keeps normal
    /// scheduler jitter and a single missed cycle connected, while an outage of two-plus cycles breaks.</summary>
    private const double CadenceMultiplier = 3.0;

    /// <summary>
    /// Returns the series with a NaN break point injected inside every gap wider than <see cref="CadenceMultiplier"/> times the
    /// series' median positive spacing. Inputs are parallel arrays with X ascending and are never mutated.
    /// Returns the original arrays when no break is needed.
    /// </summary>
    public static (double[] Xs, double[] Ys) BreakAtGaps(double[] xs, double[] ys)
        => BreakAtGaps(xs, ys, (double?)null);

    /// <summary>
    /// <see cref="BreakAtGaps(double[], double[])"/> for a series joining two grains (#7508): the Query Store Duration Trend is
    /// hourly before <c>QueryStoreTrendRoute.RawStartUtc</c> and per interval after, so one median cannot judge both. With points
    /// on both sides of <paramref name="seamX"/> (OADate) each side gets its own threshold, a crossing pair takes the larger,
    /// and a side too short borrows the other's. Otherwise the plain rule applies.
    /// </summary>
    public static (double[] Xs, double[] Ys) BreakAtGaps(double[] xs, double[] ys, double? seamX)
    {
        if (xs is null || ys is null || xs.Length != ys.Length || xs.Length < 3)
        {
            return (xs!, ys!);
        }

        var threshold = GapThreshold(xs);
        var beforeSeam = 0.0;
        var afterSeam = 0.0;
        var seamAt = 0.0;
        var seamed = false;
        if (seamX is double seam && double.IsFinite(seam))
        {
            var first = Array.FindIndex(xs, x => x >= seam);
            if (first > 0)
            {
                var before = GapThreshold(xs[..first]);
                var after = GapThreshold(xs[first..]);
                if (before is not null || after is not null)
                {
                    seamed = true;
                    seamAt = seam;
                    beforeSeam = before ?? after!.Value;
                    afterSeam = after ?? before!.Value;
                }
            }
        }

        if (!seamed && threshold is null)
        {
            return (xs, ys);
        }

        List<int>? breakAfter = null;
        for (var i = 0; i < xs.Length - 1; i++)
        {
            var limit = !seamed
                ? threshold!.Value
                : xs[i] >= seamAt ? afterSeam : xs[i + 1] < seamAt ? beforeSeam : Math.Max(beforeSeam, afterSeam);
            if (xs[i + 1] - xs[i] > limit)
            {
                (breakAfter ??= new List<int>()).Add(i);
            }
        }

        if (breakAfter is null)
        {
            return (xs, ys);
        }

        var outXs = new double[xs.Length + breakAfter.Count];
        var outYs = new double[ys.Length + breakAfter.Count];
        var next = 0;
        var write = 0;
        foreach (var b in breakAfter)
        {
            var count = b - next + 1;
            Array.Copy(xs, next, outXs, write, count);
            Array.Copy(ys, next, outYs, write, count);
            write += count;

            /* The break sits mid-gap so neither endpoint's marker moves and hover/crosshair math on the
               real points is unaffected. */
            outXs[write] = xs[b] + (xs[b + 1] - xs[b]) / 2.0;
            outYs[write] = double.NaN;
            write++;
            next = b + 1;
        }

        Array.Copy(xs, next, outXs, write, xs.Length - next);
        Array.Copy(ys, next, outYs, write, ys.Length - next);

        return (outXs, outYs);
    }

    /// <summary>
    /// Spans in which no series drew a point, judged over all series together (#8644), since a series with few points has no
    /// cadence of its own. Spans over <see cref="CadenceMultiplier"/> times the combined median positive spacing. Empty when
    /// there is no measurable cadence.
    /// </summary>
    public static IReadOnlyList<(double From, double To)> OutagesAcross(IEnumerable<double[]> seriesXs)
    {
        var all = seriesXs.SelectMany(x => x).Where(double.IsFinite).Distinct().OrderBy(x => x).ToArray();
        var outages = new List<(double From, double To)>();
        if (all.Length < 3 || GapThreshold(all) is not double threshold)
        {
            return outages;
        }

        for (var i = 0; i < all.Length - 1; i++)
        {
            if (all[i + 1] - all[i] > threshold)
            {
                outages.Add((all[i], all[i + 1]));
            }
        }

        return outages;
    }

    /// <summary>
    /// <see cref="BreakAtGaps(double[], double[])"/>, plus a break wherever one of <paramref name="outages"/> (from
    /// <see cref="OutagesAcross"/>) lies between two neighbouring points of this series (#8644).
    /// </summary>
    public static (double[] Xs, double[] Ys) BreakAtGaps(double[] xs, double[] ys, IReadOnlyList<(double From, double To)> outages)
    {
        var (ownXs, ownYs) = BreakAtGaps(xs, ys, (double?)null);
        if (outages is null || outages.Count == 0 || ownXs is null || ownXs.Length < 2)
        {
            return (ownXs!, ownYs!);
        }

        var outXs = new List<double>(ownXs.Length + outages.Count);
        var outYs = new List<double>(ownYs.Length + outages.Count);
        for (var i = 0; i < ownXs.Length; i++)
        {
            outXs.Add(ownXs[i]);
            outYs.Add(ownYs[i]);
            if (i + 1 < ownXs.Length
                && !double.IsNaN(ownYs[i]) && !double.IsNaN(ownYs[i + 1])
                && outages.Any(o => o.From >= ownXs[i] && o.To <= ownXs[i + 1]))
            {
                outXs.Add(ownXs[i] + (ownXs[i + 1] - ownXs[i]) / 2.0);
                outYs.Add(double.NaN);
            }
        }

        return outXs.Count == ownXs.Length ? (ownXs, ownYs) : (outXs.ToArray(), outYs.ToArray());
    }

    /// <summary>
    /// The gap threshold for an ascending X array: <see cref="CadenceMultiplier"/> x the median positive spacing, or null
    /// with fewer than two distinct timestamps. Zero spacings (duplicate timestamps from series sharing a collection cycle)
    /// are excluded, since they would drag the median to zero and break the line everywhere.
    /// </summary>
    internal static double? GapThreshold(double[] xs)
    {
        var deltas = new List<double>(xs.Length - 1);
        for (var i = 0; i < xs.Length - 1; i++)
        {
            var d = xs[i + 1] - xs[i];
            if (d > 0)
            {
                deltas.Add(d);
            }
        }

        if (deltas.Count < 2)
        {
            return null;
        }

        deltas.Sort();
        var mid = deltas.Count / 2;
        var median = deltas.Count % 2 == 1
            ? deltas[mid]
            : (deltas[mid - 1] + deltas[mid]) / 2.0;

        return median > 0 ? median * CadenceMultiplier : null;
    }
}
