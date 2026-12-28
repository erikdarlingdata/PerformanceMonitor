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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>The runs of a strip's collector over its window: the ones that looked at the server, and all of them (#13645).</summary>
public sealed record StripRuns(IReadOnlyList<DateTime> Looked, IReadOnlyList<DateTime> All)
{
    /// <summary>The runs of several collectors that watch one strip up to <paramref name="endUtc"/>: a time is watched when one of them looked. Null when a read failed.</summary>
    public static StripRuns? Together(IReadOnlyCollection<StripRuns?> collectors, DateTime endUtc)
    {
        if (collectors.Any(c => c is null)) return null;

        List<DateTime> looked = [.. collectors.SelectMany(c => c!.Looked)], all = [.. collectors.SelectMany(c => c!.All)];
        if (collectors.Count > 1 && looked.Count > 0)
        {
            /* The charts judge each collector alone. While one of them still looks on its own schedule, the newer failures of another are no gap. */
            if (collectors.Any(c => c!.Looked.Count > 0 && StripGaps.SpansWithoutRuns(c, c.Looked.Min(), endUtc) is var spans && !spans.Any(s => double.IsPositiveInfinity(s.To))))
            {
                var lastLooked = looked.Max();
                all.RemoveAll(t => t > lastLooked);
            }
        }

        return new(looked, all);
    }
}

/// <summary>
/// #6651 (#6667): the time-range strip's gap rule, shared by the Darling Viewer's and Lite's <c>TimeRangeSlicerControl</c>.
/// <see cref="TimeSeriesGaps"/> breaks the ScottPlot lines. This decides where the strip's own line and area stop.
/// </summary>
public static class StripGaps
{
    /* #6651 (#5644 W7): the strip's gap rule is the web strip's (chart-gaps.js gapThresholdMs): a jump between two neighbouring real
       samples of more than three times the series' median spacing, never under five minutes, and a series with no steady cadence (the
       75th percentile of the spacings over three times the 25th) or fewer than two spacings never breaks. */
    private const int GapFactor = 3;
    private static readonly long GapFloorTicks = TimeSpan.FromMinutes(5).Ticks;

    /// <summary>The break threshold in ticks for ascending sample times, or null when nothing breaks (the web's Infinity).</summary>
    private static long? GapThresholdTicks(List<long> ticks)
    {
        var deltas = new List<long>();
        for (var i = 1; i < ticks.Count; i++)
        {
            var d = ticks[i] - ticks[i - 1];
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
        long Quantile(double p) => deltas[(int)Math.Round((deltas.Count - 1) * p, MidpointRounding.AwayFromZero)];
        if (Quantile(0.75) > GapFactor * Quantile(0.25))
        {
            return null;
        }

        var mid = deltas.Count / 2;
        var median = deltas.Count % 2 == 1 ? (double)deltas[mid] : (deltas[mid - 1] + deltas[mid]) / 2.0;
        return Math.Max((long)(GapFactor * median), GapFloorTicks);
    }

    /// <summary>
    /// The spans in which a collector did not look, as OLE dates for a chart (#13798). A chart's range can be days, so a jump between two runs
    /// that looked is judged by the spacings of all runs beside it: a changed schedule is no gap, and failed runs do not stretch what is usual.
    /// A span at the start or end of the range is open there (infinity). With fewer than three runs the whole range counts as not looked at.
    /// </summary>
    internal static IReadOnlyList<(double From, double To)> SpansWithoutRuns(StripRuns runs, DateTime startUtc, DateTime endUtc)
    {
        static long[] Ticks(IEnumerable<DateTime> times) => times.Select(t => t.Ticks).Distinct().Order().ToArray();
        static long[] Spacings(long[] times) => times.Zip(times.Skip(1), (a, b) => b - a).ToArray();
        static double Oa(long ticks) => new DateTime(ticks).ToOADate();

        var (looked, all) = (Ticks(runs.Looked), Ticks(runs.All.Concat(runs.Looked)));
        if (looked.Length == 0 || all.Length < 3)
        {
            return Everything;
        }

        var spacings = Spacings(all);
        var overall = LowerMedian(spacings);

        /* The usual spacing around a jump: the longer of the two sides, so a jump at a change of schedule is held to the slower one.
           before and after are the places in all of the runs at its two ends. */
        bool IsGap(long jump, int before, int after)
        {
            var left = spacings[Math.Max(0, before - SideSpacings)..before];
            var right = spacings[after..Math.Min(spacings.Length, after + SideSpacings)];
            var usual = Math.Max(left.Length < 2 ? 0 : LowerMedian(left), right.Length < 2 ? 0 : LowerMedian(right));
            return jump > Math.Max(GapFactor * (usual == 0 ? overall : usual), GapFloorTicks);
        }

        int Place(long run) => Array.BinarySearch(all, run);

        var spans = new List<(double From, double To)>();
        if (IsGap(looked[0] - startUtc.Ticks, 0, Place(looked[0])))
        {
            spans.Add((double.NegativeInfinity, Oa(looked[0])));
        }

        for (var i = 0; i + 1 < looked.Length; i++)
        {
            if (IsGap(looked[i + 1] - looked[i], Place(looked[i]), Place(looked[i + 1])))
            {
                spans.Add((Oa(looked[i]), Oa(looked[i + 1])));
            }
        }

        /* When the newest run failed, no run in the range has read the time since the last good one, whatever the schedule. */
        var tail = endUtc.Ticks - looked[^1];
        var tailUnread = all[^1] > looked[^1] && tail > GapFloorTicks;
        if (tailUnread || IsGap(tail, Place(looked[^1]), spacings.Length))
        {
            spans.Add((Oa(looked[^1]), double.PositiveInfinity));
        }

        return spans;
    }

    /// <summary>One open span: nothing says that anyone looked.</summary>
    internal static readonly IReadOnlyList<(double From, double To)> Everything = [(double.NegativeInfinity, double.PositiveInfinity)];

    /// <summary>How many spacings on each side of a jump say what is usual there.</summary>
    private const int SideSpacings = 3;

    /// <summary>The middle value, the smaller of two, so one outage beside another does not pass for the schedule.</summary>
    private static long LowerMedian(long[] values) => values.Order().ElementAt((values.Length - 1) / 2);

    /// <summary>Where the stem of a lone bucket at <paramref name="x"/> stands on a strip <paramref name="width"/> wide: beside the selection handles, which
    /// lie over the strip's ends and would hide it.</summary>
    public static double StemX(double x, double width, double handleWidth) =>
        width > 2 * (handleWidth + 1) ? Math.Clamp(x, handleWidth + 1, width - handleWidth - 1) : x;

    /// <summary>
    /// The end of the runs to read for a strip of hours whose rows sit at their interval's start (#13937): a run after the last hour's end tells
    /// whether that hour was idle, and an hour more holds one unless collection stopped.
    /// </summary>
    public static DateTime RunsEnd(DateTime endUtc) => SlicerBuckets.Floor(endUtc, 60).AddHours(2);

    /// <summary>
    /// #6651: the pieces the strip's line and area are drawn in, as (first index, count) into the filled buckets. The gap is
    /// decided on the real buckets (<paramref name="realTimes"/>), because <c>FillEmptyBuckets</c> leaves no bucket
    /// out and hides it. Times are compared as buckets of <paramref name="bucketMinutes"/>, the width of the strip (#13506).
    /// On a strip of minutes the threshold comes from <paramref name="collectedTimes"/>, the runs of the collector, alone: its rows can carry
    /// the time of an event. Fewer than three runs do not tell how often it runs. All its runs (<paramref name="allRunTimes"/>) do then, the ones
    /// that did not look included (#13645), and with fewer than three of those there is no gap. Filled buckets between two real buckets
    /// further apart than the threshold are left out. A shorter hole keeps its zeros. The time after a failed newest run is left out at any width, when the caller has the runs,
    /// up to <paramref name="windowEndUtc"/>, which can lie inside the last bucket. When no run looked, only the buckets with a row are drawn.
    /// On a strip of hours, the ones before <paramref name="storedStartUtc"/> are left out up to the first row: nothing is stored of them (#13851).
    /// <paramref name="intervalStartWindowUtc"/> is the window's start on a strip whose read places a row at its interval's start (#13905): a bucket
    /// without a row is left out when it starts before the window, which the read cannot fill whole, or ends after both the last row and the last good run (the last row alone when no run is known): a run inside a bucket cannot tell that the rest of it is idle (#13937).
    /// It is left out too when the time before a good run, back to the run before it or the window's start, was longer than <paramref name="maxCatchup"/>, the most a run reads back, and the unread time lies in it.
    /// On a strip of minutes only the ones with a row are drawn, because a minute without one can lie inside an interval.
    /// </summary>
    public static List<(int Start, int Count)> RunsOverFilledBuckets(IReadOnlyList<DateTime> bucketTimes, IReadOnlyList<DateTime> realTimes, int bucketMinutes, IReadOnlyList<DateTime>? collectedTimes = null,
        IReadOnlyList<DateTime>? allRunTimes = null, DateTime? windowEndUtc = null, DateTime? storedStartUtc = null, DateTime? intervalStartWindowUtc = null, TimeSpan? maxCatchup = null)
    {
        /* A minute without a row is a quiet one unless the collector did not run, and only its runs tell. An hour without a row tells by itself. */
        var minutes = bucketMinutes < 60;
        List<long> Buckets(IEnumerable<DateTime> times) => times.Select(t => SlicerBuckets.Floor(t, bucketMinutes).Ticks).Distinct().OrderBy(t => t).ToList();
        var collected = minutes ? collectedTimes ?? [] : [];
        var real = Buckets(realTimes.Concat(collected));
        var collectedBuckets = minutes ? Buckets(collected) : real;
        if (minutes && collectedBuckets.Count < 3 && allRunTimes is not null)
        {
            collectedBuckets = Buckets(allRunTimes);
        }

        var threshold = GapThresholdTicks(collectedBuckets);
        var gaps = new List<(long Lo, long Hi)>();
        if (threshold.HasValue)
        {
            for (var i = 0; i + 1 < real.Count; i++)
            {
                if (real[i + 1] - real[i] > threshold.Value)
                {
                    gaps.Add((real[i], real[i + 1]));
                }
            }
        }

        /* The runs also tell of a collector that started late or stopped before the end of the window. */
        if (minutes && threshold.HasValue && bucketTimes.Count > 0 && real.Count > 0)
        {
            if (real[0] - bucketTimes[0].Ticks > threshold.Value)
            {
                gaps.Add((long.MinValue, real[0]));
            }

            if (bucketTimes[^1].Ticks - real[^1] > threshold.Value)
            {
                gaps.Add((real[^1], long.MaxValue));
            }
        }

        /* A row before the stored start shows that its source reaches further back, so the line starts there at the latest. */
        if (!minutes && storedStartUtc is { } stored)
        {
            var first = SlicerBuckets.Floor(stored, bucketMinutes).Ticks;
            gaps.Add((long.MinValue, real.Count > 0 ? Math.Min(first, real[0]) : first));
        }

        /* While the newest run failed, nobody has read the time since the last good one, whatever the schedule (#13834). The charts' rule. */
        if (bucketTimes.Count > 0 && collectedTimes is { Count: > 0 } && allRunTimes is { Count: > 0 })
        {
            var (lastLooked, lastRun) = (collectedTimes.Max(t => t.Ticks), allRunTimes.Max(t => t.Ticks));
            if (lastRun > lastLooked && Math.Max((windowEndUtc ?? bucketTimes[^1]).Ticks, lastRun) - lastLooked > GapFloorTicks)
            {
                gaps.Add((Buckets(realTimes.Concat(collectedTimes))[^1], long.MaxValue));
            }
        }

        var onlyRows = collectedTimes is { Count: 0 } && allRunTimes is { Count: > 0 } ? Buckets(realTimes).ToHashSet() : null;
        var rows = intervalStartWindowUtc is null ? null : Buckets(realTimes).ToHashSet();
        var readThrough = realTimes.Concat(collectedTimes ?? []).DefaultIfEmpty(DateTime.MinValue).Max();
        var unread = new List<(long From, long To)>();
        if (intervalStartWindowUtc is { } windowStart && maxCatchup is { } catchup && collectedTimes is not null)
        {
            var looked = collectedTimes.Select(t => t.Ticks).Order().ToList();
            unread.AddRange(looked.Prepend(windowStart.Ticks).Zip(looked, (from, next) => (from, next - catchup.Ticks)).Where(u => u.Item2 > u.from));
        }

        bool HasUnread(DateTime bucket) => unread.Exists(u => Math.Min(u.To, bucket.AddMinutes(bucketMinutes).Ticks) - Math.Max(u.From, bucket.Ticks) > GapFloorTicks);
        var runs = new List<(int Start, int Count)>();
        var start = -1;
        var count = 0;
        for (var i = 0; i < bucketTimes.Count; i++)
        {
            var t = SlicerBuckets.Floor(bucketTimes[i], bucketMinutes).Ticks;
            var missing = onlyRows?.Contains(t) == false || gaps.Exists(g => t > g.Lo && t < g.Hi)
                || (rows?.Contains(t) == false && (minutes || bucketTimes[i] < intervalStartWindowUtc || bucketTimes[i].AddMinutes(bucketMinutes) > readThrough || HasUnread(bucketTimes[i])));
            if (!missing)
            {
                if (count == 0)
                {
                    start = i;
                }

                count++;
            }

            var breaksAfter = i + 1 < bucketTimes.Count
                && gaps.Exists(g => t >= g.Lo && SlicerBuckets.Floor(bucketTimes[i + 1], bucketMinutes).Ticks <= g.Hi);
            if ((missing || breaksAfter || i + 1 == bucketTimes.Count) && count > 0)
            {
                runs.Add((start, count));
                start = -1;
                count = 0;
            }
        }

        return runs;
    }
}
