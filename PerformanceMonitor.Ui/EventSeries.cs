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
using ScottPlot;
using ScottPlot.DataSources;
using ScottPlot.Plottables;

namespace PerformanceMonitor.Ui;

/// <summary>
/// A line over events (#13798): each event stands alone at its time, the line is at 0 where the collector looked and found none, and it breaks
/// where nobody looked. <see cref="TimeSeriesPlotExtensions"/> is for samples, whose neighbours are joined.
/// </summary>
internal static class EventSeries
{
    /// <summary>How far beside an event the line is back at 0, in days (about 9 seconds). The events are one per minute at most.</summary>
    internal const double SpikeHalfWidth = 0.0001;

    /// <summary>
    /// The spans of [<paramref name="startUtc"/>, <paramref name="endUtc"/>] in which none of the collectors looked
    /// (<see cref="StripGaps.SpansWithoutRuns"/>). Either collector is enough. A null entry is a read that failed, which shows no look.
    /// </summary>
    internal static IReadOnlyList<(double From, double To)> UnwatchedSpans(IEnumerable<StripRuns?> collectors, DateTime startUtc, DateTime endUtc)
    {
        var spans = StripGaps.Everything;
        foreach (var runs in collectors)
        {
            var own = runs is null ? StripGaps.Everything : StripGaps.SpansWithoutRuns(runs, startUtc, endUtc);
            spans = [.. from a in spans
                        from b in own
                        let both = (From: Math.Max(a.From, b.From), To: Math.Min(a.To, b.To))
                        where both.From < both.To
                        select both];
        }

        return spans;
    }

    /// <summary>The collectors that watch a blocking chart: the DMV snapshots count only when they answered, alone or for some databases
    /// (<see cref="BlockingWaits.MixedSource"/>), because reports leave them out.</summary>
    internal static string[] BlockingCollectors(IEnumerable<string?> sources) =>
        BlockingCollectors(BlockingWaits.Combine(sources) is BlockingWaits.SnapshotSource or BlockingWaits.MixedSource);

    /// <summary>The same for the strip above the grid.</summary>
    internal static string[] BlockingCollectors(bool withSnapshots) =>
        withSnapshots ? ["blocked_process_report", "dmv_blocking_snapshot"] : ["blocked_process_report"];

    /// <summary>
    /// The points to draw for <paramref name="events"/> (ascending). An event stamped before <paramref name="start"/>, the minute the range begins
    /// in, is drawn at the start, which can be seconds before the next one. <paramref name="unwatched"/> comes from <see cref="UnwatchedSpans"/>.
    /// </summary>
    internal static (double[] Xs, double[] Ys, Coordinates[] Events) Points(
        IReadOnlyList<(double X, double Y)> events, double start, double end, IReadOnlyList<(double From, double To)> unwatched)
    {
        var real = events.Select(e => new Coordinates(Math.Clamp(e.X, start, Math.Max(start, end)), e.Y)).ToArray();
        var taken = real.Select(e => e.X).ToHashSet();
        var zeros = real.SelectMany(e => new[] { e.X - SpikeHalfWidth, e.X + SpikeHalfWidth })
            .Concat(real.Zip(real.Skip(1)).Where(p => p.Second.X - p.First.X <= SpikeHalfWidth).Select(p => (p.First.X + p.Second.X) / 2))
            .Concat(unwatched.SelectMany(g => new[] { g.From, g.To }))
            .Append(start)
            .Append(end)
            .Where(x => x >= start && x <= end && !taken.Contains(x))
            .Distinct()
            .Select(x => (X: x, Y: 0.0, Zero: true));

        /* One walk: the spans are ascending. here and last are the first span that ends after this point and after the last drawn one. */
        var (xs, ys) = (new List<double>(), new List<double>());
        var (here, last) = (0, 0);
        foreach (var point in real.Select(e => (e.X, e.Y, Zero: false)).Concat(zeros).OrderBy(p => p.X))
        {
            while (here < unwatched.Count && unwatched[here].To <= point.X)
            {
                here++;
            }

            if (point.Zero && here < unwatched.Count && unwatched[here].From < point.X)
            {
                continue;
            }

            if (xs.Count > 0 && last < unwatched.Count && unwatched[last].From < point.X)
            {
                xs.Add(xs[^1] + ((point.X - xs[^1]) / 2));
                ys.Add(double.NaN);
            }

            xs.Add(point.X);
            ys.Add(point.Y);
            last = here;
        }

        return ([.. xs], [.. ys], real);
    }

    /// <summary>Adds the line over <paramref name="events"/>. With <paramref name="dots"/> every event has a dot unless they are dense
    /// (<see cref="ChartStyle.MarkerSizeForDensity"/>), else only one with no line beside it.</summary>
    internal static Scatter Add(
        Plot plot, IEnumerable<(DateTime Time, double Value)> events, DateTime start, DateTime end,
        IReadOnlyList<(double From, double To)>? unwatched, string colorHex, bool dots)
    {
        var ordered = events.OrderBy(e => e.Time).Select(e => (e.Time.ToOADate(), e.Value)).ToArray();
        var (xs, ys, real) = Points(ordered, start.ToOADate(), end.ToOADate(), unwatched ?? []);
        var stored = ordered.Select(e => new Coordinates(e.Item1, e.Value)).ToArray();
        var line = new EventScatter(xs, ys, real, stored, dots) { Color = Color.FromHex(colorHex), MarkerSize = 0, LineWidth = dots ? 2 : 1 };
        plot.PlottableList.Add(line);
        return ChartAxisStart.PaddedFrom(line, real.Length > 0 ? real[0].X : double.NaN);
    }

    /// <summary>The points of <paramref name="scatter"/> that hold data, at their stored times: an export leaves out the zeros drawn between events.</summary>
    internal static IEnumerable<Coordinates> DataPoints(Scatter scatter) =>
        scatter is EventScatter events ? events.Stored : scatter.Data.GetScatterPoints();

    private sealed class EventScatter(double[] xs, double[] ys, Coordinates[] events, Coordinates[] stored, bool dots) : Scatter(new EventSource(xs, ys, events))
    {
        private const float DotSize = 5;

        private readonly Coordinates[] _dots = dots && ChartStyle.MarkerSizeForDensity(events.Length) > 0 ? events : [.. events.Where(e => IsAlone(xs, ys, e.X))];

        internal Coordinates[] Stored => stored;

        public override void Render(RenderPack rp)
        {
            base.Render(rp);
            if (_dots.Length > 0)
            {
                Drawing.DrawMarkers(rp.Canvas, rp.Paint, _dots.Select(p => Axes.GetPixel(p)), new MarkerStyle(MarkerShape.FilledCircle, DotSize, LineColor));
            }
        }

        private static bool IsAlone(double[] xs, double[] ys, double x)
        {
            var i = Array.BinarySearch(xs, x);
            return (i == 0 || double.IsNaN(ys[i - 1])) && (i == ys.Length - 1 || double.IsNaN(ys[i + 1]));
        }
    }

    /// <summary>Draws every point, and answers the hover with the events alone.</summary>
    private sealed class EventSource(double[] xs, double[] ys, Coordinates[] events) : ScatterSourceDoubleArray(xs, ys), IScatterSource
    {
        private readonly ScatterSourceDoubleArray _events = new([.. events.Select(e => e.X)], [.. events.Select(e => e.Y)]);

        public new DataPoint GetNearest(Coordinates location, RenderDetails renderInfo, float maxDistance = 15) =>
            _events.GetNearest(location, renderInfo, maxDistance);

        public new DataPoint GetNearestX(Coordinates location, RenderDetails renderInfo, float maxDistance = 15) =>
            _events.GetNearestX(location, renderInfo, maxDistance);
    }
}
