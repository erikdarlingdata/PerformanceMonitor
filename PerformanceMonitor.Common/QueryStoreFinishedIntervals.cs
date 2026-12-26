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

namespace PerformanceMonitor.Common;

/// <summary>
/// #13342: the window a Compare of Query Store data covers, on the web, in the Viewer and in Lite: whole intervals, taken by their start, that were
/// finished when they were last collected. An open interval holds only what ran so far, and the baseline's twin of it holds all of its runs.
/// </summary>
public static class QueryStoreFinishedIntervals
{
    /// <summary>Query Store's default interval length, for a server whose length the store does not hold.</summary>
    private static readonly TimeSpan DefaultLength = TimeSpan.FromMinutes(60);

    /// <summary>One database of the server's newest collection: its newest interval start, and that collection's longest interval, null when its rows name no end.</summary>
    public readonly record struct Sample(string? Database, DateTime? IntervalStart, TimeSpan? Length);

    /// <summary>The compared window, [Start, End), both on an interval border. <see cref="Moved"/>: it ends before the picked end.</summary>
    public readonly record struct Window(DateTime Start, DateTime End, bool Moved)
    {
        /// <summary>False when no finished interval starts in the window.</summary>
        public bool HasInterval => End > Start;
    }

    /// <summary>What a grid says when the range holds no finished interval.</summary>
    public const string NoInterval = "No Query Store interval has finished in this range, so there is nothing to compare.";

    /// <summary>What a grid says when the compared window ends before the picked one. <paramref name="end"/> is in the page's time zone.</summary>
    public static string ComparedUpTo(string end) => $"Compared up to {end}, the end of the last finished Query Store interval.";

    /// <summary>
    /// The window for a picked range. It ends at the last interval border at or before both the picked end and
    /// <paramref name="newestCollection"/>, because an interval is known whole only once a collection ran after it ended. The picked length stays.
    /// Databases can have different lengths: the longest one's borders are borders of the shorter ones too.
    /// </summary>
    /// <param name="start">The picked start.</param>
    /// <param name="end">The picked end.</param>
    /// <param name="newestCollection">The server's newest Query Store collection, null when the store holds none.</param>
    /// <param name="lengths">The interval length in minutes each compared database last reported.</param>
    /// <param name="samples">The databases of the newest collection. They place the borders, which need not be on whole UTC hours.</param>
    public static Window Resolve(
        DateTime start, DateTime end, DateTime? newestCollection, IReadOnlyDictionary<string, long> lengths, IReadOnlyCollection<Sample> samples)
    {
        TimeSpan? LengthOf(Sample s) =>
            s.Length is { } own && own > TimeSpan.Zero ? own
            : s.Database is { } name && lengths.TryGetValue(name, out var minutes) && minutes > 0 ? TimeSpan.FromMinutes(minutes)
            : null;

        var known = lengths.Values.Where(m => m > 0).Select(m => TimeSpan.FromMinutes(m))
            .Concat(samples.Select(LengthOf).OfType<TimeSpan>()).ToList();
        var length = known.Count > 0 ? known.Max() : DefaultLength;
        var anchor = samples.Where(s => (LengthOf(s) ?? DefaultLength) == length).Max(s => s.IntervalStart) ?? DateTime.MinValue;

        DateTime Floor(DateTime time)
        {
            var past = (time.Ticks - anchor.Ticks) % length.Ticks;
            return time.AddTicks(-(past < 0 ? past + length.Ticks : past));
        }

        var last = newestCollection is { } newest && newest < end ? end.AddTicks(newest.Ticks - end.Ticks) : end;
        var to = Floor(last);
        var from = to.AddTicks(start.Ticks - end.Ticks);
        var border = Floor(from);
        return new Window(border < from ? border + length : from, to, to < end);
    }
}
