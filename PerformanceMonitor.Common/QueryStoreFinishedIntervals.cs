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
    /// <summary>Query Store's default interval length, for a database whose length the store does not hold.</summary>
    private const int DefaultMinutes = 60;

    /// <summary>The lengths Query Store allows.</summary>
    private static readonly int[] AllowedMinutes = [1, 5, 10, 15, 30, DefaultMinutes, 1440];

    /// <summary>One database of the server's newest collection: its newest interval start, and that collection's longest interval, null when its rows name no end.</summary>
    public readonly record struct Sample(string? Database, DateTime? IntervalStart, TimeSpan? Length);

    /// <summary>The compared window, [Start, End), both on an interval border. <see cref="Moved"/>: it ends before the picked end.</summary>
    public readonly record struct Window(DateTime Start, DateTime End, bool Moved)
    {
        /// <summary>False when no finished interval starts in the window.</summary>
        public bool HasInterval => End > Start;

        /// <summary>The databases with one-day intervals beside databases with shorter ones. Their open interval would show a false change, so they are not compared.</summary>
        public IReadOnlyList<string> LeftOut { get; init; } = [];

        /// <summary>The rows of the compared databases.</summary>
        public List<T> Compared<T>(IEnumerable<T> rows, Func<T, string?> databaseOf)
        {
            var leftOut = LeftOut;
            return rows.Where(row => databaseOf(row) is not { } name || !leftOut.Contains(name)).ToList();
        }

        /// <summary>What a grid says about the window, "" when it is the picked one for every database. <paramref name="format"/> words a UTC time.</summary>
        public string Describe(Func<DateTime, string> format) => string.Join(" ", new[]
        {
            !HasInterval ? NoInterval : Moved ? $"Compared up to {format(End)}, the end of the last finished Query Store interval that was collected." : "",
            LeftOutNote,
        }.Where(s => s.Length > 0));

        /// <summary>How many databases are left out and how to compare them, "" for none.</summary>
        public string LeftOutNote => LeftOut.Count switch
        {
            0 => "",
            1 => "1 database with one-day intervals is not compared. To compare it, select it alone and a range of 24 hours or more.",
            var count => $"{count} databases with one-day intervals are not compared. To compare them, select them alone and a range of 24 hours or more.",
        };
    }

    /// <summary>What a grid says when the store holds no finished interval of the range.</summary>
    public const string NoInterval = "The store holds no finished Query Store interval for this range, so there is nothing to compare.";

    /// <summary>How far back to look for a run: one older than the longest interval before the start gives no window.</summary>
    public static DateTime RunFloor(DateTime start) => start.AddDays(-1);

    /// <summary>
    /// The start of the newest collection that read every database: the newest good run's, and the newest row's only when the log has no such run.
    /// The rows of a run that is still going, or that failed, are newer and show nothing about the databases it has not read.
    /// </summary>
    public static DateTime? NewestCollection(DateTime? goodRun, DateTime? newestRow) =>
        /* A run's rows carry its exact start. The start from Darling's log can be some seconds late: the logged duration leaves out waits. */
        goodRun is { } run && !(newestRow <= run && newestRow > run.AddMinutes(-1)) ? run : newestRow;

    /// <summary>
    /// The window for a picked range. It ends at the last interval border at or before both the picked end and
    /// <paramref name="newestCollection"/>, because an interval is known whole only once a collection ran after it ended. The picked length stays.
    /// Databases can have different lengths: the border is one of all of them, so it repeats at their least common multiple, except that one-day
    /// intervals beside shorter ones are left out. No interval when the border is so far before the picked end that the collector stopped before the range.
    /// </summary>
    /// <param name="start">The picked start.</param>
    /// <param name="end">The picked end.</param>
    /// <param name="newestCollection">The server's newest Query Store collection (<see cref="NewestCollection"/>), null when the store holds none.</param>
    /// <param name="lengths">The interval length in minutes each compared database last reported.</param>
    /// <param name="samples">The databases of the newest collection. They place the borders, which need not be on whole UTC hours.</param>
    public static Window Resolve(
        DateTime start, DateTime end, DateTime? newestCollection, IReadOnlyDictionary<string, long> lengths, IReadOnlyCollection<Sample> samples)
    {
        /* An interval that was cut short names an odd length: the next allowed one is its database's. */
        static int Allowed(double minutes) => AllowedMinutes.FirstOrDefault(m => m >= minutes, AllowedMinutes[^1]);

        var known = lengths.Where(l => l.Value > 0).Select(l => (Database: (string?)l.Key, Minutes: Allowed(l.Value), Start: (DateTime?)null))
            .Concat(samples.Select(s => (s.Database,
                Minutes: s.Length is { } own && own > TimeSpan.Zero ? Allowed(own.TotalMinutes)
                    : s.Database is { } name && lengths.TryGetValue(name, out var minutes) && minutes > 0 ? Allowed(minutes)
                    : DefaultMinutes,
                Start: s.IntervalStart)))
            .ToList();
        var days = known.Where(k => k.Minutes > DefaultMinutes).Select(k => k.Database).ToHashSet();
        var shorter = known.Where(k => !days.Contains(k.Database)).ToList();
        IReadOnlyList<string> leftOut = shorter.Count > 0 ? days.OfType<string>().Order(StringComparer.Ordinal).ToList() : [];

        /* Per length, a place where one of its intervals starts: the newest one seen, else a whole UTC hour or day. */
        var starts = (shorter.Count > 0 ? shorter : known.Where(k => k.Minutes > DefaultMinutes))
            .GroupBy(k => k.Minutes).ToDictionary(g => g.Key, g => g.Max(k => k.Start) ?? DateTime.MinValue);
        if (starts.Count == 0)
        {
            starts[DefaultMinutes] = DateTime.MinValue;
        }

        var longest = starts.Keys.Max();
        var length = TimeSpan.FromMinutes(starts.Keys.Aggregate(LeastCommonMultiple));
        var anchor = Enumerable.Range(0, (int)(length.TotalMinutes / longest)).Select(i => starts[longest].AddMinutes((double)i * longest))
            .FirstOrDefault(t => starts.All(s => (t - s.Value).Ticks % TimeSpan.FromMinutes(s.Key).Ticks == 0), starts[longest]);

        DateTime Floor(DateTime time)
        {
            var past = (time.Ticks - anchor.Ticks) % length.Ticks;
            return time.AddTicks(-(past < 0 ? past + length.Ticks : past));
        }

        var last = newestCollection is { } newest && newest < end ? end.AddTicks(newest.Ticks - end.Ticks) : end;
        var to = Floor(last);
        /* A short range can lie inside the open interval and is compared over the one before it. A longer range whose last whole interval ends
           before it starts has a collector that stopped. */
        var behind = length > TimeSpan.FromHours(1) ? length : TimeSpan.FromHours(1);
        if (to < start - length || (to <= start && to < end - 2 * behind))
        {
            return new Window(to, to, true) { LeftOut = leftOut };
        }

        var from = to.AddTicks(start.Ticks - end.Ticks);
        var border = Floor(from);
        return new Window(border < from ? border + length : from, to, to < end) { LeftOut = leftOut };
    }

    private static int LeastCommonMultiple(int a, int b)
    {
        var (x, y) = (a, b);
        while (y != 0)
        {
            (x, y) = (y, x % y);
        }

        return a / x * b;
    }
}
