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

        /// <summary>#13437: the databases whose newest good read ended before <see cref="End"/>'s run, each group with the window of its own last read.</summary>
        public IReadOnlyList<Group> Late { get; init; } = [];

        /// <summary>#13931: the compared databases with a time range in either period that collection skipped and the backfill has not read yet.</summary>
        public IReadOnlyList<string> Skipped { get; init; } = [];

        /// <summary>#13437: the databases that no run read late enough to finish an interval of the range, so they are not compared.</summary>
        public IReadOnlyList<string> NotRead { get; init; } = [];

        /// <summary>#13437: the range holds an interval of its own length, and none that is whole on the borders of both periods' lengths.</summary>
        public bool LengthsConflict { get; init; }

        /// <summary>The shortest interval length of the compared databases and one place where such an interval starts.</summary>
        internal (TimeSpan Length, DateTime Start) Shortest { get; init; }

        /// <summary>#13437: the databases that are in neither half.</summary>
        public IReadOnlyList<string> NotCompared => [.. LeftOut, .. NotRead];

        /// <summary>#13437: the databases that this window's own read must leave out before it ranks: they are not compared, or read over their own window.</summary>
        public IReadOnlyList<string> Excluded => [.. LeftOut, .. NotRead, .. Late.SelectMany(group => group.Databases)];

        /// <summary>#13437: the start of the first interval that starts at or after <paramref name="time"/>, on the borders of the shortest length.</summary>
        public DateTime NextStart(DateTime time)
        {
            if (Shortest.Length <= TimeSpan.Zero)
            {
                return time;
            }

            var past = (time.Ticks - Shortest.Start.Ticks) % Shortest.Length.Ticks;
            return past == 0 ? time : time.AddTicks(past < 0 ? -past : Shortest.Length.Ticks - past);
        }

        /// <summary>#13437: the interval that is open at <paramref name="time"/>: its start, on the borders of the shortest length.</summary>
        public DateTime OpenStart(DateTime time)
        {
            var next = NextStart(time);
            return next == time ? time : next - Shortest.Length;
        }

        /// <summary>#13437: why a window without an interval has nothing to compare, for the empty grid and for the line above it.</summary>
        public string NoIntervalText => LengthsConflict ? NoCommonInterval : NoInterval;

        /// <summary>What a grid says about the window, "" when it is the picked one for every database. <paramref name="format"/> words a UTC time.</summary>
        public string Describe(Func<DateTime, string> format) => string.Join(" ", new[]
        {
            !HasInterval ? NoIntervalText : Moved ? $"Compared up to {format(End)}, the end of the last finished Query Store interval that was collected." : "",
            LeftOutNote,
            LateNote,
            SkippedNote,
        }.Where(s => s.Length > 0));

        /// <summary>#13437: how many databases the newest run did not read and what they are compared over, "" for none.</summary>
        public string LateNote => string.Join(" ", new[]
        {
            Late.Sum(group => group.Databases.Count) switch
            {
                0 => "",
                1 => "1 database was not read by the newest collection and is compared up to its own last finished interval.",
                var count => $"{count} databases were not read by the newest collection and are compared up to their own last finished interval.",
            },
            NotRead.Count switch
            {
                0 => "",
                1 => "1 database was not read late enough for this range and is not compared.",
                var count => $"{count} databases were not read late enough for this range and are not compared.",
            },
        }.Where(s => s.Length > 0));

        /// <summary>#13931: how many compared databases have a skipped time range, "" for none.</summary>
        public string SkippedNote => Skipped.Count switch
        {
            0 => "",
            1 => "1 database has a skipped time range in this comparison, so its figures can be too low.",
            var count => $"{count} databases have a skipped time range in this comparison, so their figures can be too low.",
        };

        /// <summary>
        /// #13931: this window with <see cref="Skipped"/> filled from the skipped <paramref name="ranges"/>. A database counts when a range overlaps its own window, or
        /// that window <paramref name="shiftDays"/> days earlier when that is over 0. <paramref name="picked"/>: the picked databases, null or empty for all.
        /// </summary>
        public Window WithSkipped(IEnumerable<(string Database, DateTime From, DateTime To)> ranges, int shiftDays, IReadOnlyCollection<string>? picked)
        {
            if (!HasInterval)
            {
                return this;
            }

            var window = this;
            var notCompared = NotCompared;

            bool Overlaps((string Database, DateTime From, DateTime To) range)
            {
                var own = window.Late.FirstOrDefault(group => group.Databases.Contains(range.Database));
                var (start, end) = own is null ? (window.Start, window.End) : (own.Start, own.End);
                return (range.From < end && range.To > start)
                    || (shiftDays > 0 && range.From < end.AddDays(-shiftDays) && range.To > start.AddDays(-shiftDays));
            }

            return this with
            {
                Skipped =
                [
                    .. ranges.Where(range => (picked is not { Count: > 0 } || picked.Contains(range.Database)) && !notCompared.Contains(range.Database) && Overlaps(range))
                        .Select(range => range.Database).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal),
                ],
            };
        }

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

    /// <summary>#13437: what a grid says when the interval length changed between the periods and no whole interval of both lengths is in the range.</summary>
    public const string NoCommonInterval =
        "The Query Store interval length changed between the two periods, and this range holds no span that both can fill with whole intervals, so there is nothing to compare. Pick a longer range.";

    /// <summary>#13437: databases that share a window of their own, [Start, End).</summary>
    public sealed record Group(DateTime Start, DateTime End, IReadOnlyList<string> Databases);

    /// <summary>#13437: one period of a comparison: what the health capture says of each database's interval length there, and the databases of the collections at its ends.</summary>
    public sealed record Period(IReadOnlyDictionary<string, long> Lengths, IReadOnlyCollection<Sample> Samples);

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
    /// #13437: the window for a picked range compared with an earlier one. Each period's interval lengths are its own, and the borders are those of both,
    /// so the two halves cover the same span. A database in <paramref name="lastReads"/> gets the window of its own last read.
    /// </summary>
    /// <param name="start">The picked start.</param>
    /// <param name="end">The picked end.</param>
    /// <param name="newestCollection">As for the other overload.</param>
    /// <param name="periods">The picked range first, then the baseline.</param>
    /// <param name="lastReads">The databases that the newest run failed to read, each with the start of the newest run that did read it, null when none did.</param>
    /// <param name="picked">The databases the comparison is for, null or empty for all.</param>
    public static Window Resolve(
        DateTime start, DateTime end, DateTime? newestCollection, IReadOnlyList<Period> periods, IReadOnlyDictionary<string, DateTime?> lastReads,
        IReadOnlyCollection<string>? picked = null)
    {
        var lengths = periods.Select(LengthsOf).ToList();
        var longest = lengths.SelectMany(l => l).GroupBy(l => l.Key, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.Max(l => l.Value), StringComparer.Ordinal);
        /* A sample places the borders of its database's longest length. The start of a shorter interval need not be one of them. */
        var samples = periods.SelectMany((period, i) => period.Samples.Select(s =>
        {
            if (s.Database is not { } name || !longest.TryGetValue(name, out var minutes))
            {
                return s;
            }

            var own = s.Length > TimeSpan.Zero ? Allowed(s.Length.Value.TotalMinutes) : lengths[i].GetValueOrDefault(name, minutes);
            return new Sample(name, own == minutes ? s.IntervalStart : null, TimeSpan.FromMinutes(minutes));
        })).ToList();
        /* Older than any interval that can overlap the range, so it finishes none of it. */
        var never = start.AddDays(-3);

        var late = lastReads.Where(l => picked is not { Count: > 0 } || picked.Contains(l.Key)).ToDictionary(l => l.Key, l => l.Value, StringComparer.Ordinal);
        if (picked is { Count: > 0 } && picked.All(late.ContainsKey))
        {
            /* Nothing compared was read by the newest run: the best-read database places the window. */
            newestCollection = late.Values.Max() ?? never;
        }

        var window = Resolve(start, end, newestCollection, longest, samples);
        if (!window.HasInterval && periods.Count > 1 && Resolve(start, end, newestCollection, [periods[0]], lastReads, picked).HasInterval)
        {
            window = window with { LengthsConflict = true };
        }

        var groups = new List<Group>();
        var notRead = new List<string>();
        foreach (var read in late.Where(l => !window.LeftOut.Contains(l.Key)).GroupBy(l => l.Value))
        {
            var names = read.Select(l => l.Key).Order(StringComparer.Ordinal).ToList();
            var own = Resolve(start, end, read.Key ?? never, longest, samples);
            if (!own.HasInterval)
            {
                notRead.AddRange(names);
            }
            else if (own.End != window.End)
            {
                groups.Add(new Group(own.Start, own.End, names));
            }
        }

        return window with { Late = groups, NotRead = window.HasInterval ? notRead : [] };
    }

    /// <summary>One period's length per database: the longest that its health capture or its collections name.</summary>
    private static Dictionary<string, long> LengthsOf(Period period)
    {
        var lengths = period.Lengths.Where(l => l.Value > 0).ToDictionary(l => l.Key, l => (long)Allowed(l.Value), StringComparer.Ordinal);
        foreach (var sample in period.Samples)
        {
            if (sample is { Database: { } name, Length: { } length } && length > TimeSpan.Zero)
            {
                lengths[name] = Math.Max(lengths.GetValueOrDefault(name), Allowed(length.TotalMinutes));
            }
        }

        return lengths;
    }

    /// <summary>An interval that was cut short names an odd length: the next allowed one is its database's.</summary>
    private static int Allowed(double minutes) => AllowedMinutes.FirstOrDefault(m => m >= minutes, AllowedMinutes[^1]);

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
        var shortest = (TimeSpan.FromMinutes(starts.Keys.Min()), starts[starts.Keys.Min()]);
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
            return new Window(to, to, true) { LeftOut = leftOut, Shortest = shortest };
        }

        var from = to.AddTicks(start.Ticks - end.Ticks);
        var border = Floor(from);
        return new Window(border < from ? border + length : from, to, to < end) { LeftOut = leftOut, Shortest = shortest };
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
