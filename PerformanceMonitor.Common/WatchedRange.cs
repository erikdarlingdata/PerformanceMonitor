/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>How much of a range a collector watched (#12948), best first: <see cref="WatchVerdict.Either"/> and
/// <see cref="WatchVerdict.Both"/> compare the values.</summary>
public enum WatchKind
{
    AllClear,
    PartlyWatched,
    NotHeld,
    EveryRunFailed,
    NotWatched,
    Unknown,
}

/// <summary>
/// What an empty answer may say about its range (#12948). <paramref name="Sentence"/> is null only for
/// <see cref="WatchKind.AllClear"/>, where the caller keeps its own all-clear text. The two times bound the watched part, and are
/// null when nothing was watched or held.
/// </summary>
public sealed record WatchVerdict(WatchKind Kind, string? Sentence, DateTime? FromUtc = null, DateTime? ToUtc = null)
{
    /// <summary>The verdict of a read that failed: no all-clear.</summary>
    public static WatchVerdict Unknown { get; } = new(WatchKind.Unknown, "Whether this range was watched could not be read.");

    public bool IsAllClear => Kind == WatchKind.AllClear;

    /// <summary>The <c>window_state</c> word of a reply.</summary>
    public string State => Kind switch
    {
        WatchKind.AllClear => "all_clear",
        WatchKind.PartlyWatched => "partly_watched",
        WatchKind.NotHeld => "not_held",
        WatchKind.EveryRunFailed => "every_run_failed",
        WatchKind.NotWatched => "not_watched",
        _ => "unknown",
    };

    /// <summary>Two collectors that can each show the same thing (blocked process reports or DMV snapshots): the better verdict.</summary>
    public static WatchVerdict Either(WatchVerdict a, WatchVerdict b)
    {
        ArgumentNullException.ThrowIfNull(a);
        ArgumentNullException.ThrowIfNull(b);
        return a.Kind != b.Kind ? (a.Kind < b.Kind ? a : b) : Watched(b) > Watched(a) ? b : a;
    }

    /// <summary>Two collectors that a claim needs together (blocking and deadlocks): the worse verdict.</summary>
    public static WatchVerdict Both(WatchVerdict a, WatchVerdict b)
    {
        ArgumentNullException.ThrowIfNull(a);
        ArgumentNullException.ThrowIfNull(b);
        return a.Kind != b.Kind ? (a.Kind > b.Kind ? a : b) : Watched(b) < Watched(a) ? b : a;
    }

    private static TimeSpan Watched(WatchVerdict v) => v is { FromUtc: { } from, ToUtc: { } to } ? to - from : TimeSpan.Zero;
}

/// <summary>
/// What <c>collection_log</c> says about one collector over one range (#12948). Both products fill it, and
/// <see cref="Judge"/> is the one rule and the one set of sentences.
/// </summary>
/// <param name="CollectorName">The collector.</param>
/// <param name="StartUtc">The range's start.</param>
/// <param name="EndUtc">The range's end, never later than the read (<see cref="ClipEnd"/>).</param>
/// <param name="IntervalMinutes">The interval the collector is scheduled at on this server.</param>
/// <param name="CatchesUp">The collector's next run stores what happened since its last one.</param>
/// <param name="FirstOkUtc">The first good run from one <see cref="Gap"/> before the start up to the end.</param>
/// <param name="LastOkUtc">The last of those.</param>
/// <param name="NextOkUtc">The first good run within one <see cref="Gap"/> after the end.</param>
/// <param name="OkRuns">Good runs inside the range.</param>
/// <param name="OtherRuns">Every other run inside the range.</param>
/// <param name="LastOtherStatus">The status of the newest of those.</param>
/// <param name="LastOtherUtc">Its time.</param>
/// <param name="LostRuns">Runs that found their capture session missing, so a later run cannot catch up.</param>
/// <param name="HoleCount">Holes longer than <see cref="Gap"/> between good runs, counted inside the range.</param>
/// <param name="HoleFromUtc">The start of the longest one.</param>
/// <param name="HoleToUtc">Its end.</param>
/// <param name="TypicalMinutes">The median time between good runs.</param>
/// <param name="HeldFromUtc">Where the stored rows start, or null when none are held.</param>
/// <param name="LogFromUtc">Where the run history starts, or null when unknown.</param>
/// <param name="ServerAddedUtc">When the server was added, or null when unknown.</param>
/// <param name="RowsStored">Rows the good runs in the range stored, or null when none recorded a count.</param>
public sealed record WatchedRange(
    string CollectorName,
    DateTime StartUtc,
    DateTime EndUtc,
    int IntervalMinutes,
    bool CatchesUp,
    DateTime? FirstOkUtc = null,
    DateTime? LastOkUtc = null,
    DateTime? NextOkUtc = null,
    long OkRuns = 0,
    long OtherRuns = 0,
    string? LastOtherStatus = null,
    DateTime? LastOtherUtc = null,
    long LostRuns = 0,
    long HoleCount = 0,
    DateTime? HoleFromUtc = null,
    DateTime? HoleToUtc = null,
    double? TypicalMinutes = null,
    DateTime? HeldFromUtc = null,
    DateTime? LogFromUtc = null,
    DateTime? ServerAddedUtc = null,
    long? RowsStored = null)
{
    /// <summary>With fewer good runs than this the median says nothing about the collector's pace.</summary>
    private const int RunsForTypical = 4;

    /// <summary>The longest stretch without a good run that still counts as watched, for the start, the end and holes.</summary>
    public static TimeSpan Gap(DateTime startUtc, DateTime endUtc, int intervalMinutes) =>
        TimeSpan.FromMinutes(Math.Ceiling(Math.Max(
            3.0 * intervalMinutes,
            Math.Min(90, Math.Max(15, (endUtc - startUtc).TotalMinutes / 10)))));

    /// <summary>A range that ends in the future is judged up to now.</summary>
    public static DateTime ClipEnd(DateTime endUtc, DateTime nowUtc) => endUtc <= nowUtc ? endUtc : nowUtc;

    /// <summary>
    /// The verdict, first match wins. <paramref name="formatTime"/> writes a UTC instant for the screen (null: UTC, as the MCP
    /// texts do). <paramref name="overRows"/> is for a banner above rows, which must not say nothing was found.
    /// </summary>
    public WatchVerdict Judge(Func<DateTime, string>? formatTime = null, bool overRows = false)
    {
        var time = formatTime ?? (at => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC");
        var gap = Gap(StartUtc, EndUtc, IntervalMinutes);
        var ends = LastOkUtc is { } last
            && (last >= EndUtc - gap || (CatchesUp && LostRuns == 0 && NextOkUtc is { } next && next <= EndUtc + gap));

        /* A good run in the range proves it was watched, whatever the registration says (a server removed and added again). */
        if (OkRuns == 0 && ServerAddedUtc is { } added && EndUtc <= added)
        {
            return new(WatchKind.NotWatched, $"This server was added on {time(added)}, after this range, so nothing was watched.");
        }

        if (OkRuns == 0 && LogFromUtc is { } logFrom && EndUtc <= logFrom)
        {
            return new(WatchKind.NotHeld, "The run history no longer covers this range, so it cannot show whether anything was watched.");
        }

        if (OkRuns == 0 && !ends)
        {
            return OtherRuns > 0
                ? new(WatchKind.EveryRunFailed,
                    $"The {CollectorName} collector ran {CountText.Plural(OtherRuns, "time")} in this range and {(LastOtherStatus == "SUCCESS" ? "no run finished its read (last:" : $"no run succeeded (last: {LastOtherStatus}")} at {time(LastOtherUtc ?? EndUtc)}), so nothing was watched.")
                : new(WatchKind.NotWatched, $"The {CollectorName} collector did not run in this range, so nothing was watched.");
        }

        /* Runs that stored nothing left no row to purge, so only a range with stored rows can have lost them. */
        var storedNothing = RowsStored == 0;
        if (HeldFromUtc is null && !storedNothing)
        {
            return new(WatchKind.NotHeld, $"The {CollectorName} collector ran in this range, but its rows are no longer stored.");
        }

        var from = FirstOkUtc is { } first && first > StartUtc ? first : StartUtc;
        if (!storedNothing && HeldFromUtc is { } held && held > from)
        {
            from = held;
        }

        var to = ends ? EndUtc : LastOkUtc ?? EndUtc;
        if (from > to)
        {
            return new(WatchKind.NotHeld, $"The {CollectorName} collector ran in this range, but its rows are no longer stored.");
        }

        var hole = CountsHole();
        if (from <= StartUtc + gap && ends && !hole)
        {
            return new(WatchKind.AllClear, null, from, to);
        }

        return new(
            WatchKind.PartlyWatched,
            $"Only {time(from)} to {time(to)} was watched{(overRows ? "" : ", and nothing was found in it")}."
                + (hole ? $" The longest gap in it is {time(HoleFromUtc!.Value)} to {time(HoleToUtc!.Value)}." : ""),
            from, to);
    }

    /// <summary>A hole counts unless the next run caught up on it, or the collector's own pace over the range is that slow.</summary>
    private bool CountsHole() =>
        HoleCount > 0
        && HoleFromUtc is { } from && HoleToUtc is { } to
        && (!CatchesUp || LostRuns > 0)
        && (OkRuns < RunsForTypical || TypicalMinutes is not { } typical || (to - from).TotalMinutes > 3 * typical);
}
