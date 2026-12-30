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

    /// <summary>The verdict of a collector that the server's engine does not run, which nobody can fix (#13018).</summary>
    public static WatchVerdict NotRunByEngine(string collectorName) =>
        new(WatchKind.NotWatched, $"This server's engine does not run the {collectorName} collector, so nothing was watched.") { EngineDoesNotRun = true };

    /// <summary>True for <see cref="NotRunByEngine"/>'s verdict.</summary>
    public bool EngineDoesNotRun { get; init; }

    /// <summary>The range ends before the server was added (#13750), so its run count says nothing about how new the collector is now.</summary>
    public bool EndsBeforeServerAdded { get; init; }

    /// <summary>The range starts before the run history does, on a server that was there already (#13750), so earlier runs can be gone from the log.</summary>
    public bool StartsBeforeRunHistory { get; init; }

    /// <summary>A run that covers this range left a part of its source unread, so the range is not proven quiet (#13386).</summary>
    public bool ReadInPart { get; init; }

    public bool IsAllClear => Kind == WatchKind.AllClear;

    /// <summary>A part of the range was watched, or its rows are gone, so a refused run in it is not why it is empty (#13447). A failed judge
    /// read shows neither, so the refusal stands.</summary>
    public bool OutweighsRefusal => BetweenRuns || Kind is WatchKind.AllClear or WatchKind.PartlyWatched or WatchKind.NotHeld;

    /// <summary>The range lies between two runs of a healthy collector, so nothing looked in it and nothing is wrong (#13645).</summary>
    public bool BetweenRuns { get; init; }

    /// <summary>The run history starts inside the range and the part it covers was watched to the end, so the older part is unknown and
    /// not unwatched (#13018).</summary>
    public bool OnlyOlderPartUnknown { get; init; }

    /// <summary>The last good run, when none came near enough to the end of the range, else null (#12817).</summary>
    public DateTime? StoppedAtUtc { get; init; }

    /// <summary>The status of the newest run when none succeeded (<see cref="WatchKind.EveryRunFailed"/>), else null (#13055).</summary>
    public string? LastStatus { get; init; }

    /// <summary>The longest gap the sentence names, zero when it names none (#13018).</summary>
    public TimeSpan LongestGap { get; init; }

    /// <summary>What <see cref="WatchedRange.LostSentence"/> says about this range, also part of <see cref="Sentence"/>, or null (#13524).</summary>
    public string? LostNote { get; init; }

    /// <summary>The part of <see cref="Sentence"/> that names the longest gap, or null when it names none.</summary>
    public string? GapSentence { get; init; }

    /// <summary><see cref="Sentence"/> without its claim that nothing was found, for an answer that names what was found. Set on a range that was partly watched.</summary>
    public string? SentenceOverRows { get; init; }

    /// <summary>All the gaps together, zero when the sentence names none (#13522).</summary>
    public TimeSpan UnwatchedGaps { get; init; }

    /// <summary>The <c>window_state</c> word of a reply.</summary>
    public string State => Kind switch
    {
        WatchKind.AllClear => "all_clear",
        WatchKind.PartlyWatched => ReadInPart ? "partly_read" : "partly_watched",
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

    /// <summary>
    /// The notice over an answer that covers these servers (#13018), or null when each of them was watched for the whole range. A server whose
    /// run history cannot tell is never counted as not watched. Several servers give a count and one server's own sentence.
    /// </summary>
    public static string? NoticeFor(IReadOnlyCollection<(string Server, WatchVerdict Verdict)> judged)
    {
        var missed = judged.Where(j => !j.Verdict.IsAllClear && j.Verdict.Kind != WatchKind.Unknown)
            .OrderBy(j => j.Server, StringComparer.OrdinalIgnoreCase).ToList();
        if (missed.Count == 0)
        {
            return null;
        }

        if (judged.Count == 1)
        {
            return missed[0].Verdict.Sentence;
        }

        var unwatched = missed.Where(j => j.Verdict.Kind != WatchKind.NotHeld && !j.Verdict.OnlyOlderPartUnknown).ToList();
        var (named, claim) = unwatched.Count > 0
            ? (unwatched, unwatched.Count == 1 ? "was not watched over the whole range" : "were not watched over the whole range")
            : (missed, "cannot be judged over the whole range");
        return $"{named.Count} of {judged.Count} servers {claim}. {named[0].Server}: {named[0].Verdict.Sentence}";
    }

    private static TimeSpan Watched(WatchVerdict v) => v is { FromUtc: { } from, ToUtc: { } to } ? to - from : TimeSpan.Zero;
}

/// <summary>Source time that no run read and none will, because the next good run came later than it looks back (#13524).</summary>
/// <param name="FromUtc">The last good run before it, or null when the run history no longer holds one.</param>
/// <param name="ToUtc">Where the next good run started to read.</param>
public readonly record struct LostSpan(DateTime? FromUtc, DateTime ToUtc);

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
/// <param name="NextOkUtc">The first good run within one <see cref="Gap"/> after the end, or up to <see cref="LaterRunUntil"/>.</param>
/// <param name="OkRuns">Good runs inside the range.</param>
/// <param name="OtherRuns">Every other run inside the range.</param>
/// <param name="LastOtherStatus">The status of the newest of those.</param>
/// <param name="LastOtherUtc">Its time.</param>
/// <param name="LostRuns">Runs whose capture session was missing or could not be created, or that found the blocked process threshold at 0, so nothing was recorded
/// for a later run to catch up on. Counted from the last good run before the range to <paramref name="NextOkUtc"/>.</param>
/// <param name="HoleCount">Holes longer than <see cref="Gap"/> between good runs, counted inside the range.</param>
/// <param name="HoleFromUtc">The start of the longest one.</param>
/// <param name="HoleToUtc">Its end.</param>
/// <param name="TypicalMinutes">The median time between good runs.</param>
/// <param name="HeldFromUtc">Where the stored rows start, or null when none are held.</param>
/// <param name="LogFromUtc">Where the run history starts, or null when unknown.</param>
/// <param name="ServerAddedUtc">When the server was added, or null when unknown.</param>
/// <param name="RowsStored">Rows the good runs in the range stored, or null when none recorded a count.</param>
/// <param name="RefusedRowsStored">Rows the refused (PERMISSIONS) runs in the range stored.</param>
/// <param name="MaxCatchup">How far back a catching-up run reads at most, or null for no limit.</param>
/// <param name="PriorOkUtc">The last good run at most a day before the start, asked only when
/// <see cref="NeedsPriorRun"/>, and null when a lost run follows it.</param>
/// <param name="FirstOkFresh">The run at <paramref name="FirstOkUtc"/> is fresh: its capture session (#13020) or the SQL Server whose ring
/// buffer it reads (#13026) restarted since the run before, so it caught up on nothing older than that.</param>
/// <param name="NextOkFresh">The run at <paramref name="NextOkUtc"/> is fresh.</param>
/// <param name="FreshHoleCount">The holes of <paramref name="HoleCount"/> that end at a fresh run.</param>
/// <param name="FreshHoleFromUtc">The start of the longest one that ends at a fresh run.</param>
/// <param name="FreshHoleToUtc">Its end.</param>
/// <param name="FirstLookUtc">Where the collector's first good run ever started to read, when that run came after the start of the range and
/// reached into it (#13314). Null for a collector whose first run reads nothing from before itself.</param>
/// <param name="PartReadUtc">The newest run that covers the range and left a part of its source unread (#13386), and that no later run made up for (#14164), else null.</param>
/// <param name="Lost">The times that touch the range and can no longer be read (#13524), or null when that was not asked.</param>
/// <param name="HoleTotal">The length of the holes of <paramref name="HoleCount"/> together (#13522).</param>
/// <param name="FreshHoleTotal">The length of the holes of <paramref name="FreshHoleCount"/> together.</param>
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
    long? RowsStored = null,
    TimeSpan? MaxCatchup = null,
    DateTime? PriorOkUtc = null,
    bool FirstOkFresh = false,
    bool NextOkFresh = false,
    long FreshHoleCount = 0,
    DateTime? FreshHoleFromUtc = null,
    DateTime? FreshHoleToUtc = null,
    long RefusedRowsStored = 0,
    DateTime? FirstLookUtc = null,
    DateTime? PartReadUtc = null,
    IReadOnlyList<LostSpan>? Lost = null,
    TimeSpan HoleTotal = default,
    TimeSpan FreshHoleTotal = default)
{
    /// <summary>With fewer good runs than this the median says nothing about the collector's pace.</summary>
    private const int RunsForTypical = 4;

    /// <summary>The longest stretch without a good run that still counts as watched, for the start, the end and holes.</summary>
    public static TimeSpan Gap(DateTime startUtc, DateTime endUtc, int intervalMinutes) =>
        TimeSpan.FromMinutes(Math.Max(3.0 * intervalMinutes, RangeGap(startUtc, endUtc).TotalMinutes));

    /// <summary>The part of <see cref="Gap"/> that comes from the range's length alone.</summary>
    private static TimeSpan RangeGap(DateTime startUtc, DateTime endUtc) =>
        TimeSpan.FromMinutes(Math.Ceiling(Math.Min(90, Math.Max(15, (endUtc - startUtc).TotalMinutes / 10))));

    /// <summary>How late the first good run may be. No run was due before the server was added, so a slow schedule excuses nothing (#12948).</summary>
    private TimeSpan StartGap =>
        ServerAddedUtc > StartUtc && ServerAddedUtc < EndUtc ? RangeGap(StartUtc, EndUtc) : Gap(StartUtc, EndUtc, IntervalMinutes);

    /// <summary>The first good run that can have caught up on the start.</summary>
    public DateTime? FirstCatchUpUtc => FirstOkUtc ?? NextOkUtc;

    /// <summary>No good run covers the start, so the collector's first run ever can be the one that read it (#13314).</summary>
    public bool CanBeBeforeFirstRun => OkRuns == 0 || FirstOkUtc > StartUtc + StartGap;

    /// <summary>The first good run is late, or comes only after the range, but can have stored what happened since the one before the
    /// range, so the reader fills <see cref="PriorOkUtc"/> (#12948). A fresh run cannot have (#13020).</summary>
    public bool NeedsPriorRun =>
        FirstCatchUpUtc is { } first && !(FirstOkUtc is null ? NextOkFresh : FirstOkFresh) && (LastOkUtc is null || first > StartUtc + StartGap) && CaughtUp(StartUtc, first);

    /// <summary>How far after the end a reader looks for the next good run of a collector that reads back, which covers a range inside an
    /// outage however late it came (#13645). Null when no such run can change the verdict.</summary>
    public DateTime? LaterRunUntil(DateTime nowUtc)
    {
        var gap = Gap(StartUtc, EndUtc, IntervalMinutes);
        if (!CatchesUp || LostRuns > 0 || NextOkUtc is not null || EndUtc < StartUtc || EndUtc + gap >= nowUtc
            || (LastOkUtc >= EndUtc - gap && (OkRuns > 0 || OtherRuns == 0)))
        {
            return null;
        }

        var reach = MaxCatchup is { } limit ? (LastOkUtc > StartUtc ? LastOkUtc.Value : StartUtc) + limit : nowUtc;
        return reach <= EndUtc + gap ? null : reach < nowUtc ? reach : nowUtc;
    }

    /// <summary>The run at <paramref name="nextUtc"/> stored everything since <paramref name="fromUtc"/>.</summary>
    private bool CaughtUp(DateTime fromUtc, DateTime nextUtc) =>
        CatchesUp && LostRuns == 0 && (MaxCatchup is not { } limit || nextUtc - fromUtc <= limit);

    /// <summary>The sentence for a range that ends before the server was added, on every surface (#13185).</summary>
    public static string AddedAfterRange(string added) => AddedAfterRangeOpening + $"{added}, after this range, so nothing was watched.";

    private const string AddedAfterRangeOpening = "This server was added on ";

    /// <summary>Whether <paramref name="message"/> is <see cref="AddedAfterRange"/>'s sentence.</summary>
    public static bool IsAddedAfterRange(string? message) => message?.StartsWith(AddedAfterRangeOpening, StringComparison.Ordinal) == true;

    /// <summary>The sentence for a range without a run of the collector.</summary>
    public static string DidNotRun(string collectorName) => $"The {collectorName} collector did not run in this range, so nothing was watched.";

    /// <summary>No run falls in the range because the collector was not due: the last good run is at most one and a half intervals before the
    /// end, so a stopped collector does not count (#13245).</summary>
    public bool LiesBetweenRuns =>
        OkRuns == 0 && OtherRuns == 0 && LastOkUtc is { } last && (EndUtc - last).TotalMinutes <= 1.5 * IntervalMinutes;

    /// <summary>An interval in words.</summary>
    public static string HowOften(int minutes) => minutes switch
    {
        1 => "once a minute",
        60 => "once an hour",
        1440 => "once a day",
        _ when minutes % 1440 == 0 => $"every {minutes / 1440} days",
        _ when minutes % 60 == 0 => $"every {minutes / 60} hours",
        _ => $"every {minutes} minutes",
    };

    /// <summary>A range that ends in the future is judged up to now.</summary>
    public static DateTime ClipEnd(DateTime endUtc, DateTime nowUtc) => endUtc <= nowUtc ? endUtc : nowUtc;

    /// <summary>How long after its end a range still counts as one that ends now: the time a page or a caller takes to ask.</summary>
    public static readonly TimeSpan EndsNowTolerance = TimeSpan.FromMinutes(5);

    /// <summary>The one definition of a range that ends in the past (#13447). The newest run inside such a range explains an empty
    /// answer, and the newest run of all explains one that ends now.</summary>
    public static bool EndsInThePast(DateTime endUtc, DateTime nowUtc) => endUtc < nowUtc - EndsNowTolerance;

    /// <summary><see cref="EndsInThePast"/> for a read's range, false for a read without one.</summary>
    public static bool IsPast((DateTime StartUtc, DateTime EndUtc)? range) => range is { } asked && EndsInThePast(asked.EndUtc, DateTime.UtcNow);

    /// <summary>Whether a run stored rows, or may have, so that where the stored rows start can change the verdict.</summary>
    public bool CanHaveLostRows =>
        RefusedRowsStored > 0 || (RowsStored != 0 && (LastOkUtc ?? PriorOkUtc) is not null);

    /// <summary>What a run that left a part of the events unread says about its range, on every surface (#13386).</summary>
    public static string PartReadSentence(string time) => $"A part of the events was not read at {time}, so some can be missing.";

    /// <summary>What events that no run can read any more say about a range, on every surface (#13524). Null for none.</summary>
    public static string? LostSentence(IReadOnlyList<LostSpan>? lost, Func<DateTime, string> time)
    {
        var known = (lost ?? []).Where(l => l.FromUtc is not null).Select(l => $"from {time(l.FromUtc!.Value)} to {time(l.ToUtc)}").ToList();
        var open = (lost ?? []).Where(l => l.FromUtc is null).Select(l => $"Events before {time(l.ToUtc)} may be missing, because the run history holds no earlier run that read them.");
        var sentences = known.Count == 0 ? open
            : open.Prepend($"Events {string.Join(" and ", known)} were never read and will not be, because the collector read nothing for longer than it can look back.");
        return string.Join(" ", sentences) is { Length: > 0 } text ? text : null;
    }

    /// <summary>
    /// The verdict, first match wins. <paramref name="formatTime"/> writes a UTC instant for the screen (null: UTC, as the MCP
    /// texts do). <paramref name="overRows"/> is for a banner above rows, which must not say nothing was found.
    /// </summary>
    public WatchVerdict Judge(Func<DateTime, string>? formatTime = null, bool overRows = false)
    {
        var time = formatTime ?? DefaultTime;
        var verdict = JudgeRange(time, overRows);
        return verdict.Kind == WatchKind.PartlyWatched
            ? verdict with { SentenceOverRows = overRows ? verdict.Sentence : JudgeRange(time, overRows: true).Sentence }
            : verdict;
    }

    private WatchVerdict JudgeRange(Func<DateTime, string> time, bool overRows)
    {
        var verdict = JudgeRuns(time, overRows) with { StartsBeforeRunHistory = ServerAddedUtc <= StartUtc && StartUtc < LogFromUtc };
        if (LostSentence(Lost, time) is { } lost)
        {
            var inPart = verdict.Kind is WatchKind.AllClear or WatchKind.PartlyWatched;
            verdict = verdict with
            {
                Kind = inPart ? WatchKind.PartlyWatched : verdict.Kind,
                Sentence = verdict.Sentence is null ? lost : $"{lost} {verdict.Sentence}",
                LostNote = lost,
                ReadInPart = inPart,
                OnlyOlderPartUnknown = false,
            };
        }

        if (PartReadUtc is not { } partRead || verdict.Kind is not (WatchKind.AllClear or WatchKind.PartlyWatched))
        {
            return verdict;
        }

        var sentence = PartReadSentence(time(partRead));
        return verdict with
        {
            Kind = WatchKind.PartlyWatched,
            Sentence = verdict.Sentence is null ? sentence : $"{sentence} {verdict.Sentence}",
            ReadInPart = true,
            OnlyOlderPartUnknown = false,
        };
    }

    /// <summary>A UTC instant as the MCP texts write it.</summary>
    public static string DefaultTime(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC";

    private WatchVerdict JudgeRuns(Func<DateTime, string> time, bool overRows)
    {
        var gap = Gap(StartUtc, EndUtc, IntervalMinutes);
        var startCaughtUp = PriorOkUtc is not null && NeedsPriorRun;
        var lastOk = LastOkUtc ?? (startCaughtUp ? PriorOkUtc : null);
        var endCaughtUp = lastOk is { } stopped && NextOkUtc is { } next && !NextOkFresh
            && CaughtUp(stopped > StartUtc ? stopped : StartUtc, next);
        /* The first run ever came after the range and read back into it (#13314). */
        var readLater = FirstLookUtc is not null && OkRuns == 0;
        var ends = readLater || endCaughtUp || lastOk >= EndUtc - gap;

        /* The end is clipped to now, so only a range that starts later ends before its start. */
        if (EndUtc < StartUtc)
        {
            return new(WatchKind.NotWatched, "This range has not started yet, so nothing was watched.");
        }

        /* A good run in the range proves it was watched, whatever the registration says (a server removed and added again). */
        if (OkRuns == 0 && !readLater && ServerAddedUtc is { } added && EndUtc <= added)
        {
            return new(WatchKind.NotWatched, AddedAfterRange(time(added))) { EndsBeforeServerAdded = true };
        }

        if (OkRuns == 0 && LogFromUtc is { } logFrom && EndUtc <= logFrom)
        {
            return new(WatchKind.NotHeld, "The run history no longer covers this range, so it cannot show whether anything was watched.");
        }

        /* A refused run can store part of its rows. With none of them left, the refusal is not why the range is empty (#13143). */
        if (OkRuns == 0 && RefusedRowsStored > 0 && !(HeldFromUtc <= EndUtc))
        {
            return new(WatchKind.NotHeld, $"The {CollectorName} collector ran in this range, but its rows are no longer stored.");
        }

        /* Failed runs in the range outweigh a good one before it, unless a later run caught up (#12948). */
        if (OkRuns == 0 && !readLater && !(OtherRuns > 0 ? endCaughtUp : ends))
        {
            /* Each such run finished and logged SUCCESS, so the reason is the setting and not the read (#12948). */
            if (LostRuns > 0 && LastOtherStatus == "SUCCESS" && CollectorName == "blocked_process_report")
            {
                return new(WatchKind.EveryRunFailed,
                    $"The blocked process threshold {(EndsInThePast(EndUtc, DateTime.UtcNow) ? "was 0 in this range" : "is 0 on this server")}, so no blocked process report was raised and nothing was watched.");
            }

            return OtherRuns > 0
                ? new(WatchKind.EveryRunFailed,
                    $"The {CollectorName} collector ran {CountText.Plural(OtherRuns, "time")} in this range and {(LastOtherStatus == "SUCCESS" ? "no run finished its read (last:" : $"no run succeeded (last: {LastOtherStatus}")} at {time(LastOtherUtc ?? EndUtc)}), so nothing was watched.") { LastStatus = LastOtherStatus }
                : new(WatchKind.NotWatched, DidNotRun(CollectorName));
        }

        /* Runs that stored nothing left no row to purge, so only a range with stored rows can have lost them. */
        var storedNothing = RowsStored == 0 && RefusedRowsStored == 0;
        /* A run before or after the range can be the one that covers it (#13018). */
        var notStored = OkRuns == 0
            ? $"The store no longer holds the {CollectorName} collector's rows from the time of this range."
            : $"The {CollectorName} collector ran in this range, but its rows are no longer stored.";
        if (HeldFromUtc is null && !storedNothing)
        {
            return new(WatchKind.NotHeld, notStored);
        }

        var from = FirstLookUtc is { } look ? (look > StartUtc ? look : StartUtc)
            : !startCaughtUp && FirstOkUtc is { } first && first > StartUtc ? first : StartUtc;
        if (!storedNothing && HeldFromUtc is { } held && held > from)
        {
            from = held;
        }

        var to = ends ? EndUtc : LastOkUtc ?? EndUtc;
        if (from > to)
        {
            return new(WatchKind.NotHeld, notStored);
        }

        var hole = CountedHole();
        var whole = from <= StartUtc + StartGap && ends;
        if (whole && hole is null)
        {
            /* Rows in the range show that something looked, so a banner above rows keeps the all-clear. */
            if (LiesBetweenRuns && !CatchesUp && !overRows)
            {
                return new(WatchKind.NotWatched, $"No run of the {CollectorName} collector falls in this range. Its schedule is {HowOften(IntervalMinutes)}.") { BetweenRuns = true };
            }

            return new(WatchKind.AllClear, null, from, to);
        }

        /* The first good run is the history's own edge, so the part before it is unknown and not unwatched. A server added at that edge
           has no earlier part (#12948). */
        var historyEdge = LogFromUtc is { } edge && edge > StartUtc && from == FirstOkUtc && from > StartUtc + StartGap && from <= edge + gap
            && !(ServerAddedUtc > edge - gap);

        /* One good run, or two that read the same on this screen, is one time and not a span (#13041). */
        var span = time(from) == time(to) ? time(from) : $"{time(from)} to {time(to)}";
        /* A whole range apart from its gaps is told by the gap: its own two ends would read as watched throughout (#13971). */
        var gapSentence = hole is not { } named ? null
            : !whole ? $"The longest gap in it is {time(named.From)} to {time(named.To)}."
            : $"Nothing was watched from {time(named.From)} to {time(named.To)}{(named.Count > 1 ? ", the longest gap in this range." : ".")}";
        var sentence = whole
            ? gapSentence + (overRows ? "" : " Nothing was found in the rest of the range.")
            : (historyEdge
                ? $"The run history starts at {time(LogFromUtc!.Value)}, so only {span} is known to have been watched"
                : $"Only {span} was watched")
                + (overRows ? "." : ", and nothing was found in it.")
                + (gapSentence is null ? "" : " " + gapSentence);
        return new(WatchKind.PartlyWatched, sentence, from, to)
        {
            StoppedAtUtc = ends ? null : lastOk,
            OnlyOlderPartUnknown = historyEdge && ends && hole is null,
            GapSentence = gapSentence,
            LongestGap = hole is { } longest ? longest.To - longest.From : TimeSpan.Zero,
            UnwatchedGaps = hole is { } counted ? counted.Total : TimeSpan.Zero,
        };
    }

    /// <summary>The longest hole that no run caught up on, or null. When runs catch up, only one that ends at a fresh run is left (#13020).
    /// <c>Total</c> is the length of all the holes it is the longest of (#13522).</summary>
    private (DateTime From, DateTime To, TimeSpan Total, long Count)? CountedHole() =>
        HoleCount > 0 && HoleFromUtc is { } from && HoleToUtc is { } to && !CaughtUp(from, to) && OutlastsPace(from, to) ? (from, to, HoleTotal, HoleCount)
        : FreshHoleCount > 0 && FreshHoleFromUtc is { } freshFrom && FreshHoleToUtc is { } freshTo && OutlastsPace(freshFrom, freshTo) ? (freshFrom, freshTo, FreshHoleTotal, FreshHoleCount)
        : null;

    /// <summary>The hole is longer than the collector's own pace over the range explains.</summary>
    private bool OutlastsPace(DateTime from, DateTime to) =>
        (OkRuns < RunsForTypical || TypicalMinutes is not { } typical || (to - from).TotalMinutes > 3 * typical);
}
