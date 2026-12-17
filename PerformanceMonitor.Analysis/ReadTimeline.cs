/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #11356: one on-demand analysis call's record of each fact family and each anomaly detector: whether it started, when it
/// started counted from the start of the call, and how long it took, or that the budget's deadline stopped it. The families
/// run a few at a time and the clock starts with the call, so a family the reply leaves out may have been slow or may never
/// have had a slot, and nothing recorded which. The call registers every read it will run (so one that never starts is still
/// named), then marks each start and end. Reads run side by side, so the record is kept under a lock.
/// </summary>
public sealed class ReadTimeline
{
    /// <summary>The stage word of a fact family read.</summary>
    public const string FamilyStage = "family";

    /// <summary>The stage word of an anomaly detector read.</summary>
    public const string DetectorStage = "detector";

    /// <summary>
    /// The stage word of the steps that run from the start of the call to the first family read (the scope reads, the engine and
    /// history gate, the coverage stamp, the latest-value bounds). A call whose families start late shows which of them held it.
    /// </summary>
    public const string PrefixStage = "before the families";

    /// <summary>#12014: the stage word of the reads an on-demand pass starts at its start and uses after the families (the mute rules, the prior weeks' findings).</summary>
    public const string BesideStage = "beside the families";

    private readonly long _callStart;
    private readonly object _gate = new();
    private readonly List<Entry> _entries = [];

    /// <summary>A timeline whose offsets count from <paramref name="callStartTimestamp"/> (a <see cref="Stopwatch.GetTimestamp"/> value).</summary>
    public ReadTimeline(long callStartTimestamp) => _callStart = callStartTimestamp;

    /// <summary>Names the reads of a stage that are about to be queued, each not started. A name already registered is kept as it is.</summary>
    public void Register(string stage, IEnumerable<string> names)
    {
        ArgumentNullException.ThrowIfNull(names);
        lock (_gate)
        {
            foreach (var name in names)
                Find(stage, name, create: true);
        }
    }

    /// <summary>Marks the read as started now.</summary>
    public void Started(string stage, string name)
    {
        var now = Stopwatch.GetTimestamp();
        lock (_gate)
        {
            var entry = Find(stage, name, create: true)!;
            entry.StartedAt = now;
        }
    }

    /// <summary>
    /// Marks the read as ended now. <paramref name="stoppedAtDeadline"/> says the deadline stopped it. It means nothing for a
    /// read that never started.
    /// </summary>
    public void Finished(string stage, string name, bool stoppedAtDeadline)
    {
        var now = Stopwatch.GetTimestamp();
        lock (_gate)
        {
            var entry = Find(stage, name, create: true)!;
            if (entry.StartedAt is null)
                return;
            entry.EndedAt = now;
            entry.StoppedAtDeadline = stoppedAtDeadline;
        }
    }

    /// <summary>
    /// #11356: runs <paramref name="step"/> and records its start and end under <paramref name="stage"/> and <paramref name="name"/>. A step that
    /// throws is recorded as ended, so the line a call logs still shows how long it held the call.
    /// </summary>
    public async Task RecordAsync(string stage, string name, Func<Task> step)
    {
        ArgumentNullException.ThrowIfNull(step);
        Started(stage, name);
        try
        {
            await step();
        }
        finally
        {
            Finished(stage, name, stoppedAtDeadline: false);
        }
    }

    /// <summary>
    /// #11356: records the route one read of a family took: the rollup, or raw and why. A family can read more than once (a query
    /// fact reads its totals and then its ranking), so each read names itself and a note is added, never replaced.
    /// </summary>
    public void NoteRoute(string stage, string name, RouteNote note)
    {
        ArgumentNullException.ThrowIfNull(note);
        lock (_gate)
            Find(stage, name, create: true)!.Routes.Add(note);
    }

    /// <summary>True when the read started, false when it never did, and null for a name this timeline does not hold.</summary>
    public bool? WasStarted(string stage, string name)
    {
        lock (_gate)
        {
            var entry = Find(stage, name, create: false);
            return entry is null ? null : entry.StartedAt is not null;
        }
    }

    /// <summary>Each read in the order it was registered.</summary>
    public IReadOnlyList<ReadTiming> Snapshot()
    {
        lock (_gate)
            return [.. _entries.Select(ToTiming)];
    }

    /// <summary>
    /// The one line a call logs when a stage ran past its budget, or null when neither did. A stage ran past its budget when its
    /// deadline fired and a read in it never started, the deadline stopped one, or a read ended after the budget. A read that
    /// never started while the stage's deadline had not fired was held back by something else (a fault in another read, a caller
    /// that cancelled), which is not the budget. It names every family and every detector, in the order they were listed, with
    /// its start offset and elapsed time in whole milliseconds.
    /// </summary>
    public string? DescribeOverBudget(
        TimeSpan? familyBudget, TimeSpan? detectorBudget, int familyWidth, bool familyDeadlineFired, bool detectorDeadlineFired)
    {
        var timings = Snapshot();
        var familiesOver = RanPast(timings, FamilyStage, familyBudget, familyDeadlineFired);
        var detectorsOver = RanPast(timings, DetectorStage, detectorBudget, detectorDeadlineFired);
        if (!familiesOver && !detectorsOver)
            return null;

        var parts = new List<string>(4);
        if (timings.Any(t => t.Stage == PrefixStage))
            parts.Add($"before the families: {Join(timings, PrefixStage)}");
        if (timings.Any(t => t.Stage == BesideStage))
            parts.Add($"{BesideStage}: {Join(timings, BesideStage)}");
        if (familiesOver)
            parts.Add(string.Create(CultureInfo.InvariantCulture,
                $"family reads ran past {Ms(familyBudget)} ms ({familyWidth} at a time): {Join(timings, FamilyStage)}"));
        if (detectorsOver)
            parts.Add(string.Create(CultureInfo.InvariantCulture,
                $"anomaly detectors ran past {Ms(detectorBudget)} ms: {Join(timings, DetectorStage)}"));
        return string.Join("; ", parts);
    }

    private static long Ms(TimeSpan? budget) => budget is { } b ? (long)b.TotalMilliseconds : 0;

    private static bool RanPast(IReadOnlyList<ReadTiming> timings, string stage, TimeSpan? budget, bool deadlineFired)
    {
        if (budget is not { } limit)
            return false;
        var limitMs = (long)limit.TotalMilliseconds;
        return timings.Any(t => t.Stage == stage
            && (t.Started ? t.StoppedAtDeadline || t.StartOffsetMs!.Value + (t.ElapsedMs ?? 0) > limitMs : deadlineFired));
    }

    private static string Join(IReadOnlyList<ReadTiming> timings, string stage) =>
        string.Join(", ", timings.Where(t => t.Stage == stage).Select(Describe));

    private static string Describe(ReadTiming t)
    {
        var text = !t.Started
            ? string.Create(CultureInfo.InvariantCulture, $"{t.Name} not started")
            : t.StoppedAtDeadline
                ? string.Create(CultureInfo.InvariantCulture, $"{t.Name} started at {t.StartOffsetMs} ms, stopped at the deadline after {t.ElapsedMs} ms")
                : string.Create(CultureInfo.InvariantCulture, $"{t.Name} started at {t.StartOffsetMs} ms, took {t.ElapsedMs} ms");
        return t.Routes is { Count: > 0 } routes ? $"{text} [{string.Join("; ", routes.Select(r => r.Describe()))}]" : text;
    }

    private ReadTiming ToTiming(Entry e)
    {
        if (e.StartedAt is not { } started)
            return new ReadTiming(e.Stage, e.Name, false, null, null, false, [.. e.Routes]);

        var offset = (long)Stopwatch.GetElapsedTime(_callStart, started).TotalMilliseconds;
        var end = e.EndedAt ?? Stopwatch.GetTimestamp();
        return new ReadTiming(e.Stage, e.Name, true, offset, (long)Stopwatch.GetElapsedTime(started, end).TotalMilliseconds, e.StoppedAtDeadline, [.. e.Routes]);
    }

    private Entry? Find(string stage, string name, bool create)
    {
        foreach (var entry in _entries)
        {
            if (entry.Stage == stage && entry.Name == name)
                return entry;
        }

        if (!create)
            return null;
        var added = new Entry(stage, name);
        _entries.Add(added);
        return added;
    }

    private sealed class Entry(string stage, string name)
    {
        public string Stage { get; } = stage;
        public string Name { get; } = name;
        public long? StartedAt { get; set; }
        public long? EndedAt { get; set; }
        public bool StoppedAtDeadline { get; set; }
        public List<RouteNote> Routes { get; } = [];
    }
}

/// <summary>
/// #11356: one read of a <see cref="ReadTimeline"/>. <see cref="StartOffsetMs"/> counts from the start of the call and
/// <see cref="ElapsedMs"/> from the read's own start. Both are null for a read that never started.
/// </summary>
public sealed record ReadTiming(
    string Stage, string Name, bool Started, long? StartOffsetMs, long? ElapsedMs, bool StoppedAtDeadline, IReadOnlyList<RouteNote>? Routes = null);

/// <summary>
/// #11356: the route one read of a family took. <see cref="Read"/> names which read of the family it was (null when the family has one),
/// <see cref="Route"/> is <see cref="ReadRoute.Rollup"/> or <see cref="ReadRoute.Raw"/>, <see cref="RawReason"/> says why a read that could
/// have used a rollup took raw (one of <see cref="ReadRoute"/>'s reason words, null when it took the rollup), <see cref="CheckMs"/> is the time
/// the route decision took (the coverage check, or the count guard with its probes) and <see cref="GuardMs"/> is the count guard statement's own
/// time when the route has one.
/// </summary>
public sealed record RouteNote(string? Read, string Route, string? RawReason, long CheckMs, long? GuardMs = null)
{
    /// <summary>"rollup, check 4 ms" or "raw (count guard timed out), check 3012 ms, guard 3009 ms", led by the read's name when it has one.</summary>
    public string Describe()
    {
        var route = RawReason is null ? Route : $"{Route} ({RawReason})";
        var guard = GuardMs is { } g ? string.Create(CultureInfo.InvariantCulture, $", guard {g} ms") : string.Empty;
        var text = string.Create(CultureInfo.InvariantCulture, $"{route}, check {CheckMs} ms{guard}");
        return Read is null ? text : $"{Read}: {text}";
    }
}

/// <summary>#11356: the words a <see cref="RouteNote"/> uses.</summary>
public static class ReadRoute
{
    /// <summary>The read came from a rollup for its whole hours.</summary>
    public const string Rollup = "rollup";

    /// <summary>The read came from the raw table alone.</summary>
    public const string Raw = "raw";

    /// <summary>The window holds too few whole hours for the rollup to pay.</summary>
    public const string NoWholeHourSpan = "no whole-hour span";

    /// <summary>The store has no rollup, or not the table the proof needs.</summary>
    public const string RollupMissing = "rollup missing";

    /// <summary>The rollup's sample-count child does not exist yet, so the proof cannot be made cheaply.</summary>
    public const string ChildMissing = "sample-count child missing";

    /// <summary>The store is below the rung that creates the rollup or its ledger.</summary>
    public const string RungTooOld = "store below the rollup's rung";

    /// <summary>The rollup has built none of the span, or the hours it holds leave under the minimum.</summary>
    public const string Unbuilt = "span not built";

    /// <summary>An hour inside the span is not whole in the rollup (a hole, a stale build or an hour before the ledger starts).</summary>
    public const string HoleInSpan = "an hour inside the span is not whole";

    /// <summary>The count guard found the rollup short of the raw rows.</summary>
    public const string GuardFailed = "count guard found a mismatch";

    /// <summary>The count guard did not answer inside its deadline.</summary>
    public const string GuardTimedOut = "count guard timed out";

    /// <summary>The count guard threw something other than a timeout.</summary>
    public const string GuardFaulted = "count guard faulted";

    /// <summary>The server's max degree of parallelism is above the floor, the one case where the rollup's per-hour maximum differs from the per-row test.</summary>
    public const string MaxDopAboveFloor = "max degree of parallelism above the floor";
}
