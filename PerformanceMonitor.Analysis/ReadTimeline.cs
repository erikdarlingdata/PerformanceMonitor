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

        var parts = new List<string>(2);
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
            && ((!t.Started && deadlineFired) || t.StoppedAtDeadline || t.StartOffsetMs!.Value + (t.ElapsedMs ?? 0) > limitMs));
    }

    private static string Join(IReadOnlyList<ReadTiming> timings, string stage) =>
        string.Join(", ", timings.Where(t => t.Stage == stage).Select(Describe));

    private static string Describe(ReadTiming t) =>
        !t.Started
            ? string.Create(CultureInfo.InvariantCulture, $"{t.Name} not started")
            : t.StoppedAtDeadline
                ? string.Create(CultureInfo.InvariantCulture, $"{t.Name} started at {t.StartOffsetMs} ms, stopped at the deadline after {t.ElapsedMs} ms")
                : string.Create(CultureInfo.InvariantCulture, $"{t.Name} started at {t.StartOffsetMs} ms, took {t.ElapsedMs} ms");

    private ReadTiming ToTiming(Entry e)
    {
        if (e.StartedAt is not { } started)
            return new ReadTiming(e.Stage, e.Name, false, null, null, false);

        var offset = (long)Stopwatch.GetElapsedTime(_callStart, started).TotalMilliseconds;
        var end = e.EndedAt ?? Stopwatch.GetTimestamp();
        return new ReadTiming(e.Stage, e.Name, true, offset, (long)Stopwatch.GetElapsedTime(started, end).TotalMilliseconds, e.StoppedAtDeadline);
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
    }
}

/// <summary>
/// #11356: one read of a <see cref="ReadTimeline"/>. <see cref="StartOffsetMs"/> counts from the start of the call and
/// <see cref="ElapsedMs"/> from the read's own start. Both are null for a read that never started.
/// </summary>
public sealed record ReadTiming(
    string Stage, string Name, bool Started, long? StartOffsetMs, long? ElapsedMs, bool StoppedAtDeadline);
