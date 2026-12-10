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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #11246: where the time of one analysis pass went, by phase, in the order the phases ran. An <c>analyze_server</c> call took
/// 11 to 15 s on a busy server and the log timed only the fact pass, so the slow phase could not be named. A phase is timed from
/// the end of the previous one (<see cref="Mark"/>), so the phases add up to the pass and nothing falls between them. The same
/// class serves Lite and Darling, whose services run the same pipeline.
/// </summary>
public sealed class AnalysisPhaseSplit
{
    private readonly List<(string Name, TimeSpan Elapsed)> _phases = [];
    private long _started = Stopwatch.GetTimestamp();
    private long _last;

    public AnalysisPhaseSplit() => _last = _started;

    /// <summary>
    /// Starts the clock again from now, so the next phase is timed from here. An <c>analyze_server</c> call makes its second split before the
    /// pass runs, so the <c>finally</c> that logs the call has one on every way out, and calls this when the pass returns. Without it the
    /// first phase after the pass holds the pass too, and <see cref="DescribeCall"/> counts that time twice (#11246).
    /// </summary>
    public void Restart() => _last = _started = Stopwatch.GetTimestamp();

    /// <summary>Closes the phase that ran since the previous mark and names it. A name marked twice adds up.</summary>
    public void Mark(string phase)
    {
        var now = Stopwatch.GetTimestamp();
        var elapsed = Stopwatch.GetElapsedTime(_last, now);
        _last = now;
        var at = _phases.FindIndex(p => p.Name == phase);
        if (at < 0)
            _phases.Add((phase, elapsed));
        else
            _phases[at] = (phase, _phases[at].Elapsed + elapsed);
    }

    /// <summary>True once the pass this split times reached its findings. A pass that stopped earlier (no history, an empty
    /// window, an abandonment) leaves it false, and <see cref="DescribeCall"/> says so. The split is the call's own, so another pass on
    /// the same service cannot change what the call reads.</summary>
    public bool ReachedFindings { get; set; }

    /// <summary>Time from the split's creation to the last mark.</summary>
    public TimeSpan Total => Stopwatch.GetElapsedTime(_started, _last);

    /// <summary>The phases and their time, in the order first marked.</summary>
    public IReadOnlyList<(string Name, TimeSpan Elapsed)> Phases => _phases;

    /// <summary>"scope and gates 12 ms, fact pass 2200 ms, ..." — each phase in whole milliseconds.</summary>
    public string Describe()
    {
        var parts = new List<string>(_phases.Count);
        foreach (var (name, elapsed) in _phases)
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{name} {(long)elapsed.TotalMilliseconds} ms"));
        return string.Join(", ", parts);
    }

    /// <summary>
    /// The one Information line for an on-demand <c>analyze_server</c> call: the call's total, the pass's phases, the call's own
    /// phases after the pass (the remediation state read and the reply build, timed from the pass's return) and "other", the part of the total no phase holds. The
    /// pass has no phases to show when it stopped before its findings (no history, an empty window), and the line says so rather than omit it.
    /// </summary>
    public static string DescribeCall(string call, TimeSpan total, AnalysisPhaseSplit? pass, AnalysisPhaseSplit tail)
    {
        /* A pass that stopped early shows no phases, so its time is not accounted for and falls into "other". */
        var accounted = (pass is { ReachedFindings: true } ? pass.Total : TimeSpan.Zero) + tail.Total;
        var other = total > accounted ? total - accounted : TimeSpan.Zero;
        var parts = new List<string> { pass is { ReachedFindings: true } ? pass.Describe() : "pass did not run or stopped before its findings" };
        if (tail.Phases.Count > 0)
            parts.Add(tail.Describe());
        parts.Add(string.Create(CultureInfo.InvariantCulture, $"other {(long)other.TotalMilliseconds} ms"));
        return string.Create(CultureInfo.InvariantCulture, $"{call} took {(long)total.TotalMilliseconds} ms: {string.Join(", ", parts)}");
    }
}
