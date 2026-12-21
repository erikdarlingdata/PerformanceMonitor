/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using PerformanceMonitorLite.Helpers;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Where one store read spent its time (#5371): lock wait, connection open, statement execute and row read, timed apart.
/// A lock wait is a writer parked ahead of us, an execute is the engine's work, a row read is the client side.
///
/// <para>There is no "prepare" phase: DuckDB.NET's <c>Prepare()</c> parses and binds nothing, so parse, bind and plan cost
/// (which grows with the archive file count) is in the execute phase.</para>
///
/// <para>The total is the sum of the phases. <see cref="Report"/> logs one <c>SLOW METHOD</c> block through the profiler's writer
/// and threshold. A read a newer request superseded logs one plain line instead.</para>
/// </summary>
internal sealed class ReadPhaseTimer
{
    internal const string LockWait = "lock wait";
    internal const string Open = "open";
    internal const string Execute = "execute";
    internal const string RowRead = "row read";

    /// <summary>The wait for a slot of the shared archive-read limiter (#7256). Only an archive read has one, so
    /// <see cref="Describe"/> leaves it out and <see cref="DescribeAgainstElapsed"/> prints it when it was measured.</summary>
    internal const string ArchiveSlotWait = "archive slot wait";

    private static readonly string[] s_order = { LockWait, Open, Execute, RowRead };

    private readonly Dictionary<string, double> _phasesMs = new();
    private readonly DateTime _startedAt = DateTime.Now;

    /// <summary>Times the scope that follows, under <paramref name="phase"/>. Dispose ends it.</summary>
    internal PhaseScope Measure(string phase) => new(this, phase);

    /// <summary>Adds <paramref name="ms"/> to a phase. A phase measured twice adds up.</summary>
    internal void Add(string phase, double ms)
    {
        _phasesMs[phase] = (_phasesMs.TryGetValue(phase, out var soFar) ? soFar : 0) + ms;
    }

    internal double PhaseMs(string phase) => _phasesMs.TryGetValue(phase, out var ms) ? ms : 0;

    internal double TotalMs
    {
        get
        {
            double total = 0;
            foreach (var ms in _phasesMs.Values) total += ms;
            return total;
        }
    }

    /// <summary>The four numbers, in read order, as one line: <c>lock wait 12 ms, open 3 ms, execute 900 ms (prepare and
    /// bind included), row read 2 ms</c>.</summary>
    internal string Describe()
    {
        var sb = new StringBuilder();
        foreach (var phase in s_order)
        {
            if (sb.Length > 0) sb.Append(", ");
            sb.Append(CultureInfo.InvariantCulture, $"{phase} {PhaseMs(phase):F0} ms");
            if (phase == Execute) sb.Append(" (prepare and bind included)");
        }
        return sb.ToString();
    }

    /// <summary>True once any phase has been measured.</summary>
    internal bool HasPhases => _phasesMs.Count > 0;

    /// <summary>
    /// The slow-read line of a <c>TimeQuery</c> read (#7256): <c>lock wait 12 ms, open 3 ms, query and row read 900 ms</c>.
    /// Such a read cannot tell the statement from the row reading, so the part of <paramref name="elapsedMs"/> that the lock
    /// wait, open and archive slot wait do not account for is reported as query and row read together.
    /// </summary>
    internal string DescribeAgainstElapsed(double elapsedMs)
    {
        var lockWait = PhaseMs(LockWait);
        var open = PhaseMs(Open);
        var slot = PhaseMs(ArchiveSlotWait);
        var rest = Math.Max(0, elapsedMs - lockWait - open - slot);
        var sb = new StringBuilder();
        if (_phasesMs.ContainsKey(ArchiveSlotWait))
            sb.Append(CultureInfo.InvariantCulture, $"{ArchiveSlotWait} {slot:F0} ms, ");
        sb.Append(CultureInfo.InvariantCulture, $"{LockWait} {lockWait:F0} ms, {Open} {open:F0} ms, query and row read {rest:F0} ms");
        return sb.ToString();
    }

    /// <summary>
    /// Logs the read as a slow method when its total passes the profiler's threshold. <paramref name="sink"/> replaces the
    /// profiler's writer (a test's seam).
    ///
    /// <para>A <paramref name="cancelled"/> read (a newer request stopped it on purpose) logs one plain line,
    /// <c>cancelled after N ms (superseded)</c>, and no <c>SLOW METHOD</c> block. It still has to pass the threshold.</para>
    /// </summary>
    internal void Report(string readName, Action<string, double, string>? sink = null, bool cancelled = false, [CallerFilePath] string filePath = "", [CallerLineNumber] int lineNumber = 0)
    {
        var total = TotalMs;
        if (total < MethodProfiler.ThresholdMs) return;

        if (cancelled)
        {
            var line = $"{readName} cancelled after {total.ToString("F0", CultureInfo.InvariantCulture)} ms (superseded); {Describe()}";
            if (sink is not null)
            {
                sink(readName, total, line);
                return;
            }

            AppLogger.Info("ReadPhaseTimer", line);
            return;
        }

        var context = $"{readName} phases: {Describe()}";
        if (sink is not null)
        {
            sink(readName, total, context);
            return;
        }

        MethodProfiler.LogSlowMethod(_startedAt, DateTime.Now, total, context, readName, filePath, lineNumber);
    }

    internal sealed class PhaseScope : IDisposable
    {
        private readonly ReadPhaseTimer _owner;
        private readonly string _phase;
        private readonly long _start;
        private bool _done;

        internal PhaseScope(ReadPhaseTimer owner, string phase)
        {
            _owner = owner;
            _phase = phase;
            _start = Stopwatch.GetTimestamp();
            _done = false;
        }

        public void Dispose()
        {
            if (_done) return;
            _done = true;
            _owner.Add(_phase, Stopwatch.GetElapsedTime(_start).TotalMilliseconds);
        }
    }
}
