/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// #9195: how long one MCP call spent waiting for the store's read lock, added up over every read lock it took. A call opens
/// several store connections (the archive span, the top read, the window floor, the tag scope, the database state), each waits
/// for the lock, and a pending collector write holds every one of them up. Nothing in the log said how long that wait was, so a
/// slow field read could not be told from a slow statement.
///
/// <para>A call opens a tally with <see cref="Begin"/> and the read lock's own acquire adds to whichever tally is current, so
/// no read has to pass anything down. The current tally flows with the async call (an <see cref="AsyncLocal{T}"/>), and a
/// call outside any tally pays one null check. The tally is a reference, so reads that run in parallel under the same call add
/// to the same one. Locking itself is unchanged.</para>
/// </summary>
internal sealed class ReadLockWaitTally : IDisposable
{
    /// <summary>The slow-read threshold a host that sets none keeps, so a test that changes it restores this and writes no second copy of the figure.</summary>
    internal static readonly TimeSpan DefaultSlowReadThreshold = TimeSpan.FromSeconds(2);

    /// <summary>
    /// A read that takes longer than this logs its timing line. Two seconds, the threshold the collector pass line uses. The
    /// setter is a test seam, so a test can make any read slow or fast without depending on the clock.
    /// </summary>
    internal static TimeSpan SlowReadThreshold { get; set; } = DefaultSlowReadThreshold;

    private static readonly AsyncLocal<ReadLockWaitTally?> s_current = new();

    /// <summary>The tally of the call that is running now, or null outside one.</summary>
    internal static ReadLockWaitTally? Current => s_current.Value;

    private readonly ReadLockWaitTally? _outer;
    private long _waitTicks;
    private long _gateWaitTicks;
    private int _gateReads;
    private long _slotWaitTicks;
    private int _slotReads;
    private int _answerKept;
    private long _archiveSpanTicks;
    private long _archiveFiles;
    private int _hasSplit;
    private string? _answeredFrom;
    private string? _phaseSplit;
    private int _connections;
    private readonly ConcurrentDictionary<string, long> _holders = new();
    private bool _disposed;

    private ReadLockWaitTally()
    {
        _outer = s_current.Value;
    }

    /// <summary>Starts a tally for the call that follows and makes it current. Dispose ends it.</summary>
    internal static ReadLockWaitTally Begin()
    {
        var tally = new ReadLockWaitTally();
        s_current.Value = tally;
        return tally;
    }

    /// <summary>Adds one read lock acquire that waited <paramref name="waitedTicks"/> stopwatch ticks.</summary>
    internal void RecordAcquire(long waitedTicks)
    {
        Interlocked.Add(ref _waitTicks, waitedTicks);
        Interlocked.Increment(ref _connections);
    }

    /// <summary>
    /// #11757: adds one Query Store read's wait at its tab's read gate (<c>QueryStoreReadGate</c>), measured where the read enters the gate,
    /// before its statement starts. A read that went through the gate counts even when it waited no time, so a load line can say the gate
    /// was part of its read and report 0 ms.
    /// </summary>
    internal void RecordGateWait(long waitedTicks)
    {
        Interlocked.Add(ref _gateWaitTicks, waitedTicks);
        Interlocked.Increment(ref _gateReads);
    }

    /// <summary>
    /// #11847: adds one archive read's wait for a slot of the <c>ArchiveReadLimiter</c>, measured where the read enters the limiter, before
    /// it asks for the read lock. A read that went through the limiter counts even when it waited no time, so a tab-switch line can say
    /// the slot was part of its wait and report 0 ms.
    /// </summary>
    internal void RecordSlotWait(long waitedTicks)
    {
        Interlocked.Add(ref _slotWaitTicks, waitedTicks);
        Interlocked.Increment(ref _slotReads);
    }

    /// <summary>
    /// #11757: says the Query Store by Duration grid was answered by the answer an earlier read kept (<c>QueryStoreKeptAnswer</c>), so the load
    /// line names it as its own part and a field check can tell a kept answer from a read one.
    /// </summary>
    internal void RecordAnswerKept() => Interlocked.Exchange(ref _answerKept, 1);

    /// <summary>True when a read under this tally was answered by a kept answer (#11757).</summary>
    internal bool AnswerKept => Volatile.Read(ref _answerKept) == 1;

    /// <summary>Adds time spent reading an archive span. It is inside whatever phase asked for the span.</summary>
    internal void RecordArchiveSpan(long ticks) => Interlocked.Add(ref _archiveSpanTicks, ticks);

    /// <summary>Adds the archive files an archive span read opened (#9423).</summary>
    internal void RecordArchiveFiles(int files) => Interlocked.Add(ref _archiveFiles, files);

    /// <summary>Archive files the call's archive span reads opened (#9423).</summary>
    internal long ArchiveFiles => Interlocked.Read(ref _archiveFiles);

    /// <summary>
    /// Says the read keeps a hot against archive split (#9423): a tool whose every read goes through the archive span timer, as
    /// get_query_store_top does, calls this so the slow-call row stores the hot and archive figures. A read that never calls it stores
    /// NULL for them, since "no split kept" and "no archive time" are different answers. A tool that times phases without that
    /// timer, as get_object_usage does (#9885), does not call it. The flag passes to the outer tally when this one ends.
    /// </summary>
    internal void MarkSplitKept() => Interlocked.Exchange(ref _hasSplit, 1);

    internal bool SplitKept => Volatile.Read(ref _hasSplit) == 1;

    /// <summary>
    /// Records which path answered the call and the call's own phase text (#9885), for the slow-call row. <c>get_object_usage</c> calls it
    /// once it knows whether the chain or the full fold read the tables. Both values pass to the outer tally when this one ends, the way
    /// <see cref="MarkSplitKept"/> does, so the row of the call that wraps the tool carries them.
    /// </summary>
    internal void NoteAnswer(string? answeredFrom, string? phaseSplit)
    {
        if (answeredFrom is not null) Volatile.Write(ref _answeredFrom, answeredFrom);
        if (phaseSplit is not null) Volatile.Write(ref _phaseSplit, phaseSplit);
    }

    /// <summary>The path that answered the call, as <see cref="NoteAnswer"/> recorded it. Null when the tool records none.</summary>
    internal string? AnsweredFrom => Volatile.Read(ref _answeredFrom);

    /// <summary>The call's phases as <see cref="ReadPhaseSplit.Describe"/> wrote them. Null when the tool records none.</summary>
    internal string? PhaseSplit => Volatile.Read(ref _phaseSplit);

    internal TimeSpan LockWait => Elapsed(Interlocked.Read(ref _waitTicks));

    /// <summary>The time the reads of this tally waited at a Query Store read gate (#11757), apart from the read lock wait.</summary>
    internal TimeSpan GateWait => Elapsed(Interlocked.Read(ref _gateWaitTicks));

    /// <summary>#11847: the time the reads of this tally waited for an archive read slot, apart from the read lock wait.</summary>
    internal TimeSpan SlotWait => Elapsed(Interlocked.Read(ref _slotWaitTicks));

    /// <summary>#11847: how many reads took an archive read slot under this tally.</summary>
    internal int SlotReads => Volatile.Read(ref _slotReads);

    /// <summary>How many reads went through a Query Store read gate under this tally (#11757). Zero for a tab whose reads take no gate.</summary>
    internal int GateReads => Volatile.Read(ref _gateReads);

    internal TimeSpan ArchiveSpan => Elapsed(Interlocked.Read(ref _archiveSpanTicks));
    internal int Connections => Volatile.Read(ref _connections);

    private static TimeSpan Elapsed(long ticks) => Stopwatch.GetElapsedTime(0, ticks);

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        s_current.Value = _outer;
        /* A call inside a call (an MCP tool that runs the facts read) is part of the outer call's wait. */
        if (_outer is not null)
        {
            Interlocked.Add(ref _outer._waitTicks, Interlocked.Read(ref _waitTicks));
            Interlocked.Add(ref _outer._gateWaitTicks, Interlocked.Read(ref _gateWaitTicks));
            Interlocked.Add(ref _outer._gateReads, Volatile.Read(ref _gateReads));
            Interlocked.Add(ref _outer._slotWaitTicks, Interlocked.Read(ref _slotWaitTicks));
            Interlocked.Add(ref _outer._slotReads, Volatile.Read(ref _slotReads));
            if (AnswerKept) _outer.RecordAnswerKept();
            Interlocked.Add(ref _outer._archiveSpanTicks, Interlocked.Read(ref _archiveSpanTicks));
            Interlocked.Add(ref _outer._archiveFiles, Interlocked.Read(ref _archiveFiles));
            if (SplitKept) _outer.MarkSplitKept();
            _outer.NoteAnswer(AnsweredFrom, PhaseSplit);
            Interlocked.Add(ref _outer._connections, Volatile.Read(ref _connections));
            _outer.RecordHolders(_holders);
        }
    }

    /// <summary>
    /// #11654: adds the wait one read lock acquire spent behind each writer, as <see cref="StoreLockWaitHistory.Attribute"/> split it.
    /// Reads that run in parallel add to the same tally, so a holder's figure is summed over the connections, as the wait is.
    /// </summary>
    internal void RecordHolders(IReadOnlyDictionary<string, long> ticksByHolder)
    {
        foreach (var (holder, ticks) in ticksByHolder) _holders.AddOrUpdate(holder, ticks, (_, sum) => sum + ticks);
    }

    /// <summary>How many holders the wait line names before it says "and N more".</summary>
    private const int MaxNamedHolders = 3;

    /// <summary>
    /// <c>read lock wait 120 ms over 5 connections</c>, and when writers held or queued for the lock while a read waited, the
    /// biggest three after it: <c>read lock wait 2104 ms over 5 connections (behind ArchiveOldData 1460 ms, CompactParquet 610 ms)</c>.
    /// With no holder named the text is the one it was before #11654.
    /// </summary>
    internal string DescribeLockWait()
    {
        var text = string.Create(CultureInfo.InvariantCulture, $"read lock wait {(long)LockWait.TotalMilliseconds} ms over {Connections} connections");
        if (_holders.IsEmpty) return text;

        var ordered = _holders.OrderByDescending(h => h.Value).ThenBy(h => h.Key, StringComparer.Ordinal).ToList();
        var named = ordered.Take(MaxNamedHolders)
            .Select(h => string.Create(CultureInfo.InvariantCulture, $"{h.Key} {(long)Elapsed(h.Value).TotalMilliseconds} ms"));
        var more = ordered.Count > MaxNamedHolders ? string.Create(CultureInfo.InvariantCulture, $", and {ordered.Count - MaxNamedHolders} more") : string.Empty;
        return text + " (behind " + string.Join(", ", named) + more + ")";
    }
}

/// <summary>
/// The phases of one MCP read in the order they ran, each timed apart, for the slow-read line. Whatever part of the total no
/// phase accounts for is "other".
/// </summary>
internal sealed class ReadPhaseSplit
{
    private readonly List<(string Name, long Ticks)> _phases = new();
    private readonly long _startedAt = Stopwatch.GetTimestamp();

    /// <summary>Awaits <paramref name="read"/> and adds its time to <paramref name="phase"/>. A phase run twice adds up.</summary>
    internal async System.Threading.Tasks.Task<T> TimeAsync<T>(string phase, Func<System.Threading.Tasks.Task<T>> read)
    {
        var started = Stopwatch.GetTimestamp();
        try
        {
            return await read();
        }
        finally
        {
            Add(phase, Stopwatch.GetTimestamp() - started);
        }
    }

    /// <summary>Adds <paramref name="ticks"/> of stopwatch time to <paramref name="phase"/> for a phase a read measures inside its own loop (#9885).</summary>
    internal void Add(string phase, long ticks)
    {
        var i = _phases.FindIndex(p => p.Name == phase);
        if (i < 0) _phases.Add((phase, ticks));
        else _phases[i] = (phase, _phases[i].Ticks + ticks);
    }

    internal TimeSpan Total => Stopwatch.GetElapsedTime(_startedAt);

    /// <summary><c>tag scope 3 ms, top read 900 ms, other 12 ms</c>, in the order the phases first ran.</summary>
    internal string Describe(TimeSpan total)
    {
        long accounted = 0;
        var parts = new List<string>();
        foreach (var (name, ticks) in _phases)
        {
            accounted += ticks;
            parts.Add(string.Create(CultureInfo.InvariantCulture, $"{name} {(long)Stopwatch.GetElapsedTime(0, ticks).TotalMilliseconds} ms"));
        }

        var other = total - Stopwatch.GetElapsedTime(0, accounted);
        parts.Add(string.Create(CultureInfo.InvariantCulture, $"other {(long)Math.Max(0, other.TotalMilliseconds)} ms"));
        return string.Join(", ", parts);
    }
}
