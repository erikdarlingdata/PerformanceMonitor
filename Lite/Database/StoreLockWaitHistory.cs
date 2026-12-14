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
using System.Threading;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// #11654: what stood between a read and the store lock while it waited. The read lock wait of an MCP call (#9195) was a number
/// with no name on it, and the hold watchdog (#5731) names a holder only past 5 s. A first call that waited 2 s behind three 700 ms
/// holds logged the 2 s and named nothing.
///
/// <para>Every write hold that ends, and every park of a queued writer that ends, leaves one immutable span here, in a ring
/// of the newest few hundred. A reader that waited longer than <see cref="AttributionFloor"/> asks, with the clock times its wait ran
/// between, which spans overlapped it, and gets its wait split among their members. A reader that waited across two holds gets both.
/// A hold still open when the reader asks (a cancelled wait) comes from the holder registry. Writers write the ring with one
/// <see cref="Interlocked"/> increment and one <see cref="Volatile"/> store of an immutable record, and readers only read, so the
/// read path takes no lock.</para>
///
/// <para>A hold wins over a queued writer where they overlap, since the reader is behind the hold first. A writer that
/// polls for the lock without parking (#7256) lets readers pass, so only its hold counts, not its wait.</para>
/// </summary>
internal static class StoreLockWaitHistory
{
    /// <summary>A reader that waited no longer than this gets no attribution, so the ordinary micro-wait of an uncontended lock stays out of the line.</summary>
    internal static readonly TimeSpan AttributionFloor = TimeSpan.FromMilliseconds(10);

    /// <summary>A queued writer that waited less than this leaves no span, so an uncontended write lock writes nothing here.</summary>
    private static readonly TimeSpan MinQueuedSpan = TimeSpan.FromMilliseconds(1);

    private const int RingSize = 256;

    /// <summary>The label a queued writer's time is listed under: the writer was waiting for the lock, not holding it.</summary>
    internal const string QueuedMark = " (queued)";

    private sealed record Span(long Id, string Label, bool Queued, long Start, long End);

    private static readonly Span?[] s_ring = new Span?[RingSize];
    private static long s_next = -1;

    /// <summary>Notes that the write hold <paramref name="id"/> by <paramref name="label"/> ran from <paramref name="start"/> to <paramref name="end"/>.</summary>
    internal static void RecordHold(long id, string label, long start, long end)
        => Add(new Span(id, label, Queued: false, start, end));

    /// <summary>Notes that a writer was parked in the lock's queue from <paramref name="start"/> to <paramref name="end"/>, whether it got the lock or timed out.</summary>
    internal static void RecordQueued(string? member, string? file, long start, long end)
    {
        if (Stopwatch.GetElapsedTime(start, end) < MinQueuedSpan) return;
        Add(new Span(0, StoreLockHolders.Label(member, file) + QueuedMark, Queued: true, start, end));
    }

    private static void Add(Span span)
        => Volatile.Write(ref s_ring[(int)(Interlocked.Increment(ref s_next) & (RingSize - 1))], span);

    /// <summary>
    /// Splits the wait that ran from <paramref name="waitStart"/> to <paramref name="waitEnd"/> (stopwatch timestamps) among the
    /// holds and queued writers that overlapped it. Each instant of the wait goes to one span, the hold before the queued
    /// writer, then the earliest start, so the figures add up to no more than the wait. Empty when the wait was within
    /// <see cref="AttributionFloor"/> or nothing overlapped it.
    /// </summary>
    internal static Dictionary<string, long> Attribute(long waitStart, long waitEnd)
    {
        var result = new Dictionary<string, long>();
        if (Stopwatch.GetElapsedTime(waitStart, waitEnd) <= AttributionFloor) return result;

        var spans = new List<Span>();
        /* The open holds first, then the ring: a hold is written to the ring before the registry drops it, so one that ends between
           the two scans shows up in the ring, and one seen in both is counted once by its id. */
        var seen = new HashSet<long>();
        foreach (var (id, label, start) in StoreLockHolders.OpenReaderBlockingHolds())
        {
            seen.Add(id);
            spans.Add(new Span(id, label, Queued: false, start, waitEnd));
        }

        for (var i = 0; i < RingSize; i++)
        {
            var s = Volatile.Read(ref s_ring[i]);
            if (s is null || s.End <= waitStart || s.Start >= waitEnd) continue;
            if (!s.Queued && !seen.Add(s.Id)) continue;
            spans.Add(s);
        }

        if (spans.Count == 0) return result;

        var edges = new SortedSet<long> { waitStart, waitEnd };
        foreach (var s in spans)
        {
            edges.Add(Math.Clamp(s.Start, waitStart, waitEnd));
            edges.Add(Math.Clamp(s.End, waitStart, waitEnd));
        }

        long? previous = null;
        foreach (var edge in edges)
        {
            if (previous is { } from && edge > from)
            {
                Span? owner = null;
                foreach (var s in spans)
                {
                    if (s.Start > from || s.End < edge) continue;
                    if (owner is null || (owner.Queued && !s.Queued) || (owner.Queued == s.Queued && s.Start < owner.Start)) owner = s;
                }

                if (owner is not null) result[owner.Label] = result.GetValueOrDefault(owner.Label) + (edge - from);
            }

            previous = edge;
        }

        return result;
    }
}
