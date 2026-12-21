/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #4234: TTL cache for the Wait Stats and Perfmon pickers' DISTINCT name lists, keyed by (server, window length).
/// Length rather than bounds, because a sliding preset moves both bounds every tick. A hit also needs the cached
/// window's end within <see cref="Ttl"/> of the requested end in either direction, so a custom range of the same
/// length does not get another window's list. Clock parameters are injectable, as in
/// <see cref="PerformanceMonitor.Darling.Storage.QueryStoreProbeCache"/>.
/// </summary>
internal sealed class ViewerNameListCache
{
    /// <summary>How long a fetched list is trusted before the next call re-runs the DISTINCT (the #4234 ruling's
    /// number).</summary>
    public static readonly TimeSpan Ttl = TimeSpan.FromMinutes(15);

    private readonly record struct Key(int ServerId, int WindowLengthMinutes);
    private readonly record struct Entry(List<string> Names, DateTime WindowEndUtc, DateTime FetchedAtUtc);

    private readonly ConcurrentDictionary<Key, Entry> _entries = new();

    /// <summary>True (with <paramref name="names"/> populated) when a list for this server and window length was
    /// fetched within <see cref="Ttl"/> of <paramref name="nowUtc"/> AND that fetch's window end sits within
    /// <see cref="Ttl"/> of <paramref name="endUtc"/> — two independent freshness checks, because a same-length
    /// window from a different point in time is a different window, not a refresh of this one.</summary>
    public bool TryGet(int serverId, TimeSpan windowLength, DateTime endUtc, DateTime nowUtc, out List<string> names)
    {
        if (_entries.TryGetValue(KeyFor(serverId, windowLength), out var entry)
            && nowUtc - entry.FetchedAtUtc < Ttl
            && (endUtc - entry.WindowEndUtc).Duration() < Ttl)
        {
            names = entry.Names;
            return true;
        }

        names = new List<string>();
        return false;
    }

    /// <summary>Records a freshly fetched list for the window ending <paramref name="endUtc"/>, stamped
    /// <paramref name="nowUtc"/>.</summary>
    public void Set(int serverId, TimeSpan windowLength, DateTime endUtc, List<string> names, DateTime nowUtc) =>
        _entries[KeyFor(serverId, windowLength)] = new Entry(names, endUtc, nowUtc);

    /// <summary>Rounded to the whole minute: a preset window's length is already a whole number of hours and a
    /// custom range is quarter-hour granular, so rounding only absorbs floating-point noise in the subtraction,
    /// never two genuinely different windows into one key.</summary>
    private static Key KeyFor(int serverId, TimeSpan windowLength) =>
        new(serverId, (int)Math.Round(windowLength.TotalMinutes));
}
