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

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #4234: TTL memoization for the Wait Stats and Perfmon pickers' name-list reads
/// (<see cref="LocalDataService.GetDistinctWaitTypesForPickerAsync"/>,
/// <see cref="LocalDataService.GetDistinctPerfmonCountersForPickerAsync"/>), each a full-window <c>DISTINCT</c>. MCP
/// calls the underlying reads directly, uncached. The list is cached per (server, window length) for <see cref="Ttl"/>.
/// Window length, not bounds, because a sliding preset's bounds move every tick and would never hit. The Darling twin is
/// <c>ViewerNameListCache</c> (#4234).
///
/// <para>A hit also needs the cached window's end within <see cref="Ttl"/> of the requested end, in both directions
/// (<c>Duration()</c>), because a length-keyed slot would otherwise answer a custom range from last month with this
/// week's list.</para>
///
/// <para>One instance per <see cref="LocalDataService"/>.</para>
/// </summary>
internal sealed class LiteNameListCache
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
