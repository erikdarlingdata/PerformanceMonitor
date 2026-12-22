/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Where to start looking for a server's newest row, so the alert pass does not open every chunk back to it (#6968). TimescaleDB plans each
/// chunk
/// it visits at run time, so a stale or empty server is expensive.
/// <para>No fixed window: an offline server is still evaluated from its last row. A floor from a previous read's newest
/// <c>collection_time</c> loses
/// nothing, and it is a value off the column, so no clock frame or session TimeZone applies.</para>
/// <para>A server with no row is read unbounded, then floored <see cref="EmptyProbeSlack"/> before that moment. A floor row dropped by
/// retention or
/// a purge is read again unbounded. State is in memory only.</para>
/// </summary>
internal sealed class NewestRowFloor
{
    /// <summary>How far before an empty read the floor sits: far longer than any collector takes between stamping a row and
    /// committing it (its command deadlines are seconds), short enough to keep the bounded read to the newest chunk or two.</summary>
    internal static readonly TimeSpan EmptyProbeSlack = TimeSpan.FromHours(1);

    private readonly ConcurrentDictionary<int, (DateTime Since, bool FromRow)> _floors = new();

    /// <summary>The <c>collection_time</c> to bound the server's next read by (naive UTC, Kind Unspecified), or null to read
    /// without a bound.</summary>
    internal DateTime? SinceFor(int serverId)
        => _floors.TryGetValue(serverId, out var floor) ? floor.Since : null;

    /// <summary>
    /// Records what a read found. True when the caller must read again with no bound, because the floor row is gone.
    /// </summary>
    /// <param name="serverId">The server read.</param>
    /// <param name="sinceUsed">The bound the read carried, null for an unbounded read.</param>
    /// <param name="newestFound">The <c>collection_time</c> of the row returned, null when none.</param>
    /// <param name="utcNow">The current UTC time, taken after the read.</param>
    internal bool Settle(int serverId, DateTime? sinceUsed, DateTime? newestFound, DateTime utcNow)
    {
        if (newestFound is { } found)
        {
            _floors[serverId] = (DateTime.SpecifyKind(found, DateTimeKind.Unspecified), true);
            return false;
        }

        if (sinceUsed is not null && _floors.TryGetValue(serverId, out var floor) && floor.FromRow)
        {
            _floors.TryRemove(serverId, out _);
            return true;
        }

        _floors[serverId] = (DateTime.SpecifyKind(utcNow - EmptyProbeSlack, DateTimeKind.Unspecified), false);
        return false;
    }

    /// <summary>
    /// The shared read loop: bound by the server's floor, settle it, and read again unbounded when <see cref="Settle"/> says so.
    /// </summary>
    /// <param name="serverId">The server read.</param>
    /// <param name="read">Runs ONE statement, bounded when <c>since</c> has a value. It captures the row into the caller's locals and
    /// returns its
    /// <c>collection_time</c>. On no row it returns null and must leave the locals as they were.</param>
    /// <param name="utcNow">The empty-read floor's clock, read after each read; <see cref="DateTime.UtcNow"/> when null.</param>
    internal async Task ReadAsync(int serverId, Func<DateTime?, Task<DateTime?>> read, Func<DateTime>? utcNow = null)
    {
        var since = SinceFor(serverId);
        while (true)
        {
            var newest = await read(since);
            if (!Settle(serverId, since, newest, (utcNow ?? (() => DateTime.UtcNow))()))
            {
                return;
            }

            since = null;
        }
    }
}
