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
/// #6968: where to start looking for a server's newest row, so a read that wants only that row does not open every chunk between "now" and the row.
/// <para>The alert pass reads the newest <c>cpu_utilization_stats</c> and <c>tempdb_stats</c> row of every server every 30 seconds. TimescaleDB's
/// DeferredChunkAppend plans each chunk it visits at run time (about 25 buffers a chunk warm, about 200 cold), so a server whose newest row is old
/// or missing visits every chunk since, compressed ones included. Measured 1,300 buffers a read for a server five days stale and 4,400 for one with
/// no rows, at twenty-one daily chunks.</para>
/// <para>A fixed window would be wrong: the engine still evaluates an offline server from its last stored row, so that row has to come back.
/// A floor taken from the newest <c>collection_time</c> a previous read returned loses nothing, because the newest row can only be at or after it.
/// It is a value off the column, so it carries no clock frame (why <c>DarlingWorker.LatestCpuSql</c> refuses a <c>now()</c> bound) and the store
/// session's TimeZone cannot re-frame it.</para>
/// <para>A server with no row has no floor, so the first read is unbounded. When it finds nothing the floor becomes <see cref="EmptyProbeSlack"/>
/// before that moment, since every collector stamps rows with the current time. Each later empty read moves the floor forward.</para>
/// <para>When the floor row is gone (retention dropped its chunk, or a purge), a bounded read finds nothing and cannot tell that from "no newer row".
/// The caller reads again without a bound and the floor restarts from what that finds. State is in memory only, so the first read after a restart
/// is unbounded.</para>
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
    /// Records what a read found. Returns true when the caller must read again with no bound, because a read bounded by a row's own time found
    /// nothing (the row is gone).
    /// </summary>
    /// <param name="serverId">The server read.</param>
    /// <param name="sinceUsed">The bound the read carried, null for an unbounded read.</param>
    /// <param name="newestFound">The <c>collection_time</c> of the row the read returned, null when it returned none.</param>
    /// <param name="utcNow">The current UTC time, taken by the caller after the read.</param>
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
    /// The read loop the latest CPU read and the tempdb read share: bound the read by the server's floor when there is one, settle the floor from
    /// what it found, and read again without a bound when <see cref="Settle"/> says the floor row is gone. An unbounded read never repeats.
    /// </summary>
    /// <param name="serverId">The server read.</param>
    /// <param name="read">Runs ONE statement: the bounded one when <c>since</c> has a value, else the unbounded one. It captures the row into the
    /// caller's locals and returns the row's <c>collection_time</c>, or null when it found no row, in which case it must leave the locals as they were.</param>
    /// <param name="utcNow">The clock for the empty-read floor, taken after each read; <see cref="DateTime.UtcNow"/> when null.</param>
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
