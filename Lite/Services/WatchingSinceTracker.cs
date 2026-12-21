/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// When Lite's current connection to each server began collecting (#5642), handed to the shared alert engine as
/// <c>AlertServerSnapshot.WatchingSinceUtc</c>. The CPU persistence gate takes samples only at or after it, so a spike that
/// ended before Lite started watching does not alert.
///
/// <para>An app restart and a reconnect (an offline observation forgets the server) set a new value. An online observation
/// of a server already online changes nothing, so the connection tick and the alert sweep can both call
/// <see cref="Observe"/> every time.</para>
/// </summary>
public sealed class WatchingSinceTracker
{
    private readonly ConcurrentDictionary<string, DateTime> _since = new(StringComparer.Ordinal);

    /// <param name="appStartUtc">When this app began watching (a test seam); production leaves it null (UtcNow).</param>
    public WatchingSinceTracker(DateTime? appStartUtc = null)
    {
        AppStartUtc = appStartUtc ?? DateTime.UtcNow;
    }

    /// <summary>When this tracker, and so this app run, began watching. Nothing Lite collected before it was
    /// watched, so it is the floor for a server with no connection value of its own.</summary>
    public DateTime AppStartUtc { get; }

    /// <summary>Records one connection reading for <paramref name="serverId"/> at <paramref name="nowUtc"/>.</summary>
    public void Observe(string serverId, bool isOnline, DateTime nowUtc)
    {
        if (isOnline)
        {
            _since.TryAdd(serverId, nowUtc);
        }
        else
        {
            _since.TryRemove(serverId, out _);
        }
    }

    /// <summary>The instant the current connection began collecting, or null while the server is not online.</summary>
    public DateTime? Get(string serverId) => _since.TryGetValue(serverId, out var since) ? since : null;

    /// <summary>The value to hand the engine: the current connection's, else the app start. Never null, because
    /// the shared engine reads a null as "unknown" and collapses to the newest sample, which would cost the sweep
    /// its batch gate for a server that is merely offline or not yet observed.</summary>
    public DateTime GetOrAppStart(string serverId) => Get(serverId) ?? AppStartUtc;

    /// <summary>Drops a removed server so a later add of the same id starts from nothing.</summary>
    public void Forget(string serverId) => _since.TryRemove(serverId, out _);
}
