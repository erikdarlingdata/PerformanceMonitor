/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>What one connection observation should announce, if anything.</summary>
public enum ConnectionAlertDecision
{
    /// <summary>Nothing to announce: steady online, a silent baseline, or a standing outage inside the
    /// re-fire window (or with re-fire off).</summary>
    None,

    /// <summary>online → offline: the classic edge.</summary>
    Lost,

    /// <summary>offline → online.</summary>
    Restored,

    /// <summary>The FIRST-ever observation of this server found it already down (#1659, opt-in). Without
    /// this, an app that starts mid-outage never announces the outage at all — there was no edge to see.</summary>
    AlreadyDownAtFirstSight,

    /// <summary>A standing outage re-announcement (#1659, opt-in): the server is still down and the re-fire
    /// interval has elapsed since the last down alert. Callers should deliver this under the SAME metric
    /// name as <see cref="Lost"/> — downstream automation (the reporting user's webhook-driven auto-heal
    /// loop) matches on the metric name, and a re-fire exists precisely to re-trigger it.</summary>
    StillDown,
}

/// <summary>
/// The one definition of when a connection alert fires, shared by Lite and Darling (#1659).
/// <para>Plain edge detection misses a server already down at startup and never re-fires for a standing outage, so both are
/// opt-ins, edge-only by default. They interlock after a mid-outage restart: the first observation re-baselines silently and
/// the next offline poll, with no recorded down alert, makes re-fire due at once. So re-fire alone eventually re-announces.</para>
/// </summary>
public static class ConnectionAlertPolicy
{
    /// <param name="previousOnline">The last observed state, or null when never observed.</param>
    /// <param name="online">The state this poll observed.</param>
    /// <param name="alertWhenAlreadyDownAtFirstSight">Opt-in: announce a server down at first observation.</param>
    /// <param name="refireInterval">Opt-in: re-announce a standing outage each time this passes. Null or non-positive is off.</param>
    /// <param name="lastDownAlertUtc">When the last down alert fired. Callers stamp it on every Lost, AlreadyDownAtFirstSight and
    /// StillDown delivered and clear it on Restored. Null while down means never announced, which re-fire treats as due.</param>
    /// <param name="nowUtc">The caller's clock, injected for tests.</param>
    /// <param name="retryDueUtc">#4795: when a down alert that reached no channel is due again, else null. Callers record it from
    /// the delivery report (<c>FailedSendRetryTracker</c>), clear it on <see cref="ConnectionAlertDecision.Restored"/>, and pass
    /// null while a fire-and-forget send is running, or the retry repeats every call. Past due, a standing outage is
    /// <see cref="ConnectionAlertDecision.StillDown"/> whatever the re-fire setting, since with re-fire off nothing else resends
    /// it.</param>
    public static ConnectionAlertDecision Decide(
        bool? previousOnline,
        bool online,
        bool alertWhenAlreadyDownAtFirstSight,
        TimeSpan? refireInterval,
        DateTime? lastDownAlertUtc,
        DateTime nowUtc,
        DateTime? retryDueUtc = null)
    {
        if (previousOnline is null)
        {
            return !online && alertWhenAlreadyDownAtFirstSight
                ? ConnectionAlertDecision.AlreadyDownAtFirstSight
                : ConnectionAlertDecision.None;
        }

        if (previousOnline == true && !online)
        {
            return ConnectionAlertDecision.Lost;
        }

        if (previousOnline == false && online)
        {
            return ConnectionAlertDecision.Restored;
        }

        /* #2426: the window predicate is AlertRefireWindow's, not a fourth line of this method — the
           AG re-fire needs the identical "non-positive is off, no stamp is due now" rules, and a second
           hand-written copy of them is how the two would eventually disagree. */
        if (previousOnline == false && !online
            && (AlertRefireWindow.IsDue(refireInterval, lastDownAlertUtc, nowUtc)
                || (retryDueUtc is DateTime due && nowUtc >= due)))
        {
            return ConnectionAlertDecision.StillDown;
        }

        return ConnectionAlertDecision.None;
    }
}
