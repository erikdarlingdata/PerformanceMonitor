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
/// The single definition of when a connection alert fires, shared by Lite's tray/alert loop and Darling's self-alert
/// state machine (#1659), so the two cannot drift (the <see cref="SqlErrorClassification"/> discipline).
///
/// <para>Plain edge detection fires ONCE per transition and is silent on the first-ever observation. Two OPT-IN
/// extensions cover an app that starts while a server is already down, and a standing outage that needs re-triggering.
/// The default is edge-only.</para>
///
/// <para>The opt-ins interlock after a mid-outage restart: even with the startup announcement OFF, the first observation
/// re-baselines silently, and the NEXT poll is offline to offline with no recorded down alert, which the re-fire path
/// treats as due immediately. Re-fire alone therefore re-announces an outage the restart forgot, and the startup opt-in
/// only controls whether that happens on first sight.</para>
/// </summary>
public static class ConnectionAlertPolicy
{
    /// <param name="previousOnline">The last observed state, or null when this server has never been observed.</param>
    /// <param name="online">The state this poll observed.</param>
    /// <param name="alertWhenAlreadyDownAtFirstSight">Opt-in: announce a server that is down on its first-ever
    /// observation instead of treating it as a silent baseline.</param>
    /// <param name="refireInterval">Opt-in: re-announce a standing outage each time this much time has passed since the
    /// last down alert. Null or non-positive is off (edge-only).</param>
    /// <param name="lastDownAlertUtc">When the last down alert for this server fired, if one has. Callers stamp it on every
    /// Lost / AlreadyDownAtFirstSight / StillDown they deliver and clear it on Restored. Null while the server is down
    /// means the outage was never announced (a restart lost the state), and re-fire treats that as due now.</param>
    /// <param name="nowUtc">The caller's clock, injected so the decision pins under test.</param>
    /// <param name="retryDueUtc">#4795: when a down alert that reached no channel is due again, or null when none is
    /// pending. Callers record it from the delivery report (<c>FailedSendRetryTracker</c>) and clear it on
    /// <see cref="ConnectionAlertDecision.Restored"/>. A standing outage at or past this time is
    /// <see cref="ConnectionAlertDecision.StillDown"/> WHATEVER the re-fire setting says, because with re-fire off (the
    /// shipped default) nothing else brings an undelivered "Server Unreachable" back. Null or a future time leaves every
    /// other rule alone, so a delivered alert is never repeated. A caller that hands its send off without waiting passes
    /// null while the send runs, otherwise a past due time would retry on every call.</param>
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
