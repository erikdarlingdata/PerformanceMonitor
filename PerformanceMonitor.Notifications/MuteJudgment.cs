// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// What the mute rules say about one fire (#7083): muted, held for the daily digest, or neither. Every fire site asks through
/// <see cref="Judge"/>: a mute rule wins, then a digest rule's window, else the fire pages. A window hold stamps state as a mute
/// does (<see cref="Silenced"/>), and only the history row differs (a digest row, not a muted one).
/// </summary>
/// <param name="Muted">A mute rule matched. The host records the alert as muted.</param>
/// <param name="Hold">A digest rule's window is open and no mute rule matched. The host records a digest row and sends nothing.</param>
public readonly record struct MuteJudgment(bool Muted, AlertHold? Hold)
{
    /// <summary>The fire sends nothing, for either reason. State that a mute stamps, a window hold stamps too.</summary>
    public bool Silenced => Muted || Hold is not null;

    /// <summary>What the rules are asked about one message: its server and metric, and the Database, Wait Type, Job and Query
    /// lines of its detail text, as the viewer reads an alert row.</summary>
    public static AlertMuteContext ContextFor(
        string serverName, string serverKey, string metricName, string? detailText, string? externalSource)
    {
        var context = new AlertMuteContext
        {
            ServerName = serverName,
            ServerId = AlertHistoryServerIdentity.MuteServerId(serverKey),
            ExternalSource = externalSource,
            MetricName = metricName,
        };
        context.PopulateFromDetailText(detailText, metricName);
        return context;
    }

    /// <summary>Asks <paramref name="isAlertMuted"/> first, then <paramref name="digestWindowReason"/> (null for a host with no digest
    /// rules, such as Lite). A muted fire is never also held.</summary>
    public static MuteJudgment Judge(
        Func<AlertMuteContext, bool> isAlertMuted, Func<AlertMuteContext, string?>? digestWindowReason, AlertMuteContext context)
    {
        if (isAlertMuted(context)) return new MuteJudgment(true, null);
        var reason = digestWindowReason?.Invoke(context);
        return reason is null ? default : new MuteJudgment(false, new AlertHold(reason));
    }
}
