// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;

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

    /// <summary>One message of a Per-event split, its detail text, and what the rules say about it.</summary>
    public sealed record JudgedMessage(PerEventNotification.Message Message, string? DetailText, MuteJudgment Judgment);

    /// <summary>
    /// Splits an alert for Per-event mode and judges each message on the events of its own incidents (#14641). When the rules
    /// silence every message but not an event that no message shows, a message of its own names that event.
    /// </summary>
    /// <param name="onCheckFailed">Told of a check that threw. That check silences nothing.</param>
    public static List<JudgedMessage> JudgeSplit(
        AlertContext source, string? alertText, int maxPerCycle, string serverName, string serverKey, string metricName,
        Func<AlertMuteContext, bool> isAlertMuted, Func<AlertMuteContext, string?>? digestWindowReason, Action<Exception> onCheckFailed)
    {
        var judged = PerEventNotification.Split(source, maxPerCycle).ConvertAll(message =>
        {
            var text = PerEventNotification.DetailText(source, alertText, message);
            return new JudgedMessage(message, text, JudgeSafely(() => ContextForMessage(message.Context.Incidents, text)));
        });

        if (judged.Count > 0 && judged.TrueForAll(m => m.Judgment.Silenced)
            && source.MuteEventsOutsideIncidents?.Where(e => !JudgeSafely(() => ContextForEvents(null, new[] { e })).Silenced).ToList()
                is { Count: > 0 } uncovered)
        {
            var message = PerEventNotification.ForUnshownEvents(source, uncovered);
            judged.Add(new JudgedMessage(message, AlertDetailText.Flatten(message.Context), default));
        }

        return judged;

        MuteJudgment JudgeSafely(Func<AlertMuteContext> context)
        {
            try
            {
                return Judge(isAlertMuted, digestWindowReason, context());
            }
            catch (Exception ex)
            {
                onCheckFailed(ex);
                return default;
            }
        }

        AlertMuteContext ContextForText(string? text) => ContextFor(serverName, serverKey, metricName, text, source.External?.Source);

        AlertMuteContext ContextForEvents(string? text, IReadOnlyList<AlertMuteEvent> events)
        {
            var context = ContextForText(text);
            context.Events = events;
            return context;
        }

        AlertMuteContext ContextForMessage(List<AlertIncident>? incidents, string? text) =>
            incidents is null or [{ MuteEvents: not { Count: > 0 } }]
                ? ContextForText(text)
                : ContextForEvents(text, incidents.SelectMany(EventsOf).ToList());

        /* An incident that no one can describe is one event without values, so a rule that names a dimension never covers it. */
        IReadOnlyList<AlertMuteEvent> EventsOf(AlertIncident incident)
        {
            if (incident.MuteEvents is { Count: > 0 } own)
            {
                return own;
            }

            var item = AlertIncidentRenderer.BuildItem(incident, "Incident", includeDetailFields: true);
            var text = AlertDetailText.Flatten(new AlertContext { Details = new List<AlertDetailItem> { item } });
            return ContextForText(text).Events ?? new[] { new AlertMuteEvent() };
        }
    }
}
