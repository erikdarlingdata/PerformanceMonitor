/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// How deadlock/blocking alerts are delivered (#1141). <see cref="Summary"/> is one batched notification per alert
/// cycle. <see cref="PerEvent"/> sends one per distinct incident so downstream automation can track one ticket per
/// incident and count recurrences via the #1140 dedup fingerprint.
/// </summary>
public enum AlertNotificationMode
{
    Summary = 0,
    PerEvent = 1
}

/// <summary>
/// #1236: resolves the effective alert delivery mode for one server. A per-server override wins, and null inherits the
/// global <see cref="AlertNotificationMode"/>. Shared so Lite and Dashboard apply the same precedence.
/// </summary>
public static class AlertDeliveryModeResolver
{
    public static AlertNotificationMode Resolve(AlertNotificationMode? perServerOverride, AlertNotificationMode global)
        => perServerOverride ?? global;
}

/// <summary>
/// Splits an <see cref="AlertContext"/> into per-incident messages for #1141 Per-event mode. When the incident count
/// exceeds the per-cycle cap, the overflow is batched into one final "+N more" message so no fingerprint is dropped.
/// Recurrence handling stays with the edge-triggered alert gating and the consumer's fingerprint dedup.
/// </summary>
public static class PerEventNotification
{
    /// <summary>
    /// #8246: whether a delivery splits into one message per incident: Per-event mode and a context that carries
    /// incidents that are more than its key (<see cref="AlertContext.IncidentOnlyKeysAlert"/>). Shared by both apps' deliverers so a family that gains incidents pages per incident in both.
    /// </summary>
    public static bool Splits(AlertNotificationMode mode, [NotNullWhen(true)] AlertContext? context) =>
        mode == AlertNotificationMode.PerEvent && context is { IncidentOnlyKeysAlert: false, Incidents.Count: > 0 };

    /// <summary>One per-event notification to send: the single-incident (or overflow) context plus the "current value"
    /// string for the caller's alert sender. <see cref="NumericValue"/> is the same value as a number, for an alert with no
    /// measurement of its own: the overflow text ("+N more incidents this cycle") is not parseable, and a store that
    /// text-parsed it recorded 0 (#1830). An alert that measures something keeps that measurement on every per-event row
    /// (#8246), because the engine reads the newest open row's value back as the level it last announced.</summary>
    public sealed record Message(AlertContext Context, string CurrentValue, bool IsOverflow, double? NumericValue = null);

    /// <summary>
    /// Produces one message per incident (capped at <paramref name="maxPerCycle"/>) plus a trailing overflow message for
    /// the rest. Returns an empty list when the source has no incidents, and the caller falls back to one Summary send.
    /// Never mutates <paramref name="source"/>.
    /// </summary>
    public static List<Message> Split(AlertContext source, int maxPerCycle)
    {
        var messages = new List<Message>();
        if (source?.Incidents is not { Count: > 0 } incidents)
            return messages;

        var cap = Math.Max(1, maxPerCycle);

        foreach (var incident in incidents.Take(cap))
        {
            var carried = new List<AlertIncident> { incident };
            var ctx = NewContext(source, carried);
            ctx.Incidents = carried;
            // includeDetailFields: true — the per-event card has room for this one incident's full
            // forensic detail (Victim SQL / Processes / queries), which Summary's batched card splits
            // across the builder's own items.
            ctx.Details.Add(AlertIncidentRenderer.BuildItem(incident, "Incident", includeDetailFields: true));
            messages.Add(new Message(ctx, DescribeIncident(incident), IsOverflow: false, NumericValue: incident.OccurrenceCount));
        }

        var overflow = incidents.Skip(cap).ToList();
        if (overflow.Count > 0)
        {
            var ctx = NewContext(source, overflow);
            ctx.Incidents = new List<AlertIncident>(overflow);
            for (int n = 0; n < overflow.Count; n++)
                ctx.Details.Add(AlertIncidentRenderer.BuildItem(overflow[n], $"Incident {n + 1} of {overflow.Count}", includeDetailFields: true));
            messages.Add(new Message(ctx, $"+{overflow.Count} more {(overflow.Count == 1 ? "incident" : "incidents")} this cycle", IsOverflow: true, NumericValue: overflow.Count));
        }

        return messages;
    }

    private const int MaxUnshownItems = 5;

    /// <summary>One message for the events of <paramref name="source"/> that no incident describes. It has no incident, so its key is
    /// the alert's own. It names where each event ran and leaves the statements out, because no statement filter has read them.</summary>
    public static Message ForUnshownEvents(AlertContext source, IReadOnlyList<AlertMuteEvent> events)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(events);

        var context = NewContext(source, Array.Empty<AlertIncident>());
        var places = events.GroupBy(e => (e.DatabaseName, e.WaitType, e.JobName)).ToList();
        /* AlertMuteContext.PopulateFromDetailText reads an item whose heading starts with "+" as an event. */
        foreach (var place in places.Take(MaxUnshownItems))
        {
            var item = new AlertDetailItem { Heading = MoreEvents(place.Count()) };
            foreach (var (label, value) in new[]
                { ("Database", place.Key.DatabaseName), ("Wait Type", place.Key.WaitType), ("Job Name", place.Key.JobName) })
            {
                if (!string.IsNullOrWhiteSpace(value))
                    item.Fields.Add((label, value));
            }

            context.Details.Add(item);
        }

        if (places.Count > MaxUnshownItems)
            context.Details.Add(new AlertDetailItem { Heading = MoreEvents(places.Skip(MaxUnshownItems).Sum(p => p.Count())) });

        return new Message(context, $"{MoreEvents(events.Count)} this cycle", IsOverflow: true, NumericValue: events.Count);

        static string MoreEvents(int count) => $"+{count} more {(count == 1 ? "event" : "events")}";
    }

    /// <summary>The detail text of one split message: its own incident. An alert with one incident and no detail items keeps its
    /// own text, which explains that incident (#14446). The text of several incidents describes none of them alone.</summary>
    public static string? DetailText(AlertContext source, string? alertText, Message message) =>
        source is { Details.Count: 0, Incidents.Count: 1 } && !string.IsNullOrWhiteSpace(alertText) ? alertText : AlertDetailText.Flatten(message.Context);

    /* A fresh context for the incidents ONE message carries: the source's severity override, the
       per-replica identity (#5368 — describes the firing, not one incident, and the PagerDuty key is
       derived from the context the sender is handed), plus the forensic attachment
       (deadlock_graph.xml / blocked_process_report.xml) belonging to those incidents so
       per-event email keeps the file #1146 put there.

       #3330: the attachment comes from the incidents, not from the source. Copying the source's put the
       FIRST graph in the window on all N messages, so an alert carrying five fingerprints sent five emails
       whose attachments described one of them — the other four documented a deadlock their own card did not
       mention. The overflow message resolves against its own batch for the same reason. */
    private static AlertContext NewContext(AlertContext source, IReadOnlyList<AlertIncident> carried)
    {
        var attachment = AlertIncidentAttachment.ForIncidents(carried);
        return new AlertContext
        {
            SeverityOverride = source.SeverityOverride,
            CollectorAddedMsPerRun = source.CollectorAddedMsPerRun,
            AttachmentXml = attachment?.Xml,
            AttachmentFileName = attachment?.FileName,
            AgReplicaIdentity = source.AgReplicaIdentity,
            External = source.External,
            ValueUnit = source.ValueUnit,
            StandingFor = source.StandingFor,
            WaitType = source.WaitType,
            CollectorName = source.CollectorName,
            FileGrowthFiles = source.FileGrowthFiles,
            /* #5642: the sample age is about the alert's read, not one incident, so every split message
               carries it. */
            NewestSample = source.NewestSample,
            /* #5641: an escalation's cooldown bypass describes the firing, so every split message carries it. */
            EscalationBypassesCooldown = source.EscalationBypassesCooldown
        };
    }

    // The alert's "current value" for a single-incident card: the occurrence count (a number, matching
    // the Summary card's count), not the involved-objects string (which already shows as its own fact).
    private static string DescribeIncident(AlertIncident incident) => incident.OccurrenceCount.ToString();
}
