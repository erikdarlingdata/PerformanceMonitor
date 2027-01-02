/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Projects the structured <see cref="AlertContext.Incidents"/> (#1140) into <see cref="AlertDetailItem"/>s so
/// the dedup fingerprint and involved objects appear on every surface without touching any renderer, which all
/// iterate <see cref="AlertContext.Details"/>. Items are appended so the existing detail order is preserved.
/// Downstream automation keys on the "Dedup Key" fact name and incidents are its only producer, so the first
/// one is always the primary incident.
/// </summary>
public static class AlertIncidentRenderer
{
    /// <summary>
    /// The fact name carrying an incident's fingerprint. #3313's delivery filter drops a stale incident's item by
    /// matching on it, so it must not drift from the one <see cref="BuildItem"/> emits.
    /// </summary>
    public const string DedupKeyFactName = "Dedup Key";

    /// <summary>The fact name of an incident's event count, written only when it is above 1.</summary>
    public const string OccurrencesFactName = "Occurrences";

    /// <summary>
    /// Sets <paramref name="context"/>.Incidents and appends one detail item per incident. No-op when
    /// there are no incidents. Call once from each alert builder after computing the incidents.
    /// </summary>
    public static void Apply(AlertContext context, IReadOnlyList<AlertIncident>? incidents)
    {
        if (incidents is not { Count: > 0 })
            return;

        context.Incidents = new List<AlertIncident>(incidents);

        for (int n = 0; n < incidents.Count; n++)
        {
            var heading = incidents.Count == 1 ? "Incident" : $"Incident {n + 1} of {incidents.Count}";
            // Summary mode leaves the forensic DetailFields off — the builder already lists the
            // per-incident detail in its own items, so including them here would duplicate.
            context.Details.Add(BuildItem(incidents[n], heading, includeDetailFields: false));
        }
    }

    /// <summary>
    /// Builds one detail item for an incident. With <paramref name="includeDetailFields"/> the incident's
    /// <see cref="AlertIncident.DetailFields"/> come first, for #1141 per-event delivery where each card carries
    /// a single incident and has room for its full detail.
    /// </summary>
    public static AlertDetailItem BuildItem(AlertIncident incident, string heading, bool includeDetailFields)
    {
        var item = new AlertDetailItem { Heading = heading };
        if (includeDetailFields && incident.DetailFields is { Count: > 0 })
        {
            foreach (var f in incident.DetailFields)
                item.Fields.Add((f.Label, f.Value));
        }
        item.Fields.Add((DedupKeyFactName, incident.DedupKey));
        item.Fields.Add(("Involved Objects",
            incident.InvolvedObjects.Count > 0 ? string.Join(", ", incident.InvolvedObjects) : "(unresolved)"));
        if (incident.OccurrenceCount > 1)
            item.Fields.Add((OccurrencesFactName, incident.OccurrenceCount.ToString()));
        /* #2216: the monotonic total, as its OWN fact rather than a correction to "Occurrences".
           Automation keys on the fact name (see class remarks), so redefining the existing one from
           a window gauge to a total would silently change what every current consumer reads — the
           two facts answer different questions and both are emitted. Emitted whenever an
           accumulator produced one, INCLUDING when it equals the window count: a consumer polling
           for a total must not have the field vanish on the incident's first delivery. */
        if (incident.TotalOccurrences is long total)
            item.Fields.Add(("Total Occurrences", total.ToString(CultureInfo.InvariantCulture)));
        /* Through AlertTimestamp rather than an inline format so the UTC marker every alert-body stamp
           carries has one producer. Byte-identical to the format literal it replaces. */
        if (incident.IncidentStartedUtc is DateTime started)
            item.Fields.Add(("Incident Since", AlertTimestamp.Utc(started)));
        if (!string.IsNullOrEmpty(incident.WaitRange))
            item.Fields.Add(("Wait Range", incident.WaitRange));
        return item;
    }
}
