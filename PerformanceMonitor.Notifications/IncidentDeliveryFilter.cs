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
/// #3313: narrows an alert to the incidents a channel should render, given the <see cref="IncidentCooldown"/>
/// decision. Without it one fresh fingerprint re-delivers every stale one (#1154).
/// <para>Delivery filters, persistence does not: returns a copy, so the <c>config_alert_log</c> row (read by MCP,
/// triage, Viewer and <c>AlertMuteContext.PopulateFromDetailText</c>) keeps every incident. Same split as
/// #3317.</para>
/// <para>Per-event mode (#1141) is unchanged, and its "+N more" overflow message is filtered here (#3330).</para>
/// </summary>
public static class IncidentDeliveryFilter
{
    /// <summary>
    /// Heading of the one-line footer standing in for the omitted incidents. A footer rather than silence: an operator reading a
    /// one-incident card needs to know the server still has others open.
    /// </summary>
    public const string OtherIncidentsHeading = "Other Incidents";

    /// <summary>Label of the footer's single fact. A fact name is a consumer API (see
    /// <see cref="AlertIncidentRenderer"/>), so it is declared here rather than spelled inline.</summary>
    public const string OtherIncidentsLabel = "Still Open";

    /// <summary>
    /// The delivery-scoped view of an alert.
    /// </summary>
    /// <param name="Context">
    /// What builders render: the input instance when nothing is filtered and no #3430 roster is owed, else a copy with the
    /// footer and roster.
    /// </param>
    /// <param name="Prose">
    /// Flat prose, resolved by <see cref="AlertDetailText.ProseForDelivery"/> against the unfiltered context.
    /// </param>
    /// <param name="SuppressedIncidentCount">
    /// Incidents held back. Zero when <see cref="Context"/> is the input.
    /// </param>
    /// <param name="CurrentValue">
    /// #10433: current-value text shown in place of the full count when incidents are held back, else null. Display only.
    /// </param>
    public readonly record struct Render(AlertContext? Context, string? Prose, int SuppressedIncidentCount, string? CurrentValue = null);

    /// <summary>
    /// Filters <paramref name="context"/> to <paramref name="deliverableDedupKeys"/> and resolves the prose to deliver.
    /// <para>A <c>null</c> key list means the metric-level fallback (CPU, memory, tempdb, failed job and the like): the
    /// input is returned unchanged.</para>
    /// <para>Prose is resolved against the UNFILTERED context: <c>detailText</c> is <see cref="AlertDetailText.Flatten"/>
    /// of it, and comparing with the filtered copy would print the stale incidents again. The builders' re-run is a no-op
    /// unless the unfiltered path applies, which errs toward a repeat over losing a remedy (#3296).</para>
    /// </summary>
    /// <param name="aggregateRoster">
    /// #3430's roster item (<see cref="RepeatDeliveryBudget.Decision.Roster"/>) or null. Appended here, not by callers, so
    /// it never reaches the <c>config_alert_log</c> row. Goes last, on every path with a context.
    /// </param>
    /// <param name="ownRoster">The item for the card's own server (<see cref="RepeatDeliveryBudget.Decision.OwnRoster"/>) or null, placed
    /// before the other servers.</param>
    public static Render ForDelivery(
        AlertContext? context,
        string? detailText,
        IReadOnlyList<string>? deliverableDedupKeys,
        AlertDetailItem? aggregateRoster = null,
        AlertDetailItem? ownRoster = null)
    {
        var prose = AlertDetailText.ProseForDelivery(detailText, context);

        if (context is null || deliverableDedupKeys is null || context.Incidents is not { Count: > 0 } incidents)
        {
            return new Render(WithRoster(context, aggregateRoster, ownRoster), prose, 0);
        }

        var deliverable = new HashSet<string>(deliverableDedupKeys, StringComparer.Ordinal);

        var kept = new List<AlertIncident>(incidents.Count);
        var suppressedKeys = new HashSet<string>(StringComparer.Ordinal);
        var suppressedKeyOrder = new List<string>();
        foreach (var incident in incidents)
        {
            /* A blank DedupKey produces no cooldown key at all (IncidentCooldown.BuildKeys excludes it), so
               it can never have been throttled and must never be filtered out on a key it does not have. */
            if (string.IsNullOrEmpty(incident.DedupKey) || deliverable.Contains(incident.DedupKey))
            {
                kept.Add(incident);
                continue;
            }

            if (suppressedKeys.Add(incident.DedupKey))
            {
                suppressedKeyOrder.Add(incident.DedupKey);
            }
        }

        /* Nothing to hold back, or nothing left to show. The second case cannot arise from a ShouldSend
           decision (it says at least one key was fresh), so it means the caller paired a context with
           another evaluation's key set; rendering the whole alert is the direction that over-reports rather
           than delivering an empty card. */
        if (suppressedKeys.Count == 0 || kept.Count == 0)
        {
            return new Render(WithRoster(context, aggregateRoster, ownRoster), prose, 0);
        }

        var suppressedCount = incidents.Count - kept.Count;
        /* #10433: the footer's number counts the distinct held-back keys, the same set it lists, so two held-back
           incidents that share one key read "1 other incident ... : <key>". suppressedCount stays what the Render
           reports: incidents held back, for callers that log it. */

        /* #3330: the attachment for the incidents this card KEEPS, resolved through the same rule
           PerEventNotification.NewContext uses. The alert-level AttachmentXml is the first graph in the
           window, which once this filter narrows the card may belong to an incident the card no longer
           mentions — the mismatch #3324 made reachable in Summary mode. Null when none of the kept
           incidents carries one, which is a real outcome on the blocking arm (a chain seen only by the DMV
           fallback has no report) and not a reason to fall back to a stale one. */
        var attachment = AlertIncidentAttachment.ForIncidents(kept);

        var rendered = new AlertContext
        {
            /* Severity is carried for the same reason PerEventNotification.NewContext carries it: it drives
               every channel's accent and describes the alert, not one incident. */
            SeverityOverride = context.SeverityOverride,
            AttachmentXml = attachment?.Xml,
            AttachmentFileName = attachment?.FileName,
            AgReplicaIdentity = context.AgReplicaIdentity,
            External = context.External,
            ValueUnit = context.ValueUnit,
            WaitType = context.WaitType,
            CollectorName = context.CollectorName,
            CollectorAddedMsPerRun = context.CollectorAddedMsPerRun,
            NewestSample = context.NewestSample,
            /* #5641: a tier escalation's cooldown bypass is about the firing, not one incident, so the filtered copy
               keeps it. The email and webhook sends read the flag off the context they are handed, which is this
               copy when a delivery filter ran; dropping it here made a filtered escalation wait out the cooldown. */
            EscalationBypassesCooldown = context.EscalationBypassesCooldown,
            Incidents = kept
        };

        /* An incident's detail item is identified by the Dedup Key fact AlertIncidentRenderer.BuildItem
           always emits — the sole producer of that fact name in the tree, and the name itself comes from
           there rather than a copy of the string. Every other item (advice prose, remediation T-SQL, a
           deadlock victim the fingerprint could not parse, a builder's own data section) carries no such
           fact and is kept: those describe the whole alert, not one fingerprint.
           #10433: the exception is an item a builder marked as one fingerprint's own data (OwnerDedupKey: a
           Long-Running Query session block, a blocking chain). It leaves with its incident, so the card does not
           repeat the block of a query the reader was already told about. */
        foreach (var item in context.Details)
        {
            if (!NamesAnyOf(item, suppressedKeys) &&
                !(item.OwnerDedupKey is { Length: > 0 } owner && suppressedKeys.Contains(owner)))
            {
                rendered.Details.Add(item);
            }
        }

        rendered.Details.Add(new AlertDetailItem
        {
            Heading = OtherIncidentsHeading,
            Fields = new List<(string Label, string Value)>
            {
                (OtherIncidentsLabel,
                 string.Format(
                     CultureInfo.InvariantCulture,
                     "{0} other {1} still open (already reported): {2}",
                     suppressedKeyOrder.Count,
                     suppressedKeyOrder.Count == 1 ? "incident" : "incidents",
                     NameKeys(suppressedKeyOrder)))
            }
        });

        AddRosters(rendered, aggregateRoster, ownRoster);

        if (prose is not null &&
            string.Equals(
                AlertDetailText.StripSampleAge(prose),
                AlertDetailText.StripSampleAge(AlertDetailText.Flatten(rendered) ?? string.Empty),
                StringComparison.Ordinal))
        {
            return new Render(WithRoster(context, aggregateRoster, ownRoster), prose, 0);
        }

        /* #10433: a builder that counts per-fingerprint items in its headline says how that headline reads for the
           items this card keeps. Called only here, where something WAS held back. */
        var currentValue = context.CurrentValueForDelivery?.Invoke(rendered.Details);

        return new Render(rendered, prose, suppressedCount, currentValue);
    }

    /// <summary>How many held-back keys the footer names before it says "and N more" (#10433). The footer is a
    /// pointer to cards the reader already has, so five keys are enough to find them.</summary>
    public const int FooterKeyCap = 5;

    private static string NameKeys(List<string> keys)
    {
        if (keys.Count <= FooterKeyCap)
        {
            return string.Join(", ", keys);
        }

        return string.Join(", ", keys.GetRange(0, FooterKeyCap)) +
               string.Format(CultureInfo.InvariantCulture, " and {0} more", keys.Count - FooterKeyCap);
    }

    /// <summary>
    /// <paramref name="context"/> with the roster items appended as a copy, or the input when there is none.
    /// <para>A null context becomes roster-only (metric-level fan-out has no context). Members are enumerated because
    /// <see cref="AlertContext"/> has no copy ctor, and <see cref="AlertContext.AgReplicaIdentity"/> must ride along or
    /// the PagerDuty key re-keys per server. <c>Lite.Tests</c>' member-count pin catches a new member.</para>
    /// </summary>
    private static AlertContext? WithRoster(AlertContext? context, AlertDetailItem? roster, AlertDetailItem? ownRoster)
    {
        if (roster is null && ownRoster is null)
        {
            return context;
        }

        var copy = new AlertContext
        {
            SeverityOverride = context?.SeverityOverride,
            AttachmentXml = context?.AttachmentXml,
            AttachmentFileName = context?.AttachmentFileName,
            AgReplicaIdentity = context?.AgReplicaIdentity,
            External = context?.External,
            ValueUnit = context?.ValueUnit,
            WaitType = context?.WaitType,
            CollectorName = context?.CollectorName,
            CollectorAddedMsPerRun = context?.CollectorAddedMsPerRun,
            NewestSample = context?.NewestSample,
            /* #5641: the same cooldown bypass the filtered copy keeps (see ForDelivery's render copy). */
            EscalationBypassesCooldown = context?.EscalationBypassesCooldown ?? false,
            Incidents = context?.Incidents
        };

        if (context is not null)
        {
            copy.Details.AddRange(context.Details);
        }

        AddRosters(copy, roster, ownRoster);
        return copy;
    }

    private static void AddRosters(AlertContext target, AlertDetailItem? roster, AlertDetailItem? ownRoster)
    {
        if (ownRoster is not null)
        {
            target.Details.Add(ownRoster);
        }

        if (roster is not null)
        {
            target.Details.Add(roster);
        }
    }

    private static bool NamesAnyOf(AlertDetailItem item, HashSet<string> dedupKeys)
    {
        foreach (var (label, value) in item.Fields)
        {
            if (string.Equals(label, AlertIncidentRenderer.DedupKeyFactName, StringComparison.Ordinal) &&
                dedupKeys.Contains(value))
            {
                return true;
            }
        }

        return false;
    }
}
