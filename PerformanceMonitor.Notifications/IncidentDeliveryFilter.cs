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
/// #3313: narrows an alert to the incidents a channel should render, given the per-fingerprint <see cref="IncidentCooldown"/>
/// decision that let it post at all.
/// <para>
/// <see cref="IncidentCooldown"/> posts when any fingerprint is outside its own window (#1154), but the builders rendered every
/// entry in <see cref="AlertContext.Incidents"/>, so one new fingerprint dragged every co-resident stale fingerprint back into
/// the card (a deadlock re-delivered minutes later as "2 of 2" with <c>Total Occurrences: 1</c>). Raising the cooldown cannot fix
/// that: the repeat is a passenger on another fingerprint's card.
/// </para>
/// <para>
/// Delivery filters, persistence does not: this returns a copy and never mutates its input, so the <c>config_alert_log</c> row
/// written afterwards (<c>detail_text</c> and the context JSON the MCP reader, triage page, Viewer detail pane and
/// <c>AlertMuteContext.PopulateFromDetailText</c> read) still carries every incident. The same split as #3317 for analysis prose
/// (<c>EmailAlertService</c>'s <c>deliverProse</c>).
/// </para>
/// <para>
/// Per-event mode (#1141) is unchanged: <c>PerEventNotification.Split</c> emits one message per incident, each with a
/// single-incident context and its own send, so an in-window fingerprint fails its own
/// <see cref="IncidentCooldown.Decision.ShouldSend"/>. Its trailing "+N more" overflow message carries several fingerprints and is
/// filtered here like any other batch. The per-event attachment defect (#3330) was fixed where the splitter builds each message.
/// </para>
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
    /// What the channel builders render: the input instance when nothing is filtered and no #3430 roster is owed, otherwise a copy
    /// carrying the deliverable incidents, their detail items, every non-incident item, the footer and the roster.
    /// </param>
    /// <param name="Prose">
    /// The alert's flat prose detail, resolved through <see cref="AlertDetailText.ProseForDelivery"/> against the unfiltered context
    /// (see <see cref="ForDelivery"/>).
    /// </param>
    /// <param name="SuppressedIncidentCount">
    /// How many incidents were held back. Zero whenever <see cref="Context"/> is the input instance.
    /// </param>
    /// <param name="CurrentValue">
    /// #10433: the current-value text a card that holds incidents back shows in place of the full count the engine wrote, or null
    /// when the caller's own value stands. A display override: the alert-history row and the numeric value never read it.
    /// </param>
    public readonly record struct Render(AlertContext? Context, string? Prose, int SuppressedIncidentCount, string? CurrentValue = null);

    /// <summary>
    /// Filters <paramref name="context"/> down to the incidents named by <paramref name="deliverableDedupKeys"/> and resolves the
    /// prose to deliver alongside them.
    /// <para>
    /// <paramref name="deliverableDedupKeys"/> is <see cref="IncidentCooldown.Decision.DeliverableDedupKeys"/>. <c>null</c> means the
    /// alert carried no fingerprint and was evaluated on the metric-level fallback key (CPU, memory, poison wait, runnable queue,
    /// tempdb, failed job, and the #2109 AG database alerts), so there is nothing to filter and the input is returned unchanged.
    /// </para>
    /// <para>
    /// The prose is resolved against the unfiltered context. An engine alert's <c>detailText</c> is
    /// <see cref="AlertDetailText.Flatten"/> of its own context, which is how <see cref="AlertDetailText.ProseForDelivery"/>
    /// recognises a restatement. Comparing against the filtered copy would find them unequal and print the whole flattened alert as
    /// prose, resurrecting the stale incidents just removed.
    /// </para>
    /// <para>
    /// Five channel builders re-run <see cref="AlertDetailText.ProseForDelivery"/> on the prose and context they are handed. That is a
    /// no-op unless the prose equals the filtered copy's flatten, a shape that takes the unfiltered path below. Failing that way
    /// costs a repeated incident, failing the other way would discard an operator's only copy of a remedy (#3296).
    /// </para>
    /// </summary>
    /// <param name="aggregateRoster">
    /// #3430's roster item (<see cref="RepeatDeliveryBudget.Decision.Roster"/>) naming the already-reported incidents on other servers
    /// this post carries, or null when none is owed. Appended here because this is the one function that produces a delivery-scoped
    /// copy: a caller appending to its own instance would put the roster into the <c>config_alert_log</c> row.
    /// <para>Appended last, after the "Other Incidents" footer, and on every return path that produces a context, including the
    /// unfiltered ones: an alert with no stale co-resident incident can still have folded ones fleet-wide.</para>
    /// </param>
    public static Render ForDelivery(
        AlertContext? context,
        string? detailText,
        IReadOnlyList<string>? deliverableDedupKeys,
        AlertDetailItem? aggregateRoster = null)
    {
        var prose = AlertDetailText.ProseForDelivery(detailText, context);

        if (context is null || deliverableDedupKeys is null || context.Incidents is not { Count: > 0 } incidents)
        {
            return new Render(WithRoster(context, aggregateRoster), prose, 0);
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
            return new Render(WithRoster(context, aggregateRoster), prose, 0);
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

        if (aggregateRoster is not null)
        {
            rendered.Details.Add(aggregateRoster);
        }

        if (prose is not null &&
            string.Equals(
                AlertDetailText.StripSampleAge(prose),
                AlertDetailText.StripSampleAge(AlertDetailText.Flatten(rendered) ?? string.Empty),
                StringComparison.Ordinal))
        {
            return new Render(WithRoster(context, aggregateRoster), prose, 0);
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
    /// Returns <paramref name="context"/> with <paramref name="roster"/> appended, as a copy, or the input instance when there is no
    /// roster.
    /// <para>A null context with a roster becomes a context carrying only the roster: the metric-level fan-out (one CPU threshold
    /// breached on fifteen servers, or a self-alert) builds no context, and there the roster is the only thing naming the others.
    /// The five members are enumerated because <see cref="AlertContext"/> has no copy ctor, as in the filtered copy above.
    /// <see cref="AlertContext.AgReplicaIdentity"/> rides along so the PagerDuty key derived from this copy stays per replica
    /// (WebhookAlertService derives it from <c>render.Context</c>), otherwise a paired alert re-keys per server and the resolve
    /// misses its incident. <c>Lite.Tests</c>' member-count pin on this type catches a sixth member.</para>
    /// </summary>
    private static AlertContext? WithRoster(AlertContext? context, AlertDetailItem? roster)
    {
        if (roster is null)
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
            NewestSample = context?.NewestSample,
            /* #5641: the same cooldown bypass the filtered copy keeps (see ForDelivery's render copy). */
            EscalationBypassesCooldown = context?.EscalationBypassesCooldown ?? false,
            Incidents = context?.Incidents
        };

        if (context is not null)
        {
            copy.Details.AddRange(context.Details);
        }

        copy.Details.Add(roster);
        return copy;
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
