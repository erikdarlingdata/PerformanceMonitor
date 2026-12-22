/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Notifications;

public partial class WebhookAlertService
{
    /// <summary>
    /// Closes the PagerDuty incident an external alert's fire opened (#5654) and does nothing else (the clear's email,
    /// Teams, Slack and generic posts are #5825's resolution send). Sends a <c>resolve</c> on the dedup key the fire's
    /// trigger used (<paramref name="firingMetric"/> on <paramref name="serverId"/>) to the routing key the route resolves
    /// for that metric, and only when PagerDuty auto-resolve is on. Returns <see cref="AlertChannelOutcome.NotAttempted"/>
    /// when it is off or PagerDuty is not routed for the metric, else <see cref="AlertChannelOutcome.Delivered"/> or
    /// <see cref="AlertChannelOutcome.Failed"/>. Never throws except for the caller's own cancellation.
    /// </summary>
    public Task<AlertChannelOutcome> TrySendPagerDutyResolveAsync(
        string firingMetric, string serverName, string serverId, string? detailText,
        AlertSeverityLevel? firedSeverity = null, CancellationToken cancellationToken = default) =>
        TrySendPagerDutyResolveAsync(firingMetric, serverName, serverId, detailText, new[] { firedSeverity }, cancellationToken);

    /// <summary>
    /// The same close for an episode that fired at more than one tier (#6928). The route is resolved at each of
    /// <paramref name="firedSeverities"/> (a null entry resolves with no tier), and a <c>resolve</c> goes to every distinct
    /// routing key that gives, so a Warning-only route's incident closes after the alert climbed to Critical. Delivered
    /// when a resolve posted and none failed, Failed when any failed.
    /// </summary>
    public async Task<AlertChannelOutcome> TrySendPagerDutyResolveAsync(
        string firingMetric, string serverName, string serverId, string? detailText,
        IReadOnlyCollection<AlertSeverityLevel?> firedSeverities, CancellationToken cancellationToken = default)
    {
        try
        {
            var delivery = _settings.SnapshotForDelivery();
            if (!delivery.PagerDutyAutoResolve)
            {
                return AlertChannelOutcome.NotAttempted;
            }

            /* #6928: routed at each severity the fire went out at, so the close lands on the key each fire's route carried, not on a
               route the severity filter would send another tier to. */
            var keys = new List<string>();
            foreach (var severity in firedSeverities.Count == 0 ? new AlertSeverityLevel?[] { null } : firedSeverities)
            {
                var route = NotificationRouter.Resolve(firingMetric, delivery.NotificationRoutes, delivery, NotificationRouter.ParseServerId(serverId), severity);
                if (route.PagerDuty.Destination is { } pagerDutyKey && !keys.Contains(pagerDutyKey, StringComparer.Ordinal))
                {
                    keys.Add(pagerDutyKey);
                }
            }

            if (keys.Count == 0)
            {
                return AlertChannelOutcome.NotAttempted;
            }

            var failed = false;
            foreach (var pagerDutyKey in keys)
            {
                var error = await TrySendPagerDutyAlertAsync(
                    delivery, autoResolve: true, pagerDutyKey, firingMetric, serverName, "resolved", "", serverId,
                    context: null, triageUrl: null, detailText, _utcNow(), displayName: null,
                    resolveIncident: true, cancellationToken: cancellationToken);
                if (error is null)
                {
                    /* As the built-in pairs do after a delivered close: the cooldown entry the fire stamped describes an
                       incident PagerDuty just closed, so the next fire of the same key must open a new one instead of being
                       throttled against it. Only a resolve that posted clears it (#5654). */
                    _cooldown.ClearMetric(serverId, firingMetric, null);
                }
                else
                {
                    failed = true;
                }
            }

            return failed ? AlertChannelOutcome.Failed : AlertChannelOutcome.Delivered;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"PagerDuty resolve error for {firingMetric}: {ex.Message}");
            return AlertChannelOutcome.Failed;
        }
    }

    /// <summary>
    /// Posts one alert resolution (#5825) to the Teams, Slack or generic destination its fire reached, in that channel's
    /// alert shape with <paramref name="title"/> (the resolution's own name, such as "CPU Resolved") as the headline. No
    /// cooldown and no route: the caller passes the destination the fire used. Null when the post succeeded, the error text
    /// when not. Never throws except for the caller's own cancellation.
    /// </summary>
    /// <param name="genericDedupKey">#6718: the <c>{{dedup_key}}</c> the fire's generic post rendered. Required for the
    /// generic channel, which renders it as given: a key derived here has no incidents to anchor on and would close a key
    /// the fire never opened. Null on the generic channel is not sent and returns an error. Ignored on Teams and Slack.</param>
    internal async Task<string?> TrySendResolutionAsync(
        string channel, string destination, AlertResolutionFacts facts, string serverId, string? genericDedupKey,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(facts);
        var delivery = _settings.SnapshotForDelivery();
        /* The card's Server fact names the server; the detail prose carries the alert, when it fired and cleared, how
           long it lasted and the last value; the card's time is the clear's. No threshold row. */
        var detailText = facts.DetailText();
        var title = facts.Title;
        var serverName = facts.ServerName;
        var triageUrl = facts.TriageUrl;
        var now = facts.ClearedAtUtc;
        /* The sends count the outcome against every health entry that names the destination (EntriesNaming), as the signing
           keys below are found by destination too. */
        return channel switch
        {
            NotificationRouter.TeamsChannel => await TrySendTeamsAlertAsync(
                delivery, destination, title, serverName, "resolved", "", context: null, triageUrl, detailText, now,
                displayName: null, cancellationToken: cancellationToken),
            NotificationRouter.SlackChannel => await TrySendSlackAlertAsync(
                delivery, destination, title, serverName, "resolved", "", context: null, triageUrl, detailText, now,
                displayName: null, cancellationToken: cancellationToken),
            /* #5998: a resolution names its destination, not its route, so its keys are found by URL. A destination that
               matches no configured generic URL while a signing key would not open may be the one whose key failed: it is
               not sent, rather than sent unsigned. */
            NotificationRouter.GenericChannel when delivery.GenericSigningKeyUnreadable && !IsConfiguredGenericUrl(delivery, destination) =>
                GenericSigningKeyUnreadableText,
            /* #6718: {{dedup_key}} is the key the fire's generic post rendered, which the caller recorded from the fire, so the
               receiver sees one key for the episode and {{status}} says resolved. {{metric}} stays the resolution's title. No key,
               no send: there is nothing here to derive the fire's key from. */
            NotificationRouter.GenericChannel when genericDedupKey is null =>
                GenericResolutionWithoutKeyText,
            NotificationRouter.GenericChannel => await TrySendGenericAlertAsync(
                delivery, destination, title, serverName, "resolved", "", serverId, context: null, triageUrl, detailText, now,
                cancellationToken: cancellationToken, signing: GenericSigningFor(delivery, routeId: null, destination),
                status: GenericStatusResolved,
                dedupKeyOverride: genericDedupKey),
            _ => $"{channel} does not carry a resolution post",
        };
    }

    /// <summary>
    /// #6003, D8: a notice (an investigation request that expired with no agent on it) to one Teams or Slack destination,
    /// rendered as an alert card. Null on success, else the error. Any other channel is refused: a notice goes to people.
    /// </summary>
    internal async Task<string?> TrySendNoticeAsync(
        string channel, string destination, string title, string serverName, string currentValue, string detailText,
        CancellationToken cancellationToken = default)
    {
        var delivery = _settings.SnapshotForDelivery();
        var now = _utcNow();
        return channel switch
        {
            NotificationRouter.TeamsChannel => await TrySendTeamsAlertAsync(
                delivery, destination, title, serverName, currentValue, "", context: null, triageUrl: null, detailText, now,
                displayName: null, cancellationToken: cancellationToken),
            NotificationRouter.SlackChannel => await TrySendSlackAlertAsync(
                delivery, destination, title, serverName, currentValue, "", context: null, triageUrl: null, detailText, now,
                displayName: null, cancellationToken: cancellationToken),
            _ => $"{channel} does not carry a notice",
        };
    }

    /// <summary>
    /// #6003: posts one investigation event to an agent route's own generic URL, signed with that route's keys (#5998),
    /// with the event's id as <c>webhook-id</c> so a receiver that saw it can drop it. <paramref name="payload"/> is sent
    /// as given, with no body template and no configured headers. A route whose key would not open is not sent to, rather
    /// than sent unsigned. Null on success, else the error.
    /// </summary>
    internal async Task<string?> TrySendInvestigationEventAsync(
        int routeId, string url, string payload, string eventId, CancellationToken cancellationToken = default)
    {
        var delivery = _settings.SnapshotForDelivery();
        var signing = GenericSigningFor(delivery, routeId, url);
        if (!signing.HasKey && delivery.GenericSigningKeyUnreadable)
        {
            return GenericSigningKeyUnreadableText;
        }

        var sendUtc = _utcNow();
        var signed = signing.HasKey
            ? new WebhookSendSigning(signing.LiveKeys(sendUtc), eventId, WebhookSigning.UnixSeconds(sendUtc))
            : null;
        try
        {
            /* #6456: an empty header set, not null. No configured headers are sent (they belong to the alert channel), but a non-null
               set is what puts the default User-Agent on a generic post, so an event carries the same sender identity as an alert. */
            return await PostPacedAsync(
                NotificationRouter.GenericChannel, url, url, payload, delivery.GenericWebhookProxyAddress, headers: new Dictionary<string, string>(), signed,
                spacing: TimeSpan.Zero, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            return ex.Message;
        }
    }

    /// <summary>
    /// Closes one PagerDuty incident an alert's fire opened (#5825): a <c>resolve</c> on <paramref name="dedupKey"/> to
    /// <paramref name="routingKey"/>. The caller checks <c>pagerduty_auto_resolve</c>. A delivered resolve clears the
    /// fire's cooldown entry, as <see cref="TrySendPagerDutyResolveAsync"/> does, so the next fire opens a new incident.
    /// Null when it posted, the error text when not. Never throws except for the caller's own cancellation.
    /// </summary>
    internal async Task<string?> TrySendPagerDutyResolveAsync(
        string routingKey, string dedupKey, string firingMetric, string serverName, string serverId, string? detailText,
        CancellationToken cancellationToken = default)
    {
        var delivery = _settings.SnapshotForDelivery();
        var error = await TrySendPagerDutyAlertAsync(
            delivery, autoResolve: true, routingKey, firingMetric, serverName, "resolved", "", serverId,
            context: null, triageUrl: null, detailText, _utcNow(), displayName: null,
            resolveIncident: true, dedupKeyOverride: dedupKey, cancellationToken: cancellationToken);
        if (error is null)
        {
            _cooldown.ClearMetric(serverId, firingMetric, null);
            /* #12629: a fingerprinted alert is stamped under its incident's own key, which the metric-level clear leaves in
               place, so the same object coming back inside the window would page nobody. */
            _cooldown.ClearIncident(serverId, firingMetric, dedupKey);
        }

        return error;
    }

    /// <summary>
    /// #12592: the PagerDuty routing keys, besides <paramref name="ownKey"/>, that the reconnect of an AG replica is also
    /// resolved at: every distinct key of an enabled route, and the default key. Non-empty only for the closing edge of the
    /// incident that is shared across servers (<see cref="PairedReplicaScope"/>, so only with auto-resolve on). No route
    /// is stored: PagerDuty ignores a resolve for a dedup key with no open incident, which also holds after a restart.
    /// </summary>
    private static List<string> OtherPagerDutyResolveKeys(
        IAlertSettings settings, string metricName, AlertContext? context, bool autoResolve, string? ownKey)
    {
        var keys = new List<string>();
        if (!AlertFamily.RecoveryPairs.ContainsKey(metricName) || PairedReplicaScope(metricName, context, autoResolve) is null)
        {
            return keys;
        }

        var configured = (settings.NotificationRoutes ?? Array.Empty<NotificationRoute>())
            .Where(route => route.CanMatch && !route.IsOffFor(NotificationRouter.PagerDutyChannel))
            .Select(route => route.PagerDutyRoutingKey)
            .Append(settings.PagerDutyEnabled ? settings.PagerDutyRoutingKey : null);
        foreach (var candidate in configured)
        {
            var key = candidate?.Trim();
            if (!string.IsNullOrEmpty(key) && key != ownKey?.Trim() && !keys.Contains(key, StringComparer.Ordinal))
            {
                keys.Add(key);
            }
        }

        return keys;
    }

    /// <summary>
    /// #12592: a <c>resolve</c> to another route's key. It carries the routing key, the action and the dedup key and nothing
    /// else, because that route can belong to another team. A failure is logged without the key and is not a delivery
    /// failure. True when it posted. Never throws except for the caller's own cancellation.
    /// </summary>
    private async Task<bool> TrySendPagerDutyBareResolveAsync(
        IAlertSettings settings, string routingKey, string dedupKey, string metricName, CancellationToken cancellationToken)
    {
        string? error;
        try
        {
            var payload = JsonSerializer.Serialize(
                new Dictionary<string, object>
                {
                    ["routing_key"] = routingKey,
                    ["event_action"] = "resolve",
                    ["dedup_key"] = dedupKey,
                },
                s_jsonOptions);
            var endpoint = PagerDutyEndpoint(settings.PagerDutyUseEuRegion);
            error = PostPagerDutyAsyncOverride is not null
                ? await PostPagerDutyAsyncOverride(endpoint, payload)
                : await PostPacedAsync(
                    NotificationRouter.PagerDutyChannel, routingKey, endpoint, payload, settings.PagerDutyProxyAddress, headers: null, signing: null, TimeSpan.Zero, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            error = ex.Message;
        }

        if (error is null)
        {
            return true;
        }

        _logger.LogWarning(
            "PagerDuty resolve for {Metric} to another route's routing key failed: {Error}",
            metricName, error.Replace(routingKey, "(routing key)", StringComparison.Ordinal));
        return false;
    }

    internal Func<string, string, Task<string?>>? PostPagerDutyAsyncOverride { get; set; }

    /// <summary>Posts to PagerDuty Events v2. Null when the post succeeded, the error text when it did not
    /// — see <see cref="TrySendTeamsAlertAsync"/>.</summary>
    private async Task<string?> TrySendPagerDutyAlertAsync(
        IAlertSettings settings,
        bool autoResolve,
        string routingKey,
        string metricName,
        string serverName,
        string currentValue,
        string thresholdValue,
        string serverId,
        AlertContext? context,
        string? triageUrl,
        string? detailText,
        DateTime nowUtc,
        string? displayName = null,
        bool resolveIncident = false,
        string? dedupKeyOverride = null,
        TimeSpan postSpacing = default,
        CancellationToken cancellationToken = default)
    {
        var entries = EntriesNaming(settings, NotificationRouter.PagerDutyChannel, routingKey);
        try
        {
            /* Derive the dedup_key from the same fingerprint the cooldown uses, so repeated alerts for
               the same ongoing incident correlate into one PagerDuty alert. Falls back to a stable
               metric+server key when there is no incident. #5825: an alert resolution passes the key its fire
               opened, because the clear carries no incidents to derive it from. */
            var dedupKey = dedupKeyOverride ?? DerivePagerDutyDedupKey(serverId, metricName, context, autoResolve);

            /* #3598: the routed routing key (a PagerDuty SERVICE is a destination); the EU-region flag and
               proxy stay the parent's. */
            var payload = BuildPagerDutyPayload(
                metricName, serverName, currentValue, thresholdValue, _branding,
                routingKey, context: context, dedupKey: dedupKey, triageUrl: triageUrl,
                detailText: detailText, displayName: displayName, nowUtc: nowUtc,
                autoResolve: autoResolve, resolveIncident: resolveIncident);

            /* #4752: test-only override for the PagerDuty send above (below). A test funneling an
               alert THROUGH the service must read the payload the wire saw — which a real post won't let
               it, because the only POST the PagerDuty body has ever taken spells the fixed Events v2
               production endpoint (it is not routed, unlike the token channels). The override answers the
               send and captures the payload instead; it is on the instance (not static), so one test's
               capture can never leak into another's run. Production construction sites never set it. */
            var endpoint = PagerDutyEndpoint(settings.PagerDutyUseEuRegion);
            var error = PostPagerDutyAsyncOverride is not null
                ? await PostPagerDutyAsyncOverride(endpoint, payload)
                : await PostPacedAsync(
                    NotificationRouter.PagerDutyChannel, routingKey, endpoint, payload, settings.PagerDutyProxyAddress, headers: null, signing: null, postSpacing, cancellationToken);

            if (error != null)
            {
                RecordChannelFailure(NotificationRouter.PagerDutyChannel, entries, error);
                return error;
            }

            RecordChannelRecovered(NotificationRouter.PagerDutyChannel, entries);
            _logger.LogInformation($"PagerDuty webhook sent for {metricName} on {serverName}");
            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* #4752: the caller's cancel passes through, as in the Teams send. */
            throw;
        }
        catch (Exception ex)
        {
            RecordChannelException(NotificationRouter.PagerDutyChannel, entries, ex);
            return ex.Message;
        }
    }

    /// <summary>
    /// Builds a PagerDuty Events API v2 payload. Firing conditions send event_action "trigger". The closing edge of an
    /// edge-type pair (<see cref="AlertFamily.RecoveryPairs"/>, such as "Server Restored") sends "resolve" only when
    /// <paramref name="autoResolve"/> is set, an opt-in PagerDuty-only auto-close of the incident the firing edge opened.
    /// Otherwise it is an info-severity trigger on the same dedup_key and the incident stays open. Teams, Slack and
    /// Generic deliver no "Cleared" notifications. The dedup_key correlates repeated triggers for one ongoing incident.
    /// <para>#2710: a non-null <paramref name="triageUrl"/> rides in both the Events v2 <c>links</c> array (a first-class
    /// link in PD) and <c>custom_details["Triage"]</c> (for integrations reading only the details table). Null sends no
    /// empty <c>links</c> key.</para>
    /// <para>#3297: <paramref name="detailText"/>, the alert's flat prose detail, rides in <c>custom_details["Details"]</c>.
    /// Not in <c>summary</c>: PD-CEF caps that at 1024 characters and PD pages on it as the one-line headline.</para>
    /// </summary>
    internal static string BuildPagerDutyPayload(
        string metricName,
        string serverName,
        string currentValue,
        string thresholdValue,
        AlertBranding branding,
        string routingKey,
        bool isTest = false,
        AlertContext? context = null,
        string? dedupKey = null,
        string? serverId = null,
        string? triageUrl = null,
        string? detailText = null,
        string? displayName = null,
        DateTime? nowUtc = null,
        bool autoResolve = false,
        bool resolveIncident = false)
    {
        var (_, badgeText, _) = AlertSeverity.ForMetric(metricName, context?.SeverityOverride);
        var severity = MapToPagerDutySeverity(badgeText);
        /* The PD summary (the incident title) shows the human name when present; severity above and the
           dedup_key below stay on the immutable metric name so correlation/dedup are rename-safe. */
        var titleName = ExternalTitle(string.IsNullOrEmpty(displayName) ? metricName : displayName, context);
        var utcNow = nowUtc ?? DateTime.UtcNow;

        /* Auto-resolve is opt-in and PagerDuty-only: the closing edge of an edge-type pair (the
           <see cref="AlertFamily.RecoveryPairs"/> census — connection restore, replica reconnect) closes the
           incident its firing edge's trigger opened, via event_action "resolve" on the SAME dedup_key. Off
           (the default), the closing edge is an info-severity trigger and the incident stays open, so the
           tool never auto-resolves a third-party incident unasked. A test notification always triggers (it
           carries a throwaway key and has no incident to close). */
        /* #5654: an external alert's clear closes the incident its fire opened. The caller names it with
           resolveIncident (and only with auto-resolve on), because an external name has no static pair. */
        var eventAction = !isTest && autoResolve && (resolveIncident || AlertFamily.RecoveryPairs.ContainsKey(metricName))
            ? "resolve"
            : "trigger";

        /* PD-CEF caps summary at 1024 chars — no truncation needed given the source strings, but document
           the constraint matching this codebase's habit of documenting limits even when unreachable. */
        var summary = isTest
            ? "Webhook configuration verified"
            : $"{titleName} on {serverName}: {currentValue} (threshold {thresholdValue})";

        var source = isTest
            ? branding.EditionName
            : serverName;

        var customDetails = BuildPagerDutyCustomDetails(
            isTest, branding, context, triageUrl, AlertDetailText.ProseForDelivery(detailText, context));
        var detailKeys = new List<List<string>>();
        if (!isTest && context?.Details is { } items)
        {
            foreach (var detail in items)
            {
                detailKeys.Add(AddPagerDutyDetail(customDetails, detail));
            }
        }

        /* Derive dedup_key from the incident fingerprint when not explicitly provided, falling back to a
           stable metric+server key. This ensures PagerDuty correlates repeated alerts for the same incident.
           Carries the operator's auto-resolve choice so the resolve lands on the same key the trigger opened:
           the paired-lifecycle rename only applies when the flag is on (off keeps the shipped keys). */
        var effectiveDedupKey = dedupKey ?? DerivePagerDutyDedupKey(serverId ?? serverName, metricName, context,
            autoResolve: autoResolve);

        /* A string-keyed dictionary rather than the previous anonymous type, so the #2710 links array can be
           present-or-absent (Events v2 accepts links: [] but an absent key is the honest "no link" shape and
           keeps the linkless payload byte-identical to pre-#2710). Insertion order is preserved by
           Dictionary in practice but nothing here depends on key order. */
        var payload = new Dictionary<string, object>
        {
            ["routing_key"] = routingKey,
            ["event_action"] = eventAction,
            ["dedup_key"] = effectiveDedupKey,
            ["payload"] = new
            {
                summary,
                source,
                severity,
                timestamp = utcNow.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture),
                component = "SQL Server Performance Monitor",
                custom_details = customDetails
            },
            ["client"] = branding.EditionName
        };

        if (triageUrl is not null)
        {
            payload["links"] = new object[] { new { href = triageUrl, text = TriageLink.LinkLabel(triageUrl) } };
        }

        var json = JsonSerializer.Serialize(payload, s_jsonOptions);
        return DropPagerDutyDetails(customDetails, detailKeys, Encoding.UTF8.GetByteCount(json))
            ? JsonSerializer.Serialize(payload, s_jsonOptions)
            : json;
    }

    /// <summary>
    /// Maps the internal AlertSeverity badge text to PagerDuty's four-level severity enum.
    /// CRITICAL → critical, ALERT → error, WARNING → warning, RESOLVED/INFO/other → info.
    /// </summary>
    private static string MapToPagerDutySeverity(string badgeText)
    {
        return badgeText.ToUpperInvariant() switch
        {
            "CRITICAL" => "critical",
            "ALERT" => "error",
            "WARNING" => "warning",
            _ => "info"
        };
    }

    /// <summary>
    /// Builds the custom_details object for the PagerDuty payload. Flattens context details as Teams and Slack do (T-SQL
    /// code blocks become <see cref="TsqlWebhookHint"/>, never inlined), but as key/value pairs, since PD-CEF's
    /// custom_details renders as a table.
    /// </summary>
    private static Dictionary<string, object> BuildPagerDutyCustomDetails(
        bool isTest,
        AlertBranding branding,
        AlertContext? context,
        string? triageUrl = null,
        string? prose = null)
    {
        var details = new Dictionary<string, object>();

        if (isTest)
        {
            details["Status"] = "Webhook configuration is working correctly";
            details["Sent by"] = branding.EditionName;
            return details;
        }

        /* #2710: Datadog-parity tags, added before the empty-Details early return so an alert type
           that ever carries Incidents without a matching Details item (none do today — Apply and
           BuildDeadlockContext always render one alongside — but nothing enforces that pairing)
           still gets them. The triage link rides here TOO (not only in the top-level links array),
           because custom_details is what PD's table view and most downstream integrations read. */
        var resourceName = DeriveResourceName(context);
        if (resourceName is not null)
            details["Resource"] = resourceName;
        var database = DeriveResourceDatabase(context);
        if (!string.IsNullOrEmpty(database))
            details["Database"] = database;
        if (triageUrl is not null)
            details["Triage"] = triageUrl;

        /* #3297: before the per-incident keys and before the empty-Details return, which is the branch a
           prose-only self-alert takes — the branch that used to reduce the whole alert to "Sent by". */
        if (prose is not null)
            details["Details"] = prose;

        /* #5642: the newest-sample age, once, when the prose does not already carry it. */
        var pdAgeLine = AlertDetailText.SampleAgeLineFor(context, prose);
        if (pdAgeLine is not null)
            details["Sample age"] = pdAgeLine;

        if (context?.Details is null || context.Details.Count == 0)
        {
            details["Sent by"] = branding.EditionName;
        }

        return details;
    }

    /// <summary>
    /// Adds one detail item's entries to custom_details and returns the keys it added. A key is the heading, or
    /// "heading — label" for each field. When any of them is taken (every single-occurrence blocking chain has the heading
    /// "Blocking chain"), the heading is numbered, "Blocking chain 2", so no detail overwrites another (#12629).
    /// </summary>
    private static List<string> AddPagerDutyDetail(Dictionary<string, object> details, AlertDetailItem detail)
    {
        var entries = new List<(string? Label, string Value)>();
        if (detail.IsCodeBlock)
        {
            /* Remediation T-SQL: point at the email / in-app dialog, never inline it. */
            entries.Add((null, TsqlWebhookHint));
        }
        else if (!string.IsNullOrEmpty(detail.Body))
        {
            /* Advice prose: flatten paragraphs into a single string (PD custom_details values are strings). */
            entries.Add((null, detail.Body.Replace("\n\n", " | ", StringComparison.Ordinal)
                                          .Replace("\n", " ", StringComparison.Ordinal)));
        }
        else
        {
            foreach (var (label, value) in detail.Fields)
            {
                entries.Add((label, value));
            }
        }

        static string Key(string heading, string? label) => label is null ? heading : $"{heading} — {label}";

        var heading = detail.Heading;
        for (var number = 2; entries.Any(e => details.ContainsKey(Key(heading, e.Label))); number++)
        {
            heading = string.Create(CultureInfo.InvariantCulture, $"{detail.Heading} {number}");
        }

        var added = new List<string>(entries.Count);
        foreach (var (label, value) in entries)
        {
            var key = Key(heading, label);
            details[key] = value;
            added.Add(key);
        }

        return added;
    }

    /// <summary>The most bytes one PagerDuty event may take. Events API v2 documents a limit of 512 KB; the margin covers how
    /// that kilobyte is counted.</summary>
    internal const int PagerDutyPayloadMaxBytes = 500_000;

    /// <summary>
    /// Drops whole detail items from the end of <paramref name="details"/> until the event, now
    /// <paramref name="payloadBytes"/> long, fits <see cref="PagerDutyPayloadMaxBytes"/>, and says how many were left out.
    /// False when it already fits or there is no detail item to drop.
    /// </summary>
    private static bool DropPagerDutyDetails(Dictionary<string, object> details, List<List<string>> detailKeys, int payloadBytes)
    {
        if (payloadBytes <= PagerDutyPayloadMaxBytes || detailKeys.Count == 0)
        {
            return false;
        }

        /* Room for the "left out" entry added below. */
        const int NoticeBytes = 200;
        var bytes = payloadBytes + NoticeBytes;
        var dropped = 0;
        for (var i = detailKeys.Count - 1; i >= 0 && bytes > PagerDutyPayloadMaxBytes; i--, dropped++)
        {
            foreach (var key in detailKeys[i])
            {
                /* The member's own bytes: its key, a colon, its value and a comma. */
                bytes -= JsonSerializer.SerializeToUtf8Bytes(key, s_jsonOptions).Length
                    + JsonSerializer.SerializeToUtf8Bytes(details[key], s_jsonOptions).Length + 2;
                details.Remove(key);
            }
        }

        details["Left out"] = string.Create(CultureInfo.InvariantCulture,
            $"{dropped} more detail{(dropped == 1 ? " is" : "s are")} left out to fit PagerDuty's size limit.");
        return true;
    }

    /// <summary>
    /// The send-path twin of <see cref="DerivePagerDutyDedupKey"/> with the operator's PagerDutyAutoResolve already read
    /// from <paramref name="settings"/>. Static so the email path (which holds a WebhookAlertService only for the fan-out)
    /// and the test path can pass their own settings.
    /// </summary>
    internal static string DerivePagerDutyDedupKeyForSend(string serverId, string metricName, AlertContext? context, IAlertSettings settings) =>
        DerivePagerDutyDedupKey(serverId, metricName, context, settings.PagerDutyAutoResolve);

    /// <summary>
    /// The per-replica identity of an AG pair edge, or null (#5469): non-null only with auto-resolve on, for either edge
    /// of the AG Replica Disconnected / Reconnected pair, and only when the alert carries
    /// <see cref="AlertContext.AgReplicaIdentity"/>. The PagerDuty dedup key appends it so each replica is its own
    /// incident, and the webhook cooldown folds it into the metric-level key so each replica's window is its own. With a
    /// value, the dedup key names no server (#12577). Null leaves both keys in the per-server shape. The AG
    /// firing literal is spelled here because this assembly must not depend on PerformanceMonitor.Common's AG consts.
    /// </summary>
    internal static string? PairedReplicaScope(string metricName, AlertContext? context, bool autoResolve)
    {
        if (!autoResolve
            || !AlertFamily.IsPairedEdge(metricName)
            || !string.Equals(AlertFamily.Canonical(metricName), "AG Replica Disconnected", StringComparison.Ordinal)
            || string.IsNullOrWhiteSpace(context?.AgReplicaIdentity))
        {
            return null;
        }

        return context.AgReplicaIdentity;
    }

    /// <summary>
    /// Derives the PagerDuty dedup_key from the fingerprint the cooldown uses, so repeated alerts for one ongoing incident
    /// correlate into one PagerDuty alert. Falls back to a stable server+incident key when there is no incident (the
    /// cooldown's metric-level fallback rule).
    /// <para><b>Edge pairs share one key only when the operator opted in.</b> The edge-type alerts ("Server Unreachable" /
    /// "Server Restored", "AG Replica Disconnected" / "AG Replica Reconnected") are two halves of one incident. With
    /// <paramref name="autoResolve"/> on, both edges derive the key from the pair's canonical firing name
    /// (<see cref="AlertFamily.RecoveryPairs"/>). Keying on the metric name encodes the current state, which minted a
    /// distinct dedup_key per edge, so PagerDuty showed two incidents for one outage and a closing edge could never
    /// resolve the open one. With it off, each edge keeps its own state-named key. The generic webhook's
    /// <c>{{dedup_key}}</c> is not part of the opt-in (#5469): its send derives the key with <c>autoResolve = false</c>.</para>
    /// <para>The AG pair's key is per group and replica, "AG Replica Disconnected:{ag}:{replica}", from
    /// <see cref="AlertContext.AgReplicaIdentity"/>. It names no server, because any monitored node can see either edge
    /// (#12577). Without the replica, one reconnect would resolve the incident a still-disconnected sibling holds open. The identity is a single "AG:replica" member so it cannot be
    /// set half-way. A
    /// pair that arrives without it keeps the server-level key rather than failing the render.</para>
    /// <para>The rename runs before the incident-fingerprint path, because a closing edge that carried incident
    /// fingerprints would hash them under its own state name and split the pair again. PagerDuty and the triage link share
    /// the normalized key, which is the cross-channel correlation.</para>
    /// <para>Internal (#4220): <see cref="EmailSendCore"/> reads it too, so the triage link's dedup key agrees with
    /// PagerDuty's for the same firing.</para>
    /// </summary>
    internal static string DerivePagerDutyDedupKey(string serverId, string metricName, AlertContext? context, bool autoResolve = false)
    {
        /* The paired lifecycle, gated on the operator's opt-in: when on, BOTH edges of a pair derive the
           firing's identity (so the pair is one incident); when off, each edge keeps its own state-named
           key, byte-identical to the shipped behavior. IsPairedEdge covers the recovery's own name AND the
           firing's: the closing edge's TryGetValue binds its pair's firing, and the firing edge's name is
           recognized as the pair's incident directly — so both sides converge on it. The connection pair
           needs no identity member (one connection state per server). The AG pair appends the "AG:replica"
           identity its fire sites carry — one replica's reconnect must resolve only ITS incident. An AG edge
           with no identity cannot happen from the shipped fire sites, so it keeps the per-server key rather
           than failing the render. The AG firing literal is spelled here rather than read from
           PerformanceMonitor.Common's AG consts: this assembly must not take that dependency. */
        if (autoResolve && AlertFamily.IsPairedEdge(metricName))
        {
            var firing = AlertFamily.Canonical(metricName);
            var replica = PairedReplicaScope(metricName, context, autoResolve);
            if (replica is not null)
            {
                return $"{firing}:{replica}";
            }

            return $"{serverId}:{firing}";
        }

        var incidents = context?.Incidents;
        if (incidents is { Count: > 0 })
        {
            /* Use the first incident's dedup key — PagerDuty correlates on a single dedup_key, and multiple
               distinct incidents in one alert are rare; if they occur, the first incident's key is as good
               a correlation anchor as any (the cooldown already evaluated all of them). */
            var firstKey = incidents[0].DedupKey;
            if (!string.IsNullOrEmpty(firstKey))
                return firstKey;
        }

        /* No incident or blank key: fall back to a stable metric+server key, matching the cooldown's
           own fallback shape (without the "webhook:" prefix — PagerDuty's dedup_key is its own namespace). */
        return $"{serverId}:{metricName}";
    }

    private static string PagerDutyEndpoint(bool useEuRegion) =>
        useEuRegion ? "https://events.eu.pagerduty.com/v2/enqueue" : "https://events.pagerduty.com/v2/enqueue";

    /// <summary>
    /// Sends a test notification to PagerDuty. Returns null on success, error message on failure.
    /// </summary>
    public static async Task<string?> SendTestPagerDutyAsync(string routingKey, bool useEuRegion, AlertBranding branding, string? proxyAddress = null) =>
        (await SendTestPagerDutyDetailedAsync(routingKey, useEuRegion, branding, proxyAddress, includeBody: true)).Error;

    /// <summary>
    /// The PagerDuty test send with its result (#9636). It sends one trigger event under a synthetic dedup key and does not resolve it
    /// afterwards, which is what the Viewer's Test button does.
    /// </summary>
    public static async Task<TestSendResult> SendTestPagerDutyDetailedAsync(
        string routingKey, bool useEuRegion, AlertBranding branding, string? proxyAddress, bool includeBody, CancellationToken cancellationToken = default)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(routingKey))
                return TestSendResult.Refused("PagerDuty routing key is not configured.", notConfigured: true);

            /* Synthetic dedup key so repeated test sends don't collide with real incidents. */
            var testDedupKey = "test-" + Guid.NewGuid();

            var payload = BuildPagerDutyPayload(
                "Test Notification", "", "Webhook configuration verified", "",
                branding, routingKey, isTest: true, dedupKey: testDedupKey);

            var endpoint = PagerDutyEndpoint(useEuRegion);
            return await PostTestAsync(endpoint, payload, proxyAddress, headers: null, signing: null, includeBody, cancellationToken);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return new TestSendResult(false, null, ex.Message, ex.GetType().Name);
        }
    }
}
