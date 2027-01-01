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

/// <summary>
/// Sends alerts to Microsoft Teams, Slack and/or a generic JSON endpoint, shared by Lite and Dashboard.
/// <para>
/// The generic channel (#1506) posts an operator-authored body and headers, so a signed binary never runs a process.
/// </para>
/// </summary>
public partial class WebhookAlertService
{
    /* Webhooks do not deliver the copy-paste T-SQL (too large, wrong channel) — they point
       at the email / in-app dialog instead. */
    private const string TsqlWebhookHint = "See email or in-app Alert Details for the copy-paste T-SQL.";
    private static readonly JsonSerializerOptions s_jsonOptions = new() { PropertyNamingPolicy = null };

    /// <summary>
    /// The generic channel's body template when the operator has not authored one — a flat JSON object
    /// exercising every placeholder, which most endpoints (n8n, Zapier, a bare HTTP listener) accept as-is.
    /// </summary>
    public const string DefaultGenericBodyTemplate =
        """
        {
          "severity": "{{severity}}",
          "metric": "{{metric}}",
          "server": "{{server}}",
          "value": "{{value}}",
          "threshold": "{{threshold}}",
          "context": "{{context}}",
          "timestamp": "{{timestamp}}"
        }
        """;

    /* GitHub's REST API 403s any request without a User-Agent, and repository_dispatch is the motivating
       use case (#1506), so the generic channel defaults one instead of handing the operator a 403 they
       have to diagnose. An explicit User-Agent in the headers JSON overrides it. */
    private const string DefaultUserAgent = "PerformanceMonitor";

    /* #1154: per-incident-fingerprint cooldown (was a per-(serverId, metricName)
       ConcurrentDictionary). Keyed per #1140 dedup fingerprint so a distinct incident in the
       window is delivered; falls back to the metric-level key when an alert carries no
       fingerprintable incident. */
    private readonly IncidentCooldown _cooldown;

    /* #3430: the per-metric ceiling on REPEAT posts, so one fault on N servers costs a bounded number of
       cards rather than N per window. One instance per service, which is one per host — the aggregation axis
       is the metric across the whole fleet, so it cannot live anywhere narrower. */
    private readonly RepeatDeliveryBudget _repeatBudget = new();

    private readonly IAlertSettings _settings;
    private readonly AlertBranding _branding;
    private readonly ILogger<WebhookAlertService> _logger;

    /* The clock every payload this service renders stamps itself from. Injectable because the stamp is
       second-precision, and a caller comparing two independently-built payloads for byte-identity (#3330's
       pin, via #3355) can only do so if both render the same instant by construction — on the wall clock,
       a second boundary landing between the two builds is a diff in the value under test. A Func rather
       than a settings member, matching DarlingSelfAlertEvaluator's clock seam. */
    private readonly Func<DateTime> _utcNow;

    /* Each webhook destination's failures in a row and last error, keyed by the channel and the route that supplies
       the destination (null for the settings row's own). Two routes can point one channel at two destinations, and
       a delivery to one says nothing about the other, so one count per channel would be reset by the wrong success
       and the failing destination would never be announced. A send's outcome lands on every entry that names its
       destination (EntriesNaming), so two entries that share a destination climb and clear together. */
    private readonly ConcurrentDictionary<(string Channel, int? RouteId), DestinationHealth> _destinationHealth = new();

    private sealed class DestinationHealth
    {
        public int Failures;
        public string? LastError;

        /// <summary>Whether it has delivered since the process started. Set before the count is cleared and read after it.</summary>
        public volatile bool Delivered;
    }

    /// <param name="historyStore">Optional history store that seeds the per-fingerprint cooldown across a restart
    /// (#1145). Null keeps it in memory.</param>
    /// <param name="utcNow">Clock for payload stamps, so tests compare payloads byte for byte (#3355). The cooldown uses
    /// real time.</param>
    public WebhookAlertService(
        IAlertSettings settings,
        AlertBranding branding,
        ILogger<WebhookAlertService> logger,
        IAlertHistoryStore? historyStore = null,
        Func<DateTime>? utcNow = null)
    {
        _settings = settings;
        _branding = branding;
        _logger = logger;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _cooldown = new IncidentCooldown(
            keyPrefix: "webhook:",
            // Null store -> null seed delegate -> no restart seeding (preserves the pre-#1145 in-memory path).
            seedLastSentUtc: historyStore is null
                ? null
                : (serverId, metricName, dedupKey) =>
                    historyStore.GetLastWebhookSentUtcAsync(serverId, metricName, dedupKey));
    }

    /* The four per-channel configuration gates, named so the fan-out's own if-conditions and
       AnyWebhookConfigured are the SAME expressions rather than two lists that have to be kept in step.
       Adding a channel and forgetting the disjunction would otherwise report "nothing configured" for a
       deployment that has one. */
    private bool TeamsConfigured =>
        _settings.TeamsWebhookEnabled && !string.IsNullOrWhiteSpace(_settings.TeamsWebhookUrl);

    private bool SlackConfigured =>
        _settings.SlackWebhookEnabled && !string.IsNullOrWhiteSpace(_settings.SlackWebhookUrl);

    private bool GenericConfigured =>
        _settings.GenericWebhookEnabled && !string.IsNullOrWhiteSpace(_settings.GenericWebhookUrl);

    private bool PagerDutyConfigured =>
        _settings.PagerDutyEnabled && !string.IsNullOrWhiteSpace(_settings.PagerDutyRoutingKey);

    /// <summary>
    /// Whether any webhook channel is configured, so a caller can tell "no channel is set up" from "a channel is set
    /// up and this alert did not go out". Configuration only: it never consults a cooldown.
    /// <para>#3598: an enabled route carrying any webhook destination counts as configured, since a route can add a
    /// channel the parent row lacks.</para>
    /// </summary>
    public bool AnyWebhookConfigured =>
        TeamsConfigured || SlackConfigured || GenericConfigured || PagerDutyConfigured
        || NotificationRouter.AnyRouteConfiguresAWebhook(_settings.NotificationRoutes);

    /// <summary>
    /// Sends webhook alerts to all configured channels, under the email cooldown. Throws only the caller's cancellation.
    /// </summary>
    /// <param name="detailText">#3297: the flat prose detail, resolved once (<see cref="IncidentDeliveryFilter.ForDelivery"/>,
    /// #3313) from the unfiltered context so all channels carry the same text.</param>
    /// <param name="displayName">#3303: a custom rule's name for the Teams/Slack titles and PagerDuty summary, else
    /// <paramref name="metricName"/>. Never reaches the generic channel.</param>
    /// <param name="deliveryMode">#3430: the server's <see cref="AlertNotificationMode"/>.
    /// <see cref="AlertNotificationMode.PerEvent"/> and null do not aggregate.</param>
    /// <param name="cancellationToken">#4752: a cancel throws <see cref="OperationCanceledException"/> and records no
    /// <see cref="AlertChannelOutcome.Failed"/> or history row. A post timeout is recorded Failed.</param>
    /// <param name="investigationJson">#5821: the generic channel's <c>{{investigation_json}}</c>, composed and masked by
    /// the caller. Null renders empty.</param>
    public async Task<WebhookFanoutResult> TrySendWebhookAlertsAsync(
        string metricName,
        string serverName,
        string currentValue,
        string thresholdValue,
        string serverId = "",
        AlertContext? context = null,
        string? detailText = null,
        string? displayName = null,
        AlertNotificationMode? deliveryMode = null,
        string? investigationJson = null,
        CancellationToken cancellationToken = default)
    {
        /* Answered before the cooldown and the budget, not after. A channel that does not exist cannot be
           throttled or folded, and reporting a suppression for one would put a mechanism on the alert-log
           row for a store that has no webhook at all — #3427's defect in the opposite direction. It also
           spares an SMTP-only store the cooldown's seed query on every alert. */
        if (!AnyWebhookConfigured)
        {
            return WebhookFanoutResult.NotAttempted;
        }

        try
        {
            /* #1154: per-fingerprint cooldown. Post if any incident in this alert is outside its
               window (a distinct fingerprint is not throttled by an unrelated prior incident); stamp
               every candidate key only after a successful post. Seeds the webhook last-sent time from
               the alert log on first touch per key (#1145), unless the store is null (no seeding). No
               incidents -> the metric-level fallback key (today's behavior). WHETHER to post only;
               #3313's filter below decides WHICH incidents the post contains. */
            var window = TimeSpan.FromMinutes(_settings.EmailCooldownMinutes);

            /* #3598 / #5366: ONE snapshot of the webhook settings for this whole delivery, and the route
               resolved from it. Taken here, ahead of the cooldown (the route resolution is pure, so a throttled
               alert resolving it costs nothing), because the cooldown key below depends on whether PagerDuty
               is routed for this alert. Every later read of a webhook setting, the PagerDuty flag included,
               comes from this one snapshot. With an adapter that does not override SnapshotForDelivery (Lite)
               it is the live settings. */
            var delivery = _settings.SnapshotForDelivery();
            var route = NotificationRouter.Resolve(metricName, delivery.NotificationRoutes, delivery, NotificationRouter.ParseServerId(serverId),
                AlertSeverity.RouteTierOf(metricName, context));

            /* #5469: the PagerDuty auto-resolve behaviour reaches the cooldown only when PagerDuty will
               actually be sent this alert: the flag on AND a destination for this metric. The flag is read
               ONCE, here, into autoResolveFlag. The scope, the seed, both clears, the triage link and the
               PagerDuty send (its dedup key and its event action) all use that one value, so they name one
               key and one action even if the flag is saved while the post is in flight (Lite, which does not
               freeze a snapshot, included). With the flag off, or PagerDuty unset or not routed for the
               metric, every key is the one dev has always used. */
            var autoResolveFlag = delivery.PagerDutyAutoResolve;
            /* #12592: an AG replica is one incident for every server (#12577), but its trigger went to the key of the server that
               saw the disconnect, so the reconnect is resolved at every other key too, whether or not this server routes to
               PagerDuty itself. Empty for every other alert. */
            var otherResolveKeys = OtherPagerDutyResolveKeys(delivery, metricName, context, autoResolveFlag, route.PagerDuty.Destination);
            var pagerDutyAutoResolve = autoResolveFlag && (route.PagerDuty.Destination is not null || otherResolveKeys.Count > 0);

            /* Each AG replica is its own incident, so its cooldown window is its own too (Teams, Slack and the
               generic webhook share it: one notice per server and replica per window).
               Null (not applying, not the AG pair, or no identity) is the per-server key.
               The pair's other edge rides along so the
               history seed can tell which incident a stored send belongs to (#5469 restart case). */
            var cooldownScope = PairedReplicaScope(metricName, context, pagerDutyAutoResolve);
            string? pairedEdge = null;
            if (pagerDutyAutoResolve && AlertFamily.TryGetPairedEdge(metricName, out var otherEdge))
            {
                pairedEdge = otherEdge;
            }

            var decision = await _cooldown.EvaluateAsync(
                serverId, metricName, context?.Incidents, window, cooldownScope, pairedEdge,
                bypassCooldown: context?.EscalationBypassesCooldown == true /* #5641 */);

            if (!decision.ShouldSend)
            {
                return WebhookFanoutResult.Throttled;
            }

            /* #3430: the cooldown bounds posts per FINGERPRINT, and AlertFingerprint hashes the server name
               into every fingerprint, so one fault on N servers is N fingerprints and N posts per window. The
               budget bounds REPEATS per metric across the whole fleet instead. A first notice is exempt and
               posts here unchanged; a repeat that finds the metric's window already spent is folded onto the
               metric's roster and named by the next carrier's card, never dropped. Evaluated on the
               cooldown's own instant so the two decisions cannot disagree about "now". */
            var budget = _repeatBudget.Evaluate(
                metricName, serverName, decision, window,
                aggregateRepeats: deliveryMode == AlertNotificationMode.Summary,
                incidents: context?.Incidents,
                serverKey: serverId);

            if (!budget.ShouldSend)
            {
                /* Debug, not Information: a fold happens on every sweep of every co-affected server, which is
                   the volume this issue is about. The aggregate worth a log line is the carrier's roster size
                   below, which happens once per window. */
                _logger.LogDebug(
                    "Webhook post for {Metric} on {Server} folded into the metric's roster ({Entries} entr(ies) pending)",
                    metricName, serverName, budget.RosterEntryCount);
                return WebhookFanoutResult.Folded with { FoldedTickets = budget.FoldedTickets };
            }

            bool sent = false;

            /* Whether any channel was reached at all, and the first one that came back unsuccessful. The
               four gates below are the same expressions AnyWebhookConfigured is built from, so the early
               return above already guarantees at least one attempt — this is measured rather than inferred
               from that equality, because a fifth channel added to one list and not the other would
               otherwise make "attempted and failed" the answer for a channel that was never reached. */
            bool attempted = false;
            string? firstError = null;

            /* #6718: the {{dedup_key}} the generic post rendered, handed back so the deliverer closes that key. */
            string? genericDedupKey = null;

            /* The dedup_key the PagerDuty trigger carried, handed back for the same reason: the resolve closes that key. */
            string? pagerDutyDedupKey = null;

            /* #4750: what each channel's send did, keyed by the channel name, so the history row's route record
               can say which channel delivered and which failed. `sent` above answers only "did any channel
               get through", so a channel that failed beside one that delivered was visible nowhere but a
               counter no one reads. The outcome only: the error text is not kept here, because it can name
               the endpoint's URL, which is a secret. */
            var channelOutcomes = new Dictionary<string, AlertChannelOutcome>();

            /* The channel NAME is kept with its error. Four channels report into one string, so "500 Internal
               Server Error" without it names no endpoint an operator could go and fix. */
            void Record(string channel, string? error)
            {
                channelOutcomes[channel] = error is null ? AlertChannelOutcome.Delivered : AlertChannelOutcome.Failed;

                if (error is null)
                {
                    sent = true;
                }
                else
                {
                    firstError ??= $"{channel}: {error}";
                }
            }

            /* #3313: the decision above says the alert posts; this says WHICH of its incidents the card
               contains. Rendering all of them re-delivered fingerprints that were still inside their own
               window and had gone out minutes earlier, riding along on whichever sibling was fresh. Applied
               ONCE for the whole fan-out, like triageUrl below and for the same reason: four channels
               describing the same firing must not disagree about what it covers. Resolves the prose too,
               against the UNFILTERED context — see IncidentDeliveryFilter for why that basis is the only
               correct one. #3297's null-when-redundant behaviour is unchanged. #3430's roster rides through
               the same call for the same reason, and because that function owns the delivery-scoped copy. */
            var render = IncidentDeliveryFilter.ForDelivery(
                context, detailText, decision.DeliverableDedupKeys, budget.Roster, budget.OwnRoster);
            var renderContext = render.Context;
            var prose = render.Prose;
            /* #10433: the headline a card that held incidents back reads over the sessions it kept, on all four channels. */
            var deliveredCurrentValue = render.CurrentValue ?? currentValue;

            /* #3355: the firing's instant, read ONCE for the whole fan-out and threaded to every builder,
               for the reason triageUrl below and the render above give — four channels describing the same
               firing must not disagree about WHEN it fired, and a per-builder read makes that a race with
               the second hand. It also feeds triageUrl, so the link's key and the cards' stamps name one
               instant. Rendered stamps only: the cooldown decides on real elapsed time and reads its own
               clock, because "is this fingerprint still inside its window" is not a display concern. */
            var nowUtc = _utcNow();

            /* #2710: the triage-page link, computed ONCE for the whole fan-out so all four channels carry
               the SAME URL for the same firing. Keyed by (server, metric, now, dedup key) rather than an
               alert-history id, because the history row is written AFTER delivery — the page resolves the
               row on read. Null (base URL unset/invalid) means every channel omits the link; delivery is
               never gated on it. The dedup key uses the same serverId-else-serverName identity the generic
               channel's {{dedup_key}} token uses, and it reads the RENDERED incidents, so the anchor names an
               incident the card actually shows. The link and PagerDuty follow the auto-resolve flag and so
               correlate with each other; the generic {{dedup_key}} token does NOT follow it (#5469), so under
               auto-resolve a paired edge's link and PagerDuty key are the pair's, the token is per state. */
            var triageUrl = TriageLink.Build(
                _settings.TriageBaseUrl, serverName, serverId, metricName, nowUtc,
                DerivePagerDutyDedupKey(
                    string.IsNullOrEmpty(serverId) ? serverName : serverId, metricName, renderContext, autoResolveFlag));

            /* #3598: WHERE each channel posts, resolved ONCE for the whole fan-out (see the snapshot and the route
               at the top of this method: the cooldown key needs the PagerDuty answer, and the resolution is pure
               so resolving it before the cooldown changes nothing the cooldown or budget decide) — so one
               firing is one delivery decision regardless of where it lands. Exact-metric route, then family route,
               then the parent row's own destination, per channel; with zero routes every destination below
               IS the settings member the four gates above read, so the fan-out is the pre-routes one byte
               for byte. A channel that resolves to nothing is not attempted, exactly as an unconfigured one
               was not. The decision rides the result so the deliverer can record it on the history row. */
            /* #5366: the routing decision and every channel's URL, headers, body template and proxy below
               read from the delivery snapshot taken above, so a saved setting that changes while the posts are
               in flight cannot send a later channel somewhere the decision did not name. */
            /* #8244: a Per-event delivery is one post per incident to the same place, so each post takes the destination's
               next slot (WebhookAlertService.Pacing.cs). A Summary card is one post and takes no spacing. */
            var spacing = deliveryMode == AlertNotificationMode.PerEvent ? PerEventPostSpacing : TimeSpan.Zero;

            /* #8244: the channels post together, and their answers are recorded afterwards in the fixed order Teams, Slack,
               generic, PagerDuty. A post can wait on its destination's pacing or on the hold an HTTP 429 left, and one
               channel's wait must not delay another's page for the same firing. The per-channel health tallies are
               concurrent-safe, the pacing tables take one lock, and Record runs on this thread only once every post is in. */
            var teamsShown = new DetailsShown();
            var slackShown = new DetailsShown();
            var pagerDutyShown = new DetailsShown();
            Task<string?>? teamsSend = null;
            Task<string?>? slackSend = null;
            Task<string?>? genericSend = null;
            Task<string?>? pagerDutySend = null;

            if (route.Teams.Destination is { } teamsUrl)
            {
                attempted = true;
                teamsSend = TrySendTeamsAlertAsync(delivery, teamsUrl, metricName, serverName, deliveredCurrentValue, thresholdValue, renderContext, triageUrl, prose, nowUtc, displayName, postSpacing: spacing, detailsShown: teamsShown, cancellationToken: cancellationToken);
            }

            if (route.Slack.Destination is { } slackUrl)
            {
                attempted = true;
                slackSend = TrySendSlackAlertAsync(delivery, slackUrl, metricName, serverName, deliveredCurrentValue, thresholdValue, renderContext, triageUrl, prose, nowUtc, displayName, postSpacing: spacing, detailsShown: slackShown, cancellationToken: cancellationToken);
            }

            if (route.Generic.Destination is { } genericUrl)
            {
                /* Generic webhook: the payload's "metric" field is a machine key an automation correlates on,
                   so it stays the immutable metric name — the display name is a human-title concern only, and
                   this channel has no title. The prose detail DOES go, because it is alert content. */
                attempted = true;
                /* #6718: the key is derived once, here, from the filtered context the post renders, and the post is handed
                   this value. The deliverer records the same value, so a resolution closes the key the receiver opened even
                   when the filter dropped the alert's first incident (the key anchors on the first incident it keeps). */
                genericDedupKey = DeriveGenericDedupKey(serverId, serverName, metricName, renderContext);
                genericSend = TrySendGenericAlertAsync(delivery, genericUrl, metricName, serverName, deliveredCurrentValue, thresholdValue, serverId, renderContext, triageUrl, prose, nowUtc, investigationJson, GenericSigningFor(delivery, route.Generic.RouteId, genericUrl), dedupKeyOverride: genericDedupKey, cancellationToken: cancellationToken, postSpacing: spacing);
            }

            if (route.PagerDuty.Destination is { } pagerDutyKey)
            {
                attempted = true;
                /* The trigger's key is derived once, here, with the arguments the send always used (the filtered context and
                   the flag read above, so the paired-edge and per-replica rules apply as before), and the send is handed this
                   value. The deliverer records it, so the resolve closes the incident this trigger opened even when the
                   filter dropped the alert's first incident. */
                pagerDutyDedupKey = DerivePagerDutyDedupKey(serverId, metricName, renderContext, autoResolveFlag);
                pagerDutySend = TrySendPagerDutyAlertAsync(delivery, autoResolveFlag, pagerDutyKey, metricName, serverName, deliveredCurrentValue, thresholdValue, serverId, renderContext, triageUrl, prose, nowUtc, displayName, dedupKeyOverride: pagerDutyDedupKey, detailsShown: pagerDutyShown, cancellationToken: cancellationToken, postSpacing: spacing);
            }

            var otherResolves = new List<Task<bool>>(otherResolveKeys.Count);
            if (otherResolveKeys.Count > 0)
            {
                var sharedDedupKey = DerivePagerDutyDedupKey(serverId, metricName, renderContext, autoResolveFlag);
                foreach (var otherKey in otherResolveKeys)
                {
                    otherResolves.Add(TrySendPagerDutyBareResolveAsync(delivery, otherKey, sharedDedupKey, metricName, cancellationToken));
                }
            }

            var sends = new List<Task>(otherResolves);
            foreach (var send in new[] { teamsSend, slackSend, genericSend, pagerDutySend })
            {
                if (send is not null)
                {
                    sends.Add(send);
                }
            }

            await Task.WhenAll(sends);

            if (teamsSend is not null)
            {
                Record(NotificationRouter.TeamsChannel, await teamsSend);
            }

            if (slackSend is not null)
            {
                Record(NotificationRouter.SlackChannel, await slackSend);
            }

            if (genericSend is not null)
            {
                Record(NotificationRouter.GenericChannel, await genericSend);
            }

            if (pagerDutySend is not null)
            {
                var pagerDutyError = await pagerDutySend;
                Record(NotificationRouter.PagerDutyChannel, pagerDutyError);

                /* With auto-resolve on, a DELIVERED close re-opens the lifecycle: the cooldown entry the
                   pair's FIRING left behind describes an incident PagerDuty just closed, so without the
                   clear the NEXT firing replays against that stamp and never posts (and the seeded
                   history row keeps the pattern alive across a restart until the entry lapses). The clear
                   runs only here — a resolve that actually posts — not on throttle, fold, or error paths,
                   and it names exactly the pair's firing metric, so a failed close never re-arms an outage
                   whose incident may still be open in PagerDuty. */
                if (pagerDutyError is null
                    && pagerDutyAutoResolve
                    && AlertFamily.RecoveryPairs.TryGetValue(metricName, out var clearedFiring))
                {
                    /* The AG pair's clear is per REPLICA (#5469 part 2): the firing and recovery keys carry
                       the replica identity under this same flag, so one replica's reconnect forgets only
                       its own firing entry and a sibling that is still down keeps its window. The server
                       pair, and an AG edge without the identity, clear the per-server key as before. */
                    _cooldown.ClearMetric(serverId, clearedFiring, cooldownScope);
                }

                /* #5469: the other half of the same re-arm. The recovery stamps ITS OWN key on its first send,
                   and the clear above names only the firing's key, so a second outage that recovers inside
                   the window met the first recovery's stamp: its resolve was throttled and PagerDuty's
                   second incident stayed open. A DELIVERED firing of the pair, under the same condition as
                   the clear above, therefore forgets its closing edge's entry — the new incident has not
                   been closed yet, so the next recovery is a first notice again. Like the clear above it names
                   the replica's own key for the AG pair (cooldownScope), so a sibling replica's recovery
                   window is left alone. */
                if (pagerDutyError is null
                    && pagerDutyAutoResolve
                    && AlertFamily.TryGetRecoveryOf(metricName, out var recoveryOfFiring))
                {
                    _cooldown.ClearMetric(serverId, recoveryOfFiring, cooldownScope);
                }
            }

            /* #12592: with no PagerDuty route of its own, the other keys carried the only resolves, so a delivered one re-arms
               the next outage as the send above does. Their outcome touches nothing else. */
            if (route.PagerDuty.Destination is null
                && otherResolves.Any(resolve => resolve.Result)
                && AlertFamily.RecoveryPairs.TryGetValue(metricName, out var closedElsewhere))
            {
                _cooldown.ClearMetric(serverId, closedElsewhere, cooldownScope);
            }

            if (sent)
            {
                _cooldown.Stamp(decision);

                /* #3430: settles only what this card's roster held, so a pair that folded while the posts were in flight is named by
                   the next carrier. #14179: a generic body template may leave the roster out, and Slack cuts a long list, so an entry
                   that no delivered message showed is not named. A channel that left the whole list out to fit its limit showed none of it.
                   Logged at Information because it is the once-per-window aggregate. */
                int Shown(AlertDetailItem? section, string factName, string list) =>
                    channelOutcomes.Where(static o => o.Value == AlertChannelOutcome.Delivered).Select(o => o.Key switch
                    {
                        NotificationRouter.TeamsChannel when !teamsShown.Includes(renderContext, section) => 0,
                        NotificationRouter.SlackChannel => slackShown.Includes(renderContext, section) ? SlackFieldValueShown(factName, list) : 0,
                        NotificationRouter.PagerDutyChannel when !pagerDutyShown.Includes(renderContext, section) => 0,
                        NotificationRouter.GenericChannel when !TemplateShowsDetails(delivery.GenericWebhookBodyTemplate) => 0,
                        _ => list.Length
                    }).DefaultIfEmpty(0).Max();
                var listShown = Shown(budget.Roster, RepeatDeliveryBudget.RosterListFactName, budget.RosterList);
                var ownListShown = Shown(budget.OwnRoster, RepeatDeliveryBudget.OwnRosterListFactName, budget.OwnRosterList);
                _repeatBudget.Commit(budget, listShown, ownListShown);
                if (listShown > 0 || ownListShown > 0)
                {
                    _logger.LogInformation(
                        "Webhook post for {Metric} on {Server} carried {Entries} folded incident(s) from this and other servers",
                        metricName, serverName, budget.RosterEntryCount);
                }
            }
            else
            {
                /* Nothing was delivered, so this post never named the roster and never spent the metric's
                   window — the same rule the cooldown applies by stamping only on success. Belt and braces
                   with the reservation's own expiry: whichever of the two runs, the next repeat can post. */
                _repeatBudget.Release(budget);
            }

            return sent ? WebhookFanoutResult.Delivered with { Route = route, ChannelOutcomes = channelOutcomes, GenericDedupKey = genericDedupKey, PagerDutyDedupKey = pagerDutyDedupKey }
                : attempted ? WebhookFanoutResult.Failed(firstError) with { Route = route, ChannelOutcomes = channelOutcomes, GenericDedupKey = genericDedupKey, PagerDutyDedupKey = pagerDutyDedupKey }
                : WebhookFanoutResult.NotAttempted with { Route = route };
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* #4752: a stop request from the caller, whether it lands in a post or in the cooldown's seed
               query, is not a failed delivery. It leaves here as the cancellation it is, so the deliverer's
               shutdown path writes no history row for a delivery the service abandoned. Nothing is stamped
               or committed for it either: the cooldown and the roster treat the alert as not sent. */
            throw;
        }
        catch (Exception ex)
        {
            /* Reached by the cooldown's seed query, the roster build or the triage-link derivation — before
               any post. It is still a failure of this alert's delivery and not a suppression, and it is the
               one route to a `failed` row that no per-channel health counter records, so the message is the
               only place the reason survives. */
            _logger.LogError(ex, $"TrySendWebhookAlertsAsync outer error: {ex.Message}");
            return WebhookFanoutResult.Failed($"webhook fan-out: {ex.Message}");
        }
    }

    /// <summary>
    /// Sends a test notification to Microsoft Teams. Returns null on success, error message on failure.
    /// </summary>
    public static async Task<string?> SendTestTeamsAsync(string webhookUrl, string? proxyAddress, AlertBranding branding) =>
        (await SendTestTeamsDetailedAsync(webhookUrl, proxyAddress, branding, includeBody: true)).Error;

    /// <summary>
    /// The Teams test send with its result (#9636): the status and exception type as well as the text. The Viewer's Test button
    /// takes the text of this, and the service's <c>send_test_notification</c> takes the whole result, without the endpoint's body.
    /// </summary>
    public static async Task<TestSendResult> SendTestTeamsDetailedAsync(
        string webhookUrl, string? proxyAddress, AlertBranding branding, bool includeBody, CancellationToken cancellationToken = default)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(webhookUrl))
                return TestSendResult.Refused("Teams webhook URL is not configured.", notConfigured: true);

            var payload = BuildTeamsPayload("Test Notification", "", "Webhook configuration verified", "", branding, isTest: true);
            return await PostTestAsync(webhookUrl, payload, proxyAddress, headers: null, signing: null, includeBody, cancellationToken);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return new TestSendResult(false, null, ex.Message, ex.GetType().Name);
        }
    }

    /// <summary>
    /// Sends a test notification to Slack. Returns null on success, error message on failure.
    /// </summary>
    public static async Task<string?> SendTestSlackAsync(string webhookUrl, string? proxyAddress, AlertBranding branding) =>
        (await SendTestSlackDetailedAsync(webhookUrl, proxyAddress, branding, includeBody: true)).Error;

    /// <summary>The Slack test send with its result (#9636), as <see cref="SendTestTeamsDetailedAsync"/> is for Teams.</summary>
    public static async Task<TestSendResult> SendTestSlackDetailedAsync(
        string webhookUrl, string? proxyAddress, AlertBranding branding, bool includeBody, CancellationToken cancellationToken = default)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(webhookUrl))
                return TestSendResult.Refused("Slack webhook URL is not configured.", notConfigured: true);

            var payload = BuildSlackPayload("Test Notification", "", "Webhook configuration verified", "", branding, isTest: true);
            return await PostTestAsync(webhookUrl, payload, proxyAddress, headers: null, signing: null, includeBody, cancellationToken);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return new TestSendResult(false, null, ex.Message, ex.GetType().Name);
        }
    }

    /// <summary>
    /// Sends a test notification to the generic endpoint. Returns null on success, error message on failure,
    /// including a bad template or headers JSON.
    /// </summary>
    public static async Task<string?> SendTestGenericAsync(
        string webhookUrl,
        string? headersJson,
        string? bodyTemplate,
        string? proxyAddress,
        AlertBranding branding,
        WebhookSigningKeys? signing = null) =>
        (await SendTestGenericDetailedAsync(webhookUrl, headersJson, bodyTemplate, proxyAddress, branding, signing, includeBody: true)).Error;

    /// <summary>The generic webhook test send with its result (#9636), as <see cref="SendTestTeamsDetailedAsync"/> is for Teams.</summary>
    public static async Task<TestSendResult> SendTestGenericDetailedAsync(
        string webhookUrl,
        string? headersJson,
        string? bodyTemplate,
        string? proxyAddress,
        AlertBranding branding,
        WebhookSigningKeys? signing,
        bool includeBody,
        CancellationToken cancellationToken = default)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(webhookUrl))
                return TestSendResult.Refused("Webhook URL is not configured.", notConfigured: true);

            if (!TryParseHeaders(headersJson, out var headers, out var headerError))
                return TestSendResult.Refused(headerError);

            /* Same stand-in context as Save-time validation, for the same reason: the Test button must
               exercise the raw tokens with quote-bearing structure or a mis-quoted one test-sends clean. */
            var payload = BuildGenericPayload(
                "Test Notification", "", "Webhook configuration verified", "", branding,
                isTest: true, bodyTemplate: bodyTemplate, context: ValidationStandInContext());

            if (!IsWellFormedJson(payload, out var bodyError))
                return TestSendResult.Refused(bodyError);

            /* #6012: the sender signs its own test when it holds a key (Lite, and the Darling service, which is the sender). The
               Darling Viewer passes none and sends the test unsigned, as before. */
            WebhookSendSigning? signed = null;
            if (signing is { HasKey: true })
            {
                var sendUtc = DateTime.UtcNow;
                signed = new WebhookSendSigning(signing.LiveKeys(sendUtc), WebhookSigning.NewMessageId(), WebhookSigning.UnixSeconds(sendUtc));
            }

            return await PostTestAsync(webhookUrl, payload, proxyAddress, headers, signed, includeBody, cancellationToken);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return new TestSendResult(false, null, ex.Message, ex.GetType().Name);
        }
    }

    public (int ConsecutiveFailures, string? LastError) GetTeamsHealth() => ChannelHealth(NotificationRouter.TeamsChannel);

    public (int ConsecutiveFailures, string? LastError) GetSlackHealth() => ChannelHealth(NotificationRouter.SlackChannel);

    public (int ConsecutiveFailures, string? LastError) GetGenericHealth() => ChannelHealth(NotificationRouter.GenericChannel);

    public (int ConsecutiveFailures, string? LastError) GetPagerDutyHealth() => ChannelHealth(NotificationRouter.PagerDutyChannel);

    /// <summary>One channel's worst destination: the highest failures in a row among the channel's destinations, with
    /// that destination's last error, or (0, null) when none of them is failing.</summary>
    private (int ConsecutiveFailures, string? LastError) ChannelHealth(string channel)
    {
        (int ConsecutiveFailures, string? LastError) worst = (0, null);
        foreach (var (key, health) in _destinationHealth)
        {
            var failures = Volatile.Read(ref health.Failures);
            if (key.Channel == channel && failures > worst.ConsecutiveFailures)
            {
                worst = (failures, health.LastError);
            }
        }

        return worst;
    }

    /// <summary>
    /// The failures in a row at which a webhook channel counts as failing (#4750), the count at which the channels'
    /// own logging goes quiet (first this-many at Error, then every 50th). Darling's "Notification Channel Failing"
    /// alert and Lite's tray notice both read it.
    /// </summary>
    public const int FailingChannelThreshold = 3;

    /// <summary>
    /// Every webhook destination's consecutive failures (#4750), count only: an error can carry the URL, which is the
    /// credential.
    /// <para>Settings destinations are always listed (<see cref="WebhookChannelFailureCount.RouteId"/> null), a route's
    /// while the route configures it. #8245: Email is one entry, since every route uses one relay (<see cref="EmailSendCore"/>). Routes are
    /// judged separately, keyed by <see cref="WebhookChannelFailureCount.Key"/>.</para>
    /// <para>A destination that is not <see cref="WebhookChannelFailureCount.Configured"/> is returned once with Configured
    /// false, then forgotten, so the read is not idempotent for it.</para>
    /// </summary>
    public IReadOnlyList<WebhookChannelFailureCount> GetChannelFailureCounts()
    {
        var counts = new List<WebhookChannelFailureCount>
        {
            DestinationFailureCount(NotificationRouter.TeamsChannel, null, TeamsConfigured),
            DestinationFailureCount(NotificationRouter.SlackChannel, null, SlackConfigured),
            DestinationFailureCount(NotificationRouter.GenericChannel, null, GenericConfigured),
            DestinationFailureCount(NotificationRouter.PagerDutyChannel, null, PagerDutyConfigured),
            DestinationFailureCount(NotificationRouter.EmailChannel, null, EmailSendCore.SmtpConfigured(_settings)),
        };

        var routes = _settings.NotificationRoutes;
        var configured = (routes ?? Array.Empty<NotificationRoute>())
            .Where(r => r is not null)
            .SelectMany(r => s_webhookChannels.Select(channel => (Channel: channel, RouteId: (int?)r.RouteId)))
            .Where(k => NotificationRouter.RouteConfiguresWebhookChannel(routes, k.RouteId!.Value, k.Channel));
        foreach (var (channel, routeId) in _destinationHealth.Keys
                     .Where(k => k.RouteId is not null)
                     .Union(configured)
                     .OrderBy(k => k.Channel, StringComparer.Ordinal)
                     .ThenBy(k => k.RouteId))
        {
            counts.Add(DestinationFailureCount(channel, routeId, NotificationRouter.RouteConfiguresWebhookChannel(routes, routeId!.Value, channel)));
        }

        return counts;
    }

    private static readonly string[] s_webhookChannels =
    {
        NotificationRouter.TeamsChannel, NotificationRouter.SlackChannel, NotificationRouter.GenericChannel, NotificationRouter.PagerDutyChannel,
    };

    /// <summary>One destination's entry for <see cref="GetChannelFailureCounts"/>: a configured destination reports its
    /// count; one that is gone reports its current count as unconfigured and is forgotten.</summary>
    private WebhookChannelFailureCount DestinationFailureCount(string channel, int? routeId, bool configured)
    {
        var key = (channel, routeId);
        if (configured)
        {
            var count = _destinationHealth.TryGetValue(key, out var health) ? Volatile.Read(ref health.Failures) : 0;
            return new WebhookChannelFailureCount(channel, count, Configured: true, routeId, Delivered: health?.Delivered == true);
        }

        var last = _destinationHealth.TryRemove(key, out var removed) ? removed.Failures : 0;
        return new WebhookChannelFailureCount(channel, last, Configured: false, routeId, Delivered: removed?.Delivered == true);
    }
}

/// <summary>
/// What <see cref="WebhookAlertService.TrySendWebhookAlertsAsync"/> did, with the first failing channel's error.
/// </summary>
/// <param name="Outcome">The outcome over the whole fan-out.</param>
/// <param name="SendError">The first failing channel's error, prefixed with its name. Only on
/// <see cref="AlertChannelOutcome.Failed"/>.</param>
/// <param name="Route">#3598: where each channel resolved to, for the history row. Null when never resolved.</param>
/// <param name="ChannelOutcomes">#4750: per channel by <see cref="NotificationRouter"/> name, when one was attempted.
/// Outcome only, never error text, which can name the URL.</param>
/// <param name="GenericDedupKey">#6718: the <c>{{dedup_key}}</c> the generic post rendered (#3313 filtered context),
/// null if not attempted. Recorded so the resolution renders the same key.</param>
/// <param name="PagerDutyDedupKey">The trigger's <c>dedup_key</c>, null if not attempted. Recorded so the resolve
/// closes the same incident.</param>
public readonly record struct WebhookFanoutResult(
    AlertChannelOutcome Outcome,
    string? SendError,
    NotificationRouteDecision? Route = null,
    IReadOnlyDictionary<string, AlertChannelOutcome>? ChannelOutcomes = null,
    string? GenericDedupKey = null,
    string? PagerDutyDedupKey = null)
{
    /// <summary>On <see cref="AlertChannelOutcome.Folded"/>, the roster tickets of the pairs it folded, else null.</summary>
    public IReadOnlyList<RosterTicket>? FoldedTickets { get; init; }

    /// <summary>Whether a channel delivered. At least one did; the rest may have failed, and each of those
    /// is on its own health counter.</summary>
    public bool Sent => Outcome == AlertChannelOutcome.Delivered;

    /// <summary>No webhook channel was consulted: none is configured, or the caller suppressed the whole
    /// fan-out.</summary>
    public static WebhookFanoutResult NotAttempted { get; } = new(AlertChannelOutcome.NotAttempted, null);

    /// <summary>A cooldown window was still open, so nothing was attempted.</summary>
    public static WebhookFanoutResult Throttled { get; } = new(AlertChannelOutcome.Throttled, null);

    /// <summary>The metric's per-fleet repeat budget folded this delivery onto a later one for the metric.</summary>
    public static WebhookFanoutResult Folded { get; } = new(AlertChannelOutcome.Folded, null);

    /// <summary>Delivered on at least one channel.</summary>
    public static WebhookFanoutResult Delivered { get; } = new(AlertChannelOutcome.Delivered, null);

    /// <summary>Attempted, and nothing delivered.</summary>
    public static WebhookFanoutResult Failed(string? error) => new(AlertChannelOutcome.Failed, error);
}
