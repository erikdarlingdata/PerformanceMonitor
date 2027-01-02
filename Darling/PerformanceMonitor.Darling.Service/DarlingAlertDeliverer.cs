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
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using AlertMetricClassifier = PerformanceMonitor.Common.AlertMetricClassifier;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Darling's <see cref="IAlertDeliverer"/>: <see cref="EmailSendCore"/> sends email (if SMTP is configured and outside
/// cooldown) and <see cref="WebhookAlertService"/> posts, then one <c>config_alert_log</c> row per fired alert whatever
/// the outcome, muted and no-channel (<see cref="AlertDelivery.ChannelNoneConfigured"/>) included. Throws only the
/// caller's cancellation.
/// <para>Disposition comes from <see cref="AlertDelivery.FromFanout"/> with <c>trayChannelPresent: false</c>: the service
/// is headless (#3169).</para>
/// <para>Delivery mode is <see cref="AlertDeliveryModeResolver"/> over the per-server override (#1236) and
/// <see cref="DarlingAlertSettings.DeliveryMode"/>. Per-event mode splits incidents
/// (<see cref="PerEventNotification.Split"/>, capped at <see cref="DarlingAlertSettings.PerEventMax"/>).</para>
/// </summary>
public sealed class DarlingAlertDeliverer : IAlertDeliverer, IAlertResolutionSender
{
    private static readonly AlertBranding s_branding = new(
        "Performance Monitor Darling",
        /* Headless: no snooze-hint footer (Lite's points at its Settings window). */
        null);

    /// <summary>The branding this service feeds the shared email/template/webhook renderers.</summary>
    public static AlertBranding Branding => s_branding;

    private readonly IAlertHistoryStore _historyStore;
    private readonly EmailSendCore _core;
    private readonly WebhookAlertService _webhooks;
    private readonly ILogger _logger;
    private readonly DarlingAlertSettings _settings;
    private readonly Func<string, AlertNotificationMode?> _resolveServerOverride;
    private readonly InvestigationDispatcher? _investigations;
    private readonly Func<AlertMuteContext, bool>? _isAlertMuted;
    private readonly Func<AlertMuteContext, string?>? _digestWindowReason;
    private readonly Func<DateTime> _utcNow;

    /// <summary>When this deliverer was built, at the precision history stores: every fire since is in memory.</summary>
    private readonly DateTime _startedAtUtc;

    /* #5825: where each open alert's delivered fires went, keyed (server key, firing metric name, and the subject for a
       metric whose subjects clear one at a time, #13440), so its clear goes to
       those destinations and nowhere else. Written after a fire reaches at least one channel, removed by the clear. The
       fires from before this deliverer was built come from history (ReadDeliveredFireAsync). Guarded by its own lock. */
    private readonly Dictionary<(string ServerKey, string MetricName, string? Subject), DeliveredFire> _deliveredFires = new();

    /// <param name="resolveServerOverride">
    /// Maps <see cref="AlertOutcome.ServerKey"/> to the server's <see cref="MonitoredServer.AlertDeliveryModeOverride"/>.
    /// Null means inherit <see cref="DarlingAlertSettings.DeliveryMode"/>.
    /// </param>
    /// <param name="investigationDispatcher">
    /// #5632: called once per history row, before the channels post (#5821), so an agent-routed alert opens or joins an
    /// investigation the webhook can carry. Null dispatches nothing.
    /// </param>
    /// <param name="isAlertMuted">The mute check for each message of a Per-event split (#14641) and before a resolution is sent
    /// (#5825). Null mutes none.</param>
    /// <param name="utcNow">#5825: the clock for fire and clear times. Null is the system clock.</param>
    /// <param name="digestWindowReason">#14641: the digest rules' check for each message of a Per-event split. Null holds none.</param>
    public DarlingAlertDeliverer(
        DarlingAlertSettings settings,
        IAlertHistoryStore historyStore,
        WebhookAlertService webhookAlertService,
        ILogger logger,
        Func<string, AlertNotificationMode?>? resolveServerOverride = null,
        InvestigationDispatcher? investigationDispatcher = null,
        Func<AlertMuteContext, bool>? isAlertMuted = null,
        Func<DateTime>? utcNow = null,
        Func<AlertMuteContext, string?>? digestWindowReason = null)
    {
        _isAlertMuted = isAlertMuted;
        _digestWindowReason = digestWindowReason;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _startedAtUtc = AlertHistoryEscalationSeed.TruncateToMicroseconds(_utcNow());
        _investigations = investigationDispatcher;
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _historyStore = historyStore ?? throw new ArgumentNullException(nameof(historyStore));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _resolveServerOverride = resolveServerOverride ?? (_ => null);
        _core = new EmailSendCore(settings, historyStore, webhookAlertService, s_branding, logger);
        _webhooks = webhookAlertService;
    }

    /// <summary>
    /// Closes the PagerDuty incident an external alert's fire opened (#5654), and posts nowhere else. See
    /// <see cref="WebhookAlertService.TrySendPagerDutyResolveAsync"/>: it sends only with PagerDuty auto-resolve on.
    /// </summary>
    public Task<AlertChannelOutcome> TryResolvePagerDutyAsync(
        string firingMetric, string serverName, string serverKey, string? detailText,
        IReadOnlyCollection<AlertSeverityLevel?> firedSeverities, CancellationToken cancellationToken = default) =>
        _webhooks.TrySendPagerDutyResolveAsync(firingMetric, serverName, serverKey, detailText, firedSeverities, cancellationToken);

    public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
        DeliverAndReportAsync(outcome, cancellationToken);

    /// <summary>
    /// The delivery, reporting its disposition (#3580). Every send goes through here.
    /// <para>A combined send returns the <see cref="AlertDelivery"/> the history row was written with. A Per-event split
    /// returns <see cref="FailedSendBackoff.ReportForSplit"/>'s pick (#4822), a held one when the cooldown held all.</para>
    /// <para>The daily documents carry no <see cref="AlertContext.Incidents"/> on purpose, so per-event splitting and the
    /// incident filter never touch them (#3834).</para>
    /// <para>A throw outside the channels answers <see cref="AlertDelivery.DelivererFailed"/> (#8246), so the engine
    /// retries.</para>
    /// </summary>
    public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
    {
        if (outcome is null)
        {
            throw new ArgumentNullException(nameof(outcome));
        }

        /* #5320 (part of #4348): the statement filter runs at this choke point, so a caller that hands an outcome
           straight here (the PostgreSQL families, the self alerts, the custom alert rules) is filtered like an
           engine alert. An outcome AlertEngine.FireAsync already filtered is remembered by the filter and passes
           through untouched, so nothing is judged twice. Never throws. */
        outcome = AlertStatementFilter.Apply(outcome);

        try
        {
            /* #1236/#1141: a per-server override wins over the global mode; Per-event splits an
               incident-carrying alert into one send+row per distinct incident (capped, "+N more"). */
            var mode = AlertDeliveryModeResolver.Resolve(_resolveServerOverride(outcome.ServerKey), _settings.DeliveryMode);
            /* #7086: a held fire is one digest row, whatever the mode: the Per-event split is a paging mechanism. */
            if (PerEventNotification.Splits(mode, outcome.Context) && !(outcome.Hold is not null && !outcome.Muted))
            {
                var deliveries = new List<AlertDelivery?>();
                foreach (var message in PerEventNotification.Split(outcome.Context, _settings.PerEventMax))
                {
                    var messageText = PerEventNotification.DetailText(outcome.Context, outcome.DetailText, message);
                    var judged = outcome.Muted ? outcome : JudgeMessage(outcome, messageText);

                    /* Per-incident card: message.CurrentValue is the incident's occurrence count. The row's numeric is the alert's
                       measurement (#8246): the engine reads the newest open row's value back as the level it last announced, so the history
                       shows the value the threshold was judged against. message.NumericValue, the incident's count, is the row's numeric only
                       for an alert with no measurement of its own (#1830: the overflow "+N more" text is unparseable and recorded 0). */
                    deliveries.Add(await SendAndRecordAsync(
                        judged, message.CurrentValue, message.Context, messageText,
                        numericCurrentValue: outcome.NumericCurrentValue ?? message.NumericValue, numericThresholdValue: outcome.NumericThresholdValue,
                        deliveryMode: mode, cancellationToken: cancellationToken));
                }

                /* N sends, N rows: the split reports the one delivery the engine acts on (#4822). */
                return FailedSendBackoff.ReportForSplit(deliveries);
            }

            /* Summary mode, or an alert with no incidents (CPU/low-disk/jobs): one combined send+row, unchanged. */
            return await SendAndRecordAsync(
                outcome, outcome.CurrentValue, outcome.Context, outcome.DetailText,
                outcome.NumericCurrentValue, outcome.NumericThresholdValue,
                deliveryMode: mode, cancellationToken: cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Alert delivery failed for {Metric} on {Server}: {Message}",
                outcome.MetricName, outcome.ServerName, ex.Message);
            return AlertDelivery.DelivererFailed(ex.Message);
        }
    }

    /// <summary>
    /// #14641: one message of a Per-event split, judged by the mute and digest rules on its own text. The engine judged the
    /// whole alert, where a scoped rule must match every incident. A check that throws mutes nothing.
    /// </summary>
    private AlertOutcome JudgeMessage(AlertOutcome outcome, string? messageText)
    {
        try
        {
            var judgment = MuteJudgment.Judge(_isAlertMuted ?? (_ => false), _digestWindowReason, MuteJudgment.ContextFor(
                outcome.ServerName, outcome.ServerKey, outcome.MetricName, messageText, outcome.Context?.External?.Source));
            return outcome with { Muted = judgment.Muted, Hold = judgment.Hold };
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Mute check for one event of {Metric} on {Server} failed: {Message}",
                outcome.MetricName, outcome.ServerName, ex.Message);
            return outcome;
        }
    }

    /// <summary>
    /// Sends one message and writes exactly one <c>config_alert_log</c> row for it (once per Summary alert, once per split
    /// incident). Muted alerts skip both channels but still record.
    /// </summary>
    /// <param name="deliveryMode">
    /// The resolved mode, forwarded for #3430's per-metric repeat ceiling. Split messages must not be aggregated.
    /// </param>
    /// <param name="cancellationToken">
    /// #4752: handed to webhook posts so a stopping service does not wait on a dead endpoint. A cancel throws before any row
    /// is written. A post that merely times out is that channel's failure and the row is still written.
    /// </param>
    /// <returns>The disposition the history row was written with (#3580).</returns>
    private async Task<AlertDelivery> SendAndRecordAsync(
        AlertOutcome outcome, string currentValue, AlertContext? context, string? detailText,
        double? numericCurrentValue, double? numericThresholdValue, AlertNotificationMode deliveryMode,
        CancellationToken cancellationToken)
    {
        /* #2090: the fire site's severity rode AlertOutcome.Severity but the channel builders read only Context.SeverityOverride, so a
           self-alert (fired with Context: null) rendered INFO-blue in Teams, Slack, PagerDuty and webhooks while its log line said
           Critical. Fold the severity into the context here, once, upstream of every channel. ??= keeps an explicit override a context
           builder set. The serializer carries the property as the row's Severity member (#3539 A8e), so history reads the fired tier. */
        if (outcome.Severity is not null)
        {
            context ??= new AlertContext();
            context.SeverityOverride ??= outcome.Severity;
        }

        /* #8525: a recovery delivered as an alert of its own ("Server Restored", "AG Replica Reconnected") is routed at the tier
           the firing it closes was delivered at, read from the episode's delivered fire: this process's record first, else the
           firing's open history rows. Route-only: SeverityOverride stays null, so the recovery still renders RESOLVED. With no
           record (nothing delivered, or a firing that carried no tier), the send falls back to the firing's own tierless rule. */
        if (AlertFamily.RecoveryPairs.TryGetValue(outcome.MetricName, out var closedFiring)
            && await FiredRouteTierAsync(outcome.ServerKey, closedFiring, outcome.MetricName, context?.AgReplicaIdentity ?? "", cancellationToken) is { } firedTier)
        {
            context ??= new AlertContext();
            context.RouteSeverity = firedTier;
        }

        /* #5642: the sample-age line rides the history row's detail_text and every channel's prose exactly
           once, whichever way the engine built the text; the context JSON below carries the typed field. */
        detailText = AlertDetailText.WithSampleAge(detailText, context);

        /* #7086: the evaluator held this fire back from paging. Nothing is sent, no investigation request is opened,
           and NoteDeliveredFire is not called: a held fire is not a delivered page, so its clear owes no close. The row
           is the digest disposition with the reason on its routing record. A mute rule wins: a muted and held fire
           falls through and records as muted. */
        if (outcome.Hold is { } hold && !outcome.Muted)
        {
            context ??= new AlertContext();
            context.Routing = hold.ToRouting();
            var held = AlertDelivery.RoutedToDigest();
            await _historyStore.RecordAlertAsync(new AlertHistoryRecord(
                outcome.ServerKey, outcome.ServerName, outcome.MetricName,
                currentValue, outcome.ThresholdValue,
                numericCurrentValue, numericThresholdValue,
                held,
                false, detailText, AlertContextSerializer.Serialize(context))
            {
                AlertTimeUtc = AlertHistoryEscalationSeed.TruncateToMicroseconds(DateTime.UtcNow),
            });
            return held;
        }

        /* #5632: the row's time is stamped once, here, so the investigation link names this exact row. #5821: the request is opened or joined
           before the channels post, so the generic webhook's {{investigation_json}} can carry it, per row (a Per-event split comes through
           once per incident). A muted alert, a report, a recovery or an alert with no agent route opens nothing, and the dispatcher never
           throws. The history row is written after the send, so the link rows carry the values it will store. */
        var alertTimeUtc = AlertHistoryEscalationSeed.TruncateToMicroseconds(DateTime.UtcNow);
        var investigationJson = _investigations is null
            ? null
            : await _investigations.OpenForWebhookAsync(
                outcome.ServerKey, outcome.ServerName, outcome.MetricName, outcome.Muted, alertTimeUtc, context,
                facts: InvestigationDispatcher.Facts(
                    currentValue, numericCurrentValue, outcome.ThresholdValue, numericThresholdValue, outcome.Muted, detailText,
                    context is not null ? AlertContextSerializer.Serialize(context) : null),
                cancellationToken: cancellationToken);

        /* Muted alerts skip both channels but still record below (Lite's EmailAlertService). outcome.DisplayName (a custom rule's
           name, null for built-ins) renders in titles in place of the "Custom:<id>" metric name, which stays the cooldown, history and
           mute key. detailText is the prose recorded as the row's detail_text (#3297), so the channels get the remedy. */
        var result = await _core.TrySendAsync(
            outcome.MetricName, outcome.ServerName, currentValue, outcome.ThresholdValue,
            outcome.ServerKey, context, attemptChannels: !outcome.Muted, detailText: detailText,
            displayName: outcome.DisplayName, deliveryMode: deliveryMode, cancellationToken: cancellationToken,
            investigationJson: investigationJson);

        /* trayChannelPresent: false — this is the HEADLESS service. It has no tray icon and no toast
           code, so the taxonomy's "tray" fallback (which is Lite's, and truthful there) would assert a UI
           event that cannot occur here. Without a channel configured a fired alert is reported as
           "unconfigured", which is the state an operator can act on. */
        var delivery = AlertDelivery.FromFanout(result, outcome.Muted, trayChannelPresent: false);

        /* #5825: remember where a delivered fire went, so its clear can follow it there. */
        NoteDeliveredFire(outcome, currentValue, context, detailText, result);

        /* #3598: the ledger says where the post went. The send core reports the routing decision the fan-out used, resolved once after
           the cooldown, and it rides the row's context_json as the trailing Route member with no schema change. Null when no channel
           reached resolution (throttled, folded, muted, unconfigured). The context is created here if the alert had none, as #2090 does.

           #4750: the record also says what each channel's send did. Only the outcome word is stored, because a webhook error can carry
           its endpoint's URL, so the reason stays in send_error and out of the context. */
        if (result.Route is { } route)
        {
            context ??= new AlertContext();
            /* #6718: the generic post's rendered {{dedup_key}} rides its destination, so a resolution after a restart closes
               the key the receiver opened. The row's incidents are unfiltered (#3313) and cannot give that key back. */
            context.Route = route.ToDto(result.ChannelOutcomes, result.GenericDedupKey, result.PagerDutyDedupKey);
        }

        /* Always log the alert, regardless of channel status (EmailAlertService.cs:82-94). */
        string? contextJson = context is not null ? AlertContextSerializer.Serialize(context) : null;
        if (outcome.Subject is { } subject)
        {
            contextJson = AlertResolutionRecords.FireContextJson(contextJson, subject);
        }

        var record = new AlertHistoryRecord(
            outcome.ServerKey, outcome.ServerName, outcome.MetricName,
            currentValue, outcome.ThresholdValue,
            numericCurrentValue, numericThresholdValue,
            delivery,
            outcome.Muted, detailText, contextJson)
        {
            AlertTimeUtc = alertTimeUtc,
            /* #7076: a store-wide alert keyed by job or policy stores its exact key, so a restart finds its own open row. */
            AlertKey = DarlingSelfAlertEvaluator.StoredAlertKey(outcome.ServerKey, outcome.MetricName),
        };
        await _historyStore.RecordAlertAsync(record);

        return delivery;
    }

    /// <summary>The channels in fan-out order, so a resolution's channel list reads the same way every time.</summary>
    private static readonly string[] s_channelOrder =
    {
        NotificationRouter.TeamsChannel, NotificationRouter.SlackChannel, NotificationRouter.GenericChannel,
        NotificationRouter.PagerDutyChannel, NotificationRouter.EmailChannel,
    };

    /// <summary>One open alert's delivered fires (#5825): when the first one went out, the last value sent, the triage link
    /// the first carried, each channel's destination and the route that supplied it, and the PagerDuty incidents opened.</summary>
    private sealed class DeliveredFire
    {
        public DeliveredFire(DateTime firedAtUtc) => FiredAtUtc = LastFiredAtUtc = firedAtUtc;

        public DateTime FiredAtUtc { get; }

        public DateTime LastFiredAtUtc { get; set; }

        /// <summary>#8525: the tier the newest delivered fire went out at, as its site graded it (null when the site passed none), per
        /// replica identity (<see cref="AlertContext.AgReplicaIdentity"/>; the empty key for the server pair, whose incident is the
        /// server). The AG pair is one incident per replica, so each reconnect reads and drops its own replica's tier.</summary>
        public Dictionary<string, AlertSeverityLevel?> FiredTiers { get; } = new(StringComparer.Ordinal);

        public string LastValue { get; set; } = "";

        public string? TriageUrl { get; set; }

        /// <summary>One delivered detail text for each set of values that a mute rule is judged against, by <see cref="DetailTextKey"/>.
        /// Per-event mode sends one message for each incident, and a later fire can name another database or query, so an episode
        /// can hold several texts. A rule stops the clear only when it covers all of them.</summary>
        public Dictionary<string, string?> DetailTexts { get; } = new(StringComparer.Ordinal);

        /// <summary>The values that a mute rule reads from a text (<see cref="AlertMuteContext.PopulateFromDetailText"/>). The dedup key
        /// cannot stand in for them: one query in two databases has one key, and so has one deadlock shape with two victims.</summary>
        public static string DetailTextKey(string? detailText, string metricName)
        {
            var read = new AlertMuteContext();
            read.PopulateFromDetailText(detailText, metricName);
            return JsonSerializer.Serialize(new { read.Events, read.DatabaseName, read.QueryText, read.WaitType, read.JobName, read.ClientAppName });
        }

        /// <summary>Every destination each channel was fired to during the episode, each once (#6928). A severity filter can send a
        /// Warning fire and the Critical fire after it to different routes, and the clear owes each of them its close.</summary>
        public Dictionary<string, List<(string Destination, int? RouteId)>> Channels { get; } = new(StringComparer.Ordinal);

        public void AddDestination(string channel, string destination, int? routeId)
        {
            if (!Channels.TryGetValue(channel, out var list))
            {
                Channels[channel] = list = new List<(string Destination, int? RouteId)>();
            }

            if (!list.Contains((destination, routeId)))
            {
                list.Add((destination, routeId));
            }
        }

        public HashSet<string> PagerDutyDedupKeys { get; } = new(StringComparer.Ordinal);

        /// <summary>The <c>{{dedup_key}}</c> the generic webhook's fires rendered (#6718), which its resolution renders again so
        /// the receiver closes what the fire opened. Not the PagerDuty keys: the generic token ignores the auto-resolve flag.</summary>
        public HashSet<string> GenericDedupKeys { get; } = new(StringComparer.Ordinal);

        /// <summary>Channels a fire read back from history reached through a route that is gone or disabled now: no
        /// destination to send to, and the row's outcome says so.</summary>
        public List<string> RouteGoneChannels { get; } = new();

        /// <summary>One record for the clear of a whole metric: the first fire's time and link (or <paramref name="opening"/>'s),
        /// the newest fire's value, and every text, destination and key.</summary>
        public static DeliveredFire Merge(IReadOnlyList<DeliveredFire> fires, DeliveredFire? opening = null)
        {
            var first = opening ?? fires.MinBy(f => f.FiredAtUtc)!;
            var newest = fires.MaxBy(f => f.LastFiredAtUtc)!;
            var merged = new DeliveredFire(first.FiredAtUtc)
            {
                LastFiredAtUtc = newest.LastFiredAtUtc,
                TriageUrl = first.TriageUrl,
                LastValue = newest.LastValue,
            };
            foreach (var fire in fires.OrderBy(f => f.LastFiredAtUtc))
            {
                foreach (var (message, text) in fire.DetailTexts)
                {
                    merged.DetailTexts[message] = text;
                }

                foreach (var (channel, reached) in fire.Channels)
                {
                    foreach (var (destination, routeId) in reached)
                    {
                        merged.AddDestination(channel, destination, routeId);
                    }
                }

                merged.PagerDutyDedupKeys.UnionWith(fire.PagerDutyDedupKeys);
                merged.GenericDedupKeys.UnionWith(fire.GenericDedupKeys);
                merged.RouteGoneChannels.AddRange(fire.RouteGoneChannels.Except(merged.RouteGoneChannels));
            }

            return merged;
        }

        /// <summary>Adds the open fires from before the restart to <paramref name="held"/>. A stored fire's address is its route's
        /// current one, so an address <paramref name="held"/> reached stands. The time and link are <paramref name="held"/>'s: an
        /// alert that ended while the service was down writes no clear, so a stored fire can belong to an ended episode.</summary>
        public static DeliveredFire MergeStored(DeliveredFire stored, DeliveredFire held)
        {
            foreach (var (channel, reached) in held.Channels)
            {
                if (stored.Channels.TryGetValue(channel, out var list))
                {
                    list.RemoveAll(s => reached.Any(h => h.RouteId == s.RouteId));
                }
            }

            return Merge(new[] { stored, held }, opening: held);
        }
    }

    /// <summary>Takes the delivered fires <paramref name="resolution"/> closes out of memory: its subject's, or every one of the
    /// metric's when it names no subject (#13440). Null when memory holds none.</summary>
    private DeliveredFire? TakeDeliveredFire(AlertResolution resolution)
    {
        lock (_deliveredFires)
        {
            if (resolution.Subject is { } subject)
            {
                _deliveredFires.Remove((resolution.ServerKey, resolution.MetricName, subject), out var own);
                return own;
            }

            var taken = new List<DeliveredFire>();
            foreach (var key in _deliveredFires.Keys
                         .Where(k => k.ServerKey == resolution.ServerKey && k.MetricName == resolution.MetricName).ToList())
            {
                _deliveredFires.Remove(key, out var fire);
                taken.Add(fire!);
            }

            return taken.Count switch { 0 => null, 1 => taken[0], _ => DeliveredFire.Merge(taken) };
        }
    }

    /// <summary>
    /// Records where a fire that reached at least one channel went (#5825). The closing edge of a recovery pair ("Server
    /// Restored", "AG Replica Reconnected") is delivered as an alert of its own and closes nothing here. Repeats of an open alert
    /// add their channels, and the episode keeps its first fire's time and triage link.
    /// </summary>
    private void NoteDeliveredFire(
        AlertOutcome outcome, string currentValue, AlertContext? context, string? detailText, EmailFanoutResult result)
    {
        if (outcome.Muted || result.Route is not { } route || result.ChannelOutcomes is not { } outcomes
            || AlertFamily.RecoveryPairs.ContainsKey(outcome.MetricName))
        {
            return;
        }

        var delivered = new List<(string Channel, string Destination, int? RouteId)>();
        foreach (var destination in route.All)
        {
            if (!outcomes.TryGetValue(destination.Channel, out var sent) || sent != AlertChannelOutcome.Delivered)
            {
                continue;
            }

            /* Email falls back to the parent's list when no route names recipients, as the send itself does. */
            var where = destination.Destination
                ?? (destination.Channel == NotificationRouter.EmailChannel ? _settings.SmtpRecipients : null);
            if (!string.IsNullOrWhiteSpace(where))
            {
                delivered.Add((destination.Channel, where, destination.RouteId));
            }
        }

        if (delivered.Count == 0)
        {
            return;
        }

        var now = _utcNow();
        var serverId = string.IsNullOrEmpty(outcome.ServerKey) ? outcome.ServerName : outcome.ServerKey;
        /* The key the PagerDuty trigger carried, from the filtered context, so the resolve closes the incident it opened and
           the triage link names it. Derived from this unfiltered context only when PagerDuty was not sent, for the link. */
        var dedupKey = result.PagerDutyDedupKey
            ?? WebhookAlertService.DerivePagerDutyDedupKeyForSend(serverId, outcome.MetricName, context, _settings);
        /* #6718: the key the generic post rendered, from the filtered context, not one derived again from this unfiltered one. */
        var genericDedupKey = result.GenericDedupKey;
        lock (_deliveredFires)
        {
            var key = (outcome.ServerKey, outcome.MetricName, outcome.Subject);
            if (!_deliveredFires.TryGetValue(key, out var fire))
            {
                fire = new DeliveredFire(now)
                {
                    TriageUrl = TriageLink.Build(_settings.TriageBaseUrl, outcome.ServerName, outcome.ServerKey, outcome.MetricName, now, dedupKey),
                };
                _deliveredFires[key] = fire;
            }

            fire.LastFiredAtUtc = now;
            fire.LastValue = currentValue;
            fire.DetailTexts[DeliveredFire.DetailTextKey(detailText, outcome.MetricName)] = detailText;
            fire.FiredTiers[context?.AgReplicaIdentity ?? ""] = context?.SeverityOverride;
            foreach (var (channel, where, routeId) in delivered)
            {
                fire.AddDestination(channel, where, routeId);
                if (channel == NotificationRouter.PagerDutyChannel)
                {
                    fire.PagerDutyDedupKeys.Add(dedupKey);
                }
                else if (channel == NotificationRouter.GenericChannel && genericDedupKey is not null)
                {
                    fire.GenericDedupKeys.Add(genericDedupKey);
                }
            }
        }
    }

    /// <summary>
    /// Sends an alert's clear to the destinations its delivered fire reached, then writes the resolution row (#5825).
    /// <para>Only channels a delivered fire of the same alert (server key and metric) reached, and only where
    /// <see cref="NotificationRouteResolutions.SendsResolutions"/> allows the route. PagerDuty follows
    /// <c>pagerduty_auto_resolve</c> alone. No delivered fire (muted, digest, throttled, unconfigured) sends nothing.</para>
    /// <para>A matching mute rule stops the clear (row says <c>muted</c>). "Server Unreachable" and "AG Replica
    /// Disconnected" close through their own recovery alert.</para>
    /// </summary>
    public async Task DeliverResolutionAsync(
        AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(resolution);
        options ??= AlertResolutionSendOptions.Default;
        /* #6003: the row's context carries the firing metric (Resolves) beside the caller's own context, on every path:
           sent, muted, digested, throttled or with resolutions off. The investigation resolved detector reads it. */
        var record = DarlingSelfAlertEvaluator.BuildResolutionRecord(resolution, options.ContextJson);

        try
        {
            record = await SendResolutionAsync(resolution, record, options, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Alert resolution send failed for {Metric} on {Server}: {Message}",
                resolution.MetricName, resolution.ServerName, ex.Message);
        }

        await _historyStore.RecordAlertAsync(record);
    }

    /// <summary>
    /// #6003, D8: the human channels of <paramref name="route"/> a notice can go to: Teams, Slack and email, each where the
    /// route has a destination and does not turn the channel off. The generic webhook is the agent's channel and PagerDuty
    /// would open an incident nothing resolves.
    /// </summary>
    public static IReadOnlyList<(string Channel, string Destination)> NoticeTargets(NotificationRoute route)
    {
        ArgumentNullException.ThrowIfNull(route);
        var targets = new List<(string Channel, string Destination)>();
        if (!route.Enabled)
        {
            return targets;
        }

        void Add(string channel, string destination)
        {
            if (!string.IsNullOrWhiteSpace(destination) && !route.IsOffFor(channel))
            {
                targets.Add((channel, destination));
            }
        }

        Add(NotificationRouter.EmailChannel, route.SmtpRecipients);
        Add(NotificationRouter.TeamsChannel, route.TeamsUrl);
        Add(NotificationRouter.SlackChannel, route.SlackUrl);
        return targets;
    }

    /// <summary>
    /// #6003, D8: sends one notice to each of <paramref name="targets"/> and answers the channels that took it. Never throws
    /// for a channel's failure, which is logged.
    /// </summary>
    public async Task<IReadOnlyList<string>> SendNoticeAsync(
        IReadOnlyList<(string Channel, string Destination)> targets, string title, string serverName, string currentValue,
        string detail, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(targets);
        var delivered = new List<string>();
        foreach (var (channel, destination) in targets)
        {
            var error = channel == NotificationRouter.EmailChannel
                ? await _core.TrySendNoticeEmailAsync(destination, title, serverName, currentValue, detail)
                : await _webhooks.TrySendNoticeAsync(channel, destination, title, serverName, currentValue, detail, cancellationToken);
            if (error is null)
            {
                delivered.Add(channel);
            }
            else
            {
                _logger.LogWarning("Notice {Title} on {Server} was not sent to {Channel}: {Error}", title, serverName, channel, error);
            }
        }

        return delivered;
    }

    private async Task<AlertHistoryRecord> SendResolutionAsync(
        AlertResolution resolution, AlertHistoryRecord record, AlertResolutionSendOptions options,
        CancellationToken cancellationToken)
    {
        if (AlertFamily.RecoveryPairs.Values.Contains(resolution.MetricName, StringComparer.Ordinal))
        {
            TakeDeliveredFire(resolution);
            return record;
        }

        var fire = TakeDeliveredFire(resolution);
        if (resolution.ReachedNobody)
        {
            return record;
        }

        /* #13586: an alert can fire on both sides of a restart. Memory holds the fires since it, and history gives the earlier
           ones that no clear has closed. With none in memory, history answers for all of them. */
        var stored = await ReadDeliveredFireAsync(resolution, fire is null ? null : _startedAtUtc, cancellationToken);
        if (stored is not null)
        {
            fire = fire is null ? stored : DeliveredFire.MergeStored(stored, fire);
        }

        if (fire is null)
        {
            return record;
        }

        var flags = _settings.ResolutionFlags;
        var routes = _settings.NotificationRoutes;
        var targets = new List<(string Channel, string Destination)>();
        var routeGone = new List<string>();
        foreach (var channel in s_channelOrder)
        {
            if (!fire.Channels.TryGetValue(channel, out var reachedList))
            {
                continue;
            }

            /* #6928: a severity filter can fire one channel to different destinations during an episode, so each is closed. */
            foreach (var reached in reachedList)
            {
                /* The route that carried the fire, as it is now. Deleted or disabled since the fire: the same answer as the
                   history path below (#5855 review), so the clear goes nowhere on that destination and the row says why. */
                var route = RouteNow(reached.RouteId, routes, out var gone);
                if (gone)
                {
                    if (!fire.RouteGoneChannels.Contains(channel))
                    {
                        fire.RouteGoneChannels.Add(channel);
                    }

                    continue;
                }

                if (channel == NotificationRouter.PagerDutyChannel
                    && (!options.ClosePagerDuty || fire.PagerDutyDedupKeys.Count == 0))
                {
                    continue;
                }

                if (NotificationRouteResolutions.SendsResolutions(route, channel, flags)
                    && !targets.Contains((channel, reached.Destination)))
                {
                    targets.Add((channel, reached.Destination));
                }
            }
        }

        /* A channel whose route was deleted or disabled since the fire (found above from memory, or read back from history)
           has no destination now. Nothing goes there, and the row says why, where the channel's own setting would have sent
           the clear. */
        foreach (var channel in s_channelOrder)
        {
            if (fire.RouteGoneChannels.Contains(channel)
                && (channel != NotificationRouter.PagerDutyChannel || options.ClosePagerDuty)
                && NotificationRouteResolutions.SendsResolutions(null, channel, flags))
            {
                routeGone.Add(channel);
            }
        }

        if (targets.Count == 0 && routeGone.Count == 0)
        {
            return record;
        }

        var channels = string.Join(",", s_channelOrder.Where(c => targets.Any(t => t.Channel == c) || routeGone.Contains(c)));
        /* One clear closes every message of the fire, so a rule stops it only when it covers each of them. */
        if (fire.DetailTexts.Values.DefaultIfEmpty().All(text => IsMuted(resolution, options, text)))
        {
            _logger.LogInformation("Alert resolution for {Metric} on {Server} muted by a mute rule",
                resolution.MetricName, resolution.ServerName);
            return record with
            {
                Delivery = AlertDelivery.FromFanout(
                    new EmailFanoutResult(AlertChannelOutcome.NotAttempted, null, AlertChannelOutcome.NotAttempted, null, true),
                    muted: true, trayChannelPresent: false),
                Muted = true,
                ResolutionChannels = channels,
                ResolutionOutcome = "muted",
            };
        }

        var clearedAt = _utcNow();
        var facts = new AlertResolutionFacts(
            resolution.Headline, resolution.MetricName, resolution.ServerName, fire.FiredAtUtc, clearedAt, fire.LastValue,
            resolution.Message, fire.TriageUrl, resolution.NotRechecked);
        var detail = facts.DetailText();
        var serverId = string.IsNullOrEmpty(resolution.ServerKey) ? resolution.ServerName : resolution.ServerKey;
        var outcomes = new Dictionary<string, AlertChannelOutcome>(StringComparer.Ordinal);
        string? emailError = null;
        string? webhookError = null;
        foreach (var (channel, destination) in targets)
        {
            string? error;
            if (channel == NotificationRouter.EmailChannel)
            {
                error = await _core.TrySendResolutionEmailAsync(destination, facts);
                emailError ??= error;
            }
            else if (channel == NotificationRouter.PagerDutyChannel)
            {
                error = null;
                foreach (var dedupKey in fire.PagerDutyDedupKeys)
                {
                    var sendError = await _webhooks.TrySendPagerDutyResolveAsync(
                        destination, dedupKey, resolution.MetricName, resolution.ServerName, serverId, detail, cancellationToken);
                    error ??= sendError;
                }
            }
            else if (channel == NotificationRouter.GenericChannel && fire.GenericDedupKeys.Count > 0)
            {
                /* #6718: one resolution post per key the fire's posts rendered, as the PagerDuty close does per incident. Usually one. */
                error = null;
                foreach (var dedupKey in fire.GenericDedupKeys)
                {
                    var sendError = await _webhooks.TrySendResolutionAsync(
                        channel, destination, facts, serverId, dedupKey, cancellationToken);
                    error ??= sendError;
                }
            }
            else
            {
                /* Teams and Slack carry no key. A generic fire with no recorded key lands here and the send reports it. */
                error = await _webhooks.TrySendResolutionAsync(channel, destination, facts, serverId, genericDedupKey: null, cancellationToken);
            }

            /* A channel with several destinations is Failed when any of them failed. */
            if (error is not null || !outcomes.ContainsKey(channel))
            {
                outcomes[channel] = error is null ? AlertChannelOutcome.Delivered : AlertChannelOutcome.Failed;
            }

            if (error is not null && channel != NotificationRouter.EmailChannel)
            {
                webhookError ??= $"{channel}: {error}";
            }
        }

        var webhookOutcomes = outcomes.Where(o => o.Key != NotificationRouter.EmailChannel).Select(o => o.Value).ToList();
        var fanout = new EmailFanoutResult(
            outcomes.GetValueOrDefault(NotificationRouter.EmailChannel, AlertChannelOutcome.NotAttempted), emailError,
            webhookOutcomes.Contains(AlertChannelOutcome.Delivered) ? AlertChannelOutcome.Delivered
                : webhookOutcomes.Contains(AlertChannelOutcome.Failed) ? AlertChannelOutcome.Failed
                : AlertChannelOutcome.NotAttempted,
            webhookError, AnyChannelConfigured: true);
        var failed = outcomes.Where(o => o.Value == AlertChannelOutcome.Failed).Select(o => o.Key).ToList();
        /* Channel names only: a webhook's error text can carry its URL, so the reason stays in send_error. */
        var outcome = new List<string>();
        if (failed.Count > 0)
        {
            outcome.Add("failed: " + string.Join(",", failed));
        }

        if (routeGone.Count > 0)
        {
            outcome.Add("route deleted or disabled: " + string.Join(",", routeGone));
        }

        return record with
        {
            Delivery = targets.Count == 0
                ? AlertDelivery.NoChannelApplies()
                : AlertDelivery.FromFanout(fanout, muted: false, trayChannelPresent: false),
            ResolutionSentAtUtc = outcomes.ContainsValue(AlertChannelOutcome.Delivered)
                ? AlertHistoryEscalationSeed.TruncateToMicroseconds(clearedAt)
                : null,
            ResolutionChannels = channels,
            ResolutionOutcome = outcome.Count == 0 ? "sent" : string.Join("; ", outcome),
        };
    }

    /// <summary>
    /// #8525: the tier the open firing was delivered at, for routing its recovery. An AG replica is one incident, so the
    /// record is keyed by <paramref name="identity"/> (<see cref="AlertContext.AgReplicaIdentity"/>, empty for the server
    /// pair). After a restart history answers, but only when every open row agrees. Null routes as tierless. Throws only the
    /// caller's cancellation.
    /// </summary>
    private async Task<AlertSeverityLevel?> FiredRouteTierAsync(
        string serverKey, string firing, string recovery, string identity, CancellationToken cancellationToken)
    {
        lock (_deliveredFires)
        {
            /* #12577: under auto-resolve an AG replica is one incident whichever server saw it, so another server's record
               answers when this one has none. */
            var anyServer = identity.Length > 0 && _settings.PagerDutyAutoResolve;
            var keys = _deliveredFires
                .Where(e => e.Key.MetricName == firing && (anyServer || e.Key.ServerKey == serverKey) && e.Value.FiredTiers.ContainsKey(identity))
                .Select(e => e.Key)
                .OrderByDescending(k => k.ServerKey == serverKey)
                .ToList();
            if (keys.Count > 0)
            {
                var tier = _deliveredFires[keys[0]].FiredTiers[identity];
                foreach (var key in keys)
                {
                    var fire = _deliveredFires[key];
                    fire.FiredTiers.Remove(identity);
                    if (fire.FiredTiers.Count == 0)
                    {
                        _deliveredFires.Remove(key);
                    }
                }

                return tier;
            }
        }

        if (_historyStore is not IDeliveredFireReader reader)
        {
            return null;
        }

        try
        {
            var history = await reader.GetOpenDeliveredFiresAsync(serverKey, firing, recovery, cancellationToken: cancellationToken);
            if (history is null || history.Rows.Count == 0)
            {
                return null;
            }

            var tiers = history.Rows.Select(row => AlertContextSerializer.TryReadSeverity(row.ContextJson)).Distinct().ToList();
            return tiers.Count == 1 ? tiers[0] : null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not read the delivered fire of {Metric} on {Server} for its recovery: {Message}", firing, serverKey, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// The open episode's delivered fires read back from history (#5825), for the fires memory lost to a restart: those before
    /// <paramref name="firedBeforeUtc"/>, or all of them when it is null. The row's
    /// <c>Route</c> records name channel and route. The destination is the route's current one (a URL is a secret, never
    /// stored), or the channel default. A deleted or disabled route gives none. Null when history cannot be read or no such
    /// fire is open.
    /// </summary>
    private async Task<DeliveredFire?> ReadDeliveredFireAsync(
        AlertResolution resolution, DateTime? firedBeforeUtc, CancellationToken cancellationToken)
    {
        if (_historyStore is not IDeliveredFireReader reader)
        {
            return null;
        }

        DeliveredFireHistory? history;
        try
        {
            history = await reader.GetOpenDeliveredFiresAsync(
                resolution.ServerKey, resolution.MetricName, resolution.Title, resolution.Subject, firedBeforeUtc, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not read the delivered fires of {Metric} on {Server} for its resolution: {Message}",
                resolution.MetricName, resolution.ServerName, ex.Message);
            return null;
        }

        if (history is null || history.Rows.Count == 0)
        {
            return null;
        }

        var routes = _settings.NotificationRoutes;
        var serverId = string.IsNullOrEmpty(resolution.ServerKey) ? resolution.ServerName : resolution.ServerKey;
        var newest = history.Rows[0];
        var fire = new DeliveredFire(history.FirstFiredAtUtc)
        {
            LastValue = newest.CurrentValue is { } value
                ? value != 0 && Math.Abs(value) < 0.01
                    ? AlertMetricClassifier.FormatMeasurement(value)
                    : value.ToString("0.##", CultureInfo.InvariantCulture)
                : "",
        };
        string? firstDedupKey = null;

        /* Every delivered fire of the episode adds its destination, as the memory path does (#6928). */
        foreach (var row in history.Rows)
        {
            if (AlertContextSerializer.TryReadRoute(row.ContextJson) is not { } route)
            {
                continue;
            }

            AlertContextSerializer.TryDeserialize(row.ContextJson, out var context);
            /* The key the PagerDuty trigger carried, stored on its destination as sent. A row written before that was stored,
               or one that did not send PagerDuty, carries none, and the key is derived from the row's incidents, which
               matches the trigger whenever the #3313 filter dropped none of them. The triage link takes the same key. */
            var dedupKey = route.Destinations.FirstOrDefault(d => d.Channel == NotificationRouter.PagerDutyChannel)?.SentKey
                ?? WebhookAlertService.DerivePagerDutyDedupKeyForSend(serverId, resolution.MetricName, context, _settings);
            firstDedupKey = dedupKey;
            fire.DetailTexts.TryAdd(DeliveredFire.DetailTextKey(row.DetailText, resolution.MetricName), row.DetailText);
            foreach (var destination in route.Destinations)
            {
                /* #6718: the key the generic post rendered, stored on its destination as sent. A row written before that was
                   stored carries none, and the key is derived from the row's incidents, which matches the post whenever the
                   #3313 filter dropped none of them. */
                var genericDedupKey = destination.SentKey
                    ?? WebhookAlertService.DeriveGenericDedupKey(resolution.ServerKey, resolution.ServerName, resolution.MetricName, context);
                /* #6928: every delivered fire's destination counts, not only the newest, because a severity filter can send the
                   Warning fire and the Critical fire of one episode to different routes, and each owes its close. */
                if (destination.Outcome != AlertRouteOutcomes.Delivered)
                {
                    continue;
                }

                if (destination.Channel == NotificationRouter.PagerDutyChannel)
                {
                    fire.PagerDutyDedupKeys.Add(dedupKey);
                }
                else if (destination.Channel == NotificationRouter.GenericChannel)
                {
                    fire.GenericDedupKeys.Add(genericDedupKey);
                }

                var where = CurrentDestination(destination.Channel, destination.RouteId, routes, out var gone);
                if (gone)
                {
                    if (!fire.RouteGoneChannels.Contains(destination.Channel))
                    {
                        fire.RouteGoneChannels.Add(destination.Channel);
                    }

                    continue;
                }

                if (string.IsNullOrWhiteSpace(where))
                {
                    continue;
                }

                fire.AddDestination(destination.Channel, where, destination.RouteId);
            }
        }

        if (fire.Channels.Count == 0 && fire.RouteGoneChannels.Count == 0)
        {
            return null;
        }

        /* The triage link the episode's first fire carried: its time and dedup key. */
        fire.TriageUrl = TriageLink.Build(
            _settings.TriageBaseUrl, resolution.ServerName, resolution.ServerKey, resolution.MetricName, history.FirstFiredAtUtc,
            firstDedupKey);
        return fire;
    }

    /// <summary>The route that supplied a channel at the fire, as it is now (#5825): the one place a clear decides whether that
    /// route is gone, for the memory path and the history path alike. Null with <paramref name="routeGone"/> false when no
    /// route supplied the channel; null with it true when the route was deleted, or disabled (a disabled route is skipped at
    /// resolution exactly as if it did not exist, <see cref="NotificationRoute.Enabled"/>).</summary>
    private static NotificationRoute? RouteNow(int? routeId, IReadOnlyList<NotificationRoute> routes, out bool routeGone)
    {
        routeGone = false;
        if (routeId is not { } id)
        {
            return null;
        }

        var route = routes.FirstOrDefault(r => r.RouteId == id);
        if (route is null || !route.Enabled)
        {
            routeGone = true;
            return null;
        }

        return route;
    }

    /// <summary>A channel's destination now (#5825): the route's own when a route supplied it at the fire, else the
    /// channel's current default. <paramref name="routeGone"/> is true when that route is deleted or disabled.</summary>
    private string? CurrentDestination(string channel, int? routeId, IReadOnlyList<NotificationRoute> routes, out bool routeGone)
    {
        var route = RouteNow(routeId, routes, out routeGone);
        if (routeGone)
        {
            return null;
        }

        if (route is not null)
        {
            var own = channel switch
            {
                NotificationRouter.TeamsChannel => route.TeamsUrl,
                NotificationRouter.SlackChannel => route.SlackUrl,
                NotificationRouter.GenericChannel => route.GenericUrl,
                NotificationRouter.PagerDutyChannel => route.PagerDutyRoutingKey,
                NotificationRouter.EmailChannel => route.SmtpRecipients,
                _ => null,
            };

            /* Email falls back to the parent's list when the route names no recipients, as the send itself does. */
            return string.IsNullOrWhiteSpace(own) && channel == NotificationRouter.EmailChannel ? _settings.SmtpRecipients : own;
        }

        return channel switch
        {
            NotificationRouter.TeamsChannel => _settings.TeamsWebhookEnabled ? _settings.TeamsWebhookUrl : null,
            NotificationRouter.SlackChannel => _settings.SlackWebhookEnabled ? _settings.SlackWebhookUrl : null,
            NotificationRouter.GenericChannel => _settings.GenericWebhookEnabled ? _settings.GenericWebhookUrl : null,
            NotificationRouter.PagerDutyChannel => _settings.PagerDutyEnabled ? _settings.PagerDutyRoutingKey : null,
            NotificationRouter.EmailChannel => _settings.SmtpEnabled ? _settings.SmtpRecipients : null,
            _ => null,
        };
    }

    private bool IsMuted(AlertResolution resolution, AlertResolutionSendOptions options, string? fireDetailText)
    {
        if (_isAlertMuted is null)
        {
            return false;
        }

        try
        {
            /* The fire's scope as the viewer reads an alert row (ViewerAlertRow.ToMuteContext): the Database, Wait Type,
               Job and Query lines of the fire's detail text, parsed against the FIRING metric name. A Summary text lists the
               first incidents only, and a "+N more" line matches no scoped rule, so such a clear is sent. A clear goes only
               where a delivered fire went, so a muted fire never has one to send (#12626). */
            return _isAlertMuted(MuteJudgment.ContextFor(
                resolution.ServerName, resolution.ServerKey, resolution.MetricName, fireDetailText, options.ExternalSource));
        }
        catch (Exception ex)
        {
            /* A mute check that throws mutes nothing, as on the fire side. */
            _logger.LogWarning("Mute check for the resolution of {Metric} on {Server} failed: {Message}",
                resolution.MetricName, resolution.ServerName, ex.Message);
            return false;
        }
    }
}
