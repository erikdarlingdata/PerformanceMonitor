/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Mail;
using System.Net.Mime;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The shared send core for alert email + webhook fan-out (Plan E E3c, Approach B).
/// Owns the SMTP send, the per-(serverId, metricName) email cooldown (seed-from-history +
/// in-memory check), the webhook fan-out, and the consecutive-failure counters + health
/// getter. It does <b>not</b> record alert-history rows — that cadence stays in each app's
/// per-app <c>EmailAlertService</c> orchestrator shell, which calls <see cref="TrySendAsync"/>
/// and then writes its own rows (Lite: one combined row; Dashboard: per-channel + tray
/// fallback). See plan §4.6.
/// </summary>
public sealed class EmailSendCore
{
    /// <summary>The most addresses one recipient list holds.</summary>
    public const int MaxRecipients = 50;

    /// <summary>
    /// The refusal for a recipient list, or null when it is fine or blank (#6231, #7184). The list is comma separated, as the send
    /// splits it, and each entry must be one plain address (no display name, no group). One copy for the Viewer's and Lite's SMTP
    /// settings, the Viewer's route window and the MCP tools: a single entry the send cannot parse (an Outlook-style
    /// <c>a@x.com;b@x.com</c>) makes <c>MailAddressCollection.Add</c> throw and the whole message fails, and <c>a@x.com; b@x.com</c> parses
    /// as one recipient, <c>b@x.com</c>, with the first address as its display name, so the first is silently dropped. The text never carries an address.
    /// </summary>
    public static string? RecipientsRefusal(string? recipients)
    {
        if (string.IsNullOrWhiteSpace(recipients))
        {
            return null;
        }

        var entries = recipients.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (entries.Length > MaxRecipients)
        {
            return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"A recipient list holds at most {MaxRecipients} email addresses.");
        }

        foreach (var entry in entries)
        {
            if (!MailAddress.TryCreate(entry, out var address) || !string.Equals(address.Address, entry, StringComparison.Ordinal)
                || !string.IsNullOrEmpty(address.DisplayName))
            {
                return "The email recipients are a comma separated list of plain addresses such as name@example.com. (The value is not echoed.)";
            }
        }

        return null;
    }

    private readonly IAlertSettings _settings;
    private readonly WebhookAlertService _webhookAlertService;
    private readonly AlertBranding _branding;
    private readonly ILogger _logger;

    /* #1154: per-incident-fingerprint cooldown (was a per-(serverId, metricName)
       ConcurrentDictionary). Keyed per #1140 dedup fingerprint so a distinct incident in
       the window is delivered; falls back to the metric-level key when an alert carries no
       fingerprintable incident. Seeds the email last-sent time from the alert log (#981). */
    private readonly IncidentCooldown _cooldown;

    /* #3430: the per-metric ceiling on REPEAT sends, the email twin of the webhook fan-out's. Its own
       instance, so an email that was folded is not governed by the webhook's send history — the same reason
       the two channels hold separate IncidentCooldown key spaces. */
    private readonly RepeatDeliveryBudget _repeatBudget = new();

    /* Failure tracking for louder logging + the health getter (MIN-4: counters stay
       co-located with GetEmailHealth on the shared core). */
    private int _consecutiveFailures;
    private string? _lastFailureError;

    public EmailSendCore(
        IAlertSettings settings,
        IAlertHistoryStore historyStore,
        WebhookAlertService webhookAlertService,
        AlertBranding branding,
        ILogger logger)
    {
        _settings = settings;
        _webhookAlertService = webhookAlertService;
        _branding = branding;
        _logger = logger;
        _cooldown = new IncidentCooldown(
            keyPrefix: "",
            seedLastSentUtc: (serverId, metricName, dedupKey) =>
                historyStore.GetLastEmailSentUtcAsync(serverId, metricName, dedupKey));
    }

    /// <summary>
    /// Whether SMTP is configured well enough for an alert email to be attempted: enabled, with a server and a from address,
    /// and somebody named to receive it (#4751: the default recipient list, or an enabled route's recipients; a route's
    /// recipients alone are enough, because the host, from address and credentials still come from the parent). The one
    /// expression that decides whether email is attempted, answers "is any channel configured at all", and says whether the
    /// Email entry in <see cref="WebhookAlertService.GetChannelFailureCounts"/> still has a destination (#8245).
    /// </summary>
    public static bool SmtpConfigured(IAlertSettings settings) =>
        settings.SmtpEnabled &&
        !string.IsNullOrWhiteSpace(settings.SmtpServer) &&
        !string.IsNullOrWhiteSpace(settings.SmtpFromAddress) &&
        (!string.IsNullOrWhiteSpace(settings.SmtpRecipients) ||
         NotificationRouter.AnyRouteConfiguresEmail(settings.NotificationRoutes));

    /// <summary>
    /// Attempts email delivery (if SMTP is configured and outside the per-metric cooldown)
    /// and the webhook fan-out, and reports what happened so the caller can record its
    /// app-specific alert-history rows. Throws only the caller's own cancellation.
    /// </summary>
    /// <param name="attemptChannels">
    /// When false (Lite's muted case) neither email nor webhook is attempted; the caller
    /// still records its row from the all-false result.
    /// </param>
    /// <param name="detailText">
    /// #3297: the alert's flat prose detail — the same text the caller records as the history row's
    /// <c>detail_text</c> and the viewer, the MCP reader and the triage page all show. Passed on to the
    /// email template and the webhook fan-out so the channels carry the alert's remedy and not only its
    /// number. Optional so the deprecated Dashboard shell, which has no detail text to give, keeps
    /// compiling; every live caller has one.
    /// </param>
    /// <param name="displayName">
    /// Human-facing name to render in the subject/body/webhook titles in place of
    /// <paramref name="metricName"/> (a custom alert rule's name). Null/empty keeps
    /// <paramref name="metricName"/> — built-in alerts render exactly as before. The cooldown key,
    /// severity, and dedup all stay on <paramref name="metricName"/>.
    /// </param>
    /// <param name="deliveryMode">
    /// #3430: the effective <see cref="AlertNotificationMode"/> for this alert's server, resolved by the
    /// caller (both SKUs' deliverers already do, for the #1141 split) and passed straight through to the
    /// webhook fan-out as well, so one alert's two channels agree about whether it may be aggregated.
    /// <see cref="AlertNotificationMode.Summary"/> permits the per-metric repeat ceiling;
    /// <see cref="AlertNotificationMode.PerEvent"/> and <c>null</c> do not — see
    /// <see cref="RepeatDeliveryBudget.Evaluate"/> for why an unstated mode declines rather than defaults.
    /// </param>
    /// <param name="cancellationToken">
    /// #4752: handed to the webhook fan-out, so a service that is stopping can end a post in flight. The SMTP
    /// send does not take it. A cancel from this token passes through here as the
    /// <see cref="OperationCanceledException"/> it is, not as a channel's recorded failure: a stop request is
    /// not a failed delivery, and the deliverer's shutdown path writes no history row for it. It is the only
    /// exception this method throws. Optional so every caller that has no token to give compiles unchanged.
    /// </param>
    /// <param name="investigationJson">
    /// #5821: the investigation request this alert opened or joined, already composed and masked, for the generic
    /// webhook's <c>{{investigation_json}}</c> token, from Darling and Lite alike (#5820). Null (every alert that opened none) renders it empty.
    /// </param>
    public async Task<EmailFanoutResult> TrySendAsync(
        string metricName,
        string serverName,
        string currentValue,
        string thresholdValue,
        string serverId,
        AlertContext? context,
        bool attemptChannels,
        string? detailText = null,
        string? displayName = null,
        AlertNotificationMode? deliveryMode = null,
        string? investigationJson = null,
        CancellationToken cancellationToken = default)
    {
        var emailOutcome = AlertChannelOutcome.NotAttempted;
        string? sendError = null;

        /* #3598: the email channel's routing decision, resolved AFTER this path's own cooldown and budget say
           the alert sends (design point 2) and null otherwise. Recorded on the result so the deliverer can put
           it on the history row when the webhook fan-out had nothing to say (an SMTP-only store). */
        NotificationRouteDecision? emailRoute = null;

        /* The SMTP gate, hoisted so the same expression both decides whether email is attempted and
           answers "is any channel configured at all". A restatement of it somewhere else would be free to
           drift; a reader of the result needs the answer from the code that consults the settings.
           #4751: somebody has to be named to receive it — the default recipient list, or an enabled route's
           recipients. A route's recipients alone are enough: the host, from address and credentials still come
           from the parent, and which firing they cover is decided per firing below. */
        var smtpConfigured = SmtpConfigured(_settings);

        var anyChannelConfigured = smtpConfigured || _webhookAlertService.AnyWebhookConfigured;

        /* Attempt email delivery if SMTP is fully configured */
        if (attemptChannels && smtpConfigured)
        {
            /* #1154: per-fingerprint cooldown. Send if any incident in this alert is outside its
               window (a distinct fingerprint is not throttled by an unrelated prior incident);
               stamp every candidate key only after a successful send. Seeds from the alert log on
               first touch per key (#981). No incidents -> the metric-level fallback key (today's behavior).
               WHETHER to send only; #3313's filter below decides WHICH incidents the email contains. */
            var window = TimeSpan.FromMinutes(_settings.EmailCooldownMinutes);
            var decision = await _cooldown.EvaluateAsync(
                serverId, metricName, context?.Incidents, window,
                bypassCooldown: context?.EscalationBypassesCooldown == true /* #5641 */);

            /* #3430: the per-metric repeat ceiling, on the email channel's own budget and the cooldown's own
               instant. Consulted only once the cooldown has already said this alert sends — an alert inside
               its own fingerprint's window was never a candidate, so folding it would put an entry on the
               roster for something that is not owed a delivery at all. A first notice is exempt; a repeat
               that finds the metric's window already spent is folded and named by the next email that does
               go out. Throttled and folded are separate AlertChannelOutcome values (#3427): both attempt
               nothing, and collapsing them onto one "nothing was attempted" left the alert log unable to say
               whether a non-delivery was a spent window or a roster entry on another server's send. */
            var budget = decision.ShouldSend
                ? _repeatBudget.Evaluate(
                    metricName, serverName, decision, window,
                    aggregateRepeats: deliveryMode == AlertNotificationMode.Summary,
                    incidents: context?.Incidents,
                    serverKey: serverId)
                : null;

            if (budget is not null && budget.ShouldSend)
            {

                /* #3313: render only the incidents outside their own window. Email keys off THIS path's own
                   cooldown, not the webhook's: the two channels hold separate key spaces (see the keyPrefix
                   on each IncidentCooldown), so an email that failed to send last cycle left its key
                   unstamped and its incident is still owed a delivery even where the webhook's is not. */
                var render = IncidentDeliveryFilter.ForDelivery(
                    context, detailText, decision.DeliverableDedupKeys, budget.Roster);

                var titleName = string.IsNullOrEmpty(displayName) ? metricName : displayName;
                var subject = $"[SQL Monitor Alert] {WebhookAlertService.ExternalTitle(titleName, context)} on {serverName}";

                /* #4220: the same triage-page link the webhook channels carry (WebhookAlertService's own
                   #2710 comment explains the key) — email was the one channel without it. The dedup key
                   reuses DerivePagerDutyDedupKey so the link correlates with the SAME incident PagerDuty
                   names for this firing, keyed off the RENDERED context like the webhook fan-out reads. Null
                   (base URL unset, or the dashboard disabled) renders neither body's link, same as today. */
                var triageUrl = TriageLink.Build(
                    _settings.TriageBaseUrl, serverName, metricName, DateTime.UtcNow,
                    WebhookAlertService.DerivePagerDutyDedupKeyForSend(
                        string.IsNullOrEmpty(serverId) ? serverName : serverId, metricName, render.Context, _settings));

                var (htmlBody, plainTextBody) = EmailTemplateBuilder.BuildAlertEmail(
                    metricName, serverName, render.CurrentValue ?? currentValue /* #10433 */, thresholdValue, _settings.EmailCooldownMinutes, _branding,
                    render.Context, render.Prose, displayName, triageUrl);

                /* #7041: a scheduled report that rendered its own page (the Daily Health Report) supplies the HTML
                   view and the subject. Read from the ORIGINAL context: the delivery filter's copy carries only what
                   the channel builders render. The plain view stays the template's own, built from the report's
                   text, so a client that shows plain text still gets the report. The HTML is used as given and is
                   not run through the template's escaping a second time. */
                if (!string.IsNullOrEmpty(context?.EmailHtmlBody))
                {
                    htmlBody = context.EmailHtmlBody;
                }

                if (!string.IsNullOrWhiteSpace(context?.EmailSubject))
                {
                    subject = context.EmailSubject.Trim();
                }

                /* #3598: WHO receives this firing — an exact-metric route's recipients, else its family route's,
                   else the parent's list. Resolved here, after the cooldown and the budget, so a throttled alert
                   never consults a route; with zero routes the list IS _settings.SmtpRecipients and the send is the
                   pre-routes one. A route can only REDIRECT email: host, from and credentials live on the parent,
                   and a recipient list without them is not a configuration. #4751: `smtpConfigured` above only
                   asks that SOME enabled route names recipients, so the fall-through to the parent's list can now
                   be blank — a firing no route covers, with no default list, has nobody to send to. */
                emailRoute = NotificationRouter.Resolve(metricName, _settings.NotificationRoutes, _settings, NotificationRouter.ParseServerId(serverId),
                    AlertSeverity.RouteTierOf(metricName, context));
                /* #8246: a route that turns email off for this firing means no email, not the default list, as the webhook
                   fan-out reads an off channel. No route store writes Email into OffChannels today (a recipient list is not
                   a secret that can fail to be read), so this arm is the fallback's safety, not a path an operator can set. */
                var recipients = emailRoute.Email.IsOff ? null : emailRoute.Email.Destination ?? _settings.SmtpRecipients;

                if (string.IsNullOrWhiteSpace(recipients))
                {
                    /* #4751: nobody to send to, which is a coverage gap and not a send failure. Nothing was
                       attempted, so this firing gives back the window the budget just claimed for it (the rule
                       the catch below applies), stamps no cooldown (the next firing must still be owed an email
                       once a route or the default list covers it), counts no failure, and keeps the outcome at
                       NotAttempted. SendEmailAsync throws on an empty list; calling it would turn this gap into a
                       failed row and a consecutive-failure count. `emailRoute` stays set: it is the firing's
                       routing record for the alert log. */
                    _repeatBudget.Release(budget);
                    _logger.LogDebug(emailRoute.Email.IsOff
                        ? $"Alert email for {metricName} on {serverName} skipped: a notification route turns email off for it"
                        : $"Alert email for {metricName} on {serverName} skipped: no notification route covers it and no default recipients are set");
                }
                else
                {
                    try
                    {
                        await SendEmailAsync(_settings, subject, htmlBody, plainTextBody, render.Context, recipients);
                        emailOutcome = AlertChannelOutcome.Delivered;
                        _cooldown.Stamp(decision);

                        /* #3430: clear only the roster entries this email named, so anything folded while the
                           SMTP send was in flight is named by the next one. */
                        _repeatBudget.Commit(budget);
                        if (budget.RosterEntryCount > 0)
                        {
                            _logger.LogInformation(
                                $"Alert email for {metricName} on {serverName} carried {budget.RosterEntryCount} already-reported incident(s) from other servers");
                        }

                        if (_consecutiveFailures > 0)
                        {
                            _logger.LogInformation($"Alert email delivery recovered after {_consecutiveFailures} failure(s)");
                        }
                        _consecutiveFailures = 0;
                        _lastFailureError = null;

                        /* #8245: the Email entry of the shared channel ledger, which both hosts' "Notification Channel
                           Failing" checks read beside the webhook destinations. One ledger per webhook service, so the
                           alert core and the analysis-page core, which share a relay, share the entry. */
                        _webhookAlertService.RecordEmailDelivered();

                        _logger.LogInformation($"Alert email sent for {metricName} on {serverName}");
                    }
                    catch (Exception ex)
                    {
                        /* The send threw, so this email named nothing and must not have spent the metric's
                           window — the same rule the cooldown applies by stamping only on success. */
                        _repeatBudget.Release(budget);

                        emailOutcome = AlertChannelOutcome.Failed;
                        sendError = ex.Message;
                        _consecutiveFailures++;
                        _lastFailureError = ex.Message;
                        _webhookAlertService.RecordEmailFailure(ex.Message);

                        if (_consecutiveFailures <= 3)
                        {
                            _logger.LogError(ex, $"ALERT EMAIL FAILED ({_consecutiveFailures}x): {ex.GetType().Name}: {ex.Message}");
                        }
                        else if (_consecutiveFailures % 50 == 0)
                        {
                            _logger.LogError(ex, $"ALERT EMAIL STILL FAILING: {_consecutiveFailures} consecutive failures. Last error: {ex.Message}");
                        }
                    }
                }
            }
            else if (budget is not null)
            {
                emailOutcome = AlertChannelOutcome.Folded;

                /* Debug, not Information: a fold happens on every sweep of every co-affected server, which
                   is the volume this issue is about. The aggregate worth a log line is the carrier's roster
                   size above, which happens once per window. The alert-log row says `folded` either way, so
                   a store's fold count no longer depends on the service log's level (#3427). */
                _logger.LogDebug(
                    $"Alert email for {metricName} on {serverName} folded into the metric's roster ({budget.RosterEntryCount} entr(ies) pending)");
            }
            else
            {
                /* decision.ShouldSend was false, so the budget was never consulted: a cooldown window is
                   still open on every candidate key. */
                emailOutcome = AlertChannelOutcome.Throttled;
            }
        }

        /* Webhook notifications (Teams / Slack) — independent of email, and handed the UNFILTERED context:
           it owns its own cooldown key space and applies its own #3313 filter from its own decision. Passing
           email's filtered copy would make one channel's send history govern the other's card. The delivery
           mode goes through unchanged (#3430): one alert's two channels must agree about whether it may be
           aggregated, and this is the only place that holds the answer for both. */
        var webhook = WebhookFanoutResult.NotAttempted;
        if (attemptChannels)
        {
            webhook = await _webhookAlertService.TrySendWebhookAlertsAsync(
                metricName, serverName, currentValue, thresholdValue, serverId, context, detailText, displayName,
                deliveryMode, investigationJson, cancellationToken);
        }

        /* #3598: the two paths resolve the same pure function over the same inputs, so whichever one ran is
           the firing's routing record; the webhook's is preferred only because it names four channels to
           email's one. Null when neither reached resolution. */
        /* #4750: what each channel's send did, for the route record. The webhook fan-out named its own
           channels; email adds its one only when an SMTP send was actually attempted, because a cooldown, a
           fold or a muted alert attempted nothing and the record reads a channel with no entry as "not
           attempted". Null when no channel was attempted. */
        var channelOutcomes = webhook.ChannelOutcomes;
        if (emailOutcome is AlertChannelOutcome.Delivered or AlertChannelOutcome.Failed)
        {
            var merged = channelOutcomes is null
                ? new Dictionary<string, AlertChannelOutcome>()
                : new Dictionary<string, AlertChannelOutcome>(channelOutcomes);
            merged[NotificationRouter.EmailChannel] = emailOutcome;
            channelOutcomes = merged;
        }

        return new EmailFanoutResult(
            emailOutcome, sendError, webhook.Outcome, webhook.SendError, anyChannelConfigured,
            webhook.Route ?? emailRoute, channelOutcomes, webhook.GenericDedupKey, webhook.PagerDutyDedupKey);
    }

    /// <summary>Gets email delivery health summary (consecutive failures + last error).</summary>
    public (int ConsecutiveFailures, string? LastError) GetEmailHealth() =>
        (_consecutiveFailures, _lastFailureError);

    /// <summary>
    /// Sends one alert resolution email (#5825) to the recipients the fire it closes went to. No cooldown, budget or
    /// route: the caller already knows the destination, and a delivered fire always gets its one clear. Null when the
    /// send succeeded, the SMTP error when it did not. Never throws.
    /// </summary>
    internal async Task<string?> TrySendResolutionEmailAsync(string recipients, AlertResolutionFacts facts)
    {
        ArgumentNullException.ThrowIfNull(facts);
        var title = facts.Title;
        var serverName = facts.ServerName;
        try
        {
            var subject = $"[SQL Monitor Resolved] {title} on {serverName}";
            /* The resolution's own body: its facts as the data table, not the fire's value and threshold rows. */
            var (htmlBody, plainTextBody) = EmailTemplateBuilder.BuildResolutionEmail(facts, _branding);
            await SendEmailAsync(_settings, subject, htmlBody, plainTextBody, context: null, recipients: recipients);
            _logger.LogInformation($"Alert resolution email sent for {title} on {serverName}");
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"ALERT RESOLUTION EMAIL FAILED for {title} on {serverName}: {ex.GetType().Name}: {ex.Message}");
            return ex.Message;
        }
    }

    /// <summary>
    /// #6003, D8: a notice (an investigation request that expired with no agent on it) to <paramref name="recipients"/>,
    /// rendered as an alert email with no threshold. Null on success, else the error.
    /// </summary>
    internal async Task<string?> TrySendNoticeEmailAsync(
        string recipients, string title, string serverName, string currentValue, string detailText)
    {
        try
        {
            var (htmlBody, plainTextBody) = EmailTemplateBuilder.BuildAlertEmail(
                title, serverName, currentValue, "", _settings.EmailCooldownMinutes, _branding, detailText: detailText);
            await SendEmailAsync(_settings, $"[SQL Monitor] {title} on {serverName}", htmlBody, plainTextBody, context: null,
                recipients: recipients);
            return null;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, $"NOTICE EMAIL FAILED for {title} on {serverName}: {ex.GetType().Name}: {ex.Message}");
            return ex.Message;
        }
    }

    /// <summary>
    /// Sends a test email to verify SMTP configuration. Returns null on success, or the error
    /// message on failure. Static — the test-send path supplies its own <see cref="IAlertSettings"/>
    /// (Lite: <c>new AppAlertSettings()</c>; Dashboard: the transient form-values adapter, MOD-1).
    /// </summary>
    public static async Task<string?> SendTestEmailAsync(IAlertSettings settings, AlertBranding branding) =>
        (await SendTestEmailDetailedAsync(settings, branding)).Error;

    /// <summary>
    /// The test email with its result (#9636): the SMTP status the mail server reported and the exception's type on a failure, as
    /// well as the text. The send has the same 30 second bound as an alert's email.
    /// </summary>
    public static async Task<TestSendResult> SendTestEmailDetailedAsync(IAlertSettings settings, AlertBranding branding)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(settings.SmtpServer))
                return TestSendResult.Refused("SMTP server is not configured.", notConfigured: true);

            if (string.IsNullOrWhiteSpace(settings.SmtpFromAddress))
                return TestSendResult.Refused("From address is not configured.", notConfigured: true);

            if (string.IsNullOrWhiteSpace(settings.SmtpRecipients))
                return TestSendResult.Refused("No recipients configured.", notConfigured: true);

            var (htmlBody, plainTextBody) = EmailTemplateBuilder.BuildTestEmail(branding);
            await SendEmailAsync(settings, "[SQL Monitor] Test Email", htmlBody, plainTextBody);
            return new TestSendResult(true, null, null, null, SmtpStatus: "Ok");
        }
        catch (SmtpException ex)
        {
            return new TestSendResult(false, null, ex.Message, ex.GetType().Name, SmtpStatus: ex.StatusCode.ToString());
        }
        catch (Exception ex)
        {
            return new TestSendResult(false, null, ex.Message, ex.GetType().Name);
        }
    }

    /// <summary>
    /// The warning a settings window shows at Save, Test and Validate when these SMTP settings would send the
    /// login to the mail server without encryption, or null when they would not. With SSL off,
    /// <see cref="SmtpClient"/> ignores a STARTTLS offer and sends AUTH in the clear, so the username and
    /// password cross the network readable by anyone on the path. The send attaches credentials only when a
    /// username is set (see <see cref="SendEmailAsync"/>), so a password with no username is not a risk.
    /// A warning, not a block: an internal relay on port 25 is a real setup, and the send still goes out.
    /// </summary>
    /// <param name="passwordSet">Whether a password will be sent: typed in the settings window or already
    /// stored.</param>
    public static string? CleartextCredentialsWarning(bool useSsl, string? username, bool passwordSet)
    {
        if (useSsl || string.IsNullOrWhiteSpace(username) || !passwordSet)
        {
            return null;
        }

        return "SSL is off, so the SMTP username and password are sent to the mail server without "
            + "encryption. Anyone on the network path can read them. Turn SSL on, or use this only "
            + "on a network you trust.";
    }

    /// <summary>
    /// Shared SMTP send helper with multipart/alternative (HTML + plain text) and an optional
    /// XML attachment (deadlock graph / blocked process report).
    /// </summary>
    /// <param name="recipients">#3598: the routed recipient list; null (the test-email path) means the
    /// parent's <see cref="IAlertSettings.SmtpRecipients"/>.</param>
    private static async Task SendEmailAsync(IAlertSettings settings, string subject, string htmlBody, string plainTextBody, AlertContext? context = null, string? recipients = null)
    {
        /* #7184: a default list stored before the settings windows checked it is re-checked here. Left alone,
           "a@x.com; b@x.com" mailed only b@x.com with nothing in alert history, and "a@x.com;b@x.com" failed with the
           raw FormatException text. The send still fails, now before any message is built and with the sentence the
           settings windows show. Route lists already pass this rule when they are saved. */
        if (RecipientsRefusal(recipients ?? settings.SmtpRecipients) is { } recipientsRefusal)
        {
            throw new InvalidOperationException(recipientsRefusal);
        }

        using var smtpClient = new SmtpClient(settings.SmtpServer, settings.SmtpPort)
        {
            EnableSsl = settings.SmtpUseSsl,
            DeliveryMethod = SmtpDeliveryMethod.Network,
            Timeout = 30000
        };

        if (!string.IsNullOrWhiteSpace(settings.SmtpUsername))
        {
            var password = settings.GetSmtpPassword();
            smtpClient.Credentials = new NetworkCredential(settings.SmtpUsername, password ?? "");
        }

        using var message = new MailMessage
        {
            From = new MailAddress(settings.SmtpFromAddress),
            Subject = subject
        };

        /* Multipart/alternative: plain text + HTML */
        var plainView = AlternateView.CreateAlternateViewFromString(plainTextBody, null, MediaTypeNames.Text.Plain);
        var htmlView = AlternateView.CreateAlternateViewFromString(htmlBody, null, MediaTypeNames.Text.Html);
        message.AlternateViews.Add(plainView);
        message.AlternateViews.Add(htmlView);

        /* XML attachment (deadlock graph, blocked process report) */
        if (!string.IsNullOrEmpty(context?.AttachmentXml) && !string.IsNullOrEmpty(context?.AttachmentFileName))
        {
            var xmlBytes = Encoding.UTF8.GetBytes(context.AttachmentXml);
            var stream = new MemoryStream(xmlBytes); /* Disposed by MailMessage.Dispose() via Attachment chain */
            message.Attachments.Add(new Attachment(stream, context.AttachmentFileName, "application/xml"));
        }

        foreach (var recipient in (recipients ?? settings.SmtpRecipients).Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            message.To.Add(recipient);
        }

        await smtpClient.SendMailAsync(message);
    }
}

/// <summary>
/// What <see cref="EmailSendCore.TrySendAsync"/> did, so the per-app shell can record its alert-history
/// rows: one <see cref="AlertChannelOutcome"/> per channel, each channel's error, and whether any channel
/// was configured to attempt in the first place.
///
/// <para><b>One outcome per channel, not three bools.</b> Attempted / sent / errored cannot express WHY a
/// channel attempted nothing, so a working cooldown, a #3430 fold and a failed webhook post all arrived
/// here identically and <see cref="AlertDelivery.FromFanout"/> collapsed them onto one
/// <c>notification_type</c>. The three bools this replaces are still exposed below, derived, so the domain
/// is exactly the outcome cross-product and the two representations cannot disagree.</para>
/// </summary>
/// <param name="EmailOutcome">What happened on the email channel.</param>
/// <param name="SendError">The SMTP exception's message when <paramref name="EmailOutcome"/> is
/// <see cref="AlertChannelOutcome.Failed"/>; null otherwise.</param>
/// <param name="WebhookOutcome">What the webhook fan-out did, over all four of its channels.</param>
/// <param name="WebhookSendError">The first failing webhook channel's error, named with its channel —
/// see <see cref="WebhookFanoutResult"/>.</param>
/// <param name="AnyChannelConfigured">
/// Whether SMTP or at least one webhook is configured on this deployment. Reported by the send core
/// rather than derived by the caller because it comes from the very gates that decide what gets
/// attempted, and it is the only thing that separates "nothing is set up" from "something is set up and
/// this alert did not go out". Note it is answered from configuration, so <c>attemptChannels: false</c>
/// (a muted alert) still reports it truthfully — which is why it is not derived from the two outcomes,
/// both of which read <see cref="AlertChannelOutcome.NotAttempted"/> for a muted alert on a fully
/// configured store.
/// </param>
/// <param name="Route">
/// #3598: where this firing's channels resolved to — the webhook fan-out's decision when it reached
/// resolution, else the email path's, else null (throttled, folded, muted, or nothing configured). The
/// deliverer records it on the history row's context. Trailing and defaulted so every existing
/// construction and pin compiles unchanged.
/// </param>
/// <param name="ChannelOutcomes">
/// #4750: what each channel's send did, keyed by the <see cref="NotificationRouter"/> channel names — the
/// webhook fan-out's entries plus <c>Email</c> when an SMTP send was attempted. A channel with no entry was
/// not attempted on this firing. The deliverer hands it to <see cref="NotificationRouteDecision.ToDto"/> so the
/// history row's route record says which channel delivered and which failed. Outcomes only, never error text:
/// a webhook failure message can name the endpoint's URL, which is a secret, and <paramref name="SendError"/> and
/// <paramref name="WebhookSendError"/> stay where a reason is written. Trailing and defaulted like
/// <paramref name="Route"/>.
/// </param>
/// <param name="GenericDedupKey">#6718: the webhook fan-out's <see cref="WebhookFanoutResult.GenericDedupKey"/>, the key the
/// generic post rendered, passed through for the deliverer to record. Trailing and defaulted like <paramref name="Route"/>.</param>
/// <param name="PagerDutyDedupKey">The webhook fan-out's <see cref="WebhookFanoutResult.PagerDutyDedupKey"/>, the key the
/// PagerDuty trigger carried, passed through for the deliverer to record. Trailing and defaulted like <paramref name="Route"/>.</param>
public readonly record struct EmailFanoutResult(
    AlertChannelOutcome EmailOutcome,
    string? SendError,
    AlertChannelOutcome WebhookOutcome,
    string? WebhookSendError,
    bool AnyChannelConfigured,
    NotificationRouteDecision? Route = null,
    IReadOnlyDictionary<string, AlertChannelOutcome>? ChannelOutcomes = null,
    string? GenericDedupKey = null,
    string? PagerDutyDedupKey = null)
{
    /// <summary>Whether an SMTP send was attempted — configured, outside its cooldown, and not folded.</summary>
    public bool EmailAttempted =>
        EmailOutcome is AlertChannelOutcome.Delivered or AlertChannelOutcome.Failed;

    /// <summary>Whether the SMTP send succeeded.</summary>
    public bool EmailSent => EmailOutcome == AlertChannelOutcome.Delivered;

    /// <summary>Whether at least one webhook channel delivered.</summary>
    public bool WebhookSent => WebhookOutcome == AlertChannelOutcome.Delivered;
}
