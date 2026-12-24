/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Read-only view of the settings the alert and notification services consume, implemented per-app by an adapter over that
/// app's settings store. Members are live reads: callers see the current setting on every access (no caching).
/// </summary>
public interface IAlertSettings
{
    /* SMTP */
    bool   SmtpEnabled { get; }
    string SmtpServer { get; }
    int    SmtpPort { get; }
    bool   SmtpUseSsl { get; }
    string SmtpUsername { get; }
    string SmtpFromAddress { get; }
    string SmtpRecipients { get; }

    /// <summary>SMTP password from secure storage; null if unset.</summary>
    string? GetSmtpPassword();

    /* Throttle shared by email + webhook channels */
    int EmailCooldownMinutes { get; }

    /* Teams webhook */
    bool   TeamsWebhookEnabled { get; }
    string TeamsWebhookUrl { get; }
    string TeamsProxyAddress { get; }

    /* Slack webhook */
    bool   SlackWebhookEnabled { get; }
    string SlackWebhookUrl { get; }
    string SlackProxyAddress { get; }

    /* Generic webhook (#1506): POSTs an operator-authored JSON body to any endpoint, so an alert can
       drive a system we ship no adapter for — PagerDuty, Opsgenie, n8n, or a GitHub repository_dispatch
       that re-runs a workflow. Deliberately the answer to "run a script/exe on alert": it covers the
       same automation need with no process-execution surface in a signed binary. */
    bool   GenericWebhookEnabled { get; }
    string GenericWebhookUrl { get; }

    /// <summary>
    /// A JSON object of request headers, e.g. <c>{"Authorization":"Bearer ghp_...","Accept":"application/vnd.github+json"}</c>.
    /// Carries bearer tokens, so every app stores it as a secret (Lite/Dashboard: Credential Manager, Darling: a column-REVOKEd
    /// control-plane column). Malformed JSON fails the send with a logged error rather than throwing into the alert loop.
    /// </summary>
    string GenericWebhookHeadersJson { get; }

    /// <summary>
    /// The signing keys of the generic URL on the settings row (#5998), opened. A send to that URL is signed while a key is set. A
    /// route with its own generic URL signs with its own keys (<see cref="NotificationRoute.GenericSigning"/>). Defaults to none.
    /// </summary>
    WebhookSigningKeys GenericWebhookSigning => WebhookSigningKeys.None;

    /// <summary>Whether a generic webhook signing key could not be opened (#5998). The destination it signs is already off;
    /// a send that names a generic URL by itself (a resolution) checks this so it never reaches that destination unsigned.</summary>
    bool GenericSigningKeyUnreadable => false;

    /// <summary>
    /// The JSON request body, with per-alert substitutions such as <c>{{metric}}</c> and <c>{{server}}</c>. The #2302 tokens
    /// <c>{{context_json}}</c> and <c>{{incidents_json}}</c> are raw JSON, substituted unquoted. <c>{{triage_url}}</c> is empty
    /// when <see cref="TriageBaseUrl"/> is unset, and <c>{{investigation_json}}</c> (#5821, #5820) when there is none. Empty
    /// falls back to <see cref="WebhookAlertService.DefaultGenericBodyTemplate"/>.
    /// </summary>
    string GenericWebhookBodyTemplate { get; }

    string GenericWebhookProxyAddress { get; }

    /* PagerDuty webhook — Events API v2. The routing key is a bearer-secret-like opaque token
       (comparable to the Teams/Slack/Generic webhook URLs), so every app stores it the same way
       those URLs are stored (Lite/Dashboard: Credential Manager; Darling: a column-REVOKEd
       control-plane column). No separate enable flag — enabled is derived from a non-empty routing
       key, matching every existing webhook channel's "no speculative enable flags" rule. */
    bool   PagerDutyEnabled { get; }
    string PagerDutyRoutingKey { get; }
    bool   PagerDutyUseEuRegion { get; }

    /// <summary>Optional proxy for the PagerDuty channel (#1945) - PagerDuty's endpoints are fixed public
    /// URLs, so a locked-down network that proxies webhook egress needs this like the sibling channels.
    /// Empty means direct, matching Teams/Slack/Generic.</summary>
    string PagerDutyProxyAddress { get; }

    /// <summary>
    /// Opt-in, PagerDuty-only: the closing edge of an alert pair (<see cref="AlertFamily.RecoveryPairs"/>) is a <c>resolve</c> on
    /// the firing edge's dedup_key instead of an info <c>trigger</c> (see <see cref="WebhookAlertService.DerivePagerDutyDedupKey"/>).
    /// Teams, Slack and the generic webhook share PagerDuty's cooldown, so a delivered close re-arms them too (#12577).
    /// </summary>
    bool PagerDutyAutoResolve => false;

    /* Scheduled-analysis notifications */
    double AnalysisNotifySeverity { get; }
    int    AnalysisNotifyCooldownMinutes { get; }

    /// <summary>
    /// The most analysis page incidents one hold-back window may deliver as individual messages (#3916). A window holding more
    /// collapses into one summary naming every incident, so a restart or install burst arrives as one message. Darling maps
    /// <c>alerts.perEventMax</c>, Lite <c>App.AlertPerEventMaxPerCycle</c>, both defaulting to
    /// <see cref="PerformanceMonitor.Common.AlertDefaults.PerEventMax"/>. Clamped at each adapter.
    /// </summary>
    int    AnalysisPageCap { get; }

    /// <summary>
    /// Where an uncorroborated analysis finding goes (#3712), <c>analysis.uncorroborated_route</c>: a lone fact with no second
    /// fact in its chain and no co-fire match. <see cref="FindingRoute.Digest"/> (shipped) keeps it off paging channels, in the
    /// digest, web and MCP. <see cref="FindingRoute.Page"/> pages every notify-worthy finding. Corroborated findings always page.
    /// </summary>
    FindingRoute UncorroboratedFindingRoute => FindingRoute.Digest;

    /// <summary>
    /// The externally reachable base URL of the web dashboard (#2710), only for the triage link. Empty means no link, and alerts
    /// must never fail for it. The service cannot discover it (its bind address may be unreachable), so Darling reads
    /// <c>web.publicBaseUrl</c> from darling.json. Lite returns empty.
    /// </summary>
    string TriageBaseUrl { get; }

    /// <summary>
    /// The sparse notification routes over the per-channel destinations above (#3598): a family or exact-metric match, empty
    /// meaning "inherit". A live read, so a reload applies on the next firing. Empty by default, which resolves every channel to
    /// the parent. Both store-backed adapters override it (#5750).
    /// </summary>
    System.Collections.Generic.IReadOnlyList<NotificationRoute> NotificationRoutes => System.Array.Empty<NotificationRoute>();

    /// <summary>
    /// The settings one webhook delivery reads from (#5366): every URL, routing key, header, body template and proxy comes from this
    /// one view, so a setting saved mid-delivery does not move a later channel of the same delivery. Defaults to the live settings.
    /// Darling's adapter overrides it with a frozen copy.
    /// </summary>
    IAlertSettings SnapshotForDelivery() => this;
}
