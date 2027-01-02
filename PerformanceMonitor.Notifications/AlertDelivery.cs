/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// What was attempted for one alert, per channel, with what outcome. <see cref="AlertHistoryRecord"/> persists it.
/// <see cref="Sent"/> only measures delivery, so "no channel applies" is a named <see cref="Channel"/> state.
/// Every row comes from <see cref="FromFanout"/> or <see cref="NoChannelApplies"/>.
/// </summary>
public sealed record AlertDelivery
{
    /// <summary>No send channel applies to this row at all — a resolution row, which exists to pair with
    /// its "Detected" entry in history and was never a candidate for delivery. Distinct from
    /// <see cref="ChannelNoneConfigured"/>, which means a channel WOULD have applied and none is set up.</summary>
    public const string ChannelNotApplicable = "none";

    /// <summary>A channel applied to this alert, and no channel is configured on this store, so nothing
    /// was attempted. The honest reading of a headless deployment with empty SMTP and webhook settings.</summary>
    public const string ChannelNoneConfigured = "unconfigured";

    /// <summary>A mute rule suppressed the channels. The row is still recorded, flagged muted.</summary>
    public const string ChannelMuted = "muted";

    /// <summary>The Lite tray toast — a real channel that really received the alert, and the reason
    /// <c>tray</c> exists in this taxonomy at all. Only a SKU that has a tray may write it; see
    /// <see cref="FromFanout"/>'s <c>trayChannelPresent</c>.</summary>
    public const string ChannelTray = "tray";

    /// <summary>Legacy only, no producer writes this value. A channel was consulted and none delivered, and the
    /// row does not say whether a throttle, a fold or a failed post stopped it. Read it as an outcome, never as a
    /// reason. <see cref="ChannelThrottled"/>, <see cref="ChannelFolded"/> and <see cref="ChannelFailed"/> name
    /// the three separately.</summary>
    public const string ChannelUndelivered = "undelivered";

    /// <summary>A channel was consulted and the delivery cooldown (<c>delivery.cooldown_minutes</c>, #3314) was
    /// still inside this alert's window, so nothing was attempted. No fault, and nothing is owed a delivery.</summary>
    public const string ChannelThrottled = "throttled";

    /// <summary>#3430: a channel was consulted, this alert was owed a delivery, and the metric's per-fleet repeat
    /// budget folded it onto another <c>(server, fingerprint)</c>'s roster. It is named under
    /// <see cref="RepeatDeliveryBudget.RosterHeading"/>, or <see cref="RepeatDeliveryBudget.OwnRosterHeading"/> when that delivery
    /// is for the same server, on the delivery that goes out, unlike
    /// <see cref="ChannelThrottled"/>, where nothing is named anywhere.</summary>
    public const string ChannelFolded = "folded";

    /// <summary>A channel was attempted and came back unsuccessful. <see cref="SendError"/> carries the
    /// first failing channel's text on this disposition, including for a webhook — see
    /// <see cref="WebhookFanoutResult"/>, which reports a per-channel outcome and an error rather than one
    /// bool for four channels.</summary>
    public const string ChannelFailed = "failed";

    /// <summary>#3712: the corroboration gate routed this analysis finding to the daily digest, so no paging
    /// channel was attempted. Not a suppression and not a fault. The row's context JSON carries the
    /// <see cref="AlertContext.Routing"/> record with the reason. Also written (#7086) for an engine alert the
    /// evaluator held back from paging (<see cref="AlertHold"/> on <c>AlertOutcome.Hold</c>). The standing-fire
    /// reads leave these rows out so a restart never seeds a tier or an open fire from one.</summary>
    public const string ChannelDigest = "digest";

    public const string ChannelEmail = "email";
    public const string ChannelWebhook = "webhook";
    public const string ChannelEmailAndWebhook = "email+webhook";

    /// <summary>
    /// The channel values that state a delivery STATE rather than naming a channel that carried the alert.
    /// Three surfaces need this: the two WPF grids through <see cref="AlertDeliveryStatus"/>, and the web
    /// dashboard, which restates it in <c>util.js</c> and is pinned against this list.
    /// </summary>
    public static IReadOnlyList<string> StateCarryingChannels { get; } = new[]
    {
        ChannelNotApplicable, ChannelNoneConfigured, ChannelMuted, ChannelUndelivered, ChannelTray,
        ChannelThrottled, ChannelFolded, ChannelFailed, ChannelDigest,
    };

    /// <summary>
    /// The channel values that name a channel the alert went out on. <see cref="Sent"/> implies one of these.
    /// The converse does not hold: an attempted email that threw is <see cref="ChannelEmail"/> with
    /// <see cref="Sent"/> false.
    /// </summary>
    public static IReadOnlyList<string> DeliveringChannels { get; } = new[]
    {
        ChannelEmail, ChannelWebhook, ChannelEmailAndWebhook,
    };

    private AlertDelivery(bool sent, string channel, string? sendError)
    {
        Sent = sent;
        Channel = channel;
        SendError = sendError;
        ReachedSomebody = sent;
    }

    /// <summary>Whether a channel actually delivered this alert. A measurement on every row — never a
    /// stand-in for anything else. Persisted as <c>alert_sent</c>.</summary>
    public bool Sent { get; }

    /// <summary>Which channel this row is about, from the constants above. Persisted as
    /// <c>notification_type</c>. The field that carries "no channel applies" so <see cref="Sent"/> does
    /// not have to.</summary>
    public string Channel { get; }

    /// <summary>Why the attempt failed: the SMTP exception on <see cref="ChannelEmail"/>, or the first failing
    /// webhook channel's error on <see cref="ChannelFailed"/>. Null on every disposition that attempted
    /// nothing, and null on a delivered row, because the email cooldown seed filters on this column and a
    /// delivered send must keep seeding it. Persisted as <c>send_error</c>. Null is not a discriminator: use
    /// <see cref="Channel"/> to tell throttled from folded.</summary>
    public string? SendError { get; }

    /// <summary>Whether a person could see this alert: a remote channel sent it, or Lite showed its toast. A failed email beside
    /// a shown toast is true here and still retried. In memory only, never stored.</summary>
    public bool ReachedSomebody { get; init; }

    /// <summary>What a digest rule's open window was asked about when it held this alert, so the sender can ask again on a later
    /// look. Null when no window held it. In memory only, never stored.</summary>
    public AlertMuteContext? HeldFor { get; init; }

    private IReadOnlyList<RosterTicket>? EmailTickets { get; init; }

    private IReadOnlyList<RosterTicket>? WebhookTickets { get; init; }

    /// <summary>
    /// Whether a message that went out after this <see cref="ChannelFolded"/> delivery has named everything one channel folded. Read it
    /// later: it turns true when that message is sent. In memory only, never stored.
    /// </summary>
    public bool NamedElsewhere => AllNamed(EmailTickets) || AllNamed(WebhookTickets);

    private static bool AllNamed(IReadOnlyList<RosterTicket>? tickets) =>
        tickets is { Count: > 0 } && tickets.All(static t => t.Named);

    /// <summary>
    /// The row has no send channel by design, for resolution records, which pair with a "Detected" entry in
    /// history and are never candidates for email or webhook. <see cref="Sent"/> is <c>false</c> here.
    /// </summary>
    public static AlertDelivery NoChannelApplies() => new(false, ChannelNotApplicable, null);

    /// <summary>
    /// #3712: the corroboration gate routed this analysis finding to the daily digest. <see cref="Channel"/> is
    /// <see cref="ChannelDigest"/>, which lets the cooldown seed (<c>IAlertHistoryStore.GetLastAlertTimeAsync</c>)
    /// leave these rows out: a digest row must not seed a PAGE cooldown, or the escalation that arrives when
    /// the story gains corroboration would be held as a repeat of a page that never happened.
    /// </summary>
    public static AlertDelivery RoutedToDigest() => new(false, ChannelDigest, null);

    /// <summary>
    /// #8246: the deliverer threw outside its channels (a render step, a store write) and cannot say what went
    /// out. The alert reads as every channel failed, so the engine retries sooner than its cooldown and the
    /// external alert drain retries the row.
    /// </summary>
    public static AlertDelivery DelivererFailed(string error) => new(false, ChannelFailed, error);

    /// <summary>
    /// Rebuilds a disposition from stored column values, for the deprecated Dashboard SKU only. <c>internal</c> is not
    /// enough (Lite sees it), so <c>Darling.Tests.AlertDeliveryChannelTests.TheLegacyHatch_HasNoProductionCaller</c> pins it.
    /// </summary>
    [Obsolete("Deprecated Dashboard SKU only. Live producers use FromFanout or NoChannelApplies.", error: false)]
    internal static AlertDelivery FromLegacyStoredColumns(bool sent, string channel, string? sendError) =>
        new(sent, channel, sendError);

    /// <summary>
    /// The disposition of a real send attempt, from what the shared send core reports.
    /// </summary>
    /// <param name="result">What <c>EmailSendCore.TrySendAsync</c> did.</param>
    /// <param name="muted">Whether a mute rule suppressed the channels. A muted result is all-false.</param>
    /// <param name="trayChannelPresent">
    /// Whether this SKU has a tray channel that received the alert. Lite: true. Darling: false (headless, so a
    /// <c>tray</c> row would claim a UI event that cannot occur).
    /// </param>
    /// <remarks>
    /// <para><see cref="Sent"/> implies <see cref="Channel"/> is <see cref="ChannelEmail"/>,
    /// <see cref="ChannelWebhook"/> or <see cref="ChannelEmailAndWebhook"/>. The result's four bools are independent,
    /// so the email arm reads <c>EmailSent</c> too.</para>
    /// <para>Throttled, folded and failed are separate because each wants a different operator response and all three
    /// arrive as "nothing delivered" with a null <c>send_error</c>.</para>
    /// <para>Arm order is failed, then folded, then throttled, and failed also beats
    /// <paramref name="trayChannelPresent"/>: a failed post is invisible any other way.</para>
    /// <para><see cref="ChannelUndelivered"/> is the fall-through when a channel is configured but none was
    /// attempted, as when no notification route covers the alert (#4751).</para>
    /// </remarks>
    public static AlertDelivery FromFanout(EmailFanoutResult result, bool muted, bool trayChannelPresent)
    {
        var sent = result.EmailSent || result.WebhookSent;

        /* The channels that carry an outcome are tested FIRST, so the invariant holds over the whole input
           domain and not merely over the shapes the send core emits. Ordering muted ahead of them read
           naturally — a muted alert attempts nothing — but it let a Sent row be labelled "muted", which
           puts a true back onto a non-delivering channel and breaks the legacy decode. Both routes to that
           are unreachable in practice (attemptChannels: !muted gates every attempt), and both are
           representable in the type, which is the difference that matters.

           Below the delivering arms the order preserves the derivation this replaces, with one insertion:
           muted still beats everything below it (Lite shows no toast for a muted alert), failed now sits
           between muted and tray - the remarks above argue why nothing masks a failed post, a tray toast
           included - and tray still beats the configuration arms so a Lite row's stored value is unchanged
           whether or not SMTP happens to be set up. */
        /* SendError counts as email involvement. It is only ever set by the SMTP attempt — a webhook
           channel's failure travels separately in WebhookSendError and joins the row only on the
           ChannelFailed arm below — so its presence IS the email channel having been used. Reading it here
           is what makes "a send_error implies an attempted channel" (ASendErrorImpliesAnAttemptedChannel)
           hold over the whole input domain rather than over the shapes the send core emits: every
           error-carrying row names a channel that was attempted, either a channel-naming arm carrying the
           email attempt's own error or ChannelFailed carrying the webhook's. */
        var emailInvolved = result.EmailAttempted || result.EmailSent || result.SendError is not null;

        var channel =
            result.WebhookSent && emailInvolved ? ChannelEmailAndWebhook
            : result.WebhookSent ? ChannelWebhook
            : emailInvolved ? ChannelEmail
            : muted ? ChannelMuted
            : Reported(result, AlertChannelOutcome.Failed) ? ChannelFailed
            : trayChannelPresent ? ChannelTray
            : !result.AnyChannelConfigured ? ChannelNoneConfigured
            : Reported(result, AlertChannelOutcome.Folded) ? ChannelFolded
            : Reported(result, AlertChannelOutcome.Throttled) ? ChannelThrottled
            : ChannelUndelivered;

        /* The webhook's error reaches the row only on ChannelFailed. It must not ride along on a DELIVERED
           row: the email cooldown seed (IAlertHistoryStore.GetLastEmailSentUtcAsync) filters on
           send_error IS NULL, so a sent email carrying a sibling channel's failure would stop seeding its
           own cooldown and re-send after a restart. An email attempt's own error is unconditional, because
           it is what makes the ChannelEmail arm above a failure rather than an absence. */
        var sendError = result.SendError
            ?? (channel == ChannelFailed ? result.WebhookSendError : null);

        return new AlertDelivery(sent, channel, sendError)
        {
            EmailTickets = channel == ChannelFolded ? result.EmailTickets : null,
            WebhookTickets = channel == ChannelFolded ? result.WebhookTickets : null
        };
    }

    /// <summary>
    /// Whether EITHER channel reports <paramref name="outcome"/>. The column holds one value for a fan-out of up
    /// to four channels, so "did anything fail / fold / get throttled" is the question it can answer.
    /// </summary>
    private static bool Reported(EmailFanoutResult result, AlertChannelOutcome outcome) =>
        result.EmailOutcome == outcome || result.WebhookOutcome == outcome;
}

/// <summary>
/// What happened to ONE delivery channel for one alert. <see cref="AlertDelivery.FromFanout"/> reduces the email
/// and webhook values to one <c>notification_type</c>. <see cref="Throttled"/> and <see cref="Folded"/> are
/// reported only for a configured channel that was consulted.
/// </summary>
public enum AlertChannelOutcome
{
    /// <summary>Nothing was consulted on this channel: it is not configured on this store, or a mute rule
    /// suppressed the alert before any channel was consulted. The default, so a channel a caller forgot to
    /// answer for claims nothing.</summary>
    NotAttempted = 0,

    /// <summary>Configured, consulted, and the delivery cooldown was still inside this alert's window, so
    /// nothing was attempted (#3314). Nothing is owed a delivery.</summary>
    Throttled = 1,

    /// <summary>Configured, outside this alert's own fingerprint window and so owed a delivery, and folded
    /// onto the metric's per-fleet roster to be named by another delivery (#3430).</summary>
    Folded = 2,

    /// <summary>Attempted, and came back unsuccessful.</summary>
    Failed = 3,

    /// <summary>Attempted, and delivered.</summary>
    Delivered = 4,
}

/// <summary>
/// The one rendering of a stored alert-history row's delivery status, shared by Lite's
/// <c>AlertHistoryRow</c> and the Darling Viewer's. It never renders "Shown" for a row a headless service
/// wrote, since no UI event happened.
/// </summary>
public static class AlertDeliveryStatus
{
    /// <summary>What to show an operator for a stored row.</summary>
    /// <param name="sent">The row's <c>alert_sent</c>.</param>
    /// <param name="channel">The row's <c>notification_type</c>.</param>
    /// <param name="sendError">The row's <c>send_error</c>.</param>
    /// <param name="producerHadTrayChannel">
    /// Whether the SKU that WROTE the store records a tray channel. Lite: true. The Darling Viewer: false, since
    /// the service that wrote its rows has no tray.
    /// </param>
    /// <remarks>
    /// <para><c>alert_sent = true</c> with <c>tray</c> can only be a legacy resolution row, so it renders as
    /// <see cref="NoChannel"/> on either SKU.</para>
    /// <para><c>alert_sent = false</c> with <c>tray</c> and no producer tray cannot be decoded, so it renders
    /// <see cref="Logged"/> (#2781).</para>
    /// <para><see cref="AlertDelivery.ChannelUndelivered"/> covers a throttle, a #3430 fold and a failed post, so it
    /// renders <see cref="NotSent"/>: <see cref="Throttled"/> would hide a webhook outage.</para>
    /// </remarks>
    public static string Describe(bool sent, string? channel, string? sendError, bool producerHadTrayChannel)
    {
        if (channel == AlertDelivery.ChannelNotApplicable)
        {
            return NoChannel;
        }

        /* The legacy resolution signature. Unreachable for a new row: Sent implies a named delivering
           channel, so nothing can write true alongside tray again. */
        if (sent && channel == AlertDelivery.ChannelTray)
        {
            return NoChannel;
        }

        if (sent)
        {
            return Delivered;
        }

        if (!string.IsNullOrEmpty(sendError))
        {
            return Failed;
        }

        if (channel == AlertDelivery.ChannelMuted)
        {
            return Muted;
        }

        if (channel == AlertDelivery.ChannelNoneConfigured)
        {
            return NoChannelConfigured;
        }

        /* Reached only by a `failed` row with no error text. One with an error already answered Failed on
           the send_error arm above, and the two must agree: the web dashboard's lookup is a table keyed on
           notification_type alone and answers Failed either way, so without this arm an errorless `failed`
           row would read "Failed" on one surface and "Not sent" on the other. */
        if (channel == AlertDelivery.ChannelFailed)
        {
            return Failed;
        }

        if (channel == AlertDelivery.ChannelThrottled)
        {
            return Throttled;
        }

        if (channel == AlertDelivery.ChannelFolded)
        {
            return ReportedElsewhere;
        }

        /* #3712: routed to the digest by the corroboration gate. Reached before the tray arm so a Lite row can
           never read "Shown" for a finding that raised no toast — the digest route skips the tray too. */
        if (channel == AlertDelivery.ChannelDigest)
        {
            return Digest;
        }

        /* Lite's tray toast is a real delivery to a real channel. On a store whose producer had no tray
           the same stored value carries no information at all, so it gets #2781's neutral "Logged" — the
           label the web surface already chose for this exact row, rather than a second word for it. */
        if (channel == AlertDelivery.ChannelTray)
        {
            return producerHadTrayChannel ? Shown : Logged;
        }

        return NotSent;
    }

    public const string NoChannel = "No channel";
    public const string NoChannelConfigured = "No channel configured";
    public const string Delivered = "Delivered";
    public const string Failed = "Failed";
    public const string Muted = "Muted";
    public const string Shown = "Shown";

    /// <summary>The delivery cooldown was still inside this alert's window, so no channel was attempted.
    /// A working throttle, and a different operator response from <see cref="Failed"/> — which is why the
    /// two are separate labels rather than one <see cref="NotSent"/>.</summary>
    public const string Throttled = "Throttled";

    /// <summary>#3430: this alert's delivery was folded onto another card, which names it under
    /// <see cref="AlertDelivery.ChannelFolded"/>'s roster heading. It reached the channel — on that
    /// card — so the label says reported rather than suppressed.</summary>
    public const string ReportedElsewhere = "Reported elsewhere";

    /// <summary>#3712: an analysis finding the corroboration gate routed to the daily digest and the web/MCP
    /// surfaces instead of a paging channel. Reported, not paged — the word says where it went rather than
    /// what it was denied.</summary>
    public const string Digest = "Digest";

    /// <summary>#2781/#2814's label for a stored <c>tray</c> row on a surface with no tray: a history row
    /// was written and no channel was involved, with no claim either way. Reached only by rows written
    /// before this taxonomy, since a SKU without a tray no longer records one.</summary>
    public const string Logged = "Logged";

    public const string NotSent = "Not sent";
}
