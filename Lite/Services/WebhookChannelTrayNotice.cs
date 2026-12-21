/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The wording of Lite's tray notice for a webhook channel that keeps failing (#4750), kept out of the window so it pins
/// without one. It names the channel and, for a failure, the count. It carries no error text: a webhook error can carry the
/// endpoint's URL, which is the credential, and the balloon is readable over a shoulder and lands in the notification history.
/// </summary>
internal static class WebhookChannelTrayNotice
{
    /// <summary>The title and message for one edge, or null when <paramref name="notice"/> announces nothing.</summary>
    internal static (string Title, string Message)? For(WebhookChannelNotice notice, string channel, int consecutiveFailures)
    {
        /* #8245: the Email entry is the SMTP relay, read from the same ledger as the webhook destinations. Its text says email,
           and no more than the webhook text does: never the relay or an address. */
        var email = channel == NotificationRouter.EmailChannel;
        return notice switch
        {
            WebhookChannelNotice.Failing => (
                "Notification Channel Failing",
                email
                    ? $"Alert email has failed {consecutiveFailures} times in a row, so emailed alerts are not arriving. Other channels are not affected. The log has the error."
                    : $"The {channel} webhook has failed {consecutiveFailures} times in a row, so alerts sent to it are not arriving. Other channels are not affected. The log has the error."),
            WebhookChannelNotice.Recovered => (
                "Notification Channel Recovered",
                email ? "Alert email is delivering again." : $"The {channel} webhook is delivering again."),
            WebhookChannelNotice.TurnedOff => (
                "Notification Channel Turned Off",
                email
                    ? "Alert email was turned off (SMTP is disabled or has no recipients)."
                    : $"The {channel} webhook was turned off (no destination is configured for it)."),
            _ => null,
        };
    }
}
