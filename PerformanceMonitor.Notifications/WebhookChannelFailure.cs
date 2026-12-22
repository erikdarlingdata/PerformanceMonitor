/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// One webhook destination's consecutive failures (#4750). The count only: a webhook error can carry the URL, which is
/// the credential. <paramref name="Channel"/> is a <see cref="NotificationRouter"/> channel name, and
/// <paramref name="RouteId"/> the route, or null for the settings row. Each destination is counted on its own.
/// <paramref name="Configured"/> is whether it can still be sent to: a disabled or removed one is not announced.
/// </summary>
public readonly record struct WebhookChannelFailureCount(string Channel, int ConsecutiveFailures, bool Configured, int? RouteId = null)
{
    /// <summary>The destination's identity for a host's memory of what it has announced: the channel name for
    /// the settings row's destination, the channel name and route id for a route's.</summary>
    public string Key => RouteId is { } id ? $"{Channel}:route:{id}" : Channel;

    /// <summary>The destination as alert and notice text names it: <c>Slack</c> for the settings row's
    /// destination, <c>Slack (route 7)</c> for a route's. Never the URL or key, which is the credential.</summary>
    public string Label => LabelOf(Channel, RouteId);

    /// <summary>The <see cref="Label"/> rule for a caller that holds the channel and route id and not the count.</summary>
    public static string LabelOf(string channel, int? routeId) => routeId is { } id ? $"{channel} (route {id})" : channel;
}

/// <summary>What a host should announce about one webhook channel on this observation, if anything.</summary>
public enum WebhookChannelNotice
{
    /// <summary>Nothing to announce: the channel is healthy, is still failing after it was announced, or has
    /// not yet failed often enough.</summary>
    None,

    /// <summary>The channel has reached <see cref="WebhookAlertService.FailingChannelThreshold"/> failures in
    /// a row and has not been announced as failing.</summary>
    Failing,

    /// <summary>A channel that was announced as failing has delivered again: its count is back at 0.</summary>
    Recovered,

    /// <summary>A channel that was announced as failing has no destination left: it was turned off, which is
    /// the expected response to the announcement, so the announcement is closed. Not
    /// <see cref="Recovered"/>, because the channel did not deliver again, and a host says which of the two
    /// happened.</summary>
    TurnedOff,
}

/// <summary>
/// The one definition of when a failing webhook channel is announced (#4750), shared by Darling's "Notification Channel
/// Failing" self-alert and Lite's tray notice (the <see cref="ConnectionAlertDecision"/> discipline).
/// <para>An edge: announced once at the threshold, closed once when the count returns to 0
/// (<see cref="WebhookChannelNotice.Recovered"/>) or no destination is left (<see cref="WebhookChannelNotice.TurnedOff"/>).
/// </para>
/// <para>Recovery is exactly 0: 1 or 2 after an announcement stays announced.</para>
/// <para>A channel with no destination is never announced, and an announced one not configured closes as
/// <see cref="WebhookChannelNotice.TurnedOff"/> whatever its count.</para>
/// </summary>
public static class WebhookChannelFailurePolicy
{
    /// <summary>
    /// Decides what one observation announces. <paramref name="wasFailing"/> is the caller's memory of whether this
    /// channel is announced as failing: set it after <see cref="WebhookChannelNotice.Failing"/>, clear it after
    /// <see cref="WebhookChannelNotice.Recovered"/> or <see cref="WebhookChannelNotice.TurnedOff"/>.
    /// <paramref name="configured"/> is <see cref="WebhookChannelFailureCount.Configured"/>.
    /// </summary>
    public static WebhookChannelNotice Decide(bool wasFailing, int consecutiveFailures, bool configured)
    {
        if (wasFailing && !configured)
        {
            return WebhookChannelNotice.TurnedOff;
        }

        if (!wasFailing && configured && consecutiveFailures >= WebhookAlertService.FailingChannelThreshold)
        {
            return WebhookChannelNotice.Failing;
        }

        if (wasFailing && consecutiveFailures == 0)
        {
            return WebhookChannelNotice.Recovered;
        }

        return WebhookChannelNotice.None;
    }
}
