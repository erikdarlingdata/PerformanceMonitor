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
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Retries an alert whose every channel failed (an HTTP 429 or 5xx, a timeout) sooner than its cooldown (#4752), since a
/// family stamps the cooldown before it delivers. The caller counts each such send per (family, key) and gets back a wait: a
/// minute, doubling with each further failure in a row, never longer than the cap it passes (the family's cooldown).
/// <para><see cref="RecordDelivered"/> ends a streak, and so does a failure more than twice the cap after the previous one (at
/// the cap, a live streak's gap is a little over one cap).</para>
/// <para>In memory only and thread-safe. A restart resets every streak, so a first retry is only ever earlier.</para>
/// </summary>
public sealed class FailedSendBackoff
{
    /// <summary>
    /// How many tracked pairs it takes before <see cref="RecordFailure"/> also drops the streaks that cannot matter.
    /// A delivery is the only other thing that drops a pair, and a family keyed per run (a long-running job) leaves one
    /// behind for every run that ended undelivered.
    /// </summary>
    private const int PruneAbove = 1024;

    private readonly ConcurrentDictionary<(string Family, string Key), Streak> _streaks = new();

    /// <summary>One pair's run of failures: how many, when the last one was, and the cap it was given.</summary>
    private readonly record struct Streak(int Failures, DateTime LastFailureUtc, TimeSpan Cap);

    /// <summary>
    /// True when the send was attempted and NOTHING reached an operator (#4752): <see cref="AlertDelivery.Sent"/> is false and
    /// <see cref="AlertDelivery.SendError"/> is set (a failed email, or a webhook fan-out whose every post failed). A PARTIAL
    /// failure has <c>Sent</c> true and is not retried, or the channel that worked would get it twice. <c>null</c>, muted,
    /// folded and no-channel fires count as delivered. For a throttled one see <see cref="HeldByCooldown"/>.
    /// </summary>
    public static bool EveryChannelFailed(AlertDelivery? delivery) =>
        delivery is { Sent: false, SendError: not null };

    /// <summary>True when the notification cooldown held the send and no channel received it (#13544).</summary>
    public static bool HeldByCooldown(AlertDelivery? delivery) =>
        delivery is { Sent: false, Channel: AlertDelivery.ChannelThrottled };

    /// <summary>
    /// The one delivery a Per-event split reports (#4822), from the N it sent: the first that reached a channel
    /// (<see cref="AlertDelivery.Sent"/>), so the alert is not sent again. Otherwise the first for which
    /// <see cref="EveryChannelFailed"/> holds, so the engine retries while throttled incidents stay throttled. Otherwise the
    /// first that the cooldown held (<see cref="HeldByCooldown"/>), so the engine knows that nobody was told. When a mute or
    /// digest rule silenced every one (#14641), the first of those, for the same reason. Otherwise <c>null</c>, because nothing
    /// was attempted. <c>null</c> entries are skipped.
    /// </summary>
    public static AlertDelivery? ReportForSplit(IReadOnlyList<AlertDelivery?> deliveries)
    {
        AlertDelivery? failed = null;
        AlertDelivery? held = null;
        AlertDelivery? silenced = null;
        var allSilenced = true;
        foreach (var delivery in deliveries)
        {
            if (delivery is null)
            {
                continue;
            }

            if (delivery.Sent)
            {
                return delivery;
            }

            if (delivery.Channel is AlertDelivery.ChannelMuted or AlertDelivery.ChannelDigest)
            {
                silenced ??= delivery;
                continue;
            }

            allSilenced = false;

            if (failed is null && EveryChannelFailed(delivery))
            {
                failed = delivery;
            }
            else if (held is null && HeldByCooldown(delivery))
            {
                held = delivery;
            }
        }

        return failed ?? held ?? (allSilenced ? silenced : null);
    }

    /// <summary>
    /// Counts one more failed send for (<paramref name="family"/>, <paramref name="key"/>) and returns how long to wait
    /// before it is tried again: <see cref="AlertEngine.ChannelFailureRetryDelay"/> of the failures in a row, capped at
    /// <paramref name="cap"/>. When the previous failure is more than twice <paramref name="cap"/> before
    /// <paramref name="nowUtc"/>, the streak has lapsed and this is failure one again.
    /// </summary>
    public TimeSpan RecordFailure(string family, string key, DateTime nowUtc, TimeSpan cap) =>
        RecordFailure(family, key, nowUtc, cap, out _);

    /// <summary>
    /// <see cref="RecordFailure"/>, also reporting the failure's place in the streak for a log line.
    /// </summary>
    public TimeSpan RecordFailure(string family, string key, DateTime nowUtc, TimeSpan cap, out int failures)
    {
        var streak = _streaks.AddOrUpdate(
            (family, key),
            _ => new Streak(1, nowUtc, cap),
            (_, previous) => nowUtc - previous.LastFailureUtc > cap + cap
                ? new Streak(1, nowUtc, cap)
                : new Streak(previous.Failures < int.MaxValue ? previous.Failures + 1 : previous.Failures, nowUtc, cap));

        if (_streaks.Count > PruneAbove)
        {
            Prune(nowUtc);
        }

        failures = streak.Failures;
        return AlertEngine.ChannelFailureRetryDelay(streak.Failures, cap);
    }

    /// <summary>
    /// A send for (<paramref name="family"/>, <paramref name="key"/>) reached an operator, was muted or reported
    /// nothing: the failure streak is over, and the next failure starts again at a minute.
    /// </summary>
    public void RecordDelivered(string family, string key) => _streaks.TryRemove((family, key), out _);

    /// <summary>
    /// True when (<paramref name="family"/>, <paramref name="key"/>) has a failure streak still open at
    /// <paramref name="nowUtc"/> (#5715): the last failure was no more than twice its cap ago. An older streak counts as none
    /// (<see cref="RecordFailure"/> would restart it). Read-only: it neither extends nor ends a streak.
    /// </summary>
    public bool HasOpenStreak(string family, string key, DateTime nowUtc) =>
        _streaks.TryGetValue((family, key), out var streak)
        && nowUtc - streak.LastFailureUtc <= streak.Cap + streak.Cap;

    /// <summary>How many (family, key) pairs are in a failure streak right now.</summary>
    public int TrackedCount => _streaks.Count;

    /// <summary>
    /// Drops every streak whose last failure is more than twice its own cap ago, so a family keyed per run does not
    /// grow the table for the life of the process. Such a streak already equals none, so no answer changes.
    /// </summary>
    private void Prune(DateTime nowUtc)
    {
        foreach (var entry in _streaks)
        {
            if (nowUtc - entry.Value.LastFailureUtc > entry.Value.Cap + entry.Value.Cap)
            {
                _streaks.TryRemove(entry);
            }
        }
    }
}
