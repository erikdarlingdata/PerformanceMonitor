/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// When an alert that no channel delivered is due again (#4795), per alert key. Connection and AG alerts are edges with no state
/// machine to bring them back.
/// <para><see cref="Record"/> takes the send's <see cref="AlertDelivery"/>. If every channel failed
/// (<see cref="FailedSendBackoff.EveryChannelFailed"/>) the key is due after <see cref="AlertEngine.ChannelFailureRetryDelay"/>,
/// doubling, capped by the caller (the alert cooldown). Any other answer clears it, because retrying a partly delivered alert
/// would send twice on the channel that worked. <see cref="Clear"/> and <see cref="ClearPrefix"/> drop keys without a send.</para>
/// <para>In memory and thread-safe (Lite records from a send task's continuation). A restart forgets pending retries.</para>
/// </summary>
public sealed class FailedSendRetryTracker
{
    /// <summary>The one family every key of this tracker is counted under in the shared streak bookkeeping.</summary>
    private const string Family = "retry";

    /// <summary>One key's pending retry: when it is due, and the cap it was recorded under, which is the longest wait
    /// <see cref="Record"/> can set (the delay is never more than the cap), so the furthest ahead of the clock a due
    /// time is ever stamped.</summary>
    private readonly record struct Pending(DateTime DueUtc, TimeSpan Cap);

    private readonly FailedSendBackoff _streaks = new();
    private readonly ConcurrentDictionary<string, Pending> _due = new(StringComparer.Ordinal);

    /// <inheritdoc cref="Record(string, AlertDelivery?, DateTime, TimeSpan, out TimeSpan, out int)"/>
    public bool Record(string key, AlertDelivery? delivery, DateTime nowUtc, TimeSpan cap) =>
        Record(key, delivery, nowUtc, cap, out _, out _);

    /// <summary>
    /// Records one send's answer for <paramref name="key"/>. Returns true when every channel failed: the key is due
    /// again <paramref name="delay"/> after <paramref name="nowUtc"/> and <paramref name="failures"/> is its place in
    /// the streak. Returns false, with the key cleared, for any other answer.
    /// </summary>
    public bool Record(
        string key, AlertDelivery? delivery, DateTime nowUtc, TimeSpan cap, out TimeSpan delay, out int failures)
    {
        if (!FailedSendBackoff.EveryChannelFailed(delivery))
        {
            Clear(key);
            delay = TimeSpan.Zero;
            failures = 0;
            return false;
        }

        delay = _streaks.RecordFailure(Family, key, nowUtc, cap, out failures);
        _due[key] = new Pending(nowUtc + delay, cap);
        return true;
    }

    /// <summary>When the key is due again as of <paramref name="nowUtc"/>, or null when nothing is pending. A stamp more
    /// than its cap ahead of <paramref name="nowUtc"/> can only come from a wall clock that stepped backwards (#4732),
    /// so it is returned as <paramref name="nowUtc"/>. The same rule as <see cref="RetryPending"/>.</summary>
    public DateTime? DueUtc(string key, DateTime nowUtc) =>
        _due.TryGetValue(key, out var pending) ? ClampDue(pending, nowUtc) : null;

    /// <summary>When the key is due again as <see cref="Record"/> stamped it, whatever the clock reads now, or null when
    /// nothing is pending for it. Not for judging a retry, because a clock that stepped backwards since the stamp leaves
    /// it further ahead than a wait can be (<see cref="DueUtc(string, DateTime)"/> is the one that allows for that):
    /// it is here for a test that pins what the record wrote.</summary>
    public DateTime? StampedDueUtc(string key) => _due.TryGetValue(key, out var pending) ? pending.DueUtc : null;

    /// <summary>True from a send that reached no channel until its retry is due. A due time more than its cap ahead
    /// of <paramref name="nowUtc"/> can only come from a backward clock step (#4732), so the retry counts as due now.
    /// The rule of <c>CollectorCadence.ClampDue</c>, copied because this project does not reference the collectors, and
    /// a test pins the two equal.</summary>
    public bool RetryPending(string key, DateTime nowUtc) =>
        _due.TryGetValue(key, out var pending) && nowUtc < ClampDue(pending, nowUtc);

    /// <summary>The one copy of the backward-step rule, for <see cref="RetryPending"/> and
    /// <see cref="DueUtc(string, DateTime)"/>: the stamp, unless it is more than the cap it was recorded under ahead of
    /// <paramref name="nowUtc"/>, in which case <paramref name="nowUtc"/>.</summary>
    private static DateTime ClampDue(Pending pending, DateTime nowUtc) =>
        pending.DueUtc - nowUtc > pending.Cap ? nowUtc : pending.DueUtc;

    /// <summary>Ends the key: nothing is pending, and the next failure starts at a minute again.</summary>
    public void Clear(string key)
    {
        _streaks.RecordDelivered(Family, key);
        _due.TryRemove(key, out _);
    }

    /// <summary>
    /// Ends every key that starts with <paramref name="prefix"/> (ordinal), each as <see cref="Clear"/> does, for a
    /// scope that goes away as a whole such as a server removed from monitoring. An empty prefix is refused, because it
    /// would end every key.
    /// </summary>
    public void ClearPrefix(string prefix)
    {
        ArgumentException.ThrowIfNullOrEmpty(prefix);

        foreach (var key in _due.Keys)
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal))
            {
                Clear(key);
            }
        }
    }
}
