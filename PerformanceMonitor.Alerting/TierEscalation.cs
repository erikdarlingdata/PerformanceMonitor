// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The Warning-to-Critical escalation for a two-level alert (#5641), which a fire site opts into.
/// <para>While an incident is open with Warning the highest recorded tier (delivered, or held at a site that records a held one), the first Critical is an escalation: the fire site
/// lets it past its own cooldown and sets <see cref="AlertContext.EscalationBypassesCooldown"/> so the email and webhook
/// cooldowns and the repeat ceiling pass it too. Delivery records Critical and restarts the clock, and falling back to Warning
/// delivers nothing. <see cref="Close"/> ends the incident. If every channel failed, the site calls <see cref="Restore"/> so the
/// retry still escalates.</para>
/// <para>The tier is in memory, so the engine seeds it once per server key per process, at the start of that server's sweep, from
/// <c>IAlertHistoryStore.GetLastFiredTierAsync</c> (#5715): the newest fire of each family metric inside its seed window, applied
/// with <see cref="Restore"/> when <see cref="IsTouched"/> is false. The read returns null with no such fire, when a resolution
/// row is as new or newer, and for a fire whose every channel failed. A muted fire counts. A failed read seeds nothing, is logged
/// and counted, and retries next sweep.</para>
/// <para>Only a Warning seeds: a seeded Critical can never create an escalation (<c>tier &gt; highest</c>) and, as
/// <see cref="Record"/> keeps the higher tier, could only cancel the next one. Only rows older than the engine start count
/// (exclusive). Seeding a key stops at the first of a successful read, a local touch, or one seed window since engine start. Lite
/// writes no resolution rows, so a Warning cleared inside the window still seeds there, and the next incident's first Critical
/// goes out at once.</para>
/// <para>One instance per alert family, held by the engine: <see cref="IsEscalation"/> before the cooldown test,
/// <see cref="Record"/> on fire, <see cref="Close"/> on clear. <see cref="IsOptedIn"/> names the opted-in metrics for the Darling
/// viewer's tray-toast cooldown, which has only the metric name. Every other two-level alert waits for its cooldown.</para>
/// </summary>
public sealed class TierEscalation
{
    private static readonly HashSet<string> s_optedIn = new(StringComparer.Ordinal)
    {
        RunnableQueueEvaluator.MetricName,
        AttentionEvaluator.MetricName,
        /* #5715: the four older two-tier alerts. Their metric names are the literals the fire sites pass. */
        AlertEngine.CpuPersistenceMetric,
        AlertEngine.DeadlockWatermarkMetric,
        PostgresAlertEvaluator.PoisonWaitMetric,
        AlertEngine.VolumeFreeSpaceWatermarkMetric,
    };

    /// <summary>The metrics whose Warning-to-Critical escalation is delivered past the cooldown.</summary>
    public static IReadOnlyCollection<string> OptedInMetrics => s_optedIn;

    /// <summary>True when <paramref name="metricName"/> opted into the escalation rule.</summary>
    public static bool IsOptedIn(string? metricName) => metricName is not null && s_optedIn.Contains(metricName);

    private readonly ConcurrentDictionary<string, AlertSeverityLevel> _highestDelivered = new(StringComparer.Ordinal);

    /// <summary>The keys this process has <see cref="Record"/>ed or <see cref="Close"/>d (round 1 of #5715), which is
    /// what tells "never seen" from "seen and finished": <see cref="Highest"/> is null for both.</summary>
    private readonly ConcurrentDictionary<string, bool> _touched = new(StringComparer.Ordinal);

    /// <summary>
    /// True once this process has <see cref="Record"/>ed or <see cref="Close"/>d a tier for <paramref name="key"/>.
    /// <c>Highest(key) is null</c> is not enough for the restart seed: it is also true after <see cref="Close"/>, and a
    /// later successful seed read would bring history rows into an incident this process already finished.
    /// </summary>
    public bool IsTouched(string key) => _touched.ContainsKey(key);

    /// <summary>
    /// True when <paramref name="tier"/> is higher than anything delivered for the open incident at
    /// <paramref name="key"/>. False when nothing was delivered yet (the first fire follows the normal cooldown).
    /// </summary>
    public bool IsEscalation(string key, AlertSeverityLevel tier) =>
        _highestDelivered.TryGetValue(key, out var highest) && tier > highest;

    /// <summary>The highest tier recorded for the open incident at <paramref name="key"/>, or null when none.</summary>
    public AlertSeverityLevel? Highest(string key) =>
        _highestDelivered.TryGetValue(key, out var highest) ? highest : null;

    /// <summary>Records a fire at <paramref name="tier"/> for the open incident; the highest tier wins.</summary>
    public void Record(string key, AlertSeverityLevel tier)
    {
        _touched[key] = true;
        _highestDelivered.AddOrUpdate(key, tier, (_, highest) => tier > highest ? tier : highest);
    }

    /// <summary>
    /// Puts the tier back to <paramref name="prior"/> (the value <see cref="Highest"/> returned before the fire) after a
    /// fire whose every channel failed (#5709, as the worsening gates' <c>RestoreAlertedLevel</c> does). Nothing was
    /// delivered, so the retry must still be the escalation, not an ordinary Critical held by the cooldowns the Warning
    /// stamped. A null <paramref name="prior"/> removes the entry.
    /// </summary>
    public void Restore(string key, AlertSeverityLevel? prior)
    {
        if (prior is { } tier)
        {
            _highestDelivered[key] = tier;
        }
        else
        {
            _highestDelivered.TryRemove(key, out _);
        }
    }

    /// <summary>Ends the incident at <paramref name="key"/>: the next fire starts from nothing delivered.</summary>
    public void Close(string key)
    {
        _touched[key] = true;
        _highestDelivered.TryRemove(key, out _);
    }
}
