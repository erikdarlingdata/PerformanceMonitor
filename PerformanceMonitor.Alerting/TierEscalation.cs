// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The Warning-to-Critical escalation rule for a two-level alert (#5641), as a helper a fire site opts into.
/// <para>Every alert holds a per-(server, metric) cooldown, so a Warning that worsens to Critical inside the window
/// would be held for the rest of it. While an incident is open and the highest tier delivered is Warning, the first
/// evaluation graded Critical is an escalation: the fire site lets it past its own cooldown and flags the context
/// (<see cref="AlertContext.EscalationBypassesCooldown"/>) so the email and webhook cooldowns and the repeat ceiling
/// let it through too. Delivering it records Critical, which restarts the clock. Critical going back to Warning
/// delivers nothing new. <see cref="Close"/> ends the incident.</para>
/// <para>A fire whose every channel failed delivered nothing, so the fire site puts the tier back
/// (<see cref="Restore"/>) and the retry is still the escalation.</para>
/// <para>The tier lives in memory, so a restart mid-incident would forget a delivered Warning while the cooldowns
/// (seeded from the alert history) hold the first Critical (#5715). The engine seeds each instance once per server
/// key per process, at the start of that server's sweep, from <c>IAlertHistoryStore.GetLastFiredTierAsync</c>: the tier
/// of the newest fire of each family's metric inside that family's cooldown, applied with <see cref="Restore"/> when
/// this process has not touched the key (<see cref="IsTouched"/>). The read returns null when no such fire exists,
/// when a resolution row is as new as the fire or newer, and for a fire whose every channel failed. A muted fire
/// counts. A failed read seeds nothing, is logged and counted, and retries on the next sweep.</para>
/// <para>Only a Warning seeds: a seeded Critical can never create an escalation (<see cref="IsEscalation"/> is
/// <c>tier &gt; highest</c>) and, since <see cref="Record"/> keeps the higher tier, could only cancel the next
/// incident's escalation. Only rows older than the engine start count (the engine passes its start instant as an
/// exclusive upper bound). The seed for a key stops at the first of: a read succeeds, this process touches the key, or
/// one cooldown has passed since the engine started. Lite writes no resolution rows, so a Warning whose incident
/// cleared inside the window still seeds there, and the next incident's first Critical goes out at once.</para>
/// <para>Opt-in: one instance per alert family, held by the engine. The fire site calls <see cref="IsEscalation"/>
/// before its cooldown test, <see cref="Record"/> when it fires and <see cref="Close"/> when the incident clears.
/// <see cref="IsOptedIn"/> names the metrics that do so, for the Darling viewer's tray-toast cooldown, which has only
/// the metric name. Every other two-level alert waits for its cooldown.</para>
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
