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
using System.Linq;
using System.Threading.Tasks;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Per-incident-fingerprint delivery cooldown shared by the email (<see cref="EmailSendCore"/>) and webhook
/// (<see cref="WebhookAlertService"/>) send paths (#1154). It is keyed per #1140 dedup fingerprint, so a distinct fingerprint
/// is delivered while a repeat of the same one stays suppressed (#1091). Alerts with no fingerprintable incidents (Incidents
/// null or empty) fall back to the metric-level key.
/// </summary>
public sealed class IncidentCooldown
{
    private readonly ConcurrentDictionary<string, DateTime> _cooldowns = new();

    /* When a delivered resolve cleared a key. ClearMetric writes the metric-level and replica-scoped keys
       ("{prefix}{server}:{metric}" and "{prefix}{server}:{metric}:{scope}"), and ClearIncident writes one incident's key
       ("{prefix}{server}:{metric}:{dedupKey}"). EvaluateAsync reads it so a history row from before the clear does not
       seed the cooldown again, which would suppress the next alert after "down, back, down". */
    private readonly ConcurrentDictionary<string, DateTime> _clearedAtUtc = new();

    private readonly string _keyPrefix;
    private readonly Func<string, string, string?, Task<DateTime?>>? _seedLastSentUtc;

    /// <param name="keyPrefix">
    /// Per-channel prefix so keys never collide: <c>""</c> for email, <c>"webhook:"</c> for webhook.
    /// </param>
    /// <param name="seedLastSentUtc">
    /// Lazy restart seed returning the last successful send time, or <c>null</c>. <c>dedupKey</c> is <c>null</c> for the
    /// metric-level fallback. A <c>null</c> delegate disables seeding
    /// (<c>WebhookCooldownSeedTests.NullHistoryStore_NoSeed_AttemptsPost</c>).
    /// </param>
    public IncidentCooldown(string keyPrefix, Func<string, string, string?, Task<DateTime?>>? seedLastSentUtc)
    {
        _keyPrefix = keyPrefix;
        _seedLastSentUtc = seedLastSentUtc;
    }

    /// <summary>
    /// Decides whether to send, seeding unseen keys and evicting stale ones. Does not stamp: call <see cref="Stamp"/> only
    /// after a successful send, which stamps every candidate key. Sends when any key is fresh; the per-key verdicts are
    /// <see cref="Decision.DeliverableDedupKeys"/> (#3313).
    /// </summary>
    /// <param name="scope">
    /// #5469: folded into the metric-level fallback key only ("{server}:{metric}:{scope}") for separate windows, one per
    /// server that sees it (#12577). A scoped key is never seeded (history has no scope), so after a restart it may
    /// re-post once but never swallows a notice.
    /// </param>
    /// <param name="pairedEdge">
    /// #5469: the other edge of a recovery pair, passed only under PagerDuty auto-resolve when PagerDuty is routed. The
    /// seed skips if that edge sent more recently, mirroring <see cref="ClearMetric"/> across restarts. It counts any
    /// delivered webhook row, so after a failed close the worst case is one extra notice.
    /// </param>
    /// <param name="bypassCooldown">
    /// #5641: a tier escalation, sent whatever the window says, and the stamp restarts it. Keys are still read and seeded,
    /// so <see cref="Decision.AnyFirstNotice"/> stays truthful.
    /// </param>
    public async Task<Decision> EvaluateAsync(
        string serverId, string metricName, IReadOnlyList<AlertIncident>? incidents, TimeSpan window,
        string? scope = null, string? pairedEdge = null, bool bypassCooldown = false)
    {
        var now = DateTime.UtcNow;
        Evict(now, window);

        var keys = BuildKeys(serverId, metricName, incidents, scope);

        bool anyFresh = false;
        bool anyFirstNotice = false;
        bool fingerprinted = false;
        var deliverable = new List<string>(keys.Count);

        foreach (var (key, dedupKey) in keys)
        {
            var scopedFallback = scope is not null && dedupKey is null;
            if (_seedLastSentUtc is not null && !scopedFallback && !_cooldowns.ContainsKey(key))
            {
                var lastSent = await _seedLastSentUtc(serverId, metricName, dedupKey);

                /* A row older than the recorded clear is the row the clear was FOR — re-seeding it would
                   undo ClearMetric whenever the map entry is gone from memory but the history row is not
                   (the pair-of-points this fix exists for). A seed newer than the clear still applies: a
                   genuinely new send happened after the resolve, and that send's row re-arms the window
                   normally.

                   #10161: a metric-level key (no incident fingerprint, such as AG Replica Disconnected) names
                   no incident, so a send older than Evict's horizon (2x the window) belongs to an EARLIER
                   episode and is not read back. Without the bound Evict forgot the key and the next evaluation
                   re-seeded it from the log, so the key never read as a first notice again, and a new outage
                   that landed inside another server's carrier window was folded, then expired unnamed. A send
                   inside the horizon still seeds, so a restart does not re-announce a recent one. A
                   fingerprinted key is left as it was: the fingerprint IS the incident's identity, so an old
                   send of the same fingerprint is that incident recurring, which #3430's ceiling caps. */
                if (lastSent.HasValue &&
                    (!_clearedAtUtc.TryGetValue(key, out var clearedAtUtc) || lastSent.Value > clearedAtUtc) &&
                    (dedupKey is not null || lastSent.Value >= now - TimeSpan.FromTicks(window.Ticks * 2)))
                {
                    /* #5469: a restart loses the in-memory clears, so the history stands in for them. The
                       pair's other edge sending after this one is the same fact a clear records (the next
                       firing or recovery opens a new incident), so this edge's row is not seeded. Equal
                       times seed, like the clear comparison above: only a strictly newer send wins. */
                    var supersededByOtherEdge = false;
                    if (pairedEdge is not null && dedupKey is null)
                    {
                        var otherSent = await _seedLastSentUtc(serverId, pairedEdge, null);
                        supersededByOtherEdge = otherSent.HasValue && otherSent.Value > lastSent.Value;
                    }

                    if (!supersededByOtherEdge)
                        _cooldowns.TryAdd(key, lastSent.Value);
                }
            }

            /* Read once and keep BOTH halves. The absence of an entry after the seed attempt is the only
               place in the pipeline that can tell "never delivered on this channel" from "delivered, and
               the window has elapsed" — the map holds an entry only because Stamp wrote one after a
               successful send or because the seed answered with a real one. The freshness test discards
               that distinction, and #3430's aggregate ceiling turns on it. */
            var everSent = _cooldowns.TryGetValue(key, out var last);
            if (everSent && last > now)
            {
                /* #4732: a send time AHEAD of the clock (it stepped back since the send, or the seed above read a
                   history row from before the step) is replaced by this reading and counted from there, so the
                   repeat is due one window after the first evaluation that sees the step, not the step plus the
                   window. Compare-and-swap: a Stamp that landed meanwhile is newer than either. (This assembly
                   does not reference PerformanceMonitor.Common, where LastFiredStamp holds the rule for maps.) */
                _cooldowns.TryUpdate(key, now, last);
                last = now;
            }

            var fresh = !everSent || now - last >= window;
            if (fresh)
                anyFresh = true;
            if (!everSent)
                anyFirstNotice = true;

            if (dedupKey is not null)
            {
                fingerprinted = true;
                /* #5641: a bypassed send delivers the whole alert, so every fingerprint it carries is
                   deliverable, not just the ones whose window has elapsed. Left on the freshness list, an
                   escalation inside the window would go out with no dedup keys and the delivery filter would
                   cut every incident from the card. */
                if (fresh || bypassCooldown)
                    deliverable.Add(dedupKey);
            }
        }

        /* null, not empty, on the metric-level fallback: "this alert has no fingerprints to filter" and
           "every one of its fingerprints is in cooldown" are different answers, and the render has to be
           able to tell them apart (an empty list would read as "show nothing"). */
        return new Decision(
            anyFresh || bypassCooldown, keys.Select(k => k.Key).ToList(), now, fingerprinted ? deliverable : null,
            anyFirstNotice, bypassCooldown);
    }

    /// <summary>
    /// Stamps every candidate key from a <see cref="Decision"/> to its evaluation time. Call ONLY after a
    /// successful send (a failed send must not start the cooldown).
    /// </summary>
    public void Stamp(Decision decision)
    {
        foreach (var key in decision.Keys)
            _cooldowns[key] = decision.EvaluatedAtUtc;
    }

    /// <summary>
    /// Forgets the metric-level fallback entry, after a delivered PagerDuty auto-resolve close (firing metric) or a
    /// delivered firing (recovery metric, #5469). Call only on a delivered send.
    /// <para>Sticky across history re-seeds: the clear time is kept and older rows are ignored by the seed. A restart
    /// discards it (see <c>pairedEdge</c> of <see cref="EvaluateAsync"/>).</para>
    /// <para>With <paramref name="scope"/> (#5469: the AG replica) it forgets that replica for every server (#12577), so
    /// a sibling still down is not re-armed.</para>
    /// </summary>
    public void ClearMetric(string serverId, string metricName, string? scope = null)
    {
        var key = FallbackKey(serverId, metricName, scope);
        _clearedAtUtc[key] = DateTime.UtcNow;
        _cooldowns.TryRemove(key, out _);

        if (scope is null)
            return;

        /* #12577: the server that sees an AG replica reconnect is often not the one that saw it disconnect. */
        var anyServer = $":{metricName}:{scope}";
        foreach (var entry in _cooldowns)
        {
            if (entry.Key.EndsWith(anyServer, StringComparison.Ordinal))
                _cooldowns.TryRemove(entry.Key, out _);
        }
    }

    /// <summary>
    /// Forgets one incident's entry on one server, the fingerprinted key <see cref="EvaluateAsync"/> stamped, after that
    /// incident was closed (#12629). The clear instant is recorded as <see cref="ClearMetric"/> records it, so the history
    /// seed does not put the entry back. Every other incident of the metric keeps its window.
    /// </summary>
    public void ClearIncident(string serverId, string metricName, string dedupKey)
    {
        var key = $"{_keyPrefix}{serverId}:{metricName}:{dedupKey}";
        _clearedAtUtc[key] = DateTime.UtcNow;
        _cooldowns.TryRemove(key, out _);
    }

    private string FallbackKey(string serverId, string metricName, string? scope) =>
        scope is null ? $"{_keyPrefix}{serverId}:{metricName}" : $"{_keyPrefix}{serverId}:{metricName}:{scope}";

    // Distinct non-blank fingerprints -> one "{prefix}{server}:{metric}:{dedupKey}" key each; no
    // fingerprint -> the single "{prefix}{server}:{metric}" fallback key (pre-#1154 behavior). A blank
    // DedupKey can't occur (AlertFingerprint returns null incidents, filtered upstream) but is excluded
    // defensively so it never produces a "…::" key.
    private List<(string Key, string? DedupKey)> BuildKeys(
        string serverId, string metricName, IReadOnlyList<AlertIncident>? incidents, string? scope)
    {
        var dedupKeys = incidents?
            .Select(i => i.DedupKey)
            .Where(k => !string.IsNullOrEmpty(k))
            .Distinct(StringComparer.Ordinal)
            .ToList();

        if (dedupKeys is { Count: > 0 })
            return dedupKeys
                .Select(d => ($"{_keyPrefix}{serverId}:{metricName}:{d}", (string?)d))
                .ToList();

        /* #5469: the scope joins the fallback key only. The AG pair is stateless (no incidents), so it always
           lands here; a null scope is the pre-existing key byte for byte. */
        return new List<(string, string?)> { (FallbackKey(serverId, metricName, scope), null) };
    }

    /* Drop entries past 2x the window so the per-fingerprint dict stays bounded — any entry past 1x is
       already re-fire-eligible, so doubling only adds clock-skew margin and can never evict a key that
       could still suppress. A key dropped here that later recurs is re-seeded from history on next touch;
       that's a wash, not a bug. Mirrors AnalysisNotificationService's prune idiom.
       The cleared-at map lives under the same rule: a clear at least two windows old names an incident
       that cannot still be re-seeding from inside the window, so both maps face the same pruneBefore.
       Pruning a CLEAR can un-cover a history row (the seed would apply again) — but only for a row at
       least two windows old by the same measure, which re-fires anyway. */
    private void Evict(DateTime now, TimeSpan window)
    {
        var pruneBefore = now - TimeSpan.FromTicks(window.Ticks * 2);
        foreach (var entry in _cooldowns)
        {
            if (entry.Value < pruneBefore)
                _cooldowns.TryRemove(entry.Key, out _);
        }

        foreach (var entry in _clearedAtUtc)
        {
            if (entry.Value < pruneBefore)
                _clearedAtUtc.TryRemove(entry.Key, out _);
        }
    }

    /// <summary>Live key count, for tests asserting eviction keeps the dict bounded.</summary>
    internal int TrackedKeyCount => _cooldowns.Count;

    /// <summary>Live cleared-entry count, for tests asserting the clear record faces the same eviction bound.</summary>
    internal int TrackedClearCount => _clearedAtUtc.Count;

    /// <summary>The send decision plus the candidate keys to stamp on a successful send.</summary>
    /// <param name="DeliverableDedupKeys">
    /// #3313: the #1140 fingerprints outside their own window, the incidents to render
    /// (<see cref="IncidentDeliveryFilter.ForDelivery"/>). <c>null</c> on the metric-level fallback: nothing to filter.
    /// </param>
    /// <param name="AnyFirstNotice">
    /// #3430: whether any candidate key had no prior successful send on this channel. It reads true when history aged out
    /// or there is no store, erring toward a post, not a dropped incident: <see cref="RepeatDeliveryBudget"/> exempts
    /// first notices from its ceiling (#1154). Required, not defaulted, since a wrong default drops incidents.
    /// </param>
    /// <param name="Bypassed">
    /// #5641: the window was ignored for a tier escalation. <see cref="RepeatDeliveryBudget"/> lets it past the repeat
    /// ceiling too.
    /// </param>
    public sealed record Decision(
        bool ShouldSend,
        IReadOnlyList<string> Keys,
        DateTime EvaluatedAtUtc,
        IReadOnlyList<string>? DeliverableDedupKeys,
        bool AnyFirstNotice,
        bool Bypassed = false);
}
