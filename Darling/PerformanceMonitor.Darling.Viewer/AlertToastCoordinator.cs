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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Decides which polled alert-history rows become tray toasts. Alerts fire service-side, so the MainWindow re-reads recent
/// history on a timer. Pure and clock-injected for testing.
///
/// <para>Two gates: a seen-once watermark on (alert_time, server_id, metric_name), with startup rows primed by
/// <see cref="Prime"/>, then a per-condition cooldown on (server_id, metric_name). Muted rows never toast.</para>
///
/// <para>The viewer applies mute rules itself (#3570) since the service's <c>muted</c> flag comes from a cache that only a
/// control-plane reload refreshes, so a Snooze takes effect on the next poll. Either flag or rule suppresses.</para>
/// </summary>
public sealed class AlertToastCoordinator
{
    /// <summary>How long a seen-row key is retained. Must be at least the poll fetch window so a row still
    /// inside that window is never pruned early and re-toasted.</summary>
    private readonly TimeSpan _seenRetention;

    /// <summary>rowKey (alert_time|server_id|metric) → the row's alert_time, for seen-once + pruning.</summary>
    private readonly Dictionary<string, DateTime> _seen = new(StringComparer.Ordinal);

    /// <summary>condKey (server_id|metric) → the last toast's nowUtc, for the cooldown gate + pruning.</summary>
    private readonly Dictionary<string, DateTime> _lastToast = new(StringComparer.Ordinal);

    /// <summary>#5641: the conditions whose last toast was a Critical row, so a Warning toast followed by a Critical
    /// row of an escalation-opted-in metric (<see cref="TierEscalation.IsOptedIn"/>) toasts at once instead of
    /// waiting out the tray cooldown. Kept in step with <see cref="_lastToast"/>.</summary>
    private readonly HashSet<string> _lastToastWasCritical = new(StringComparer.Ordinal);

    /// <summary>Each open condition: false while every row of it was held for the digest. Nobody was told that such a condition
    /// started, so its clear shows no toast (#14648). The subject is null for a row that names none.</summary>
    private readonly Dictionary<(int ServerId, string Metric, string? Subject), bool> _openConditionPaged = new();

    /// <param name="seenRetention">
    /// How long to remember a row so the overlapping poll window doesn't re-toast it. Pass at least the
    /// poll fetch window (the MainWindow passes fetch-window + a margin).
    /// </param>
    public AlertToastCoordinator(TimeSpan seenRetention)
    {
        if (seenRetention <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(seenRetention), "Retention must be positive.");
        }

        _seenRetention = seenRetention;
    }

    /// <summary>The distinct-row identity (matches the dismiss key: alert_time + server_id + metric_name).</summary>
    private static string RowKey(ViewerAlertRow row) =>
        string.Concat(row.AlertTime.Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture), "|",
            row.ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture), "|", row.MetricName);

    /// <summary>The condition identity the cooldown throttles (server + metric).</summary>
    private static string ConditionKey(ViewerAlertRow row) =>
        string.Concat(row.ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture), "|", row.MetricName);

    /// <summary>
    /// Seeds the seen-set from rows that existed when the viewer opened, so startup does not replay the alert history as a
    /// toast storm. Does not arm the cooldown.
    /// </summary>
    public void Prime(IEnumerable<ViewerAlertRow> existingRows)
    {
        ArgumentNullException.ThrowIfNull(existingRows);

        foreach (var row in existingRows.OrderBy(r => r.AlertTime))
        {
            _seen[RowKey(row)] = row.AlertTime;
            NoteCondition(row);
        }
    }

    /// <summary>Follows whether an open condition ever paged. Returns false for the clear of one that was only ever held.</summary>
    private bool NoteCondition(ViewerAlertRow row)
    {
        if (row.IsResolved)
        {
            if (AlertResolutionRecords.ReadResolvesSubject(row.ContextJson) is { } subject)
            {
                /* A row stored without a subject by an older service stands for every subject, so it stays. */
                return _openConditionPaged.Remove((row.ServerId, row.MuteMetricName, subject), out var paged)
                    || _openConditionPaged.TryGetValue((row.ServerId, row.MuteMetricName, null), out paged)
                        ? paged
                        : true;
            }

            var open = _openConditionPaged
                .Where(c => c.Key.ServerId == row.ServerId && c.Key.Metric == row.MuteMetricName).ToList();
            foreach (var condition in open)
            {
                _openConditionPaged.Remove(condition.Key);
            }

            return open.Count == 0 || open.Any(c => c.Value);
        }

        var key = (row.ServerId, row.MuteMetricName, AlertResolutionRecords.ReadFiredSubject(row.ContextJson));
        if (row.IsHeldForDigest)
        {
            _openConditionPaged.TryAdd(key, false);
        }
        else if (!row.Muted)
        {
            _openConditionPaged[key] = true;
        }

        return true;
    }

    /// <summary>
    /// Filters a polled batch to the rows to toast now, updating seen and cooldown state. Oldest first, so the earliest row
    /// of a burst wins the cooldown slot. Every processed row is marked seen.
    /// </summary>
    /// <param name="polledRows">The latest read of recent, non-dismissed alert rows (any order).</param>
    /// <param name="nowUtc">The current time (injected for testability).</param>
    /// <param name="cooldown">
    /// The per-condition cooldown (the "Tray notification cooldown" setting). Zero or negative disables it.
    /// </param>
    /// <param name="muteRules">
    /// The mute rules this viewer knows (#3570), including any it just wrote. A row covered by an enabled, unexpired rule is
    /// marked seen and never toasted, so it does not replay when the rule expires. Null or empty means the service's flag only.
    /// </param>
    public IReadOnlyList<ViewerAlertRow> SelectToasts(
        IEnumerable<ViewerAlertRow> polledRows, DateTime nowUtc, TimeSpan cooldown,
        IReadOnlyList<MuteRule>? muteRules = null)
    {
        ArgumentNullException.ThrowIfNull(polledRows);

        var toasts = new List<ViewerAlertRow>();

        foreach (var row in polledRows.OrderBy(r => r.AlertTime))
        {
            var rowKey = RowKey(row);
            if (_seen.ContainsKey(rowKey))
            {
                continue; /* already offered (or primed at startup) — never re-toast */
            }

            _seen[rowKey] = row.AlertTime; /* processed exactly once, whatever we decide below */

            if (!NoteCondition(row))
            {
                continue;
            }

            if (row.Muted)
            {
                continue; /* Lite parity: a muted row is logged but never toasted */
            }

            if (row.IsHeldForDigest)
            {
                continue; /* nobody is paged for it, so it must not take the cooldown of a row that pages (#14648) */
            }

            if (IsMutedByViewerRules(row, muteRules, nowUtc))
            {
                continue; /* #3570: a rule this viewer holds covers the row — the tray honors it without waiting on the service */
            }

            var conditionKey = ConditionKey(row);

            /* #5641: the service delivers a Warning-to-Critical escalation of an opted-in alert past its own
               cooldown, so the tray must not hold the same row back for ITS cooldown: the last toast for this
               condition was a Warning and this row is Critical. A Critical row after a Critical toast, and
               every Warning row, follow the cooldown as before. */
            var escalation = row.IsCritical
                && TierEscalation.IsOptedIn(row.MetricName)
                && _lastToast.ContainsKey(conditionKey)
                && !_lastToastWasCritical.Contains(conditionKey);

            if (cooldown > TimeSpan.Zero
                && !escalation
                /* #4732: a stamp ahead of the clock (it stepped back since the toast) is replaced by this reading, so the
                   condition is held one cooldown from here, not the step plus the cooldown. */
                && PerformanceMonitor.Common.LastFiredStamp.TryGet(_lastToast, conditionKey, nowUtc, out var last)
                && nowUtc - last < cooldown)
            {
                continue; /* same condition toasted too recently */
            }

            _lastToast[conditionKey] = nowUtc;
            if (row.IsCritical)
            {
                _lastToastWasCritical.Add(conditionKey);
            }
            else
            {
                _lastToastWasCritical.Remove(conditionKey);
            }

            toasts.Add(row);
        }

        Prune(nowUtc, cooldown);
        return toasts;
    }

    /// <summary>
    /// True when any rule in <paramref name="muteRules"/> covers <paramref name="row"/> at <paramref name="nowUtc"/> (#3570).
    /// The context is built once per row and only when there are rules, so a fleet with none pays nothing for the detail-text
    /// parse. Uses the matcher of <see cref="MuteRuleService.IsAlertMuted"/> (<see cref="MuteRule.MatchesAt"/>) on the
    /// injected clock, so a test can place a rule's expiry on either side of "now".
    /// </summary>
    internal static bool IsMutedByViewerRules(ViewerAlertRow row, IReadOnlyList<MuteRule>? muteRules, DateTime nowUtc)
    {
        if (muteRules is null || muteRules.Count == 0)
        {
            return false;
        }

        var context = row.ToMuteContext();
        foreach (var rule in muteRules)
        {
            if (rule is not null && rule.MatchesAt(context, nowUtc))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Drops bookkeeping that can no longer affect a decision: a seen row older than the retention window
    /// (the poll can never re-read it) and a cooldown entry older than the effective cooldown window.
    /// </summary>
    private void Prune(DateTime nowUtc, TimeSpan cooldown)
    {
        var seenCutoff = nowUtc - _seenRetention;
        foreach (var key in _seen.Where(kv => kv.Value < seenCutoff).Select(kv => kv.Key).ToList())
        {
            _seen.Remove(key);
        }

        /* Keep a cooldown entry until it can no longer block anything — retain for the longer of the
           cooldown window and the seen-retention so a slow poll can't forget an active cooldown early. */
        var cooldownWindow = cooldown > _seenRetention ? cooldown : _seenRetention;
        var toastCutoff = nowUtc - cooldownWindow;
        foreach (var key in _lastToast.Where(kv => kv.Value < toastCutoff).Select(kv => kv.Key).ToList())
        {
            _lastToast.Remove(key);
            _lastToastWasCritical.Remove(key);
        }
    }
}
