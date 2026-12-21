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
/// Decides which polled alert-history rows become in-app tray toasts. The viewer has no alert engine: alerts fire
/// SERVICE-side (written to <c>config_alert_log</c> and delivered by email/Teams/Slack), so the MainWindow re-reads recent
/// history on a timer and this coordinator turns it into non-duplicated, non-spammy toasts. Pure and clock-injected so the
/// watermark and the cooldown gate are testable without WPF, Postgres or a real clock.
///
/// <para>Two-stage gate, per polled row:</para>
/// <list type="number">
/// <item><b>Seen-once watermark.</b> A row is identified by the triple the dismiss path keys on (alert_time, server_id,
/// metric_name), so a row already offered or present at startup (<see cref="Prime"/>) is never re-toasted although the poll
/// re-reads an overlapping window.</item>
/// <item><b>Per-condition cooldown.</b> A new row toasts only if the same condition (server_id, metric_name) has not
/// toasted within the cooldown window, so a condition the service logs every cycle nudges once per cooldown.</item>
/// </list>
/// <para>Muted rows never toast. Bookkeeping is pruned each call so neither map grows without bound.</para>
///
/// <para>The tray is the VIEWER's channel and the viewer honors mute rules for it itself (#3570). The service's
/// <c>muted</c> flag records its decision about its own channels against an in-memory rule cache that only a
/// control-plane reload refreshes, so a Snooze from a toast suppressed the next toast only after that chain completed.
/// <see cref="SelectToasts"/> takes the viewer's own read of the active rules and skips any row one covers, judged with
/// <see cref="MuteRule.MatchesAt"/> over <see cref="ViewerAlertRow.ToMuteContext"/>, so a rule the snooze just wrote
/// stops toasts on the next poll. The service's <c>muted</c> flag is still honored, and the two are ORed.</para>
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

        foreach (var row in existingRows)
        {
            _seen[RowKey(row)] = row.AlertTime;
        }
    }

    /// <summary>
    /// Filters a freshly polled batch to the rows that should toast now, updating the seen-set and cooldown state. Rows are
    /// considered oldest-first so the EARLIEST row of a burst sharing a condition wins the cooldown slot. A row is emitted only
    /// when it is new, not muted (by the service's flag or a rule in <paramref name="muteRules"/>), and its condition is outside
    /// the cooldown window. Every processed row is marked seen, so it is considered exactly once.
    /// </summary>
    /// <param name="polledRows">The latest read of recent, non-dismissed alert rows (any order).</param>
    /// <param name="nowUtc">The current time (injected for testability).</param>
    /// <param name="cooldown">
    /// The per-condition cooldown window (the "Tray notification cooldown" setting). <see cref="TimeSpan.Zero"/>
    /// or negative disables the cooldown so every new, unmuted row toasts.
    /// </param>
    /// <param name="muteRules">
    /// The mute rules as this viewer knows them (#3570): its latest read of <c>config_mute_rules</c> plus any rule it just
    /// wrote (a tray Snooze, a server Silence). A row covered by a rule enabled and unexpired at <paramref name="nowUtc"/> is
    /// marked seen and never toasted, so a rule that later expires does not replay the rows it covered. Null or empty means
    /// the service's flag alone.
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

            if (row.Muted)
            {
                continue; /* Lite parity: a muted row is logged but never toasted */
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
