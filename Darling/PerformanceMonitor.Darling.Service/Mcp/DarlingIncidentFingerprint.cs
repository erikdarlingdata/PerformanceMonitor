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

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Recomputes the #1140 alert fingerprint (the <b>Dedup Key</b>) for stored incident rows, so the incident readers can
/// filter by it (#2159). Nothing persists the key on the incident row, so it is derived on read, which covers all retained history.
/// <para>It calls the same groupers the alert path calls. The key is a SHA-256 over normalized identity members, and
/// any divergence makes the filter silently match nothing, which reads like "outside the window".</para>
/// <para>The key hashes the server's display name (<c>runtime.Config.DisplayName</c>), not the storage name
/// (<c>servers.server_name</c>). Callers must pass <see cref="DarlingServerResolver.FingerprintNameOf"/>'s value.</para>
/// </summary>
internal static class DarlingIncidentFingerprint
{
    /// <summary>
    /// Normalizes a pasted key for comparison: lowercase SHA-256 hex, trimmed, since a ticket or alert card can add
    /// whitespace or upper-case it.
    /// </summary>
    public static string NormalizeKey(string? dedupKey) =>
        (dedupKey ?? string.Empty).Trim().ToLowerInvariant();

    /// <summary>
    /// True when <paramref name="dedupKey"/> is absent, meaning "no fingerprint filter requested". Keeps the
    /// filter's absence a single decision rather than a repeated null-or-empty test per tool.
    /// </summary>
    public static bool NoFilter(string? dedupKey) => NormalizeKey(dedupKey).Length == 0;

    /// <summary>
    /// The dedup key for every deadlock row, in input order, with the alert path's extraction and grouper.
    /// A row whose graph yields no usable object gets <c>null</c>: the alert layer never emitted a key for it either.
    /// </summary>
    public static List<string?> DeadlockKeys(string fingerprintName, IEnumerable<string?> graphXmls)
    {
        var keys = new List<string?>();
        foreach (var xml in graphXmls ?? Enumerable.Empty<string?>())
        {
            var objects = string.IsNullOrEmpty(xml)
                ? Array.Empty<string>()
                : (IReadOnlyList<string>)DeadlockObjectExtractor.FromGraphXml(xml);

            /* Grouped ONE ROW AT A TIME on purpose. A deadlock's key hashes only its own object set
               (AlertFingerprint.ForObjects over e.Objects), so per-row grouping yields the identical key while
               keeping this a straight positional map from row to key — which is what the callers need in order
               to filter their own row list without re-deriving the association. */
            var group = DeadlockIncidentGrouper.Group(
                fingerprintName,
                new[] { new DeadlockIncidentGrouper.DeadlockEvent(objects) });

            keys.Add(group.Count > 0 ? group[0].Incident.DedupKey : null);
        }

        return keys;
    }

    /// <summary>
    /// The dedup key for every blocked-process row, in input order.
    /// <para>Unlike deadlocks this cannot be done row at a time: a blocking key comes from the identity bucket's first event
    /// and falls back to a normalized query-pair key when no object resolved. So the set is grouped once, as the alert path does,
    /// and each row is matched back by identity.</para>
    /// <para>The grouper also normalizes the contentious-object label (#1876), and the alert's key is over the normalized form.</para>
    /// </summary>
    public static List<string?> BlockingKeys(
        string fingerprintName,
        IReadOnlyList<BlockingIncidentGrouper.BlockedEvent> events)
    {
        if (events is not { Count: > 0 })
        {
            return new List<string?>();
        }

        var groups = BlockingIncidentGrouper.Group(fingerprintName, events);

        /* Match rows back to groups on the group's own representative fields. The grouper does not return the
           per-event association, and reproducing IdentityKey here would be exactly the duplicated-derivation
           this class exists to avoid — so rows are matched on the tuple the group exposes, which is what the
           identity is built from. */
        var keys = new List<string?>(events.Count);
        foreach (var e in events)
        {
            var normalizedObject = ContentiousObjectLabel.Normalize(e.ContentiousObject, e.Database);
            var match = groups.FirstOrDefault(g =>
                string.Equals(g.ContentiousObject ?? string.Empty, normalizedObject ?? string.Empty, StringComparison.Ordinal)
                && string.Equals(g.Database ?? string.Empty, e.Database ?? string.Empty, StringComparison.Ordinal)
                && string.Equals(g.BlockedQuery ?? string.Empty, e.BlockedQuery ?? string.Empty, StringComparison.Ordinal)
                && string.Equals(g.BlockingQuery ?? string.Empty, e.BlockingQuery ?? string.Empty, StringComparison.Ordinal));

            keys.Add(match?.Incident.DedupKey);
        }

        return keys;
    }

    /// <summary>
    /// The message a fingerprint filter returns when it matched nothing, not the bare "empty" status.
    /// <para>An empty result has three causes: the incident is outside the window, the key belongs to a different server, or the
    /// server was renamed since the alert (the display name is hashed into the key). The examined count separates
    /// "nothing to match against" from "matched against plenty and found none".</para>
    /// </summary>
    public static string NoMatchMessage(string kind, string dedupKey, string fingerprintName, int examined) =>
        $"No {kind} in the specified time range matches dedup_key {NormalizeKey(dedupKey)}. " +
        $"Examined {examined} {kind} for server '{fingerprintName}'. " +
        "The fingerprint is scoped to the server's DISPLAY name and to the incident's involved objects, so check " +
        "that hours_back reaches back to when the alert fired, that the key came from this server, and that the " +
        "server has not been renamed since: a rename changes the key for every incident on it. Re-run without " +
        "dedup_key to see what the window does contain.";
}
