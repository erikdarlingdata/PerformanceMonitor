/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// How a string server key maps onto <c>config_alert_log</c>'s integer <c>server_id</c>, write and read halves together,
/// shared by Darling's <c>PgAlertHistoryStore</c> and Lite's <c>DuckDbAlertHistoryStore</c>.
/// <para>Hash keys parse back losslessly. A cost key (<c>cost:&lt;id&gt;:&lt;collector&gt;</c>) is written under its server's id. The other
/// self-alert keys (AG composites, fixed sentinels) collapse to 0, so reading that bucket would let one server's delivery throttle
/// every sibling's (#3456).</para>
/// <para>Invariant: the seed never answers one key's question with another key's history. <see cref="SeedScope"/> declines
/// any key not distinguishable by <c>server_id</c> alone, including 0, and a declined seed reads as a first notice and posts.
/// The self-alert family loses cooldown continuity across restarts. <see cref="StorageId"/> is the one write-side collapse.</para>
/// </summary>
public static class AlertHistoryServerIdentity
{
    /// <summary>The start of a collector cost alert's key, <c>cost:&lt;server id&gt;:&lt;collector&gt;</c>.</summary>
    public const string CostKeyPrefix = "cost:";

    /// <summary>
    /// The <c>server_id</c> a history row is WRITTEN with: the key's own integer when it is one, the server id inside a cost key,
    /// else 0, the collapse bucket. <see cref="SeedScope"/> declines a cost key, because one id covers every collector of the server.
    /// </summary>
    public static int StorageId(string serverId) =>
        int.TryParse(serverId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sid) ? sid : CostKeyServerId(serverId);

    /// <summary>
    /// The server id a mute check uses for an alert's key: a server's own key (its decimal id, negative for some servers) or the id
    /// inside a cost key. Null for every other key and for 0. Strict (no '+', no spaces), so only a real id can match a rule.
    /// </summary>
    public static int? MuteServerId(string serverKey)
    {
        var id = CostKeyServerId(serverKey);
        if (id == 0 && int.TryParse(serverKey, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var plain)
            && plain.ToString(CultureInfo.InvariantCulture) == serverKey)
        {
            id = plain;
        }

        return id == 0 ? null : id;
    }

    private static int CostKeyServerId(string? key)
    {
        if (key is null || !key.StartsWith(CostKeyPrefix, StringComparison.Ordinal))
        {
            return 0;
        }

        var end = key.IndexOf(':', CostKeyPrefix.Length);
        return end > 0 && int.TryParse(
            key.AsSpan(CostKeyPrefix.Length, end - CostKeyPrefix.Length), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var sid)
            ? sid
            : 0;
    }

    /// <summary>
    /// The <c>server_id</c> a cooldown seed may READ, or <c>null</c> (no seed: a first notice that fails toward posting) for an
    /// unparseable key or 0. Even a genuine "0" is excluded: its rows mix with every collapsed key's (#3456).
    /// </summary>
    public static int? SeedScope(string serverId) =>
        int.TryParse(serverId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sid) && sid != 0
            ? sid
            : null;

    /// <summary>
    /// #7068: fleet alerts fired under ONE fixed non-numeric key whose metric name no other writer uses. Their
    /// <c>server_id</c> 0 rows are one key's rows, so a standing-incident read may use them. A metric with several keys does not
    /// belong here. The cooldown seeds still decline the bucket (#3456): this list serves only <see cref="OpenFireScope"/>.
    /// </summary>
    public static readonly System.Collections.Generic.IReadOnlySet<string> FleetSingleKeyMetrics =
        new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal)
        {
            "Store Disk Pressure",
            "Custom Alert Rules Unhealthy",
            "External Alerts Undelivered",
            "Collection Falling Behind",
            "Store Plan Content Default Rows",
            "Store Plan Content Expiry Held",
            "Store Plan Content Dangling Stamps",
            "Store Settings Need Attention",
            "Stale Mute Rules",
            "Web TLS Certificate Expiring",
            "MCP TLS Certificate Expiring",
            "Store Growth",
            "Store Autovacuum Behind",
            "Store Vacuum Stalled",
            "Store Checkpointer Pressure",
        };

    /// <summary>The <c>server_id</c> a standing-incident read (<c>GetStandingAsync</c>) may use: <see cref="SeedScope"/>, or 0 for
    /// a non-numeric key whose metric is in <see cref="FleetSingleKeyMetrics"/>. Never the bucket for an unlisted metric.</summary>
    public static int? OpenFireScope(string serverId, string metricName) =>
        SeedScope(serverId)
        ?? (!int.TryParse(serverId, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) && FleetSingleKeyMetrics.Contains(metricName)
            ? 0
            : null);
}
