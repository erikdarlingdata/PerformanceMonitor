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
/// How a string server key maps onto <c>config_alert_log</c>'s integer <c>server_id</c> column, write half and
/// read half in one place because #3456 was those two halves composing into a defect. Shared by Darling's
/// <c>PgAlertHistoryStore</c> and Lite's <c>DuckDbAlertHistoryStore</c>.
///
/// <para>Most server keys are the deterministic storage-name hash rendered as a string, which parses back
/// losslessly. The self-alert family's are not (<c>cost:&lt;id&gt;:&lt;collector&gt;</c>, the Availability
/// Group composites, fixed sentinels), and every non-integer key collapses to 0 on write. Reading that
/// bucket back answered "when did THIS key last deliver?" with the fleet-wide last send of the metric, so one
/// server's delivery throttled every sibling's (#3456).</para>
///
/// <para>Invariant: the seed never answers one key's question with another key's history. <see cref="SeedScope"/>
/// declines (<c>null</c>) any key not distinguishable by <c>server_id</c> alone, including the literal 0. A
/// declined seed reads as a first notice and posts. The cost is cross-restart cooldown continuity for the
/// self-alert family, and restoring it needs an identity that survives the integer column, a schema change.
/// <see cref="StorageId"/> is the one place the write-side collapse lives.</para>
/// </summary>
public static class AlertHistoryServerIdentity
{
    /// <summary>
    /// The <c>server_id</c> a history row is WRITTEN with: the key's own integer when it is one, else 0, the
    /// collapse bucket. Shared with <see cref="SeedScope"/>'s read half so the rows the bucket absorbs are the
    /// ones the seed refuses to read.
    /// </summary>
    public static int StorageId(string serverId) =>
        int.TryParse(serverId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sid) ? sid : 0;

    /// <summary>
    /// The <c>server_id</c> a cooldown seed may READ, or <c>null</c> when the question cannot be answered
    /// per-key: an unparseable key, or the literal 0 the write side collapses those keys into. Callers treat
    /// <c>null</c> as "no seed", a first notice that fails toward posting.
    /// <para>Zero is excluded even for a key that genuinely is "0", because the bucket's rows are
    /// indistinguishable from every collapsed key's (#3456).</para>
    /// </summary>
    public static int? SeedScope(string serverId) =>
        int.TryParse(serverId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var sid) && sid != 0
            ? sid
            : null;

    /// <summary>
    /// #7068: the fleet alerts that fire under ONE fixed non-numeric key and no other writer uses their metric
    /// name: "Custom Alert Rules Unhealthy" (<c>customalerts</c>), "External Alerts Undelivered"
    /// (<c>externalalerts</c>) and "Collection Falling Behind" (<c>fleetgate</c>), all in
    /// <c>DarlingSelfAlertEvaluator</c>. Their rows land in the <c>server_id</c> 0 bucket, but with the metric
    /// name they are one key's rows, so a standing-incident read may use them. An alert with several keys under
    /// one metric does not belong here. The cooldown seeds still decline the bucket (#3456): this list serves
    /// only <see cref="OpenFireScope"/>.
    /// </summary>
    public static readonly System.Collections.Generic.IReadOnlySet<string> FleetSingleKeyMetrics =
        new System.Collections.Generic.HashSet<string>(StringComparer.Ordinal)
        {
            "Custom Alert Rules Unhealthy",
            "External Alerts Undelivered",
            "Collection Falling Behind",
            "Store Plan Content Default Rows",
            "Store Plan Content Expiry Held",
            "Store Plan Content Dangling Stamps",
        };

    /// <summary>The <c>server_id</c> a standing-incident read (<c>GetStandingAsync</c>) may use: <see cref="SeedScope"/>, or 0 for
    /// a non-numeric key whose metric is in <see cref="FleetSingleKeyMetrics"/>. Never the bucket for an unlisted metric.</summary>
    public static int? OpenFireScope(string serverId, string metricName) =>
        SeedScope(serverId)
        ?? (!int.TryParse(serverId, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) && FleetSingleKeyMetrics.Contains(metricName)
            ? 0
            : null);
}
