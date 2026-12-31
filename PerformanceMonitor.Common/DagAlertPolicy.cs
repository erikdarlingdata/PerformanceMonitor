/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>One row of a server's newest <c>dag_link_states</c> snapshot (#12342): a distributed availability group (DAG) and one
/// of its two member availability groups, as the reporting server sees them. <c>MemberAgName</c> is an availability group's name.</summary>
public readonly record struct DagLinkReading(
    string DagName,
    string MemberAgName,
    string? RoleDesc,
    string? ConnectedStateDesc,
    string? SynchronizationHealthDesc,
    bool? IsLocal,
    string? LastConnectErrorDescription = null,
    string? EndpointUrl = null);

/// <summary>One row of a server's newest <c>dag_link_db_states</c> snapshot (#12342): one database of one DAG link.</summary>
public readonly record struct DagLagReading(
    string DagName,
    string MemberAgName,
    string DatabaseName,
    long? SecondaryLagSeconds,
    bool? IsSuspended,
    bool? IsLocal = null);

/// <summary>The synchronization health of a link judged against the alertable values.</summary>
public enum DagHealthJudgement
{
    /// <summary>No usable reading (NULL under quorum loss, or a value this product does not recognize).</summary>
    NotMeasurable,

    /// <summary>HEALTHY: measured, and fine.</summary>
    Healthy,

    /// <summary>NOT_HEALTHY or PARTIALLY_HEALTHY.</summary>
    Unhealthy,
}

/// <summary>
/// When a distributed availability group alert fires, shared by Darling's self-alert evaluator and Lite's alert path (#12342).
/// Like <see cref="AgAlertPolicy"/>, decisions and wording live here and each app owns its state and delivery.
/// <para>Three alerts per LINK (DAG name and member AG, never a server), each with a recovery notice: <b>Distributed AG Link
/// Disconnected</b>, <b>Distributed AG Link Not Healthy</b> (NOT_HEALTHY or PARTIALLY_HEALTHY) and <b>Distributed AG Lag</b>
/// (worst database <c>secondary_lag_seconds</c> reaches the AG lag threshold).</para>
/// <para>The global primary and forwarder both report a link, so each link is judged from ONE monitored server
/// (<see cref="ClassifyVantage"/>, the rule of <see cref="AgAlertPolicy.ClassifyVantage"/>, #1696): the global primary wins,
/// and a tie keeps the incumbent.</para>
/// </summary>
public static class DagAlertPolicy
{
    public const string LinkDisconnectedMetric = "Distributed AG Link Disconnected";
    public const string LinkReconnectedMetric = "Distributed AG Link Reconnected";
    public const string LinkNotHealthyMetric = "Distributed AG Link Not Healthy";
    public const string LinkHealthyMetric = "Distributed AG Link Recovered";
    public const string LagMetric = "Distributed AG Lag";
    public const string LagRecoveredMetric = "Distributed AG Lag Recovered";

    /// <summary>The separator of a link key (U+001F): DAG and AG names are delimited identifiers and may hold any printable character.</summary>
    public const char KeySeparator = '\u001f';

    /// <summary>The names of one link. Unrelated groups can share them, so alert state is keyed by <see cref="DagLinkKeys"/>.</summary>
    public static string LinkKey(string dagName, string memberAgName) => dagName + KeySeparator + memberAgName;

    public static bool IsDisconnected(string? connectedStateDesc) => AgAlertPolicy.IsDisconnected(connectedStateDesc);

    /// <summary>How good this snapshot's view of <paramref name="dagName"/> is: the local primary row ranks best, as in
    /// <see cref="AgAlertPolicy.ClassifyVantage"/>. A row whose <c>IsLocal</c> is NULL reads as the weakest evidence, never as none.</summary>
    public static AgVantage ClassifyVantage(IReadOnlyList<DagLinkReading>? snapshot, string dagName)
    {
        if (snapshot is null)
        {
            return AgVantage.None;
        }

        var best = AgVantage.None;
        foreach (var link in snapshot)
        {
            if (!string.Equals(link.DagName, dagName, StringComparison.Ordinal))
            {
                continue;
            }

            if (IsOwnGlobalPrimary(link))
            {
                return AgVantage.LocalPrimary;
            }

            if (link.IsLocal == true)
            {
                best = AgVantage.Local;
            }
            else if (best == AgVantage.None)
            {
                best = AgVantage.Remote;
            }
        }

        return best;
    }

    /// <summary>Judges a link's <c>synchronization_health_desc</c>. HEALTHY is measured fine, NOT_HEALTHY and PARTIALLY_HEALTHY alert,
    /// and anything else (NULL, empty, a new value) is not measurable: it neither fires nor clears.</summary>
    public static DagHealthJudgement JudgeHealth(string? synchronizationHealthDesc)
    {
        if (string.Equals(synchronizationHealthDesc, "HEALTHY", StringComparison.OrdinalIgnoreCase))
        {
            return DagHealthJudgement.Healthy;
        }

        return string.Equals(synchronizationHealthDesc, "NOT_HEALTHY", StringComparison.OrdinalIgnoreCase)
            || string.Equals(synchronizationHealthDesc, "PARTIALLY_HEALTHY", StringComparison.OrdinalIgnoreCase)
            ? DagHealthJudgement.Unhealthy
            : DagHealthJudgement.NotMeasurable;
    }

    /// <summary>Whether the reporting server is this member and the global primary, so the member is behind nobody. No server returns
    /// database rows for the global primary's own side, so a lag alert that is open for it ends on this.</summary>
    public static bool IsOwnGlobalPrimary(DagLinkReading link) =>
        link.IsLocal == true && string.Equals(link.RoleDesc, "PRIMARY", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The lag verdict of one link from the database rows of that link: the worst <c>secondary_lag_seconds</c> against
    /// <paramref name="thresholdSeconds"/> (0 = off). A suspended database may raise the alert but never clear it (the AG rule: its lag
    /// can sit at 0 because it never latched), and a link with no measured lag is not measurable.
    /// </summary>
    public static AgSyncJudgement JudgeLag(
        IEnumerable<DagLagReading> databasesOfOneLink, int thresholdSeconds, out DagLagReading worst)
    {
        worst = default;
        if (thresholdSeconds <= 0)
        {
            return AgSyncJudgement.NotMeasurable;
        }

        bool measured = false;
        bool anySuspended = false;
        long max = long.MinValue;
        foreach (var database in databasesOfOneLink)
        {
            if (database.IsSuspended == true)
            {
                anySuspended = true;
            }

            if (database.SecondaryLagSeconds is long lag && lag > max)
            {
                max = lag;
                worst = database;
                measured = true;
            }
        }

        if (!measured)
        {
            return AgSyncJudgement.NotMeasurable;
        }

        if (max >= thresholdSeconds)
        {
            return AgSyncJudgement.Behind;
        }

        return anySuspended ? AgSyncJudgement.NotMeasurable : AgSyncJudgement.CaughtUp;
    }

    public static string DisconnectDetail(DagLinkReading link, string opening) =>
        opening +
        " A disconnected link ships no log between the two availability groups, so the forwarder falls further behind every " +
        "second and a failover of the distributed group would lose whatever the global primary has committed since." +
        (string.IsNullOrWhiteSpace(link.LastConnectErrorDescription)
            ? string.Empty
            : $" Last connect error: {link.LastConnectErrorDescription}.") +
        " Check the availability endpoint (TCP 5022 by default) and its firewall rule on both sides, the certificates or " +
        "credentials the endpoints use, and the network between the two sites.";

    public static string DisconnectOpening(DagLinkReading link, bool stillDisconnected, int refireMinutes) =>
        stillDisconnected
            ? refireMinutes > 0
                ? $"Distributed availability group '{link.DagName}': the link to member group '{link.MemberAgName}' is STILL " +
                  $"DISCONNECTED (re-alerting every {refireMinutes.ToString(CultureInfo.InvariantCulture)} min)."
                : $"Distributed availability group '{link.DagName}': the link to member group '{link.MemberAgName}' is STILL " +
                  "DISCONNECTED (the previous alert reached no channel, so it is sent again)."
            : $"Distributed availability group '{link.DagName}': the link to member group '{link.MemberAgName}' is DISCONNECTED.";

    public static string DisconnectShort(DagLinkReading link, bool stillDisconnected) =>
        stillDisconnected
            ? $"Link to {link.MemberAgName} in distributed AG {link.DagName} is STILL disconnected"
            : $"Link to {link.MemberAgName} in distributed AG {link.DagName} is disconnected";

    public static string ReconnectedDetail(string dagName, string memberAgName) =>
        $"distributed AG '{dagName}' member AG '{memberAgName}': the link is connected again. The forwarder is still behind by whatever accumulated " +
        "while it was gone, so watch its send and redo queues drain before you count it as caught up.";

    public static string NotHealthyDetail(DagLinkReading link, bool repeat, int refireMinutes) =>
        (repeat
            ? refireMinutes > 0
                ? $"Still the case (re-alerting every {refireMinutes.ToString(CultureInfo.InvariantCulture)} min). "
                : "Still the case (the previous alert reached no channel, so it is sent again). "
            : string.Empty) +
        $"Distributed availability group '{link.DagName}': the link to member group '{link.MemberAgName}' reports synchronization " +
        $"health {link.SynchronizationHealthDesc}. NOT_HEALTHY means the databases are not synchronizing across the link. " +
        "PARTIALLY_HEALTHY means some of them are not. Look at the per-database state and the send and redo queues on both " +
        "sides, and at whether data movement is suspended for any database.";

    public static string NotHealthyShort(DagLinkReading link) =>
        $"Link to {link.MemberAgName} in distributed AG {link.DagName} is {link.SynchronizationHealthDesc}";

    public static string HealthyAgainDetail(string dagName, string memberAgName) =>
        $"distributed AG '{dagName}' member AG '{memberAgName}': synchronization health is HEALTHY again.";

    public static string LagReason(DagLagReading worst, int thresholdSeconds) =>
        $"Distributed availability group '{worst.DagName}': database {worst.DatabaseName} on the link to member group " +
        $"{worst.MemberAgName} is {(worst.SecondaryLagSeconds ?? 0).ToString(CultureInfo.InvariantCulture)} seconds behind " +
        $"(threshold {thresholdSeconds.ToString(CultureInfo.InvariantCulture)}).";

    public static string LagDetail(string reason, bool repeat, int refireMinutes) =>
        (repeat
            ? refireMinutes > 0
                ? $"Still the case (re-alerting every {refireMinutes.ToString(CultureInfo.InvariantCulture)} min). "
                : "Still the case (the previous alert reached no channel, so it is sent again). "
            : string.Empty) +
        reason +
        " The figure is the worst database on the link. The lag seconds are how stale the forwarder's last hardened log is, not " +
        "how much data is queued, so on a quiet group a large value can mean nothing has been written recently. Check the " +
        "network between the two sites, the forwarder's redo thread, and whether the global primary is generating log faster than " +
        "the link can ship it.";

    public static string LagRecoveredDetail(string dagName, string memberAgName) =>
        $"distributed AG '{dagName}' member AG '{memberAgName}' has caught up";
}
