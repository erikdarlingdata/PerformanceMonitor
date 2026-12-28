/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The discrete facts for a database-scoped AG alert (#2109): Database, Availability Group and Replica as fields a webhook
/// consumer reads by name. Shared by both SKUs' AG evaluators like <c>AgAlertPolicy</c>, because the fact names are a wire
/// contract that automation keys on. Takes plain strings because this project cannot see Common.
/// </summary>
public static class AgAlertContexts
{
    /// <summary>One detail item headed by the database (matching the other per-database builders),
    /// carrying the identity triple plus any alert-specific extras (e.g. Suspend Reason).</summary>
    public static AlertContext ForDatabase(
        string database, string agName, string replica, params (string Label, string Value)[] extras)
    {
        var fields = new List<(string, string)>
        {
            ("Database", database),
            ("Availability Group", agName),
            ("Replica", replica)
        };
        fields.AddRange(extras);

        var context = new AlertContext();
        context.Details.Add(new AlertDetailItem { Heading = database, Fields = fields });
        return context;
    }

    /// <summary>#7068: true when a "AG Sync Fell Behind" fire row's context carries this availability group, database and replica
    /// as the exact field values <see cref="ForDatabase"/> wrote. Equality on each field, so database <c>Sales</c> does not
    /// own a row written for <c>Sales2</c>.</summary>
    public static bool OwnsSyncFire(string? contextJson, string agName, string database, string replica) =>
        AlertContextSerializer.ContextJsonHasDetailFields(
            contextJson, ("Database", database), ("Availability Group", agName), ("Replica", replica));

    /// <summary>#7068: true when an "AG Sync Recovered" row's message is this grain's. Both apps word it "database D in AG G on
    /// replica R has caught up with the primary" (Darling in lower case, Lite with a capital), so the match ignores case. The
    /// closing words end the replica name, so replica <c>R</c> does not own a clear written for <c>R2</c>.</summary>
    public static bool OwnsSyncClear(string? detailText, string agName, string database, string replica) =>
        detailText is { } text
        && text.Contains($"database {database} in AG {agName} on replica {replica} has caught up with the primary", StringComparison.OrdinalIgnoreCase);

    /// <summary>#12592: how far before the start a replica's open disconnect is looked for. 30 days covers a monitor that stayed
    /// stopped through a long maintenance window, without answering an incident too old to still be anybody's.</summary>
    public static readonly TimeSpan ReplicaDisconnectLookBack = TimeSpan.FromDays(30);

    /// <summary>#12592: added to a reconnect raised from the history, whose time nobody saw.</summary>
    public const string ReconnectTimeUnknownNote =
        " Its last disconnect alert had no reconnect notice after it, and the first reading since monitoring started shows it " +
        "connected, so when it reconnected is not known.";

    /// <summary>#12592: the identity this replica's open "AG Replica Disconnected" was sent under, or null when the newest one in the
    /// history has an "AG Replica Reconnected" after it. A row that stores this group's identity is the replica's own (#13872).</summary>
    /// <remarks>A row with no stored identity, or one without a group id, is matched on its message: both apps open the two messages
    /// the same way, and a space follows the replica's name, so replica <c>R</c> does not own a row written for <c>R2</c>.</remarks>
    public static string? OpenReplicaDisconnectIdentity(
        AlertHistoryStanding standing, string agName, string replica, string? groupId = null)
    {
        var current = ReplicaIdentity(agName, replica, groupId);
        var nameOnly = ReplicaIdentity(agName, replica);
        var opening = $"Availability Group '{agName}': replica {replica} is ";

        bool Owns(string? contextJson, string? detailText, params string[] states)
        {
            var stored = AlertContextSerializer.TryReadAgReplicaIdentity(contextJson);
            return stored == current
                || ((stored is null || stored == nameOnly)
                    && detailText is not null
                    && Array.Exists(states, state => detailText.Contains(opening + state, StringComparison.OrdinalIgnoreCase)));
        }

        var open = standing.OpenFor(
            fire => Owns(fire.ContextJson, fire.DetailText, "DISCONNECTED ", "STILL DISCONNECTED "),
            clear => Owns(clear.ContextJson, clear.DetailText, "connected "));
        return open is null ? null : AlertContextSerializer.TryReadAgReplicaIdentity(open.ContextJson) ?? nameOnly;
    }

    /// <summary>One replica within one group: "AG:replica", and the group's id after it when it is known, because two groups can share
    /// both names (#13872).</summary>
    public static string ReplicaIdentity(string agName, string replicaServerName, string? groupId = null) =>
        string.IsNullOrEmpty(groupId) ? $"{agName}:{replicaServerName}" : $"{agName}:{replicaServerName}:{groupId}";

    /// <summary>
    /// The incident identity for the AG disconnect/reconnect pair (<see cref="ReplicaIdentity"/>), as a single member so it
    /// cannot be set half-way. Only this pair carries it. Every other grain's incidents answer through fingerprints.
    /// </summary>
    public static AlertContext ForReplica(string agName, string replicaServerName, string? groupId = null) =>
        new() { AgReplicaIdentity = ReplicaIdentity(agName, replicaServerName, groupId) };
}
