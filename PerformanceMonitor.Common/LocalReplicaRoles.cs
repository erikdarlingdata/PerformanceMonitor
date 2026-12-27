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

namespace PerformanceMonitor.Common;

/// <summary>
/// #13735: which databases one server holds as a secondary copy at one instant, from the stored group snapshots. The role is the
/// database's own group's (<see cref="AgReplicaScope"/>). A group that is the forwarder of a distributed group is a secondary too.
/// </summary>
public sealed class LocalReplicaRoles
{
    /// <summary>The row kinds both apps' role reads return.</summary>
    public const string ReplicaKind = "replica";
    public const string MemberKind = "member";
    public const string ForwarderKind = "forwarder";
    public const string PropertiesKind = "properties";
    public const string StandbyKind = "standby";

    /// <summary>A database's last secondary moment (<see cref="SecondaryCopies.Of"/>), which is no role at an instant.</summary>
    public const string RecentKind = "recent";

    private const string PrimaryRole = "PRIMARY";

    private readonly List<AgReplicaReading> _replicas = [];
    private readonly List<AgDatabaseMembership> _members = [];
    private readonly HashSet<string> _standby = new(StringComparer.Ordinal);
    private readonly HashSet<string> _forwarderGroups = new(StringComparer.OrdinalIgnoreCase);
    private string? _propertiesRole;
    private HashSet<string>? _secondary;

    /// <summary>Adds one row about this server's own replica: a group and its role, a group and a database of it, a group that is
    /// the forwarder of a distributed one, a database in standby (a log shipping secondary), or the role of the properties row.</summary>
    public void Add(string kind, string? group, string? value)
    {
        _secondary = null;
        switch (kind)
        {
            case ReplicaKind when group is not null:
                _replicas.Add(new AgReplicaReading(group, "", value, null, IsLocal: true));
                break;
            case MemberKind when group is not null && value is not null:
                _members.Add(new AgDatabaseMembership(group, value, IsLocal: true));
                break;
            case ForwarderKind when group is not null:
                _forwarderGroups.Add(group);
                break;
            case StandbyKind when value is not null:
                _standby.Add(value);
                break;
            case PropertiesKind:
                _propertiesRole = value;
                break;
        }
    }

    /// <summary>Whether the group rows say what the database is here: it is in no group, or its own group's role is known.</summary>
    public bool GroupsAnswer(string database) =>
        _members.Count > 0 && _members.Where(m => string.Equals(m.DatabaseName, database, StringComparison.Ordinal))
            .All(m => _replicas.Any(r => string.Equals(r.AgName, m.AgName, StringComparison.OrdinalIgnoreCase)
                && (IsRole(r.RoleDesc, PrimaryRole) || IsRole(r.RoleDesc, AgReplicaScope.SecondaryRole))));

    /// <summary>
    /// Whether the database is a secondary copy here by its group or its standby state. Where the group rows
    /// do not answer, the server's one role decides: Secondary there means that no group here is primary.
    /// </summary>
    public bool IsSecondaryCopy(string database)
    {
        if (_secondary is null)
        {
            _secondary = AgReplicaScope.SecondaryDatabases(_replicas, _members).ToHashSet(StringComparer.Ordinal);
            _secondary.UnionWith(_members.Where(m => _forwarderGroups.Contains(m.AgName)).Select(m => m.DatabaseName));
        }

        return _secondary.Contains(database)
            || _standby.Contains(database)
            || (!GroupsAnswer(database) && IsRole(ServerRole, AgReplicaScope.SecondaryRole));
    }

    /// <summary>The one role of the server: the primary of any group reads PRIMARY, and the properties row answers without a known role.</summary>
    private string? ServerRole =>
        _replicas.Any(r => IsRole(r.RoleDesc, PrimaryRole)) ? PrimaryRole
        : _replicas.Any(r => IsRole(r.RoleDesc, AgReplicaScope.SecondaryRole)) ? AgReplicaScope.SecondaryRole
        : _propertiesRole;

    private static bool IsRole(string? role, string wanted) => string.Equals(role?.Trim(), wanted, StringComparison.OrdinalIgnoreCase);
}
