/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The server id an id-keyed mute rule takes when its server name is edited, for the Viewer and <c>update_mute_rule</c> (#13493).</summary>
public static class MuteRuleServerId
{
    private const string HasTheNameSql =
        "(lower(COALESCE(s.display_name, s.server_name)) = lower(n.name) OR lower(s.server_name) = lower(n.name))";

    /// <summary>The id for the typed name <c>n.name</c> of a rule that holds <c>n.server_id</c> (a one-row source the caller supplies).
    /// The rule's own server keeps it when that is its display or registry name. Else it is the one server with the name, and null when
    /// no server has it or several do: a name they share cannot say which one is meant.</summary>
    public const string ForTypedNameSql =
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM servers AS s WHERE s.server_id = n.server_id AND " + HasTheNameSql + ") THEN n.server_id "
        + "ELSE (SELECT min(s.server_id) FROM servers AS s WHERE " + HasTheNameSql + " HAVING count(*) = 1) END";
}
