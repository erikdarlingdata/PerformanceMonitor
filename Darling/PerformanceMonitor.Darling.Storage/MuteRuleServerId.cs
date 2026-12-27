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
    /// <summary>The id of the server whose display or registry name is <c>n.name</c> (a one-row source the caller supplies).
    /// Null when no server has it, or several do: a name they share cannot say which one is meant.</summary>
    public const string ByNameSql =
        "SELECT min(s.server_id) FROM servers AS s "
        + "WHERE lower(COALESCE(s.display_name, s.server_name)) = lower(n.name) OR lower(s.server_name) = lower(n.name) "
        + "HAVING count(*) = 1";
}
