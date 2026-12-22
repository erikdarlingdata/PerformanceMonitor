/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #7590, #8464: <c>connect_down_since</c> as every reader takes it. A newer collector row, failed ones included (a login lacking VIEW
/// SERVER STATE writes PERMISSIONS rows), proves a later connect, so the flag reads NULL. <c>MarkConnectFailedSql</c> and
/// <c>get_collection_health</c> apply the same test. The newest SUCCESS run answers a different question.
/// </summary>
public static class ConnectDownSinceSql
{
    /// <summary>The healed <c>connect_down_since</c> of a <c>servers</c> row aliased <c>s</c>, as a select-list expression with no alias of
    /// its own. The EXISTS is one index probe on (server_id, collection_time) above the flag's instant.</summary>
    public const string Healed =
        "CASE WHEN s.connect_down_since IS NOT NULL AND EXISTS (SELECT 1 FROM v_collection_log cl WHERE cl.server_id = s.server_id"
        + " AND cl.collection_time > s.connect_down_since AND cl." + CollectionCycleRow.NotCycleRowSql + ") THEN NULL ELSE s.connect_down_since END";
}
