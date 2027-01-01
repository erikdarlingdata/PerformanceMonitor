/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The persistent version store trend behind the Viewer's FinOps chart and the MCP tool.</summary>
public static class PvsStatements
{
    /// <summary>
    /// Every stored point over the window for the top 5 databases by PVS size at the newest collection (Lite twin: <c>GetPvsTrendAsync</c>).
    /// Percent-of-database uses the same row's data file size. $1 server_id, $2 window start (naive UTC), $3 the database filter
    /// (a text[], NULL = every database, #5244): the top five are chosen after it.
    /// </summary>
    public const string PvsTrendSql = @"
WITH top_dbs AS (
    SELECT database_name
    FROM v_pvs_stats
    WHERE server_id = $1
    AND   collection_time = (
        SELECT MAX(collection_time)
        FROM v_pvs_stats
        WHERE server_id = $1
    )
    AND   ($3::text[] IS NULL OR database_name = ANY($3))
    ORDER BY persistent_version_store_size_mb DESC NULLS LAST, lower(database_name), database_name
    LIMIT 5
)
SELECT
    p.database_name,
    p.collection_time,
    p.persistent_version_store_size_mb,
    CASE WHEN p.database_data_size_mb > 0
         THEN p.persistent_version_store_size_mb / p.database_data_size_mb * 100.0
    END AS pct_of_database
FROM v_pvs_stats p
JOIN top_dbs t ON t.database_name = p.database_name
WHERE p.server_id = $1
AND   p.collection_time >= $2
ORDER BY lower(p.database_name), p.database_name, p.collection_time";
}
