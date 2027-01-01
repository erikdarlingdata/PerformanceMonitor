/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The lookups that decide which query text an actual-plan request runs (#5639). The service and the viewer read it with the
/// same constant, so the text the operator confirms is the text the service digests. Never copy it: a copy could drift.
/// </summary>
public static class ActualPlanStoredQuery
{
    /// <summary>
    /// The <c>query_stats</c> resolver: a (server_id, query_hash, database_name) to the latest captured query text and estimated
    /// plan. The row a grid shows can hold different text. $1 server_id, $2 query_hash, $3 database_name. The isolation level is
    /// NULL (query_stats does not capture it). The fourth column is the gzip plan (#2069).
    /// </summary>
    public const string QueryStatsResolveSql = @"
SELECT query_text, query_plan_xml, NULL::text AS transaction_isolation_level, query_plan_gz
FROM v_query_stats
WHERE server_id = $1
AND   query_hash = $2
AND   database_name = $3
AND   query_text IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// The Query Store resolver: a (server_id, database_name, query_id) to the stored text and a stored plan of the same statement.
    /// $1 server_id, $2 database_name, $3 query_id. The columns are those of <see cref="QueryStatsResolveSql"/>. Rows of an earlier
    /// statement of a reused id are left out (#14224), and rows with a plan sort first because most rows hold none (#1556).
    /// </summary>
    /* The filter tests the resolved text: a row holds no text of its own when query_store_text has it (#2150). The inline plan
       answers only for a plan_id that the map does not have (#5257), and a map row of another plan gives no content (#14494). OFFSET 0 keeps the plan lookup per row: PostgreSQL expects far
       more rows of one id than there are, and a plain join then hashes every plan of the database. */
    public static readonly string QueryStoreResolveSql = $@"
SELECT r.query_text,
       CASE WHEN m.plan_id IS NULL THEN r.query_plan_text ELSE m.query_plan_xml END AS query_plan_text,
       NULL::text AS transaction_isolation_level,
       m.query_plan_gz
FROM
(
    SELECT
        COALESCE(x.query_sql_text, s.query_text) AS query_text,
        s.query_plan_text,
        s.plan_id,
        first_value(s.query_plan_hash) OVER (PARTITION BY s.plan_id ORDER BY (s.query_plan_hash IS NULL), s.collection_time DESC) AS query_plan_hash,
        s.collection_time
    FROM query_store_stats AS s
    LEFT JOIN query_store_text AS x
      ON  x.server_id = $1
      AND x.database_name = $2
      AND x.query_id = $3
    WHERE s.server_id = $1
    AND   s.database_name = $2
    AND   s.query_id = $3
    AND   {QueryStoreTextStore.OfThisStatement("x", "s.last_execution_time", "s.query_hash")}
) AS r
LEFT JOIN LATERAL
(
    SELECT pm.plan_id, c.query_plan_xml, c.query_plan_gz
    FROM collect.query_store_plan_map AS pm{PayloadDimensions.RoutedPlanContentLateral("ds", $"CASE WHEN {QueryStorePlanMap.IsPlanOfSql("pm.plan_hash", "r.query_plan_hash")} THEN pm.digest END", "c")}
    WHERE pm.server_id = $1
    AND   pm.database_name = $2
    AND   pm.plan_id = r.plan_id
    LIMIT 1
    OFFSET 0
) AS m ON true
WHERE r.query_text IS NOT NULL
ORDER BY ((m.plan_id IS NULL AND r.query_plan_text IS NOT NULL) OR m.query_plan_xml IS NOT NULL OR m.query_plan_gz IS NOT NULL) DESC, r.collection_time DESC
LIMIT 1";
}
