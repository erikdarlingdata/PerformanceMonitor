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
}
