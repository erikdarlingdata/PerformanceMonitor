/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetBaselineProvider
{
    /// <summary>
    /// <c>pg_blocked_sessions</c>: distinct blocked pids per capture from <c>pg_blocking_edges</c>. A capture with no edge rows is
    /// a ZERO sample: captures are the <c>pg_blocking</c> SUCCESS runs in <c>collection_log</c>, or a rarely blocked server
    /// would have a baseline of blocking. The arm's text puts <c>pg_blocking</c> in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> (#3691).
    /// <para>Log and edges join by MINUTE (FULL OUTER), because the log row is stamped at run end and the edges at run start.</para>
    /// </summary>
    private static partial string? BlockedSessionsBaselineQuery() => @"
WITH looked AS (
    SELECT DISTINCT date_bin('1 minute', collection_time, TIMESTAMP '2000-01-01') AS minute
    FROM collection_log
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   collector_name = 'pg_blocking'
    AND   status = 'SUCCESS'
),
blocked AS (
    SELECT date_bin('1 minute', collection_time, TIMESTAMP '2000-01-01') AS minute,
           COUNT(DISTINCT blocked_pid)::DOUBLE PRECISION AS blocked_sessions
    FROM pg_blocking_edges
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   blocked_pid IS NOT NULL
    GROUP BY date_bin('1 minute', collection_time, TIMESTAMP '2000-01-01')
),
clean AS (
    SELECT coalesce(b.minute, l.minute)     AS collection_time,
           coalesce(b.blocked_sessions, 0)  AS v
    FROM looked AS l
    FULL OUTER JOIN blocked AS b ON b.minute = l.minute
)," + RobustTierScaffold;
}
