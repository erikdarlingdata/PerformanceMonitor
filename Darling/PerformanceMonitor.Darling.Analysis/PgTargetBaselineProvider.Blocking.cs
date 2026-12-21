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
    /// <c>pg_blocked_sessions</c>: blocked sessions per capture, from <c>pg_blocking_edges</c> (<c>COUNT(DISTINCT blocked_pid)</c>). A point series, no differencing.
    /// A capture with no edge rows is a ZERO sample, not a missing one. The captures are the <c>pg_blocking</c> collector's SUCCESS runs in
    /// <c>collection_log</c>, the denominator <c>get_pg_blocking</c> reports. The edge table is empty on a healthy instance (V71), so over it alone a
    /// server that blocks once a week would have a baseline of blocking.
    ///
    /// <para>The arm ends in <c>clean(collection_time, v)</c> then the one <see cref="PgBaselineProvider.RobustTierScaffold"/>. <c>pg_blocking</c> is in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> because BaselineSupplyTests derives that set from the arms' text (#3691).</para>
    ///
    /// <para>The log joins the edges by MINUTE, not instant. The runner stamps a capture's rows with its start and writes the log row when the run
    /// ends, so the timestamps never match. Both are binned with <c>date_bin('1 minute', ..., TIMESTAMP '2000-01-01')</c> and joined FULL OUTER. A run that
    /// straddles a minute edge costs one extra zero in the next minute rather than a lost sample. Every real offset is a whole number of minutes, so the
    /// local-clock keying (#3653 item 12) applies unchanged.</para>
    ///
    /// <para>Cost: 30 days of <c>collection_log</c> for one server is about a million rows, read once through <c>idx_collection_log_time</c>. A second or
    /// two on the largest store, once an hour per server (<c>CacheTtl</c>), on the analysis path only. Buckets over the edge rows alone are cheaper and wrong.</para>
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
