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
    /// <c>pg_replay_lag_bytes</c>: the worst standby's replay gap in bytes per collection from <c>pg_replication_stats</c>,
    /// a point series in the <c>PgSessionCount</c> arm's shape. <c>MAX(replay_bytes_behind)</c> per <c>collection_time</c>
    /// is the same worst-standby pick the PG_REPLICATION_LAG read and <c>PgTargetAnomalyDetector.ReplayLagWindowSql</c>
    /// use. NULL gaps (a standby in <c>startup</c>) are not samples. A server with no standby has an empty bucket.
    /// <para>/* filled by lane 12 */ <c>pg_replication_stats</c> is in <c>BaselineServingRawCollectors</c> so a shortened
    /// schedule cannot starve the 30-day window silently.</para>
    /// </summary>
    private static partial string? ReplayLagBaselineQuery() => @"
WITH clean AS (
    SELECT collection_time, MAX(replay_bytes_behind)::DOUBLE PRECISION AS v
    FROM pg_replication_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   replay_bytes_behind IS NOT NULL
    GROUP BY collection_time
)," + RobustTierScaffold;
}
