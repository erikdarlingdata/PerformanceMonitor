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
    /// <c>pg_replay_lag_bytes</c>: the worst standby's replay gap per collection, the same pick as the PG_REPLICATION_LAG read and
    /// <c>PgTargetAnomalyDetector.ReplayLagWindowSql</c>. NULL gaps (<c>startup</c>) are not samples, and no standby gives an empty bucket.
    /// <para><c>pg_replication_stats</c> is in <c>BaselineServingRawCollectors</c> so a short schedule cannot starve the 30-day
    /// window.</para>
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
