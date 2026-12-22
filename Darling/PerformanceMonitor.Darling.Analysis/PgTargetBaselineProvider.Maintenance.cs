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
    /// <c>pg_autovacuum_workers</c> (#12132): the share of <c>autovacuum_max_workers</c> slots busy per sample, a point
    /// series in the <c>PgSessionCount</c> arm's shape. A sample with no worker is one row with a NULL pid and
    /// <c>workers_running</c> 0, which is a real zero share. A sample from a login that could not see other backends
    /// (<c>readable</c> false) or with no positive <c>max_workers</c> is left out, the rule <c>PgTargetAutovacuumWorkersRead</c>
    /// applies to the saturation fact.
    ///
    /// <para>The arm ends in <c>clean(collection_time, v)</c> followed by the one
    /// <see cref="PgBaselineProvider.RobustTierScaffold"/>. <c>pg_autovacuum_workers</c> is in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> so a shortened retention cannot starve the window.</para>
    /// </summary>
    private static partial string? AutovacuumWorkersShareBaselineQuery() => @"
WITH samples AS (
    SELECT collection_time,
           max(workers_running) AS running,
           max(max_workers) AS maxw,
           bool_and(readable IS DISTINCT FROM false) AS readable
    FROM pg_autovacuum_workers
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    GROUP BY collection_time
),
clean AS (
    SELECT collection_time, LEAST(running::DOUBLE PRECISION / maxw, 1.0) AS v
    FROM samples
    WHERE readable
    AND   maxw > 0
    AND   running IS NOT NULL
)," + PgBaselineProvider.RobustTierScaffold;
}
