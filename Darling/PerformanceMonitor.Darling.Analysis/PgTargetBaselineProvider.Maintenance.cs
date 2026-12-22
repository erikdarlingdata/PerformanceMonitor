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
    /// <c>pg_autovacuum_workers</c> (#12132): the share of <c>autovacuum_max_workers</c> slots busy per sample. A sample with no worker is
    /// one
    /// NULL-pid row with <c>workers_running</c> 0, a real zero. A sample from a login that could not see other backends (<c>readable</c>
    /// false)
    /// or with no positive <c>max_workers</c> is left out, as <c>PgTargetAutovacuumWorkersRead</c> does for the saturation fact.
    /// <para>Ends in <c>clean(collection_time, v)</c> and <see cref="PgBaselineProvider.RobustTierScaffold"/>. The table is in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> so shortened retention cannot starve the window.</para>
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
