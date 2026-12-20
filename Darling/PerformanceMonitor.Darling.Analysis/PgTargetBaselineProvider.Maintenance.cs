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
    /// <c>pg_autovacuum_workers</c> (#12132): the share of <c>autovacuum_max_workers</c> slots busy per sample, from
    /// <c>pg_autovacuum_workers</c> — a point series, the <c>PgSessionCount</c> arm's shape. A sample is every row with one
    /// <c>collection_time</c> (a sample with no worker is ONE row with a NULL pid and <c>workers_running</c> 0, so an idle
    /// autovacuum is a zero share, a real measurement). A sample taken by a login that could not see other backends has
    /// <c>readable</c> false and a zero count that is not a measurement: it is left out, never read as an idle server, the rule
    /// <c>PgTargetAutovacuumWorkersRead</c> applies to the saturation fact. A sample with no positive <c>max_workers</c> has no
    /// share to take and is left out too.
    ///
    /// <para>The arm is a CTE chain ending in <c>clean(collection_time, v)</c> followed by the ONE
    /// <see cref="PgBaselineProvider.RobustTierScaffold"/>, window bounds <c>&gt;= $2 AND &lt; $3</c>, <c>::DOUBLE PRECISION</c> on
    /// the value, <c>server_id = $1</c>, no bare <c>now()</c>. <c>pg_autovacuum_workers</c> joined
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> in the same change (its schedule default is 30 days, the
    /// baseline window, so the floor is a no-op today and keeps a shortened retention from starving the detector).</para>
    ///
    /// <para><b>Cost, stated.</b> Thirty days of one-minute samples for one server is about 43,000 sample times and a few
    /// more rows when workers run, read through the table's <c>(server_id, collection_time)</c> index; once an hour per server
    /// (the provider's <c>CacheTtl</c>), on the analysis path and never the alerting one.</para>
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
