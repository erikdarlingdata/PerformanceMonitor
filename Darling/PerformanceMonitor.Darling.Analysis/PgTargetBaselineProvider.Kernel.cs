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
    /// <c>pg_cpu_burn_cores</c>: cores busy per collection from <c>pg_kernel_stats</c>, the reset-aware differences of
    /// <c>exec_user_time_ms + exec_system_time_ms + plan_cpu_time_ms</c> (<c>stats_since</c> is the reset witness) summed
    /// across statements over the collection's own gap.
    ///
    /// <para>Same differencing as <c>PgTargetFactCollector.PgTargetKernelCpuSql</c> with the half-open upper bound
    /// (<c>&lt; $3</c>), so the fact, the detector window and this bucket share one unit. A reset takes the current value
    /// whole. A delta counts only when the previous row is the immediately preceding collection (<c>prev_k = k - 1</c>),
    /// because the top-500 capture can drop and re-admit a statement and the re-entry lump would spike one sample.</para>
    ///
    /// <para>A collection with rows and zero delta is a zero sample. A collection with no rows is missing, which gives an
    /// empty bucket (<c>SampleCount</c> 0) rather than a distribution of zeros with a zero MAD. The detector reads its
    /// window first, so without <c>pg_stat_kcache</c> this query does not run.</para>
    /// </summary>
    private static partial string? CpuBurnCoresBaselineQuery() => @"
WITH ranked AS (
    SELECT
        collection_time,
        database_name,
        query_id,
        coalesce(exec_user_time_ms, 0)   AS user_ms_total,
        coalesce(exec_system_time_ms, 0) AS system_ms_total,
        coalesce(plan_cpu_time_ms, 0)    AS plan_ms_total,
        stats_since,
        DENSE_RANK() OVER (ORDER BY collection_time) AS k
    FROM pg_kernel_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   query_id IS NOT NULL
),
series AS (
    SELECT
        collection_time,
        user_ms_total,
        system_ms_total,
        plan_ms_total,
        stats_since,
        k,
        LAG(k)               OVER identity AS prev_k,
        LAG(collection_time) OVER identity AS prev_time,
        LAG(user_ms_total)   OVER identity AS prev_user,
        LAG(system_ms_total) OVER identity AS prev_system,
        LAG(plan_ms_total)   OVER identity AS prev_plan,
        LAG(stats_since)     OVER identity AS prev_since
    FROM ranked
    WINDOW identity AS (PARTITION BY database_name, query_id ORDER BY collection_time)
),
marked AS (
    SELECT *, (stats_since IS DISTINCT FROM prev_since OR user_ms_total < prev_user OR system_ms_total < prev_system) AS reset_here
    FROM series
),
deltas AS (
    SELECT
        collection_time,
        extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', prev_time))) AS interval_sec,
        CASE WHEN reset_here
             THEN user_ms_total + system_ms_total + plan_ms_total
             ELSE (user_ms_total - prev_user) + (system_ms_total - prev_system) + GREATEST(plan_ms_total - prev_plan, 0) END AS cpu_ms
    FROM marked
    WHERE prev_k = k - 1
    AND   NOT coalesce(reset_here AND stats_since < prev_time, false)
),
clean AS (
    SELECT collection_time,
           (SUM(cpu_ms) / (interval_sec * 1000.0))::DOUBLE PRECISION AS v
    FROM deltas
    WHERE interval_sec > 0
    GROUP BY collection_time, interval_sec
)," + PgBaselineProvider.RobustTierScaffold;
}
