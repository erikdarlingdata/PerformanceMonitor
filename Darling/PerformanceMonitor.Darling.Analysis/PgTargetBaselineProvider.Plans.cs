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
    /// <c>pg_statement_mean_ms</c>: server-wide mean execution ms per call per collection, Σ <c>delta_total_exec_time_ms</c> over
    /// Σ <c>delta_calls</c> per <c>collection_time</c>, from the collector's stored deltas in <c>pg_statement_stats</c>, never
    /// re-differenced from the cumulative columns.
    /// <para>The cold fallback for <c>ANOMALY_PG_PLAN_REGRESSION</c> (#3810). The keyed arm in
    /// <c>PgTargetBaselineProvider.Statements.cs</c>
    /// is preferred, as a per-statement step is diluted in the server mean. Used only when no flipped statement has a trustworthy
    /// keyed bucket, and the fact stamps <c>series = 0</c>. A heavier parameter mix, colder cache or new expensive statement moves it
    /// too.</para>
    /// <para>Per call, not total time: a plan change moves cost per call, and <c>pg_tps</c> baselines throughput. A collection with
    /// no calls is not a sample.</para>
    /// <para>Read hourly per server, on the analysis path only. <c>pg_statement_stats</c> is in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c>, as otherwise only its user-editable 30-day schedule default
    /// covers the window.</para>
    /// <para>Ends in the shared <see cref="PgBaselineProvider.RobustTierScaffold"/>. <c>::DOUBLE PRECISION</c> because STDDEV_SAMP
    /// over numeric can overflow System.Decimal at materialisation.</para>
    /// </summary>
    private static partial string? StatementMeanMsBaselineQuery() => @"
WITH per_collection AS (
    SELECT collection_time,
           SUM(delta_total_exec_time_ms)::DOUBLE PRECISION / SUM(delta_calls) AS mean_ms
    FROM pg_statement_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   " + PerformanceMonitor.Collectors.PgOwnStatement.NotOwnOnStats + @"
    GROUP BY collection_time
    HAVING SUM(delta_calls) > 0
),
clean AS (
    SELECT collection_time, mean_ms AS v
    FROM per_collection
)," + RobustTierScaffold;
}
