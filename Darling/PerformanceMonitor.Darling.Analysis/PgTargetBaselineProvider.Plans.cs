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
    /// <c>pg_statement_mean_ms</c>: the server-wide mean execution ms per call per collection from
    /// <c>pg_statement_stats</c>, Σ <c>delta_total_exec_time_ms</c> over Σ <c>delta_calls</c> across rows with one
    /// <c>collection_time</c>. It uses the collector's stored deltas, never a re-differencing of the cumulative columns.
    ///
    /// <para>This is the cold fallback for <c>ANOMALY_PG_PLAN_REGRESSION</c> (#3810). The keyed arm in
    /// <c>PgTargetBaselineProvider.Statements.cs</c> is preferred because a per-statement step is diluted to nothing in
    /// the server mean (calibration D §D5: hour-of-week ratio p99 2.05 server-wide against a 90× keyed tail). It is used
    /// only when no flipped statement has a trustworthy keyed bucket, and the fact stamps <c>series = 0</c> to say so. A
    /// heavier parameter mix, a colder cache or one new expensive statement also moves this series.</para>
    ///
    /// <para>Dividing by calls gives what one call costs, which a plan change moves. Total time is throughput-shaped
    /// and <c>pg_tps</c> already baselines throughput. A collection with no calls (<c>HAVING SUM(delta_calls) &gt; 0</c>)
    /// is not a sample, since a mean over no calls is undefined.</para>
    ///
    /// <para>Thirty days of <c>pg_statement_stats</c> is tens of millions of rows on a busy server, read once an hour per
    /// server on the analysis path only. <c>pg_statement_stats</c> is in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> because its user-editable 30-day schedule default was
    /// the only thing covering the window.</para>
    ///
    /// <para>/* filled by lane 27 */ The arm ends in <c>clean(collection_time, v)</c> + the one
    /// <see cref="PgBaselineProvider.RobustTierScaffold"/>. <c>::DOUBLE PRECISION</c> on the value because STDDEV_SAMP over
    /// numeric can overflow System.Decimal at materialisation.</para>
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
