/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The restart rows for long-window reads of the hourly interval rollups of <c>query_stats</c> and
/// <c>procedure_stats</c> (#4605). Rows with <c>sample_interval_seconds = 0</c> cannot be rated, so rollups exclude
/// them and reads take presence from raw. <c>DarlingWebEndpoints.RunComposedPanelCoreAsync</c> runs them after the
/// count guard.
/// <para>Each read carries its partial index's predicate from <see cref="PgTableTuning"/>, or the planner cannot use
/// it. <c>$1</c> is the start, inclusive, and <c>$2</c> the end, exclusive.</para>
/// </summary>
public static class IntervalRollupRestartRows
{
    /// <summary>
    /// The raw restart rows of <c>collect.query_stats</c> in <c>[$1, $2)</c>, every server's, through the partial index on
    /// <c>(server_id, collection_time)</c>.
    /// </summary>
    public const string QueryStatsRestartRowsSql = @"
SELECT r.server_name, r.database_name, r.sql_handle, r.collection_time, r.sample_interval_seconds
FROM collect.query_stats AS r
WHERE r.collection_time >= $1
  AND r.collection_time < $2
  AND r.sample_interval_seconds = 0;";

    /// <summary>
    /// The raw restart rows of <c>collect.procedure_stats</c> in <c>[$1, $2)</c>, every server's, read through the partial index on
    /// <c>(server_id, collection_time)</c>, as <see cref="QueryStatsRestartRowsSql"/> reads its table's.
    /// </summary>
    public const string ProcedureStatsRestartRowsSql = @"
SELECT r.server_name, r.object_name, r.collection_time, r.sample_interval_seconds
FROM collect.procedure_stats AS r
WHERE r.collection_time >= $1
  AND r.collection_time < $2
  AND r.sample_interval_seconds = 0;";
}
