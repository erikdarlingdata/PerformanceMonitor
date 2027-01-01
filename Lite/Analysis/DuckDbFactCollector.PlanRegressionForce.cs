/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Whether the force of PLAN_REGRESSION's lead query fails (#14460). When a force fails SQL Server runs another plan, so the plan
/// that ran last is not forced and carries no failures. The forced plan's own row is in <c>query_store_forced_plans</c>.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>How far before the window's end the newest forced-plan capture may lie.</summary>
    private const int ForcedPlanCaptureMaxAgeHours = 24;

    /// <summary>
    /// $1 server, $2 database, $3 oldest capture, $4 window end, $5 query, $6 the running plan's hash. The newest capture comes from the marker
    /// rows (<c>plan_id</c> NULL), because a capture with no forced plan has only its marker. A NULL hash on either side counts as another plan.
    /// </summary>
    private const string PlanRegressionForceSql = @"
SELECT f.force_failure_count, f.last_force_failure_reason
FROM v_query_store_forced_plans AS f
WHERE f.server_id = $1
AND   f.database_name = $2
AND   f.collection_time >= $3
AND   f.collection_time <= $4
AND   f.collection_time = (
    SELECT MAX(m.collection_time)
    FROM v_query_store_forced_plans AS m
    WHERE m.server_id = $1
    AND   m.database_name = $2
    AND   m.plan_id IS NULL
    AND   m.collection_time >= $3
    AND   m.collection_time <= $4
)
AND   f.query_id = $5
AND   f.force_failure_count > 0
AND   COALESCE(lower(f.query_plan_hash) <> lower(CAST($6 AS VARCHAR)), true)
ORDER BY f.force_failure_count DESC, f.plan_id
LIMIT 1";

    /// <summary>The lead query's failing force: its failures and last reason, 0 when the force does not fail, or null when it is not known.
    /// The caller holds no read lock: the archive plan is taken first, then the lock for this one statement.</summary>
    private async Task<(long Failures, string? Reason)?> ReadPlanRegressionForceAsync(AnalysisContext context, PlanRegressionCandidate lead)
    {
        /* The capture holds the primary's forced plans and not where a force applies, so it says nothing about a plan a secondary ran. */
        if (QueryStoreCapturingSecondaryTracker.IsNonPrimaryRole(lead.ReplicaRole))
        {
            return null;
        }

        try
        {
            var oldest = context.TimeRangeEnd.AddHours(-ForcedPlanCaptureMaxAgeHours);
            var plan = await _duckDb.PlanArchiveReadAsync(
                context.CancellationToken, new ArchiveWindow("query_store_forced_plans", "collection_time", oldest, PruneFiles: true));

            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = plan.Apply(PlanRegressionForceSql, oldest);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = lead.DatabaseName });
            cmd.Parameters.Add(new DuckDBParameter { Value = oldest });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = lead.QueryId });
            cmd.Parameters.Add(new DuckDBParameter { Value = (object?)lead.LatestHash ?? DBNull.Value });

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            return await reader.ReadAsync(context.CancellationToken)
                ? (ToInt64(reader.GetValue(0)), reader.IsDBNull(1) ? null : reader.GetString(1))
                : (0L, null);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Not recorded as an unread family: the fact stands and only leaves out the force. */
            ReportCollectionFailure(ex, context, record: false);
            return null;
        }
    }
}
