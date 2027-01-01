/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Whether the force of PLAN_REGRESSION's lead query fails (#14460). When a force fails SQL Server runs another plan, so the plan
/// that ran last is not forced and carries no failures. The forced plan's own row is in <c>query_store_forced_plans</c>.
/// </summary>
public sealed partial class PgFactCollector
{
    /// <summary>How far before the window's end the newest forced-plan capture may lie.</summary>
    private const int ForcedPlanCaptureMaxAgeHours = 24;

    /// <summary>
    /// $1 server, $2 database, $3 oldest capture, $4 window end, $5 query, $6 the running plan's hash. The newest capture comes from the marker
    /// rows (<c>plan_id</c> NULL), because a capture with no forced plan has only its marker. A NULL hash on either side counts as another plan.
    /// </summary>
    internal const string PlanRegressionForceSql = @"
SELECT f.force_failure_count, f.last_force_failure_reason
FROM query_store_forced_plans AS f
WHERE f.server_id = $1
AND   f.database_name = $2
AND   f.collection_time >= $3
AND   f.collection_time <= $4
AND   f.collection_time = (
    SELECT MAX(m.collection_time)
    FROM query_store_forced_plans AS m
    WHERE m.server_id = $1
    AND   m.database_name = $2
    AND   m.plan_id IS NULL
    AND   m.collection_time >= $3
    AND   m.collection_time <= $4
)
AND   f.query_id = $5
AND   f.force_failure_count > 0
AND   (lower(f.query_plan_hash) = lower($6)) IS NOT TRUE
ORDER BY f.force_failure_count DESC, f.plan_id
LIMIT 1";

    /// <summary>The lead query's failing force: its failures and last reason, 0 when the force does not fail, or null when it is not known.</summary>
    private async Task<(long Failures, string? Reason)?> ReadPlanRegressionForceAsync(
        NpgsqlConnection connection, AnalysisContext context, PlanRegressionCandidate lead)
    {
        /* The capture holds the primary's forced plans and not where a force applies, so it says nothing about a plan a secondary ran. */
        if (QueryStoreCapturingSecondaryTracker.IsNonPrimaryRole(lead.ReplicaRole))
        {
            return null;
        }

        try
        {
            var end = AsNaive(context.TimeRangeEnd);
            await using var cmd = new NpgsqlCommand(PlanRegressionForceSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(lead.DatabaseName);
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end.AddHours(-ForcedPlanCaptureMaxAgeHours));
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            cmd.Parameters.AddWithValue(NpgsqlDbType.Bigint, lead.QueryId);
            cmd.Parameters.AddWithValue(NpgsqlDbType.Text, (object?)lead.LatestHash ?? DBNull.Value);

            await using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            return await reader.ReadAsync(context.CancellationToken)
                ? (reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetString(1))
                : (0L, null);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Not recorded as an unread family: the fact stands and only leaves out the force. */
            ReportCollectionFailure(ex, context, record: false);
            return null;
        }
    }
}
