/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The failure half of PLAN_REGRESSION (#6267): a query whose Aborted or Exception runs rose. The cost read counts Regular runs
/// only, so a plan regressing into timeouts can even look cheaper.
/// <para>Same rule and constants as the #6260 regressions read (<see cref="PlanRegressionFailureRule"/>). The recent window is
/// the last <see cref="PlanRegressionFailureRule.RecentHours"/> hours, the baseline the rest of the 14 days.</para>
/// <para>The daily totals and <c>query_store_interval_latest</c> hold Regular intervals only, so this reads
/// <c>query_store_interval_wide</c> with <see cref="QueryStoreRegressionBaseline.NonRegularPredicate"/>, the predicate of
/// <see cref="QueryStoreBackgroundIndexes.WideNonRegularFirstExecIndexName"/>. Where the wide table's gate says raw, it dedupes
/// raw rows itself.</para>
/// </summary>
public sealed partial class PgFactCollector
{
    /// <summary>The wide table's source rows. <paramref name="endBound"/> is empty, or the predicate that ends the read at an instant.</summary>
    private static string FailureHead(string endBound) => $$"""
        WITH src AS (
            SELECT database_name, query_id, execution_type_desc, execution_count, last_execution_time
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   {{QueryStoreRegressionBaseline.NonRegularPredicate}}
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   last_execution_time >= $2{{endBound}}
            {{PgSecondaryReplicaScope.Marker}}
        ),
        """;

    /// <summary>The raw rows' source rows, the newest snapshot of each interval. <paramref name="endBound"/> is empty, or the predicate that ends the read at an instant.</summary>
    private static string FailureRawHead(string endBound) => $$"""
        WITH src AS (
            SELECT database_name, query_id, execution_type_desc, execution_count, last_execution_time
            FROM (
                SELECT database_name, query_id, execution_type_desc, execution_count, last_execution_time,
                       ROW_NUMBER() OVER
                       (
                           PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                           ORDER BY collection_time DESC, execution_count DESC
                       ) AS rn
                FROM query_store_stats
                WHERE server_id = $1
                AND   {{QueryStoreRegressionBaseline.NonRegularPredicate}}
                AND   collection_time >= $6{{endBound}}
                {{PgSecondaryReplicaScope.Marker}}
            ) AS d
            WHERE rn = 1
            AND   last_execution_time >= $2
        ),
        """;

    private static readonly string s_failureTail = $$"""
        agg AS (
            SELECT database_name, query_id,
                   COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted' AND last_execution_time >= $3), 0) AS recent_timeouts,
                   COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Aborted' AND last_execution_time < $3), 0) AS baseline_timeouts,
                   COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception' AND last_execution_time >= $3), 0) AS recent_errors,
                   COALESCE(SUM(execution_count) FILTER (WHERE execution_type_desc = 'Exception' AND last_execution_time < $3), 0) AS baseline_errors
            FROM src
            GROUP BY database_name, query_id
        ),
        flagged AS (
            SELECT *,
                   (recent_timeouts >= {{PlanRegressionFailureRule.MinRecentRuns}}
                    AND (baseline_timeouts = 0 OR recent_timeouts::double precision / $4 >= {{PlanRegressionFailureRule.RateMultiple}} * baseline_timeouts::double precision / $5)) AS timeouts_rise,
                   (recent_errors >= {{PlanRegressionFailureRule.MinRecentRuns}}
                    AND (baseline_errors = 0 OR recent_errors::double precision / $4 >= {{PlanRegressionFailureRule.RateMultiple}} * baseline_errors::double precision / $5)) AS errors_rise
            FROM agg
        )
        SELECT database_name, query_id, recent_timeouts, baseline_timeouts, recent_errors, baseline_errors,
               timeouts_rise, errors_rise,
               (timeouts_rise AND (baseline_timeouts = 0 OR recent_timeouts::double precision / $4 >= {{PlanRegressionFailureRule.HighMultiple}} * baseline_timeouts::double precision / $5)) AS timeouts_high,
               (errors_rise AND (baseline_errors = 0 OR recent_errors::double precision / $4 >= {{PlanRegressionFailureRule.HighMultiple}} * baseline_errors::double precision / $5)) AS errors_high
        FROM flagged
        WHERE timeouts_rise OR errors_rise
        ORDER BY (recent_timeouts + recent_errors) DESC, database_name, query_id
        LIMIT {{PlanRegressionFailureRule.ReadLimit}}
        """;

    /// <summary>The failure read over the wide table: $1 server, $2 window start, $3 recent start, $4 recent hours, $5 baseline hours.</summary>
    internal static readonly string PlanRegressionFailureWideSql = FailureHead("") + s_failureTail;

    /// <summary>The failure read over the raw rows: the same, with $6 the collection bound.</summary>
    internal static readonly string PlanRegressionFailureRawSql = FailureRawHead("") + s_failureTail;

    private static readonly string[] s_failureLateColumns = ["database_name", "query_id", "execution_type_desc", "execution_count", "last_execution_time"];

    /// <summary>The wide table's rows the failure read takes, as the statement's own table half bounds them ($2 the window start).</summary>
    private static readonly string s_failureWideFilter =
        $"{QueryStoreRegressionBaseline.NonRegularPredicate} AND first_execution_time >= $2 - {QueryStoreIntervalWide.PurgeEdgeMarginSql} AND last_execution_time >= $2";

    /// <summary>
    /// <see cref="PlanRegressionFailureWideSql"/> for a pass anchored at an instant: $6 is the window's end. The table holds one
    /// snapshot of each interval, the newest, so a row stored after the end is read as raw's newest snapshot of that interval at or
    /// before the end (#11347, <see cref="QueryStoreAsOfSplit"/>).
    /// </summary>
    internal static readonly string PlanRegressionFailureWideAsOfSql = "WITH "
        + QueryStoreAsOfSplit.LateCte("query_store_stats", "query_store_interval_wide", s_failureLateColumns, true,
            "$1", "$6", s_failureWideFilter, "s." + QueryStoreRegressionBaseline.NonRegularPredicate + " AND s.last_execution_time >= $2")
        + $$"""
        ,
        src AS (
            SELECT {{string.Join(", ", s_failureLateColumns)}}
            FROM (
                SELECT {{string.Join(", ", s_failureLateColumns)}}
                FROM query_store_interval_wide
                WHERE server_id = $1
                AND   {{s_failureWideFilter}}
                AND   collection_time <= $6
                UNION ALL
                SELECT {{string.Join(", ", s_failureLateColumns)}}
                FROM late
            ) AS w
            WHERE TRUE
            {{PgSecondaryReplicaScope.Marker}}
        ),
        """ + s_failureTail;

    /// <summary>The caveat read's first half (#11347): raw's floor, NULL where raw does not reach the window's end ($1 server, $2 end).</summary>
    internal static readonly string PlanRegressionFailureRawFloorSql = QueryStoreAsOfSplit.RawFloor("query_store_stats", "$1", "$2");

    /// <summary><see cref="PlanRegressionFailureLateRowsSql"/> where raw reaches the end but its floor is near it (#13435). Same parameters.</summary>
    internal static readonly string PlanRegressionFailureLateRowsNearFloorSql = QueryStoreAsOfSplit.LateRowsExistNearFloor(
        "query_store_stats", "query_store_interval_wide", "$1", "$3", s_failureWideFilter, "s.execution_type_desc = t.execution_type_desc");

    /// <summary>The caveat read's second half (#11347): whether the wide table holds a row stored after the window's end that the late set carries ($1 server, $2 window start, $3 end).</summary>
    internal static readonly string PlanRegressionFailureLateRowsSql = QueryStoreAsOfSplit.LateRowsExist(
        "query_store_interval_wide", "$1", "$3", s_failureWideFilter);

    /// <summary>
    /// <see cref="PlanRegressionFailureRawSql"/> for a pass anchored at an instant: $7 is the window's end, so each interval
    /// answers with the newest snapshot the store held at that instant.
    /// </summary>
    internal static readonly string PlanRegressionFailureRawAsOfSql = FailureRawHead(" AND collection_time <= $7") + s_failureTail;

    /// <summary>
    /// Reads the queries whose timeouts or errors rose (#6267), on the connection, as an ordinary statement (the cost read's
    /// snapshot is gone by now). The wide table when its gate says so, raw otherwise.
    /// </summary>
    private async Task<List<PlanRegressionFailureRule.Failure>> ReadPlanRegressionFailuresAsync(
        NpgsqlConnection connection, AnalysisContext context, DateTime windowStart, DateTime collectionBound)
    {
        var recentStart = AsNaive(context.TimeRangeEnd).AddHours(-PlanRegressionFailureRule.RecentHours);
        var baselineHours = Math.Max(1.0, (recentStart - windowStart).TotalHours);

        /* A failed decision answers raw, unless raw holds none of the window: then it throws, and the caller records the failure (#13010). This read keeps the newest
           snapshot per interval, which the table holds for a legacy row too, so it does NOT ask for clause 6's legacy-row probe
           (LegacyRows.Allow). The probe decompresses every batch of the server on compressed chunks, and this
           read runs it on every analysis pass. Only the duration trend, which places every snapshot, needs it. */
        var plan = await QueryStoreIntervalWide.ResolveReadAsync(
            connection, context.ServerId, windowStart, AsNaive(context.TimeRangeEnd), null,
            QueryStoreIntervalWide.TopMinWindow, FactCommandTimeoutSeconds, _logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, context.CancellationToken);
        if (plan.DecisionError is { } decisionError)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, aborted: null, [context.ServerId], AsNaive(context.TimeRangeEnd), FactCommandTimeoutSeconds, context.CancellationToken);
        }

        var useWide = plan.UseTable;

        /* A pass anchored at an instant reads nothing stored after its window's end. */
        var anchored = context.AsOfUtc is not null;
        var failureSql = anchored
            ? (useWide ? PlanRegressionFailureWideAsOfSql : PlanRegressionFailureRawAsOfSql)
            : useWide ? PlanRegressionFailureWideSql : PlanRegressionFailureRawSql;
        if (anchored && useWide)
        {
            /* #11358: the late set's table half starts at the measured edge margin below the end, not at the window start's floor. */
            failureSql = await QueryStoreAsOfSplit.WithMeasuredLateFloorAsync(
                failureSql, connection, context.ServerId, AsNaive(context.TimeRangeEnd), DateTime.UtcNow, FactCommandTimeoutSeconds, context.CancellationToken);
        }

        using var cmd = new NpgsqlCommand(failureSql, connection)
        {
            CommandTimeout = FactCommandTimeoutSeconds
        };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, windowStart);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, recentStart);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Double, (double)PlanRegressionFailureRule.RecentHours);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Double, baselineHours);
        if (!useWide)
        {
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, collectionBound);
        }

        if (anchored)
        {
            /* The window's end, the last parameter of the two anchored statements ($6 wide, $7 raw). */
            cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, AsNaive(context.TimeRangeEnd));
        }

        PgSecondaryReplicaScope.Apply(cmd, context, "PLAN_REGRESSION", "database_name");

        /* #11347: the caveat where a row stored after the end stands for want of a raw snapshot. */
        if (anchored && useWide)
        {
            await RecordLateSnapshotCaveatAsync(
                connection, context, PlanRegressionFailureRawFloorSql, PlanRegressionFailureLateRowsSql, PlanRegressionFailureLateRowsNearFloorSql,
                windowStart, null, nameof(ReadPlanRegressionFailuresAsync));
        }

        var rows = new List<PlanRegressionFailureRule.Failure>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            rows.Add(new PlanRegressionFailureRule.Failure(
                reader.GetString(0), reader.GetInt64(1),
                reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5),
                reader.GetBoolean(6), reader.GetBoolean(7), reader.GetBoolean(8), reader.GetBoolean(9)));
        }

        return rows;
    }
}
