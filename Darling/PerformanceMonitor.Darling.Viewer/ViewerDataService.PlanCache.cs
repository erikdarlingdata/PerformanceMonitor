/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One point on the plan-cache size trend: single-use vs multi-use plan cache size (MB) at a
/// collection instant, summed across every (cacheobjtype, objtype) group — the single-use bloat signal
/// the Dashboard's Plan Cache chart plots.</summary>
public sealed record PlanCacheTrendPoint(DateTime CollectionTime, double SingleUseSizeMb, double MultiUseSizeMb);

/// <summary>One row of the Plan Cache latest-snapshot composition grid: one (cacheobjtype, objtype)
/// group's plan/size breakdown at the most recent collection in the window. <c>OldestPlanCreateTime</c>
/// is the store-wide MIN(creation_time) the collector stamps on every group row identically, so the
/// summary can read it off any row.</summary>
public sealed record PlanCacheSnapshotRow(
    string Cacheobjtype,
    string Objtype,
    int TotalPlans,
    int TotalSizeMb,
    int SingleUsePlans,
    int SingleUseSizeMb,
    int MultiUsePlans,
    int MultiUseSizeMb,
    decimal AvgUseCount,
    int AvgSizeKb,
    DateTime? OldestPlanCreateTime);

/// <summary>The Plan Cache summary strip's figures for the latest snapshot in the window: the total plan count and single-use plan
/// count (summed across every group, not just the displayed top-N) and the oldest cached plan's create time, as the Dashboard computes
/// them. <see cref="SingleUsePlans"/> feeds the bloat-level badge (<see cref="ViewerDataService.ClassifyPlanCacheBloat"/>).</summary>
public sealed record PlanCacheSummary(
    long TotalPlans, long SingleUsePlans, DateTime? OldestPlanCreateTime, DateTime? CollectionTime = null,
    long TotalSizeMb = 0, long CompiledPlans = 0, long CompiledSingleUsePlans = 0, long CompiledSingleUseSizeMb = 0,
    long AdHocSingleUseSizeMb = 0, long PreparedSingleUseSizeMb = 0, bool? OptimizeForAdHocOn = null);

/// <summary>The plan-cache bloat classification for the summary badge: the banded severity level plus the
/// paired recommendation, mirroring install/47's report.plan_cache_bloat.</summary>
public sealed record PlanCacheBloat(string Level, string Recommendation);

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The Plan Cache size trend: single-use vs multi-use cache size (MB) per collection, summed across every (cacheobjtype, objtype)
    /// group, from the <c>v_plan_cache_stats</c> view, windowed on the settable range and bucketed to <see cref="TrendBudget.Chart"/>'s
    /// point budget (#4234). The outer bucket averages the inner <c>per_collection</c> sum, since the plan cache size is a gauge.
    /// <c>first_collection_time</c> and <c>collection_count</c> let the reader stamp a single-collection bucket at its raw time.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 the bucket width in minutes.
    /// </summary>
    public static readonly string PlanCacheTrendSql = ServerTrendSql.PlanCache;

    /// <summary>
    /// The Plan Cache latest-snapshot composition: every (cacheobjtype, objtype) group at the most recent collection in the window,
    /// ordered by total cache size then plan count, capped at 30 rows. $1 server_id, $2 start, $3 end (naive UTC).
    /// </summary>
    public const string PlanCacheSnapshotSql = """
        WITH latest AS
        (
            SELECT MAX(collection_time) AS mx
            FROM v_plan_cache_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        )
        SELECT
            cacheobjtype,
            objtype,
            total_plans,
            total_size_mb,
            single_use_plans,
            single_use_size_mb,
            multi_use_plans,
            multi_use_size_mb,
            avg_use_count,
            avg_size_kb,
            oldest_plan_create_time
        FROM v_plan_cache_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT mx FROM latest)
        ORDER BY total_size_mb DESC, total_plans DESC
        LIMIT 30
        """;

    /// <summary>
    /// The Plan Cache summary read: the total plan count (SUM over every group, uncapped) and the oldest cached plan's create time (MIN)
    /// at the most recent collection in the window, independent of the top-30 grid so "Total Plans" is exact. An aggregate with no GROUP BY
    /// always returns one row, so an empty window yields (0, NULL). $1 server_id, $2 start, $3 end (naive UTC).
    /// </summary>
    public const string PlanCacheSummarySql = $"""
        WITH latest AS
        (
            SELECT MAX(collection_time) AS mx
            FROM v_plan_cache_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        )
        SELECT
            COALESCE(SUM(total_plans), 0) AS total_plans,
            COALESCE(SUM(single_use_plans), 0) AS single_use_plans,
            MIN(oldest_plan_create_time) AS oldest_plan_create_time,
            MAX(collection_time) AS collection_time,
            COALESCE(SUM(total_size_mb), 0) AS total_size_mb,
            COALESCE(SUM(total_plans) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql}), 0) AS compiled_plans,
            COALESCE(SUM(single_use_plans) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql}), 0) AS compiled_single_use_plans,
            COALESCE(SUM(single_use_size_mb) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql}), 0) AS compiled_single_use_size_mb,
            COALESCE(SUM(single_use_size_mb) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql} AND objtype = 'Adhoc'), 0) AS ad_hoc_single_use_size_mb,
            COALESCE(SUM(single_use_size_mb) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql} AND objtype = 'Prepared'), 0) AS prepared_single_use_size_mb,
            (SELECT c.value_in_use FROM server_config AS c WHERE c.server_id = $1 AND c.capture_time <= $3 AND c.configuration_name = 'optimize for ad hoc workloads' ORDER BY c.capture_time DESC LIMIT 1) AS optimize_for_ad_hoc
        FROM v_plan_cache_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT mx FROM latest)
        """;

    /// <summary>
    /// The plan-cache bloat classification, a client-side derivation by the rule all surfaces share, <see cref="PlanCacheBloatRule"/>
    /// (#7445): a ratio over compiled plans only, and no bloat while the single-use plans take under 100 MB.
    /// </summary>
    public static PlanCacheBloat ClassifyPlanCacheBloat(PlanCacheSummary summary)
    {
        var (level, recommendation) = PlanCacheBloatRule.Classify(
            summary.TotalPlans, summary.TotalSizeMb, summary.CompiledPlans, summary.CompiledSingleUsePlans, summary.CompiledSingleUseSizeMb,
            new PlanCacheSingleUseSplit(summary.AdHocSingleUseSizeMb, summary.PreparedSingleUseSizeMb,
                summary.CompiledSingleUseSizeMb - summary.AdHocSingleUseSizeMb - summary.PreparedSingleUseSizeMb, summary.OptimizeForAdHocOn));
        return new PlanCacheBloat(level, recommendation);
    }

    /// <summary>
    /// The single-use vs multi-use plan-cache size trend over the window, bucketed to <see cref="TrendBudget.Chart"/>'s point budget
    /// (#4234). When every bucket of the call holds one collection, each is stamped at its raw time rather than the bucket grid. Empty when
    /// the window holds no snapshot.
    /// </summary>
    public async Task<List<PlanCacheTrendPoint>> GetPlanCacheTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(PlanCacheTrendSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(DateTime BucketStart, DateTime FirstCollectionTime, double SingleUse, double MultiUse)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.GetDateTime(3),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2)));
        }

        var result = new List<PlanCacheTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            result.Add(new PlanCacheTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.SingleUse,
                row.MultiUse));
        }

        return result;
    }

    /// <summary>The latest-snapshot plan-cache composition rows (top 30 by size) for the window.</summary>
    public async Task<List<PlanCacheSnapshotRow>> GetPlanCacheSnapshotAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var result = new List<PlanCacheSnapshotRow>();

        await using var command = _dataSource.CreateCommand(PlanCacheSnapshotSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddWindowParameters(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            result.Add(new PlanCacheSnapshotRow(
                Cacheobjtype: reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                Objtype: reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                TotalPlans: reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                TotalSizeMb: reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                SingleUsePlans: reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                SingleUseSizeMb: reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                MultiUsePlans: reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                MultiUseSizeMb: reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                AvgUseCount: reader.IsDBNull(8) ? 0m : reader.GetDecimal(8),
                AvgSizeKb: reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
                OldestPlanCreateTime: reader.IsDBNull(10) ? null : reader.GetDateTime(10)));
        }

        return result;
    }

    /// <summary>The exact total-plans + oldest-plan figures for the summary strip (uncapped), or
    /// (0, null) when the window holds no snapshot.</summary>
    public async Task<PlanCacheSummary> GetPlanCacheSummaryAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(PlanCacheSummarySql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddWindowParameters(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new PlanCacheSummary(0, 0, null);
        }

        return new PlanCacheSummary(
            reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            reader.IsDBNull(3) ? null : reader.GetDateTime(3),
            reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
            reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            reader.GetInt64(8),
            reader.GetInt64(9),
            reader.IsDBNull(10) ? null : Convert.ToInt64(reader.GetValue(10), System.Globalization.CultureInfo.InvariantCulture) != 0);
    }
}
