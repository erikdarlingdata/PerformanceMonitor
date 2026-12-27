/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /* The Plan Cache readers — the Lite (DuckDB) port of the Darling viewer's ViewerDataService.PlanCache
       reads. plan_cache_stats is a point-in-time snapshot collector: one row per (cacheobjtype, objtype)
       group per collection, each stamped with the store-wide oldest_plan_create_time. The trend sums
       single-use vs multi-use size (MB) across every group per collection (the single-use bloat signal),
       the composition grid breaks the latest snapshot down per group, and the summary reads the TRUE
       total/single-use plan counts (uncapped SUM, independent of the top-30 grid). All read the
       v_plan_cache_stats archive view; collection_time is UTC (GetTimeRange). */

    /// <summary>
    /// The Plan Cache size trend: single-use vs multi-use cache size (MB) per collection, summed across every (cacheobjtype, objtype)
    /// group, bucketed to <see cref="TrendBudget.Chart"/>'s point budget (#4234). The outer bucket averages the per-collection sum
    /// (a gauge). Points are stamped at the raw collection time when every bucket is a singleton.
    /// </summary>
    public async Task<List<PlanCacheTrendPoint>> GetPlanCacheTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        using var _q = TimeQuery("GetPlanCacheTrendAsync", "v_plan_cache_stats single/multi-use size trend");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        command.CommandText = PlanCacheTrendSql;

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(DateTime BucketStart, double SingleUse, double MultiUse, DateTime FirstCollectionTime, long CollectionCount)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var collectionCount = ToInt64(reader.GetValue(4));
            if (collectionCount != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                reader.GetDateTime(3),
                collectionCount));
        }

        var items = new List<PlanCacheTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            items.Add(new PlanCacheTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                SingleUseSizeMb = row.SingleUse,
                MultiUseSizeMb = row.MultiUse
            });
        }

        return items;
    }

    /// <summary>
    /// The bucketed plan-cache trend statement text (#4234), separate from <see cref="GetPlanCacheTrendAsync"/> so its shape is
    /// checkable without DuckDB. $1 server_id, $2/$3 the UTC window (also the GREATEST clamp), $4 the bucket width in minutes.
    /// </summary>
    internal static string PlanCacheTrendSql => $@"
WITH per_collection AS
(
    SELECT
        collection_time,
        CAST(SUM(single_use_size_mb) AS DOUBLE PRECISION) AS single_use_mb,
        CAST(SUM(multi_use_size_mb) AS DOUBLE PRECISION) AS multi_use_mb
    FROM v_plan_cache_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    GROUP BY collection_time
)
SELECT
    GREATEST(time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    AVG(single_use_mb) AS single_use_mb,
    AVG(multi_use_mb) AS multi_use_mb,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count
FROM per_collection
GROUP BY 1
ORDER BY 1";

    /// <summary>
    /// The Plan Cache latest-snapshot composition grid: every (cacheobjtype, objtype) group captured at
    /// the most recent collection in the window, ordered by total cache size then plan count, capped at 30.
    /// </summary>
    public async Task<List<PlanCacheSnapshotRow>> GetPlanCacheSnapshotAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetPlanCacheSnapshotAsync", "v_plan_cache_stats latest composition");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = @"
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
LIMIT 30";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<PlanCacheSnapshotRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new PlanCacheSnapshotRow
            {
                Cacheobjtype = reader.IsDBNull(0) ? "" : reader.GetString(0),
                Objtype = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TotalPlans = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                TotalSizeMb = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                SingleUsePlans = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                SingleUseSizeMb = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                MultiUsePlans = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                MultiUseSizeMb = reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                AvgUseCount = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
                AvgSizeKb = reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
                OldestPlanCreateTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10)
            });
        }

        return items;
    }

    /// <summary>
    /// The Plan Cache summary read: the true total and single-use plan counts (SUM over every group, uncapped) plus the oldest cached
    /// plan's create time at the most recent collection in the window. Independent of the top-30 grid, so "Total Plans" is exact when
    /// the grid is capped. An aggregate with no GROUP BY always returns one row, so an empty window yields (0,0,null).
    /// </summary>
    public async Task<PlanCacheSummary> GetPlanCacheSummaryAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var _q = TimeQuery("GetPlanCacheSummaryAsync", "v_plan_cache_stats summary totals");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7445: the compiled-plan and size figures the shared bloat rule needs, beside the totals. */
        command.CommandText = $@"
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
    (SELECT mx FROM latest) AS collection_time,
    COALESCE(SUM(total_size_mb), 0) AS total_size_mb,
    COALESCE(SUM(total_plans) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql}), 0) AS compiled_plans,
    COALESCE(SUM(single_use_plans) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql}), 0) AS compiled_single_use_plans,
    COALESCE(SUM(single_use_size_mb) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql}), 0) AS compiled_single_use_size_mb,
    COALESCE(SUM(single_use_size_mb) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql} AND objtype = 'Adhoc'), 0) AS ad_hoc_single_use_size_mb,
    COALESCE(SUM(single_use_size_mb) FILTER (WHERE {PlanCacheBloatRule.CompiledPredicateSql} AND objtype = 'Prepared'), 0) AS prepared_single_use_size_mb,
    (SELECT c.value_in_use FROM v_server_config AS c WHERE c.server_id = $1 AND c.capture_time <= $3 AND c.configuration_name = 'optimize for ad hoc workloads' ORDER BY c.capture_time DESC LIMIT 1) AS optimize_for_ad_hoc
FROM v_plan_cache_stats
WHERE server_id = $1
AND   collection_time = (SELECT mx FROM latest)";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return new PlanCacheSummary();
        }

        return new PlanCacheSummary
        {
            TotalPlans = reader.IsDBNull(0) ? 0 : ToInt64(reader.GetValue(0)),
            SingleUsePlans = reader.IsDBNull(1) ? 0 : ToInt64(reader.GetValue(1)),
            OldestPlanCreateTime = reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            /* #3541 A10: the snapshot's own stamp, from the same `latest` CTE the totals are keyed on. NULL
               (no snapshot in the window) is the (0, 0, null) empty case the summary already returns. */
            CollectionTime = reader.IsDBNull(3) ? null : reader.GetDateTime(3),
            TotalSizeMb = reader.IsDBNull(4) ? 0 : ToInt64(reader.GetValue(4)),
            CompiledPlans = reader.IsDBNull(5) ? 0 : ToInt64(reader.GetValue(5)),
            CompiledSingleUsePlans = reader.IsDBNull(6) ? 0 : ToInt64(reader.GetValue(6)),
            CompiledSingleUseSizeMb = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
            AdHocSingleUseSizeMb = ToInt64(reader.GetValue(8)),
            PreparedSingleUseSizeMb = ToInt64(reader.GetValue(9)),
            OptimizeForAdHocOn = reader.IsDBNull(10) ? null : ToInt64(reader.GetValue(10)) != 0
        };
    }

    /// <summary>
    /// The plan-cache bloat classification, derived client-side by the one rule every surface shares, <see cref="PlanCacheBloatRule"/>
    /// (#7445).
    /// </summary>
    public static PlanCacheBloat ClassifyPlanCacheBloat(PlanCacheSummary summary)
    {
        var (level, recommendation) = PlanCacheBloatRule.Classify(
            summary.TotalPlans, summary.TotalSizeMb, summary.CompiledPlans, summary.CompiledSingleUsePlans, summary.CompiledSingleUseSizeMb,
            new PlanCacheSingleUseSplit(summary.AdHocSingleUseSizeMb, summary.PreparedSingleUseSizeMb,
                summary.CompiledSingleUseSizeMb - summary.AdHocSingleUseSizeMb - summary.PreparedSingleUseSizeMb, summary.OptimizeForAdHocOn));
        return new PlanCacheBloat(level, recommendation);
    }
}

/// <summary>One point on the plan-cache size trend: single-use vs multi-use plan cache size (MB) at a
/// collection instant, summed across every (cacheobjtype, objtype) group.</summary>
public class PlanCacheTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public double SingleUseSizeMb { get; set; }
    public double MultiUseSizeMb { get; set; }
}

/// <summary>One row of the Plan Cache latest-snapshot composition grid: one (cacheobjtype, objtype)
/// group's plan/size breakdown at the most recent collection in the window.</summary>
public class PlanCacheSnapshotRow
{
    public string Cacheobjtype { get; set; } = "";
    public string Objtype { get; set; } = "";
    public int TotalPlans { get; set; }
    public int TotalSizeMb { get; set; }
    public int SingleUsePlans { get; set; }
    public int SingleUseSizeMb { get; set; }
    public int MultiUsePlans { get; set; }
    public int MultiUseSizeMb { get; set; }
    public double AvgUseCount { get; set; }
    public int AvgSizeKb { get; set; }
    public DateTime? OldestPlanCreateTime { get; set; }
}

/// <summary>The Plan Cache summary strip's figures for the latest snapshot in the window: the TRUE total
/// plan count and single-use plan count (both summed across every group, not just the displayed top-N)
/// and the oldest cached plan's create time.</summary>
public class PlanCacheSummary
{
    /// <summary>The snapshot the totals are of (#3541 A10); null when the window held none.</summary>
    public DateTime? CollectionTime { get; set; }
    public long TotalPlans { get; set; }
    public long SingleUsePlans { get; set; }
    public DateTime? OldestPlanCreateTime { get; set; }
    /// <summary>The figures the bloat rule needs (#7445): the whole cache's size, and the plan count, single-use
    /// count and single-use size over compiled plans only.</summary>
    public long TotalSizeMb { get; set; }
    public long CompiledPlans { get; set; }
    public long CompiledSingleUsePlans { get; set; }
    public long CompiledSingleUseSizeMb { get; set; }
    /// <summary>The ad hoc and prepared parts of that single-use size, and the server setting (null: not stored), which pick the advice (#13736).</summary>
    public long AdHocSingleUseSizeMb { get; set; }
    public long PreparedSingleUseSizeMb { get; set; }
    public bool? OptimizeForAdHocOn { get; set; }
}

/// <summary>The plan-cache bloat classification for the summary badge: the banded severity level plus the
/// paired recommendation, mirroring install/47's report.plan_cache_bloat.</summary>
public sealed record PlanCacheBloat(string Level, string Recommendation);
