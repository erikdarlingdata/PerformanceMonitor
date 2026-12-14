/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Resource Governor workload group and resource pool counters (#10539), one row per workload group with its pool's counters
/// beside it, so a workload group can be a PerfCast growth unit. One statement over three DMVs and one catalog view. The DMVs
/// <c>sys.dm_resource_governor_workload_groups</c>, <c>sys.dm_resource_governor_resource_pools</c> and
/// <c>sys.dm_resource_governor_configuration</c> need VIEW SERVER STATE (VIEW SERVER PERFORMANCE STATE from SQL Server 2022), the
/// permission wait_stats and cpu_scheduler_stats already take. The catalog view <c>sys.resource_governor_configuration</c> needs VIEW ANY
/// DEFINITION and returns no row to a login without it, so the statement reads it through an OUTER APPLY and
/// <c>resource_governor_enabled</c> is NULL for that login while every group row still comes back.
///
/// <para><b>Rows.</b> One row per workload group, joined to its pool. A pool with no workload group has no row.</para>
///
/// <para><b>Pool columns repeat per group row.</b> The pool columns (<c>pool_name</c>, <c>pool_statistics_start_time</c>,
/// <c>pool_total_cpu_usage_ms</c>, <c>min_cpu_percent</c>, <c>max_cpu_percent</c>, <c>cap_cpu_percent</c>, <c>max_memory_kb</c>,
/// <c>used_memory_kb</c>, <c>out_of_memory_count</c>), the pool delta <c>delta_pool_cpu_usage_ms</c> included, are the pool's and repeat
/// on every group row of that pool. A reader takes them once per <c>(server_id, pool_id, collection_time)</c> and never sums them over
/// rows. A group new in an existing pool is a baseline row (<c>sample_interval_seconds</c> 0) that still carries the pool's delta.</para>
///
/// <para><b>Deltas.</b> The cumulative counters count from the DMV's <c>statistics_start_time</c>, which <c>ALTER RESOURCE GOVERNOR RESET
/// STATISTICS</c> and a Database Engine start set. The group families key on (group_id, group name, statistics_start_time) and the pool
/// family on (pool_id, pool name, pool statistics_start_time), so a reset, a restart, a new group or pool, and a group re-created under a
/// reused id each start a new series: that row is a first sighting, written as a baseline with <c>sample_interval_seconds</c> 0. A counter
/// that reads lower under one key is a reset the calculator reports the same way, so no delta is ever negative.</para>
///
/// <para>The pool counter is differenced once per pool per run (<see cref="PoolCounter"/>) and written on each of the pool's group rows,
/// so two groups in one pool never split or double its delta.</para>
/// </summary>
public sealed class ResourceGovernorStatsCollector : CollectorDefinitionBase<ResourceGovernorStatsCollector.Row>
{
    public static ResourceGovernorStatsCollector Instance { get; } = new();

    private ResourceGovernorStatsCollector()
    {
    }

    /// <summary>The group CPU family.</summary>
    internal const string GroupCpuFamily = "rg_group_cpu";

    /// <summary>The group request family.</summary>
    internal const string GroupRequestsFamily = "rg_group_requests";

    /// <summary>The pool CPU family.</summary>
    internal const string PoolCpuFamily = "rg_pool_cpu";

    private static readonly string[] GroupFamilies = { GroupCpuFamily, GroupRequestsFamily };

    private static readonly string[] PoolFamilies = { PoolCpuFamily };

    /// <summary>
    /// One pool's cumulative CPU in one run, shared by every group row of that pool. <see cref="WritePayload"/> differences it on the first
    /// of those rows and the rest reuse the result.
    /// </summary>
    public sealed class PoolCounter
    {
        public PoolCounter(int poolId, string? poolName, DateTime? statisticsStartTime, long totalCpuUsageMs)
        {
            PoolId = poolId;
            PoolName = poolName;
            StatisticsStartTime = statisticsStartTime;
            TotalCpuUsageMs = totalCpuUsageMs;
        }

        public int PoolId { get; }

        public string? PoolName { get; }

        public DateTime? StatisticsStartTime { get; }

        public long TotalCpuUsageMs { get; }

        internal string Key => SeriesKey(PoolId, PoolName, StatisticsStartTime);

        internal bool Differenced { get; private set; }

        internal long Delta { get; private set; }

        internal int Interval { get; private set; }

        internal void Set(long delta, int interval)
        {
            Delta = delta;
            Interval = interval;
            Differenced = true;
        }
    }

    public sealed record Row(
        int GroupId,
        string? GroupName,
        int PoolId,
        DateTime? StatisticsStartTime,
        long TotalCpuUsageMs,
        long TotalRequestCount,
        long? TotalQueuedRequestCount,
        long? TotalCpuLimitViolationCount,
        int? ActiveRequestCount,
        int? QueuedRequestCount,
        int? BlockedTaskCount,
        string? Importance,
        int? GroupMaxRequests,
        int? RequestMaxCpuTimeSec,
        int? MaxDop,
        PoolCounter Pool,
        int? MinCpuPercent,
        int? MaxCpuPercent,
        int? CapCpuPercent,
        long? MaxMemoryKb,
        long? UsedMemoryKb,
        long? OutOfMemoryCount,
        bool? ResourceGovernorEnabled,
        int? ClassifierFunctionId,
        double? RequestMaxMemoryGrantPercent)
    {
        internal string Key => SeriesKey(GroupId, GroupName, StatisticsStartTime);
    }

    /// <summary>
    /// The series key: the id, the name and the counter epoch, so a reset or a re-created object under a reused id is a new series. The epoch
    /// is a datetime (1/300 s ticks) that the store keeps to the microsecond, so the key carries it to the millisecond: the restart seed in
    /// DarlingDeltaCalculator builds the same key from the stored row.
    /// </summary>
    public static string SeriesKey(int id, string? name, DateTime? statisticsStartTime)
        => id.ToString(CultureInfo.InvariantCulture) + ":" + (name ?? string.Empty) + ":"
           + (statisticsStartTime?.ToString("yyyy-MM-ddTHH:mm:ss.fff", CultureInfo.InvariantCulture) ?? "none");

    /// <summary>
    /// The workload group's per-request memory grant cap, as a double either way (#11042). SQL Server 2019 and later, and Managed Instance, carry
    /// <c>request_max_memory_grant_percent_numeric</c>, which holds a fractional cap such as 12.5 that the integer column rounds. An older server
    /// has only the integer column. Both are compile-time constants swapped into the text, never collected text.
    /// </summary>
    private const string GrantPercentToken = "{grant_percent}";

    private const string GrantPercentNumeric = "wg.request_max_memory_grant_percent_numeric";

    private const string GrantPercentInteger = "CONVERT(float, wg.request_max_memory_grant_percent)";

    /// <summary>The first release with <c>request_max_memory_grant_percent_numeric</c>: SQL Server 2019 (Microsoft Learn).</summary>
    internal const int NumericGrantPercentMajorVersion = 15;

    private const string QueryTextTemplate = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    group_id = wg.group_id,
    group_name = wg.name,
    pool_id = wg.pool_id,
    statistics_start_time = wg.statistics_start_time,
    total_cpu_usage_ms = wg.total_cpu_usage_ms,
    total_request_count = wg.total_request_count,
    total_queued_request_count = wg.total_queued_request_count,
    total_cpu_limit_violation_count = wg.total_cpu_limit_violation_count,
    active_request_count = wg.active_request_count,
    queued_request_count = wg.queued_request_count,
    blocked_task_count = wg.blocked_task_count,
    importance = CONVERT(nvarchar(60), wg.importance),
    group_max_requests = wg.group_max_requests,
    request_max_cpu_time_sec = wg.request_max_cpu_time_sec,
    max_dop = wg.max_dop,
    pool_name = rp.name,
    pool_statistics_start_time = rp.statistics_start_time,
    pool_total_cpu_usage_ms = rp.total_cpu_usage_ms,
    min_cpu_percent = rp.min_cpu_percent,
    max_cpu_percent = rp.max_cpu_percent,
    cap_cpu_percent = rp.cap_cpu_percent,
    max_memory_kb = rp.max_memory_kb,
    used_memory_kb = rp.used_memory_kb,
    out_of_memory_count = rp.out_of_memory_count,
    resource_governor_enabled = rgc.is_enabled,
    classifier_function_id = drgc.classifier_function_id,
    request_max_memory_grant_percent = {grant_percent}
FROM sys.dm_resource_governor_workload_groups AS wg
JOIN sys.dm_resource_governor_resource_pools AS rp
  ON rp.pool_id = wg.pool_id
CROSS JOIN sys.dm_resource_governor_configuration AS drgc
/* sys.resource_governor_configuration returns no row to a login without VIEW ANY DEFINITION, so a CROSS APPLY or a join here would drop every group row for that login, and the OUTER APPLY keeps them with is_enabled NULL. */
OUTER APPLY
(
    SELECT
        c.is_enabled
    FROM sys.resource_governor_configuration AS c
) AS rgc
ORDER BY
    wg.pool_id,
    wg.group_id
OPTION(RECOMPILE);";

    private static readonly string QueryTextNumericGrant = QueryTextTemplate.Replace(GrantPercentToken, GrantPercentNumeric, StringComparison.Ordinal);

    private static readonly string QueryTextIntegerGrant = QueryTextTemplate.Replace(GrantPercentToken, GrantPercentInteger, StringComparison.Ordinal);

    public override string Name => "resource_governor_stats";

    public override string TargetTable => "resource_governor_stats";

    public override string? WatermarkColumn => null;

    /// <summary>Darling stores and reads it. Lite has no twin (new collection is Darling-only).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>
    /// A plain table on every store: one row per workload group per run, a few hundred rows a day per server, so it stays off the
    /// hypertable grid and the grid's compression band and refresh watch lines do not move. The retention purge deletes it one day at a
    /// time through its <c>(server_id, collection_time)</c> index (<c>DarlingRetention.DeleteSqlFor</c>).
    /// </summary>
    public override bool StaysPlainTable => true;

    /// <summary>
    /// Azure SQL Database has no user-configured workload groups or pools (MS Learn), so the engine gap reads as not_collected there.
    /// Managed Instance, RDS for SQL Server and boxed SQL Server run it: every edition exposes the DMVs, and an edition without user groups
    /// returns only internal and default.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target is null || !target.IsAzureSqlDb;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    /// <summary>
    /// SQL Server 2019 and later and Managed Instance read the numeric cap. An unknown version (0) takes the integer column: naming a column the
    /// server lacks fails the whole batch, which is worse than a rounded cap (#11042). Azure SQL Database never reaches here (<see cref="AppliesTo"/>).
    /// </summary>
    public override CollectorQuery BuildQuery(CollectorContext context)
        => new(context.Target.MeetsMinimumVersion(NumericGrantPercentMajorVersion, unknownIsNewest: false) ? QueryTextNumericGrant : QueryTextIntegerGrant);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("group_id", CollectorColumnType.Integer),
        new CollectorColumn("group_name", CollectorColumnType.Varchar),
        new CollectorColumn("pool_id", CollectorColumnType.Integer),
        new CollectorColumn("statistics_start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("total_cpu_usage_ms", CollectorColumnType.BigInt),
        new CollectorColumn("total_request_count", CollectorColumnType.BigInt),
        new CollectorColumn("total_queued_request_count", CollectorColumnType.BigInt),
        new CollectorColumn("total_cpu_limit_violation_count", CollectorColumnType.BigInt),
        new CollectorColumn("active_request_count", CollectorColumnType.Integer),
        new CollectorColumn("queued_request_count", CollectorColumnType.Integer),
        new CollectorColumn("blocked_task_count", CollectorColumnType.Integer),
        new CollectorColumn("importance", CollectorColumnType.Varchar),
        new CollectorColumn("group_max_requests", CollectorColumnType.Integer),
        new CollectorColumn("request_max_cpu_time_sec", CollectorColumnType.Integer),
        new CollectorColumn("max_dop", CollectorColumnType.Integer),
        new CollectorColumn("pool_name", CollectorColumnType.Varchar),
        new CollectorColumn("pool_statistics_start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("pool_total_cpu_usage_ms", CollectorColumnType.BigInt),
        new CollectorColumn("min_cpu_percent", CollectorColumnType.Integer),
        new CollectorColumn("max_cpu_percent", CollectorColumnType.Integer),
        new CollectorColumn("cap_cpu_percent", CollectorColumnType.Integer),
        new CollectorColumn("max_memory_kb", CollectorColumnType.BigInt),
        new CollectorColumn("used_memory_kb", CollectorColumnType.BigInt),
        new CollectorColumn("out_of_memory_count", CollectorColumnType.BigInt),
        new CollectorColumn("resource_governor_enabled", CollectorColumnType.Boolean),
        new CollectorColumn("classifier_function_id", CollectorColumnType.Integer),
        new CollectorColumn("delta_cpu_usage_ms", CollectorColumnType.BigInt),
        new CollectorColumn("delta_request_count", CollectorColumnType.BigInt),
        new CollectorColumn("delta_pool_cpu_usage_ms", CollectorColumnType.BigInt),
        new CollectorColumn("sample_interval_seconds", CollectorColumnType.Integer),
        /* #11042: appended LAST, after the delta columns, so a store the V349 ALTER upgraded and a fresh store (generated from this list) share one
           physical column order. A setting, not a counter: stored as read, never differenced. */
        new CollectorColumn("request_max_memory_grant_percent", CollectorColumnType.Double),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        var pools = new Dictionary<string, PoolCounter>(StringComparer.Ordinal);

        while (await reader.ReadAsync(cancellationToken))
        {
            var poolId = reader.GetInt32(2);
            var poolName = NullableString(reader, 15);
            var poolEpoch = NullableDateTime(reader, 16);
            var poolKey = SeriesKey(poolId, poolName, poolEpoch);

            if (!pools.TryGetValue(poolKey, out var pool))
            {
                pool = new PoolCounter(poolId, poolName, poolEpoch, NullableInt64(reader, 17) ?? 0);
                pools[poolKey] = pool;
            }

            rows.Add(new Row(
                GroupId: reader.GetInt32(0),
                GroupName: NullableString(reader, 1),
                PoolId: poolId,
                StatisticsStartTime: NullableDateTime(reader, 3),
                TotalCpuUsageMs: NullableInt64(reader, 4) ?? 0,
                TotalRequestCount: NullableInt64(reader, 5) ?? 0,
                TotalQueuedRequestCount: NullableInt64(reader, 6),
                TotalCpuLimitViolationCount: NullableInt64(reader, 7),
                ActiveRequestCount: NullableInt32(reader, 8),
                QueuedRequestCount: NullableInt32(reader, 9),
                BlockedTaskCount: NullableInt32(reader, 10),
                Importance: NullableString(reader, 11),
                GroupMaxRequests: NullableInt32(reader, 12),
                RequestMaxCpuTimeSec: NullableInt32(reader, 13),
                MaxDop: NullableInt32(reader, 14),
                Pool: pool,
                MinCpuPercent: NullableInt32(reader, 18),
                MaxCpuPercent: NullableInt32(reader, 19),
                CapCpuPercent: NullableInt32(reader, 20),
                MaxMemoryKb: NullableInt64(reader, 21),
                UsedMemoryKb: NullableInt64(reader, 22),
                OutOfMemoryCount: NullableInt64(reader, 23),
                ResourceGovernorEnabled: reader.IsDBNull(24) ? null : Convert.ToBoolean(reader.GetValue(24), CultureInfo.InvariantCulture),
                ClassifierFunctionId: NullableInt32(reader, 25),
                RequestMaxMemoryGrantPercent: NullableDouble(reader, 26)));
        }

        /* The group families key on the group key and the pool family on the pool key, so each takes its own snapshot: a write that fails
           before the rows are stored hands both back (DeltaBaselineRollbackRows). */
        var wrapped = new DeltaBaselineRollbackRows<Row>(context, GroupFamilies);
        wrapped.CaptureKeys(rows.Select(r => r.Key));
        if (pools.Count > 0)
        {
            wrapped.CaptureSnapshot(context.Deltas.CaptureBaselines(context.ServerId, PoolFamilies, pools.Keys.ToList(), context.CollectionTime, true));
        }

        wrapped.AddRange(rows);
        return wrapped;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        var deltaCpu = context.Deltas.CalculateDeltaWithInterval(context.ServerId, "rg_group_cpu", row.Key, row.TotalCpuUsageMs, out var cpuInterval, collectionTime: context.CollectionTime, maxGapSeconds: CollectorDeltaCalculator.DefaultMaxGapSeconds);
        var deltaRequests = context.Deltas.CalculateDeltaWithInterval(context.ServerId, "rg_group_requests", row.Key, row.TotalRequestCount, out var requestsInterval, collectionTime: context.CollectionTime, maxGapSeconds: CollectorDeltaCalculator.DefaultMaxGapSeconds);

        var pool = row.Pool;
        if (!pool.Differenced)
        {
            var deltaPool = context.Deltas.CalculateDeltaWithInterval(context.ServerId, "rg_pool_cpu", pool.Key, pool.TotalCpuUsageMs, out var poolInterval, collectionTime: context.CollectionTime, maxGapSeconds: CollectorDeltaCalculator.DefaultMaxGapSeconds);
            pool.Set(deltaPool, poolInterval);
        }

        /* One interval per row, the minimum over its three series (the wait_stats rule): the stored pair then means every delta in the row is
           knowable, so a reader never divides a baseline's 0 by a sibling's real interval. */
        var sampleIntervalSeconds = Math.Min(cpuInterval, Math.Min(requestsInterval, pool.Interval));

        writer
            .Value(row.GroupId)
            .Value(row.GroupName)
            .Value(row.PoolId)
            .Value(row.StatisticsStartTime)
            .Value(row.TotalCpuUsageMs)
            .Value(row.TotalRequestCount)
            .Value(row.TotalQueuedRequestCount)
            .Value(row.TotalCpuLimitViolationCount)
            .Value(row.ActiveRequestCount)
            .Value(row.QueuedRequestCount)
            .Value(row.BlockedTaskCount)
            .Value(row.Importance)
            .Value(row.GroupMaxRequests)
            .Value(row.RequestMaxCpuTimeSec)
            .Value(row.MaxDop)
            .Value(pool.PoolName)
            .Value(pool.StatisticsStartTime)
            .Value(pool.TotalCpuUsageMs)
            .Value(row.MinCpuPercent)
            .Value(row.MaxCpuPercent)
            .Value(row.CapCpuPercent)
            .Value(row.MaxMemoryKb)
            .Value(row.UsedMemoryKb)
            .Value(row.OutOfMemoryCount)
            .Value(row.ResourceGovernorEnabled)
            .Value(row.ClassifierFunctionId)
            .Value(deltaCpu)
            .Value(deltaRequests)
            .Value(pool.Delta)
            .Value(sampleIntervalSeconds)
            .Value(row.RequestMaxMemoryGrantPercent);
    }

    private static string? NullableString(DbDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static DateTime? NullableDateTime(DbDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetDateTime(ordinal);

    private static long? NullableInt64(DbDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    private static double? NullableDouble(DbDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : Convert.ToDouble(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    private static int? NullableInt32(DbDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : Convert.ToInt32(reader.GetValue(ordinal), CultureInfo.InvariantCulture);
}
