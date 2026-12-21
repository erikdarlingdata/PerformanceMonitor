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
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The latest memory_stats row, mirroring Lite's <c>MemoryStatsRow</c>. The eight MB metrics are
/// <c>numeric(18,2)</c> in the store and CAST to double precision for the typed GetDouble reader.</summary>
public sealed record MemoryStatsRow(
    DateTime CollectionTime,
    double TotalPhysicalMemoryMb,
    double AvailablePhysicalMemoryMb,
    double TotalPageFileMb,
    double AvailablePageFileMb,
    string SystemMemoryState,
    string SqlMemoryModel,
    double TargetServerMemoryMb,
    double TotalServerMemoryMb,
    double BufferPoolMb,
    double PlanCacheMb);

/// <summary>One point of the memory-grant overlay line: total granted MB across all pools at a collection.
/// <para>#4349: <c>CollectionTime</c> is a <c>date_bin</c> bucket start, except when every bucket holds exactly one
/// collection, in which case each point is stamped at its raw collection time (see
/// <see cref="ViewerDataService.GetMemoryGrantTrendAsync"/>).</para>
/// </summary>
public sealed record MemoryGrantTrendPoint(
    DateTime CollectionTime,
    double TotalGrantedMb);

/// <summary>One point on a memory clerk's trend line (the clerk type is the dictionary key of the batched read).
/// <para>#4234: a gauge, <c>MemoryMb</c> is the AVERAGE footprint across the bucket. <c>CollectionTime</c> is a
/// <c>date_bin</c> bucket start, except when every bucket holds exactly one collection, in which case each point is
/// stamped at its raw collection time (see <see cref="ViewerDataService.GetMemoryClerkTrendsByTypesAsync"/>).</para>
/// </summary>
public sealed record MemoryClerkTrendPoint(
    DateTime CollectionTime,
    double MemoryMb);

/// <summary>One aggregated Memory Grants chart point (per bucket and resource pool). <see cref="TargetMemoryMb"/> is
/// the semaphore's current grant target and <see cref="MaxTargetMemoryMb"/> its hard maximum. MB SUMs CAST to double
/// precision and count SUMs to bigint (Postgres widens <c>SUM(integer)</c> to bigint and <c>SUM(bigint)</c> to
/// numeric, and the typed GetInt64 reader needs one type).
/// <para>#4349: <c>CollectionTime</c> is a <c>date_bin</c> bucket start, except when every bucket holds exactly one
/// collection, in which case each point is stamped at its raw collection time (see
/// <see cref="ViewerDataService.GetMemoryGrantChartDataAsync"/>).</para>
/// </summary>
public sealed record MemoryGrantChartPoint(
    DateTime CollectionTime,
    int PoolId,
    double AvailableMemoryMb,
    double GrantedMemoryMb,
    double UsedMemoryMb,
    int GranteeCount,
    int WaiterCount,
    long TimeoutErrorCountDelta,
    long ForcedGrantCountDelta,
    double TargetMemoryMb,
    double MaxTargetMemoryMb);

/// <summary>One RING_BUFFER_RESOURCE_MONITOR sample for the Memory Pressure Events chart, a mirror of
/// Lite's <c>MemoryPressureEventRow</c>: the sample time plus SQL Server (process) and OS (system)
/// pressure indicators. The chart hour-buckets these and counts indicator&gt;=2 as pressure.</summary>
public sealed record MemoryPressureEventRow(
    DateTime SampleTime,
    string MemoryNotification,
    int MemoryIndicatorsProcess,
    int MemoryIndicatorsSystem,
    int? MemoryNodeId = null);

/// <summary>
/// The Memory inner tab's reads, ported from Lite's <c>LocalDataService.Memory.cs</c> and
/// <c>LocalDataService.MemoryGrants.cs</c>. The Overview's memory trend is reused from
/// <c>ViewerDataService.OverviewLanes.cs</c>. Reads run against the <c>v_memory_*</c> passthrough views
/// (<c>v_memory_clerks</c> and <c>v_memory_pressure_events</c> come from migration V7). Window bounds bind naive-UTC.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>#4234: TTL memoization for <see cref="GetDistinctMemoryClerkTypesAsync"/> — see
    /// <see cref="ViewerNameListCache"/>'s remarks.</summary>
    private readonly ViewerNameListCache _distinctMemoryClerkTypesCache = new();

    /// <summary>
    /// The latest memory_stats row for the server (no window). The eight MB metrics are CAST to double precision
    /// for the typed reader. $1 server_id.
    /// </summary>
    public const string LatestMemoryStatsSql = """
        SELECT
            collection_time,
            CAST(total_physical_memory_mb AS double precision) AS total_physical_memory_mb,
            CAST(available_physical_memory_mb AS double precision) AS available_physical_memory_mb,
            CAST(total_page_file_mb AS double precision) AS total_page_file_mb,
            CAST(available_page_file_mb AS double precision) AS available_page_file_mb,
            system_memory_state,
            sql_memory_model,
            CAST(target_server_memory_mb AS double precision) AS target_server_memory_mb,
            CAST(total_server_memory_mb AS double precision) AS total_server_memory_mb,
            CAST(buffer_pool_mb AS double precision) AS buffer_pool_mb,
            CAST(plan_cache_mb AS double precision) AS plan_cache_mb
        FROM v_memory_stats
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The Overview's memory-grant overlay: total granted MB across all pools per collection (SUM CAST to double
    /// precision), AVERAGED per bucket since it is a gauge (#4349). $1 server_id, $2 window start, $3 window end
    /// (naive UTC), $4 bucket width minutes.
    /// <para>#3548/#4349: the <c>per_collection</c> CTE is <see cref="TrendBucketSql.MemoryGrantPerCollectionSql"/>,
    /// the same text the MCP tool's <c>DarlingTrendReader.MemoryGrantTrendSql</c> reads. Each SKU wraps it in its own
    /// <c>date_bin</c>, so neither buckets twice.</para>
    /// </summary>
    public const string MemoryGrantTrendSql = $$"""
        WITH per_collection AS (
            {{TrendBucketSql.MemoryGrantPerCollectionSql}}
        )
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            AVG(total_granted_mb) AS total_granted_mb,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM per_collection
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// Every clerk_type collected for the server over the window, ranked by total memory descending. $1 server_id,
    /// $2 window start, $3 window end (naive UTC).
    /// <para>#4234: memoized through <see cref="_distinctMemoryClerkTypesCache"/> (keyed on server and window length for
    /// <see cref="ViewerNameListCache.Ttl"/>), so the full-window DISTINCT does not run on every auto-refresh.</para>
    /// </summary>
    public const string DistinctMemoryClerkTypesSql = """
        SELECT
            clerk_type
        FROM v_memory_clerks
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        GROUP BY clerk_type
        ORDER BY SUM(memory_mb) DESC
        """;

    /// <summary>
    /// The trend for all selected clerk types in one query (#4234), grouped by clerk type and <c>date_bin</c> bucket.
    /// The <c>clerk_type IN (...)</c> list is built from <c>$4</c> onward and the bucket width is the trailing
    /// parameter, like <c>WaitTrendsSql</c>. memory_mb is <c>numeric(18,2)</c> in the store, CAST to double precision.
    /// <paramref name="typeCount"/> = 0 is prevented by the guard in <see cref="GetMemoryClerkTrendsByTypesAsync"/>.
    /// <para>A gauge: <c>memory_mb</c> is the AVERAGE across the bucket. <c>first_collection_time</c> and
    /// <c>collection_count</c> ride along so the caller can tell a true singleton bucket from a merged one.</para>
    /// </summary>
    public static string MemoryClerkTrendsSql(int typeCount) => ServerTrendSql.MemoryClerks(typeCount);

    /// <summary>The Memory Grants chart data (Lite's <c>GetMemoryGrantChartDataAsync</c> ported to Postgres, then bucketed, #4349):
    /// the one text lives in <see cref="TrendBucketSql.MemoryGrantChartDataSql"/> so get_memory_grants' <c>chart: true</c> (#6299)
    /// reads exactly what the two charts draw. $1 server_id, $2 window start, $3 window end (naive UTC), $4 bucket width minutes.</summary>
    public const string MemoryGrantChartDataSql = TrendBucketSql.MemoryGrantChartDataSql;

    /// <summary>
    /// The RING_BUFFER_RESOURCE_MONITOR samples over the window, windowed on <c>sample_time</c> (the payload's own
    /// clock, which the memory_pressure_events index keys on). $1 server_id, $2 window start, $3 window end (naive UTC).
    /// $4 is the <see cref="EventWindowFloor"/> for $2: <c>v_memory_pressure_events</c> is a hypertable partitioned on
    /// <c>collection_time</c>, so the floor lets the planner skip older chunks (#4229) without dropping a row (a sample
    /// is collected at or after its own <c>sample_time</c>).
    /// </summary>
    public const string MemoryPressureEventsSql = """
        SELECT
            sample_time,
            memory_notification,
            memory_indicators_process,
            memory_indicators_system,
            memory_node_id
        FROM v_memory_pressure_events
        WHERE server_id = $1
        AND   sample_time > $2
        AND   sample_time <= $3
        AND   collection_time >= $4
        ORDER BY sample_time
        """;

    /// <summary>The most recent memory_stats snapshot for the Overview summary strip, or null when the
    /// server has no memory_stats rows yet.</summary>
    public async Task<MemoryStatsRow?> GetLatestMemoryStatsAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(LatestMemoryStatsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new MemoryStatsRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
            reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
            reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
            reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
            reader.IsDBNull(5) ? "" : reader.GetString(5),
            reader.IsDBNull(6) ? "" : reader.GetString(6),
            reader.IsDBNull(7) ? 0 : reader.GetDouble(7),
            reader.IsDBNull(8) ? 0 : reader.GetDouble(8),
            reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
            reader.IsDBNull(10) ? 0 : reader.GetDouble(10));
    }

    /// <summary>Total granted MB across all pools per collection over the window — the Overview memory
    /// chart's grant overlay line. Bucketed to <see cref="TrendBudget.Chart"/>'s point budget (#4349); a
    /// bucket holding exactly one physical collection is stamped at that collection's own raw time rather
    /// than the bucket grid when EVERY bucket this call returned is such a singleton (ruling item 3).</summary>
    public async Task<List<MemoryGrantTrendPoint>> GetMemoryGrantTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(MemoryGrantTrendSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(DateTime BucketStart, DateTime FirstCollectionTime, double TotalGrantedMb)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(3) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.GetDateTime(2),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1)));
        }

        var items = new List<MemoryGrantTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            items.Add(new MemoryGrantTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.TotalGrantedMb));
        }

        return items;
    }

    /// <summary>The distinct clerk types collected in the window, ranked by total memory descending.
    /// <para><paramref name="nowUtc"/> is the cache's clock seam: null uses the wall clock, a test passes a time to
    /// pass the TTL without sleeping.</para>
    /// </summary>
    public async Task<List<string>> GetDistinctMemoryClerkTypesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, DateTime? nowUtc = null, CancellationToken cancellationToken = default)
    {
        var effectiveNow = nowUtc ?? DateTime.UtcNow;
        var windowLength = endUtc - startUtc;
        if (_distinctMemoryClerkTypesCache.TryGet(serverId, windowLength, endUtc, effectiveNow, out var cached))
        {
            return cached;
        }

        var items = new List<string>();

        await using var command = _dataSource.CreateCommand(DistinctMemoryClerkTypesSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        _distinctMemoryClerkTypesCache.Set(serverId, windowLength, endUtc, items, effectiveNow);
        return items;
    }

    /// <summary>The memory trend for every selected clerk type in one query, grouped by clerk type.
    /// Empty selection returns an empty map without touching the store.
    /// <para>#4234: buckets per series like <c>GetWaitStatsTrendsByTypesAsync</c> (see its remarks for width and
    /// singleton-stamping), with an averaged gauge as the metric.</para>
    /// </summary>
    public async Task<Dictionary<string, List<MemoryClerkTrendPoint>>> GetMemoryClerkTrendsByTypesAsync(
        int serverId, List<string> clerkTypes, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<string, List<MemoryClerkTrendPoint>>();
        if (clerkTypes.Count == 0)
        {
            return result;
        }

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(MemoryClerkTrendsSql(clerkTypes.Count));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        foreach (var clerkType in clerkTypes)
        {
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = clerkType });
        }
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(string ClerkType, DateTime BucketStart, DateTime FirstCollectionTime, double MemoryMb)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(3),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2)));
        }

        foreach (var row in rows)
        {
            if (!result.TryGetValue(row.ClerkType, out var list))
            {
                list = new List<MemoryClerkTrendPoint>();
                result[row.ClerkType] = list;
            }

            list.Add(new MemoryClerkTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.MemoryMb));
        }

        return result;
    }

    /// <summary>The per-pool grant sizing and activity chart data over the window, bucketed per pool (#4349). Points are
    /// stamped at their raw collection time when every bucket the call returned (across all pools) holds one collection.</summary>
    public async Task<List<MemoryGrantChartPoint>> GetMemoryGrantChartDataAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(MemoryGrantChartDataSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(int PoolId, DateTime BucketStart, DateTime FirstCollectionTime, double Available, double Granted, double Used, int Grantee, int Waiter, long TimeoutDelta, long ForcedDelta, double Target, double MaxTarget)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(12) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                reader.GetDateTime(1),
                reader.GetDateTime(11),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : (int)reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : (int)reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
                reader.IsDBNull(10) ? 0 : reader.GetDouble(10)));
        }

        var items = new List<MemoryGrantChartPoint>(rows.Count);
        foreach (var row in rows)
        {
            items.Add(new MemoryGrantChartPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.PoolId,
                row.Available,
                row.Granted,
                row.Used,
                row.Grantee,
                row.Waiter,
                row.TimeoutDelta,
                row.ForcedDelta,
                row.Target,
                row.MaxTarget));
        }

        return items;
    }

    /// <summary>
    /// Where memory pressure events coverage starts for the window (#4966), through <see cref="DataWindowFloor.Source.ForMemoryPressureEvents"/>
    /// (probed on <c>sample_time</c> like the read below). The table is sparse, so its edge is the purge cutoff and never its
    /// oldest row. The caller hands the same start to this probe and to <see cref="GetMemoryPressureEventsAsync"/>. Null for a
    /// window of 90 minutes or less, which makes no probe call.
    /// </summary>
    public Task<DateTime?> GetMemoryPressureEventsDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForMemoryPressureEvents(), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>The RING_BUFFER_RESOURCE_MONITOR pressure samples over the window (the Memory Pressure
    /// Events sub-tab's chart), windowed on <c>sample_time</c>.</summary>
    public async Task<List<MemoryPressureEventRow>> GetMemoryPressureEventsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<MemoryPressureEventRow>();

        await using var command = _dataSource.CreateCommand(MemoryPressureEventsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new MemoryPressureEventRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetInt32(4)));
        }

        return items;
    }
}
