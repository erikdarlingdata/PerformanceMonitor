/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>The characters of a statement the long-running-query alert prints (#5320: judged whole, then cut to this).</summary>
    internal const int AlertStatementPreviewLength = 300;

    /// <summary>#4234: TTL memoization for <see cref="GetDistinctWaitTypesForPickerAsync"/> — see <see cref="LiteNameListCache"/>.</summary>
    private readonly LiteNameListCache _distinctWaitTypesCache = new();

    /* #1240: the wait-stats tab shares the collector's ignored-wait list and excludes those types at
       DISPLAY time, so benign waits already in the DuckDB (collected before the filter was active) don't
       surface in the tab/picker — copying the JSON only stops new collection, not existing rows. */
    private readonly Lazy<HashSet<string>> _ignoredWaitTypes = new(IgnoredWaitTypes.Load);

    /// <summary>The Wait Stats grid's row cap — the default <paramref name="limit"/> of
    /// <see cref="GetWaitStatsAsync"/>, so every grid caller reads exactly what it always read.</summary>
    public const int WaitStatsGridCap = 50;

    /// <summary>
    /// Aggregated wait stats for a server over a time period, sorted by delta wait time, capped at
    /// <paramref name="limit"/> wait types. The MCP tool passes <c>limit + 1</c> and reads the extra row as truncation (#3541).
    /// </summary>
    public async Task<List<WaitStatsRow>> GetWaitStatsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, int limit = WaitStatsGridCap)
    {
        using var _q = TimeQuery("GetWaitStatsAsync", "v_wait_stats top by delta");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* Keyed on rtrim(wait_type): a name stored with the DMV's trailing space before the collectors trimmed
           it is the same wait, so its rows sum into the clean name's one row (see BuildExclusionClause). */
        var exclude = IgnoredWaitTypes.BuildExclusionClause(_ignoredWaitTypes.Value);
        command.CommandText = $@"
SELECT
    rtrim(wait_type) AS wait_type,
    SUM(delta_waiting_tasks) AS total_waiting_tasks,
    SUM(delta_wait_time_ms) AS total_wait_time_ms,
    SUM(delta_signal_wait_time_ms) AS total_signal_wait_time_ms,
    COUNT(*) AS sample_count
FROM v_wait_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
{exclude}
GROUP BY rtrim(wait_type)
ORDER BY SUM(delta_wait_time_ms) DESC
LIMIT $4";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = limit });

        var items = new List<WaitStatsRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new WaitStatsRow
            {
                WaitType = reader.GetString(0),
                TotalWaitingTasks = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                TotalWaitTimeMs = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                TotalSignalWaitTimeMs = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                SampleCount = reader.IsDBNull(4) ? 0 : reader.GetInt64(4)
            });
        }

        return items;
    }

    /// <summary>
    /// Whether this server has EVER recorded a wait sample, ignoring any window, so an empty get_wait_types can tell a quiet
    /// window from a server nothing is stored for. Reads <c>v_wait_stats</c> and skips the ignored-wait-type exclusion on purpose.
    /// Darling's twin is <c>DarlingDataReader.HasAnyWaitStatAsync</c>.
    /// </summary>
    public async Task<bool> HasAnyWaitStatAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT 1
FROM v_wait_stats
WHERE server_id = $1
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// The distinct wait types collected for a server. Uncached so an MCP answer is never stale by
    /// <see cref="LiteNameListCache.Ttl"/>. The picker uses <see cref="GetDistinctWaitTypesForPickerAsync"/>.
    /// </summary>
    public async Task<List<string>> GetDistinctWaitTypesAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* One clean name per wait, whichever spelling its rows were stored under (see GetWaitStatsAsync). */
        var exclude = IgnoredWaitTypes.BuildExclusionClause(_ignoredWaitTypes.Value);
        command.CommandText = $@"
SELECT
    rtrim(wait_type) AS wait_type,
    SUM(delta_wait_time_ms) AS total_delta
FROM v_wait_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
{exclude}
GROUP BY rtrim(wait_type)
ORDER BY SUM(delta_wait_time_ms) DESC";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<string>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(reader.GetString(0));
        }

        return items;
    }

    /// <summary>
    /// Picker-only entry point for <see cref="GetDistinctWaitTypesAsync"/>, memoized per (server, window length) for
    /// <see cref="LiteNameListCache.Ttl"/> (#4234). <paramref name="nowUtc"/> is the cache's clock seam for tests.
    /// </summary>
    public async Task<List<string>> GetDistinctWaitTypesForPickerAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, DateTime? nowUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        var effectiveNow = nowUtc ?? DateTime.UtcNow;
        var windowLength = endTime - startTime;
        if (_distinctWaitTypesCache.TryGet(serverId, windowLength, endTime, effectiveNow, out var cached))
        {
            return cached;
        }

        var items = await GetDistinctWaitTypesAsync(serverId, hoursBack, fromDate, toDate, asOfUtc);

        _distinctWaitTypesCache.Set(serverId, windowLength, endTime, items, effectiveNow);
        return items;
    }

    /// <summary>
    /// Gets wait stats trend data for charting.
    /// </summary>
    public async Task<List<WaitStatsTrendPoint>> GetWaitStatsTrendAsync(int serverId, string waitType, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = @"
WITH raw AS
(
    SELECT
        collection_time,
        delta_wait_time_ms,
        delta_signal_wait_time_ms,
        delta_waiting_tasks,
        /* #3540: the STORED interval where the row has one. 0 is the calculator's no-delta-knowable
           marker (first sighting, counter reset, a gap past the policy) and becomes NULL through NULLIF,
           so the rates below are NULL and the reader drops the row — a missing sample, never the confident
           0.00 ms/sec a restart used to render. NULL (a pre-v60 row that never recorded one) falls back to
           the LAG over collection_time this read always used, so history renders exactly as it did. */
        CASE WHEN sample_interval_seconds IS NULL
             THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))
             ELSE NULLIF(sample_interval_seconds, 0)
        END AS interval_seconds
    FROM v_wait_stats
    WHERE server_id = $1
    AND   rtrim(wait_type) = rtrim($2)
    /* A pre-v60 row takes its interval from the row before it, so the row stamped on $3 is read as that predecessor only:
       the read below drops it, and every row it returns was collected in ($3, $4]. */
    AND   collection_time >= $3
    AND   collection_time <= $4
)
SELECT
    collection_time,
    CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS wait_time_ms_per_second,
    CASE WHEN interval_seconds > 0 THEN CAST(delta_signal_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS signal_wait_time_ms_per_second,
    CASE WHEN interval_seconds > 0 AND delta_waiting_tasks > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) / delta_waiting_tasks WHEN interval_seconds > 0 THEN 0 END AS avg_ms_per_wait
FROM raw
WHERE collection_time > $3
ORDER BY collection_time";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = waitType });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<WaitStatsTrendPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* A NULL rate is an unknowable interval (#3540): the row is dropped, not read as 0. */
            if (reader.IsDBNull(1))
            {
                continue;
            }

            items.Add(new WaitStatsTrendPoint
            {
                CollectionTime = reader.GetDateTime(0),
                WaitTimeMsPerSecond = reader.GetDouble(1),
                SignalWaitTimeMsPerSecond = reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                AvgMsPerWait = reader.IsDBNull(3) ? 0 : reader.GetDouble(3)
            });
        }

        return items;
    }

    /// <summary>
    /// The bucketed batched-trend statement text (#4234), split out of <see cref="GetWaitStatsTrendsByTypesAsync"/>
    /// so its shape is checkable without a live DuckDB. The bucket width is the trailing parameter, after the dynamic
    /// <c>wait_type IN (...)</c> list, so that list's <c>$4..</c> numbering does not shift. Darling's twin is <c>ViewerDataService.WaitTrendsSql</c>.
    /// </summary>
    internal static string WaitTrendsSql(int waitTypeCount)
    {
        var typeParams = string.Join(", ", Enumerable.Range(0, waitTypeCount).Select(i => "$" + (i + 4)));
        var widthParam = "$" + (waitTypeCount + 4);
        return $@"
WITH raw AS
(
    /* Keyed on rtrim(wait_type), so a name's rows stored with the DMV's trailing space are the same series
       (see IgnoredWaitTypes.BuildExclusionClause). */
    SELECT
        rtrim(wait_type) AS wait_type,
        collection_time,
        delta_wait_time_ms,
        delta_signal_wait_time_ms,
        delta_waiting_tasks,
        /* #3540: stored interval first, LAG only for pre-v60 rows — see GetWaitStatsTrendAsync. */
        CASE WHEN sample_interval_seconds IS NULL
             THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (PARTITION BY rtrim(wait_type) ORDER BY collection_time))))
             ELSE NULLIF(sample_interval_seconds, 0)
        END AS interval_seconds
    FROM v_wait_stats
    WHERE server_id = $1
    /* A pre-v60 row takes its interval from the row before it, so the row stamped on $2 is read as that predecessor only:
       the read below drops it, and every row it returns was collected in ($2, $3]. */
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   rtrim(wait_type) IN ({typeParams})
),
rated AS
(
    SELECT
        wait_type,
        collection_time,
        CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) END AS rated_wait_ms,
        CASE WHEN interval_seconds > 0 THEN CAST(delta_signal_wait_time_ms AS DOUBLE PRECISION) END AS rated_signal_ms,
        CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds,
        CASE WHEN interval_seconds > 0 THEN delta_waiting_tasks END AS rated_tasks
    FROM raw
    WHERE collection_time > $2
)
SELECT
    wait_type,
    GREATEST(time_bucket(to_minutes(CAST({widthParam} AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    SUM(rated_wait_ms) / SUM(rated_seconds) AS wait_time_ms_per_second,
    SUM(rated_signal_ms) / SUM(rated_seconds) AS signal_wait_time_ms_per_second,
    CASE WHEN SUM(rated_tasks) > 0 THEN SUM(rated_wait_ms) / SUM(rated_tasks) ELSE 0 END AS avg_ms_per_wait,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count
FROM rated
GROUP BY wait_type, 2
HAVING COUNT(rated_seconds) > 0
ORDER BY wait_type, 2";
    }

    /// <summary>
    /// <see cref="GetWaitStatsTrendAsync"/> for several wait types in one query, with the chart point budget applied per series
    /// (#4234). When every bucket holds one collection, points are stamped at <c>first_collection_time</c>. Darling's twin is
    /// <c>ViewerDataService.WaitTrendsSql</c> (PR #4304).
    /// </summary>
    public async Task<Dictionary<string, List<WaitStatsTrendPoint>>> GetWaitStatsTrendsByTypesAsync(int serverId, List<string> waitTypes, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        using var _q = TimeQuery("GetWaitStatsTrendsByTypesAsync", "v_wait_stats trends batched by type, bucketed");
        var result = new Dictionary<string, List<WaitStatsTrendPoint>>();
        if (waitTypes.Count == 0) return result;

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        command.CommandText = WaitTrendsSql(waitTypes.Count);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var wt in waitTypes)
            command.Parameters.Add(new DuckDBParameter { Value = wt });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(string WaitType, DateTime BucketStart, DateTime FirstCollectionTime, double Rate, double Signal, double Avg)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* A NULL rate is a bucket with no rated collection; HAVING already excludes it. */
            if (reader.IsDBNull(2))
            {
                continue;
            }

            if (reader.GetInt64(6) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(5),
                /* ToDouble, not GetDouble: a SUM over an INTEGER-typed column (e.g. rated_tasks, inside the
                   avg_ms_per_wait division) can come back as a boxed BigInteger DuckDB HUGEINT, which GetDouble
                   does not accept — see GetWaitBucketsAsync's own FILTER-summed columns for the same guard. */
                ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4))));
        }

        foreach (var row in rows)
        {
            if (!result.TryGetValue(row.WaitType, out var list))
            {
                list = new List<WaitStatsTrendPoint>();
                result[row.WaitType] = list;
            }

            list.Add(new WaitStatsTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                WaitTimeMsPerSecond = row.Rate,
                SignalWaitTimeMsPerSecond = row.Signal,
                AvgMsPerWait = row.Avg
            });
        }

        return result;
    }

    /// <summary>
    /// Gets total wait time trend across all wait types as a single aggregated time-series.
    /// Used by the correlated timeline lanes for a single-line wait stats overview.
    /// </summary>
    public async Task<List<WaitStatsTrendPoint>> GetTotalWaitTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        using var _q = TimeQuery("GetTotalWaitTrendAsync", "wait_stats total trend, bucketed");
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* #4234: bucketed to TrendBudget.Chart's point budget — this is the Overview lane's single aggregated
           wait line. seriesCount is always 1. */
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var exclude = IgnoredWaitTypes.BuildExclusionClause(_ignoredWaitTypes.Value);
        command.CommandText = TotalWaitTrendSql(exclude);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(DateTime BucketStart, double Rate, DateTime FirstCollectionTime, long CollectionCount)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            /* A NULL rate is a bucket with no rated collection; HAVING already excludes it, so this can only
               fire if that guard is ever loosened — kept as the same defensive drop the per-collection read
               always applied (#3540). */
            if (reader.IsDBNull(1))
            {
                continue;
            }

            var collectionCount = reader.GetInt64(3);
            if (collectionCount != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                ToDouble(reader.GetValue(1)),
                reader.GetDateTime(2),
                collectionCount));
        }

        /* Every bucket held exactly one rated collection: stamp at that collection's own clock, byte-identical
           to the pre-#4234 per-collection read (see GetCpuUtilizationAsync for the same rule). */
        var items = new List<WaitStatsTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            items.Add(new WaitStatsTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                WaitTimeMsPerSecond = row.Rate
            });
        }

        return items;
    }

    /// <summary>
    /// The bucketed total-wait trend SQL (#4234), split out to be checkable without DuckDB. <paramref name="exclude"/> is inlined as
    /// safe-identifier literals. A collection whose intervals are all 0 (a restart) has no rate (#3540), and a bucket with no rated
    /// collection is dropped.
    /// </summary>
    internal static string TotalWaitTrendSql(string exclude) => $@"
WITH per_collection AS
(
    SELECT
        collection_time,
        /* #8078: sample_interval_seconds is a per-row figure, the seconds since that wait type's own previous
           sighting. A type that returns after missing some passes stores several cadences while its siblings
           store one, and its delta is the whole of that type's wait since it was last seen. The collection
           credits every rated row's delta whole, over the collection's cadence, the shortest interval any of
           its rows measured, so no wait is lost and the bucket's total equals the sum of the per-type trends
           over the same rows; the returning type's wait lands on the collection that stored it. A row whose
           interval is 0 (a first sighting or a counter reset: no delta knowable) adds nothing, and a collection
           whose EVERY row is 0 (a restart) has no cadence, so the point is dropped rather than rendered as 0.00.
           A pre-v60 collection stored no interval on any row: its summed delta is rated over the LAG this read
           always used for those rows. */
        SUM(delta_wait_time_ms) FILTER (WHERE sample_interval_seconds > 0) AS rated_total_ms,
        MIN(sample_interval_seconds) FILTER (WHERE sample_interval_seconds > 0) AS cadence_seconds,
        MAX(sample_interval_seconds) IS NULL AS unstored,
        SUM(delta_wait_time_ms) AS total_delta_ms,
        extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS lag_seconds
    FROM v_wait_stats
    WHERE server_id = $1
    /* A pre-v60 row takes its interval from the row before it, so the row stamped on $2 is read as that predecessor only:
       the read below drops it, and every row it returns was collected in ($2, $3]. */
    AND   collection_time >= $2
    AND   collection_time <= $3
    {exclude}
    GROUP BY collection_time
),
rated AS
(
    SELECT
        collection_time,
        CASE WHEN unstored THEN CASE WHEN lag_seconds > 0 THEN CAST(total_delta_ms AS DOUBLE PRECISION) END
             ELSE CAST(rated_total_ms AS DOUBLE PRECISION) END AS rated_ms,
        CASE WHEN unstored THEN CASE WHEN lag_seconds > 0 THEN lag_seconds END
             ELSE cadence_seconds END AS rated_seconds
    FROM per_collection
    WHERE collection_time > $2
)
SELECT
    GREATEST(time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    SUM(rated_ms) / SUM(rated_seconds) AS wait_time_ms_per_second,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count
FROM rated
GROUP BY 1
HAVING COUNT(rated_seconds) > 0
ORDER BY 1";

    /// <summary>
    /// Accumulated poison wait per wait type over the alert's window (#3539), the DuckDB twin of
    /// <c>DarlingAlertReadAdapter.PoisonWaitsSql</c>, for <see cref="LiteAlertReadAdapter.GetPoisonWaitAccumulationAsync"/>.
    /// The Darling text holds the rationale. DuckDB's <c>SUM(BIGINT)</c> is a HUGEINT, so both sums are CAST back to BIGINT for
    /// <c>GetInt64</c>. <c>$2</c> is a naive-UTC <see cref="DateTime"/> computed from the caller's window.
    /// </summary>
    /* #7256: this alert-tick read has a window of minutes; it reads the hot table alone when the Parquet archive of
       wait_stats holds nothing that new, instead of opening every archive file. */
    public async Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(int serverId, int windowMinutes)
    {
        using var _q = TimeQuery("GetPoisonWaitAccumulationAsync", "v_wait_stats poison wait accumulation");
        var windowStart = DateTime.UtcNow.AddMinutes(-windowMinutes);
        return await ReadWindowSkippingEmptyArchiveAsync("wait_stats", "collection_time", windowStart,
            view => ReadPoisonWaitAccumulationAsync(PoisonWaitAccumulationSql.Replace("v_wait_stats", view, StringComparison.Ordinal), serverId, windowStart),
            CancellationToken.None);
    }

    private async Task<List<PoisonWaitAccumulation>> ReadPoisonWaitAccumulationAsync(string sql, int serverId, DateTime windowStart)
    {
        using var connection = await OpenConnectionAsync(timer: null, CancellationToken.None, holderMember: nameof(GetPoisonWaitAccumulationAsync));
        using var command = connection.CreateCommand();

        command.CommandText = sql;

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = windowStart });

        var items = new List<PoisonWaitAccumulation>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new PoisonWaitAccumulation(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? DateTime.MinValue : reader.GetDateTime(4)));
        }

        return items;
    }

    /// <summary>The SQL text of <see cref="GetPoisonWaitAccumulationAsync"/>, exposed for the parity pins.</summary>
    public const string PoisonWaitAccumulationSql = @"
SELECT
    wait_type,
    CAST(SUM(delta_wait_time_ms) AS BIGINT) AS accumulated_wait_ms,
    CAST(SUM(delta_waiting_tasks) AS BIGINT) AS accumulated_waits,
    CAST(COUNT(*) AS BIGINT) AS observed_intervals,
    MAX(collection_time) FILTER (WHERE delta_wait_time_ms > 0 OR delta_waiting_tasks > 0) AS newest_collection_time
FROM v_wait_stats
WHERE server_id = $1
AND wait_type IN ('THREADPOOL', 'RESOURCE_SEMAPHORE', 'RESOURCE_SEMAPHORE_QUERY_COMPILE')
AND collection_time >= $2
GROUP BY wait_type
ORDER BY accumulated_wait_ms DESC";

    /// <summary>
    /// Gets query snapshots filtered by wait type, for the wait drill-down feature.
    /// Returns sessions that were experiencing the specified wait type during the time range.
    /// </summary>
    public async Task<List<QuerySnapshotRow>> GetQuerySnapshotsByWaitTypeAsync(
        int serverId, string waitType, int hoursBack = 24,
        DateTime? fromDate = null, DateTime? toDate = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* #7256: a window that starts after the newest archived row of query_snapshots reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<QuerySnapshotRow>> ReadAsync(string relation)
        {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var matches = $@"q.server_id = $1
AND   q.collection_time > $2
AND   q.collection_time <= $3
AND   rtrim(q.wait_type) = rtrim($4)
AND   {SnapshotWaitForClause("q")}
{MonitorSnapshotClause("q.program_name", false)}";
        var headsJoin = SnapshotHeadsJoin("heads", "q");

        command.CommandText = $@"
WITH heads AS MATERIALIZED ({SnapshotHeadsSql}),
blocked_counts AS (
    SELECT collection_time, blocking_session_id AS blocker_session_id, /*SCOPE:*/ AS blocker_scope, COUNT(DISTINCT session_id) AS blocked_session_count
    FROM v_query_snapshots
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   blocking_session_id > 0
    {MonitorSnapshotClause("program_name", false)}
    GROUP BY collection_time, blocking_session_id, blocker_scope
)
SELECT
    q.session_id,
    q.database_name,
    q.elapsed_time_formatted,
    q.query_text,
    q.status,
    q.blocking_session_id,
    q.wait_type,
    q.wait_time_ms,
    q.wait_resource,
    q.cpu_time_ms,
    q.total_elapsed_time_ms,
    q.reads,
    q.writes,
    q.logical_reads,
    q.granted_query_memory_gb,
    q.transaction_isolation_level,
    q.dop,
    q.parallel_worker_count,
    q.query_plan IS NOT NULL AS has_query_plan,
    q.live_query_plan IS NOT NULL AS has_live_query_plan,
    q.collection_time,
    q.login_name,
    q.host_name,
    q.program_name,
    q.open_transaction_count,
    q.percent_complete,
    q.query_hash,
    COALESCE(bc.blocked_session_count, 0) AS blocked_session_count,
    q.requested_memory_mb,
    q.used_memory_mb,
    q.max_used_memory_mb,
    q.tempdb_current_mb,
    q.tempdb_allocations_mb,
    q.tran_log_used_mb,
    q.tran_start_time,
    q.request_id,
    (SELECT COUNT(*) FROM v_query_snapshots AS q {headsJoin} WHERE {matches}) AS matched_row_count
FROM v_query_snapshots q
{headsJoin}
LEFT JOIN blocked_counts bc
  ON  bc.collection_time = q.collection_time
  AND bc.blocker_session_id = q.session_id
  AND bc.blocker_scope = /*SCOPE:q.*/
WHERE {matches}
ORDER BY q.wait_time_ms DESC NULLS LAST, q.collection_time DESC, q.session_id, q.request_id
LIMIT 500";
        command.CommandText = ApplySessionScope(command.CommandText, perDatabase).Replace("v_query_snapshots", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = waitType });

        var items = new List<QuerySnapshotRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QuerySnapshotRow
            {
                SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ElapsedTimeFormatted = reader.IsDBNull(2) ? "" : PerformanceMonitor.Common.ElapsedTimeText.WithoutZeroDays(reader.GetString(2)),
                QueryText = reader.IsDBNull(3) ? "" : reader.GetString(3),
                Status = reader.IsDBNull(4) ? "" : reader.GetString(4),
                BlockingSessionId = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                WaitType = reader.IsDBNull(6) ? "" : reader.GetString(6),
                WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                WaitResource = reader.IsDBNull(8) ? "" : reader.GetString(8),
                CpuTimeMs = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                TotalElapsedTimeMs = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                Reads = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                Writes = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                LogicalReads = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                GrantedQueryMemoryGb = reader.IsDBNull(14) ? 0 : ToDouble(reader.GetValue(14)),
                TransactionIsolationLevel = reader.IsDBNull(15) ? "" : reader.GetString(15),
                Dop = reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
                ParallelWorkerCount = reader.IsDBNull(17) ? 0 : reader.GetInt32(17),
                HasQueryPlan = reader.IsDBNull(18) ? false : reader.GetBoolean(18),
                HasLiveQueryPlan = reader.IsDBNull(19) ? false : reader.GetBoolean(19),
                CollectionTime = reader.IsDBNull(20) ? DateTime.MinValue : reader.GetDateTime(20),
                LoginName = reader.IsDBNull(21) ? "" : reader.GetString(21),
                HostName = reader.IsDBNull(22) ? "" : reader.GetString(22),
                ProgramName = reader.IsDBNull(23) ? "" : reader.GetString(23),
                OpenTransactionCount = reader.IsDBNull(24) ? 0 : reader.GetInt32(24),
                PercentComplete = reader.IsDBNull(25) ? 0m : Convert.ToDecimal(reader.GetValue(25)),
                QueryHash = reader.IsDBNull(26) ? "" : reader.GetString(26),
                BlockedSessionCount = reader.IsDBNull(27) ? 0 : Convert.ToInt32(reader.GetValue(27)),
                RequestedMemoryMb = reader.IsDBNull(28) ? 0 : ToDouble(reader.GetValue(28)),
                UsedMemoryMb = reader.IsDBNull(29) ? 0 : ToDouble(reader.GetValue(29)),
                MaxUsedMemoryMb = reader.IsDBNull(30) ? 0 : ToDouble(reader.GetValue(30)),
                TempdbCurrentMb = reader.IsDBNull(31) ? 0 : ToDouble(reader.GetValue(31)),
                TempdbAllocationsMb = reader.IsDBNull(32) ? 0 : ToDouble(reader.GetValue(32)),
                TranLogUsedMb = reader.IsDBNull(33) ? 0 : ToDouble(reader.GetValue(33)),
                TranStartTime = reader.IsDBNull(34) ? (DateTime?)null : reader.GetDateTime(34),
                RequestId = reader.IsDBNull(35) ? 0 : reader.GetInt32(35),
                MatchedRowCount = reader.GetInt64(36)
            });
        }

        return items;
        }
    }

    /// <summary>
    /// Query snapshots of a time range whatever they wait on, for the drill-down of a wait too brief to be caught. At most 2,000 rows: the highest
    /// by <paramref name="sortProperty"/> (#13459), or the newest when it is null. The monitor's own sessions are left out unless asked for (#7573).
    /// </summary>
    public async Task<List<QuerySnapshotRow>> GetAllQuerySnapshotsInRangeAsync(
        int serverId, int hoursBack = 24,
        DateTime? fromDate = null, DateTime? toDate = null, bool includeMonitor = false, string? sortProperty = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        return await ReadQuerySnapshotsInRangeAsync(serverId, startTime, endTime, includeMonitor, sortProperty, rowKeys: null);
    }

    /// <summary>
    /// A lock wait's head blockers over the window (#13459), the monitor's sessions included (#7573), each stamped with its blocked count and path.
    /// The filters narrow the waiters only. A head that runs nothing has no stored row, so its row holds the session and <c>no running request</c>.
    /// </summary>
    public async Task<(PerformanceMonitor.Common.WaitDrillDownHelper.BlockingChainRead Chains, List<QuerySnapshotRow> Heads)> GetHeadBlockersAsync(
        int serverId, string waitType, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null,
        string? databaseName = null, QueryTagReadScope? tags = null, bool includeMonitor = false)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var chains = await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", startTime, ReadChainsAsync, CancellationToken.None);
        var heads = chains.ShownHeads;
        var (keys, first, last) = chains.ShownRows();
        var byKey = keys.Length == 0
            ? new Dictionary<(DateTime, int, string), QuerySnapshotRow>()
            : (await ReadQuerySnapshotsInRangeAsync(serverId, first.AddTicks(-TimeSpan.TicksPerMicrosecond), last, includeMonitor: true, sortProperty: null, keys))
                .GroupBy(r => chains.Key(r.CollectionTime, r.SessionId, r.DatabaseName)).ToDictionary(g => g.Key, g => g.First());

        var rows = new List<QuerySnapshotRow>(heads.Count);
        foreach (var head in heads)
        {
            if (!byKey.TryGetValue(chains.Key(head.CollectionTime, head.SessionId, head.DatabaseName), out var row))
                row = new QuerySnapshotRow
                {
                    CollectionTime = head.CollectionTime,
                    SessionId = head.SessionId,
                    DatabaseName = head.DatabaseName,
                    Status = head.StatusWithoutRequest,
                };
            row.IsHeadBlocker = true;
            row.BlockerInCapture = row.BlockerInPopulation = row.BlockingSessionId == row.SessionId; // some waits name the session itself
            row.BlockedSessionCount = head.BlockedSessionCount;
            row.ChainBlockingPath = head.BlockingPath;
            rows.Add(row);
        }

        return (chains, rows);

        async Task<PerformanceMonitor.Common.WaitDrillDownHelper.BlockingChainRead> ReadChainsAsync(string relation)
        {
            var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            var dbClause = BuildDbInClause(
                string.IsNullOrWhiteSpace(databaseName) ? null : new[] { databaseName.Trim() }, "w.database_name", 5, out var dbValues);
            var sql = ApplySessionScope(PerformanceMonitor.Common.WaitDrillDownHelper.BlockingChainSql(
                dbClause + MonitorSnapshotClause("w.program_name", includeMonitor) + (tags is null ? "" : " " + QueryTagReadScope.HashToken("w.query_hash")), alias => $"/*SCOPE:{alias}*/"), perDatabase)
                .Replace("query_snapshots", relation, StringComparison.Ordinal);
            command.CommandText = tags is null ? sql : tags.Apply(sql, 5 + dbValues.Count);

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = endTime });
            command.Parameters.Add(new DuckDBParameter { Value = waitType.Trim() });
            foreach (var value in dbValues)
                command.Parameters.Add(new DuckDBParameter { Value = value });
            if (tags is not null)
                foreach (var value in tags.ParameterValues)
                    command.Parameters.Add(new DuckDBParameter { Value = value });

            var infos = new List<PerformanceMonitor.Common.WaitDrillDownHelper.SnapshotInfo>();
            long snapshotCount = 0, waiterCount = 0;
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                infos.Add(new PerformanceMonitor.Common.WaitDrillDownHelper.SnapshotInfo
                {
                    CollectionTime = reader.GetDateTime(0),
                    SessionId = reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                    BlockingSessionId = reader.GetInt32(3),
                    RowKey = reader.GetInt64(4),
                    IsWaiter = reader.GetBoolean(5),
                    SessionScope = reader.GetString(8),
                });
                snapshotCount = reader.GetInt64(6);
                waiterCount = reader.GetInt64(7);
            }

            return new PerformanceMonitor.Common.WaitDrillDownHelper.BlockingChainRead(infos, snapshotCount, waiterCount);
        }
    }

    /// <summary>
    /// The rows behind <see cref="GetAllQuerySnapshotsInRangeAsync"/>: the newest 2,000, or the highest 2,000 by <paramref name="sortProperty"/>,
    /// or every row whose collection_id is in <paramref name="rowKeys"/>.
    /// </summary>
    private async Task<List<QuerySnapshotRow>> ReadQuerySnapshotsInRangeAsync(
        int serverId, DateTime startTime, DateTime endTime, bool includeMonitor, string? sortProperty, long[]? rowKeys)
    {
        /* #7256: a window that starts after the newest archived row of query_snapshots reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<QuerySnapshotRow>> ReadAsync(string relation)
        {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var matches = $@"q.server_id = $1
AND   q.collection_time > $2
AND   q.collection_time <= $3
{MonitorSnapshotClause("q.program_name", includeMonitor)}"
            + (rowKeys == null ? $"\nAND   {SnapshotWaitForClause("q")}" : $" AND q.collection_id IN ({string.Join(',', rowKeys)})");
        var headsJoin = SnapshotHeadsJoin("heads", "q");
        var order = sortProperty == null
            ? "q.collection_time DESC, q.cpu_time_ms DESC, q.session_id, q.request_id"
            : $"q.{PerformanceMonitor.Common.WaitDrillDownHelper.SortColumn(sortProperty)} DESC NULLS LAST, q.collection_time DESC, q.session_id, q.request_id";

        /* A read by row key is the head blockers' (#13459): the caller has their counts, so neither figure is worked out. */
        var blockedCounts = rowKeys != null ? "" : $@"
WITH heads AS MATERIALIZED ({SnapshotHeadsSql}),
blocked_counts AS (
    SELECT collection_time, blocking_session_id AS blocker_session_id, /*SCOPE:*/ AS blocker_scope, COUNT(DISTINCT session_id) AS blocked_session_count
    FROM v_query_snapshots
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   blocking_session_id > 0
    {MonitorSnapshotClause("program_name", false)}
    GROUP BY collection_time, blocking_session_id, blocker_scope
)";
        var blockedJoin = rowKeys != null ? "" : $@"
{headsJoin}
LEFT JOIN blocked_counts bc
  ON  bc.collection_time = q.collection_time
  AND bc.blocker_session_id = q.session_id
  AND bc.blocker_scope = /*SCOPE:q.*/";

        command.CommandText = $@"{blockedCounts}
SELECT
    q.session_id,
    q.database_name,
    q.elapsed_time_formatted,
    q.query_text,
    q.status,
    q.blocking_session_id,
    q.wait_type,
    q.wait_time_ms,
    q.wait_resource,
    q.cpu_time_ms,
    q.total_elapsed_time_ms,
    q.reads,
    q.writes,
    q.logical_reads,
    q.granted_query_memory_gb,
    q.transaction_isolation_level,
    q.dop,
    q.parallel_worker_count,
    q.query_plan IS NOT NULL AS has_query_plan,
    q.live_query_plan IS NOT NULL AS has_live_query_plan,
    q.collection_time,
    q.login_name,
    q.host_name,
    q.program_name,
    q.open_transaction_count,
    q.percent_complete,
    q.query_hash,
    {(rowKeys != null ? "0" : "COALESCE(bc.blocked_session_count, 0)")} AS blocked_session_count,
    q.requested_memory_mb,
    q.used_memory_mb,
    q.max_used_memory_mb,
    q.tempdb_current_mb,
    q.tempdb_allocations_mb,
    q.tran_log_used_mb,
    q.tran_start_time,
    q.request_id,
    {(rowKeys != null ? "CAST(0 AS BIGINT)" : $"(SELECT COUNT(*) FROM v_query_snapshots AS q {headsJoin} WHERE {matches})")} AS matched_row_count
FROM v_query_snapshots q{blockedJoin}
WHERE {matches}
ORDER BY {order}
{(rowKeys == null ? "LIMIT 2000" : "")}";
        command.CommandText = ApplySessionScope(command.CommandText, perDatabase).Replace("v_query_snapshots", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<QuerySnapshotRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QuerySnapshotRow
            {
                SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ElapsedTimeFormatted = reader.IsDBNull(2) ? "" : PerformanceMonitor.Common.ElapsedTimeText.WithoutZeroDays(reader.GetString(2)),
                QueryText = reader.IsDBNull(3) ? "" : reader.GetString(3),
                Status = reader.IsDBNull(4) ? "" : reader.GetString(4),
                BlockingSessionId = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                WaitType = reader.IsDBNull(6) ? "" : reader.GetString(6),
                WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                WaitResource = reader.IsDBNull(8) ? "" : reader.GetString(8),
                CpuTimeMs = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                TotalElapsedTimeMs = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                Reads = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                Writes = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                LogicalReads = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                GrantedQueryMemoryGb = reader.IsDBNull(14) ? 0 : ToDouble(reader.GetValue(14)),
                TransactionIsolationLevel = reader.IsDBNull(15) ? "" : reader.GetString(15),
                Dop = reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
                ParallelWorkerCount = reader.IsDBNull(17) ? 0 : reader.GetInt32(17),
                HasQueryPlan = reader.IsDBNull(18) ? false : reader.GetBoolean(18),
                HasLiveQueryPlan = reader.IsDBNull(19) ? false : reader.GetBoolean(19),
                CollectionTime = reader.IsDBNull(20) ? DateTime.MinValue : reader.GetDateTime(20),
                LoginName = reader.IsDBNull(21) ? "" : reader.GetString(21),
                HostName = reader.IsDBNull(22) ? "" : reader.GetString(22),
                ProgramName = reader.IsDBNull(23) ? "" : reader.GetString(23),
                OpenTransactionCount = reader.IsDBNull(24) ? 0 : reader.GetInt32(24),
                PercentComplete = reader.IsDBNull(25) ? 0m : Convert.ToDecimal(reader.GetValue(25)),
                QueryHash = reader.IsDBNull(26) ? "" : reader.GetString(26),
                BlockedSessionCount = reader.IsDBNull(27) ? 0 : Convert.ToInt32(reader.GetValue(27)),
                RequestedMemoryMb = reader.IsDBNull(28) ? 0 : ToDouble(reader.GetValue(28)),
                UsedMemoryMb = reader.IsDBNull(29) ? 0 : ToDouble(reader.GetValue(29)),
                MaxUsedMemoryMb = reader.IsDBNull(30) ? 0 : ToDouble(reader.GetValue(30)),
                TempdbCurrentMb = reader.IsDBNull(31) ? 0 : ToDouble(reader.GetValue(31)),
                TempdbAllocationsMb = reader.IsDBNull(32) ? 0 : ToDouble(reader.GetValue(32)),
                TranLogUsedMb = reader.IsDBNull(33) ? 0 : ToDouble(reader.GetValue(33)),
                TranStartTime = reader.IsDBNull(34) ? (DateTime?)null : reader.GetDateTime(34),
                RequestId = reader.IsDBNull(35) ? 0 : reader.GetInt32(35),
                MatchedRowCount = reader.GetInt64(36)
            });
        }

        return items;
        }
    }

    /// <summary>How fresh the latest snapshot must be for its sessions to count as still running. Bound as
    /// <c>$4</c> rather than written into the SQL — see the bind site.</summary>
    private static readonly TimeSpan LatestSnapshotFreshness = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Sessions over the elapsed-time threshold in the latest snapshot, plus counts the <paramref name="exclusions"/> knob removed
    /// (#3653). The knob and <paramref name="excludedDatabases"/> (#3742) apply ahead of <c>LIMIT</c>, or excluded long runners fill
    /// the cap. Counts are DISTINCT <c>session_id</c> (MARS), each <c>AND NOT</c> the earlier arms (program, login, database), so they
    /// sum to the sessions removed. Database operands bind after the knob's so no ordinal moves.
    /// </summary>
    public Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(
        int serverId,
        int thresholdMinutes,
        int maxResults = 5,
        bool excludeSpServerDiagnostics = true,
        bool excludeWaitFor = true,
        bool excludeBackups = true,
        bool excludeMiscWaits = true,
        bool excludeCdc = true,
        LongRunningQueryExclusions? exclusions = null,
        IReadOnlyList<string>? excludedDatabases = null,
        bool orderByCpu = false) =>
        ReadLongRunningQueriesAsync(serverId, thresholdMinutes, maxResults, excludeSpServerDiagnostics, excludeWaitFor, excludeBackups,
            excludeMiscWaits, excludeCdc, exclusions, excludedDatabases, orderByCpu, lastSeen: null);

    /// <summary>#13779: the start and the length of each successful <c>query_snapshots</c> run, newest first. Lite logs the start and the whole
    /// elapsed time of a run. DISTINCT, as a row can be in the store and in the archive. $1 server_id, $2 the naive-UTC floor.</summary>
    public static readonly string SnapshotRunsSql = $"""
SELECT DISTINCT collection_time, COALESCE(duration_ms, 0) AS duration_ms
FROM v_collection_log
WHERE server_id = $1
AND   collection_time >= $2
AND   collector_name = '{WaitPileupEvaluator.CollectorName}'
AND   status = '{AttentionWindowSql.SuccessStatus}'
ORDER BY collection_time DESC
""";

    /// <summary>
    /// The runs and the long queries at the last captures of an open alert (#13779), the twin of Darling's read of the same name: each database
    /// at its known last capture while the newest one is partial, else the server's newest capture.
    /// </summary>
    public async Task<LongRunningQueryLastCaptures> GetLongRunningQueryLastCapturesAsync(
        int serverId,
        DateTime openSince,
        DateTime now,
        int thresholdMinutes,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        LongRunningQueryExclusions? exclusions,
        IReadOnlyList<string>? excludedDatabases)
    {
        var runsFloor = now.AddMinutes(-WaitPileupEvaluator.ReadLookbackMinutes);

        /* The runs first: a capture stored after this read counts as one that nothing read past. */
        var runs = new List<DateTime>();
        using (var connection = await OpenConnectionAsync())
        using (var command = connection.CreateCommand())
        {
            command.CommandText = SnapshotRunsSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = runsFloor });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                runs.Add(reader.GetDateTime(0).AddMilliseconds(Convert.ToInt64(reader.GetValue(1))));
            }
        }

        var known = SnapshotPassReach.Shared.WhenNewestIsPartial(serverId)?.Since(openSince);
        if (known is { Databases.Count: 0 })
        {
            return new LongRunningQueryLastCaptures(runs, true, []);
        }

        var floor = known is not null ? known.Times.Min() : openSince > runsFloor ? openSince : runsFloor;
        var read = await ReadLongRunningQueriesAsync(serverId, thresholdMinutes, 1000, excludeSpServerDiagnostics, excludeWaitFor, excludeBackups,
            excludeMiscWaits, excludeCdc, exclusions, excludedDatabases, orderByCpu: false, (floor, known));
        return new LongRunningQueryLastCaptures(runs, known is not null, read.Sessions);
    }

    /// <summary><paramref name="lastSeen"/> (#13779) replaces the freshness floor and the record of last captures. Null is the alert's own read.</summary>
    private async Task<LongRunningQueryReadResult> ReadLongRunningQueriesAsync(
        int serverId,
        int thresholdMinutes,
        int maxResults,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        LongRunningQueryExclusions? exclusions,
        IReadOnlyList<string>? excludedDatabases,
        bool orderByCpu,
        (DateTime Floor, SnapshotPassReach.LastCaptures? Captures)? lastSeen)
    {
        exclusions ??= LongRunningQueryExclusions.None;
        var freshnessFloor = lastSeen?.Floor ?? DateTime.UtcNow - LatestSnapshotFreshness;


        /* #7256: the alert tick reads only snapshots newer than the freshness floor, so it reads the hot table alone when the Parquet archive of query_snapshots holds nothing that new, instead of opening every archive file. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", freshnessFloor, ReadAsync, CancellationToken.None);

        async Task<LongRunningQueryReadResult> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var thresholdMs = (long)thresholdMinutes * 60 * 1000;

        // sp_server_diagnostics usually sits in SP_SERVER_DIAGNOSTICS_SLEEP but also does Extended Events work, so it can be
        // captured in another wait (e.g. PREEMPTIVE_XE_GETTARGETSTATE). The case-insensitive, NULL-safe query-text match catches it.
        // A running request that is not waiting has a NULL wait_type. Each wait-type filter keeps it (wait_type IS NULL OR ...),
        // otherwise a long query leaves the read on every sample that catches it running and the alert clears while it still runs.
        string spServerDiagnosticsFilter = excludeSpServerDiagnostics
            ? "AND (r.wait_type IS NULL OR r.wait_type NOT LIKE N'%SP_SERVER_DIAGNOSTICS%') AND (r.query_text IS NULL OR r.query_text NOT ILIKE N'%sp_server_diagnostics%')" : "";
        string waitForFilter = excludeWaitFor
            ? "AND (r.wait_type IS NULL OR r.wait_type NOT IN (N'WAITFOR', N'BROKER_RECEIVE_WAITFOR'))" : "";
        // #10169: also drop BACKUP and RESTORE statements, whatever wait they are in at capture time. The text test is anchored at the
        // start (leading whitespace allowed), so a SELECT that only mentions a backup column or table stays. NULL text stays.
        // #10165: a request whose command (sys.dm_exec_requests.command) starts with BACKUP or RESTORE leaves the read too, so a backup sample
        // with no statement text, or in any wait, is dropped. NULL command (a row stored before v93) stays on the wait and text match.
        string backupsFilter = excludeBackups
            ? @"AND (r.wait_type IS NULL OR r.wait_type NOT IN (N'BACKUPTHREAD', N'BACKUPIO')) AND (r.query_text IS NULL OR NOT regexp_matches(r.query_text, '^\s*(backup|restore)\b', 'i')) AND (r.command IS NULL OR NOT regexp_matches(r.command, '^\s*(backup|restore)\b', 'i'))" : "";
        string miscWaitsFilter = excludeMiscWaits
            ? "AND (r.wait_type IS NULL OR r.wait_type NOT IN (N'XE_LIVE_TARGET_TVF'))" : "";
        // CDC capture sessions are flagged server-side by the collector (is_cdc_capture). COALESCE
        // guards pre-migration / archived rows where the column is NULL.
        string cdcFilter = excludeCdc
            ? "AND COALESCE(r.is_cdc_capture, FALSE) = FALSE" : "";
        maxResults = Math.Clamp(maxResults, 1, 1000);

        /* #3653 (A5, Q5): the opt-out knob's two arms, operands binding as $5 onward after the four fixed
           parameters below (program prefixes first, then logins); the shared builder spells the ILIKE … ESCAPE
           predicates so this read and Darling's cannot drift. #3742: the shared excludedDatabases list is the
           third arm, its operands appended after the logins. */
        var exclusionSql = exclusions.BuildSqlPredicates("r.program_name", "r.login_name", "r.database_name", excludedDatabases, firstParameterOrdinal: 5);

        // #5641: the Runnable Queue card ranks by CPU, so it reads the heaviest CPU consumers directly; the cap
        // would otherwise fill with the longest-elapsed (often blocked) requests. DuckDB's NULL order is spelled.
        string orderBy = orderByCpu
            ? "ORDER BY r.cpu_time_ms DESC NULLS LAST, r.total_elapsed_time_ms DESC, r.session_id"
            : "ORDER BY r.total_elapsed_time_ms DESC";

        /* #13661: while the newest capture lacks a database of an Azure SQL Database server, each database is read at its own last capture.
           One found quiet has no rows then, and one with no known capture is read at its newest past the floor. As in Darling. */
        var lastCaptures = lastSeen is { } seen ? seen.Captures : SnapshotPassReach.Shared.WhenNewestIsPartial(serverId);
        var captureRule = lastCaptures is null
            ? "r.collection_time = (SELECT MAX(vqs.collection_time) FROM v_query_snapshots AS vqs WHERE vqs.server_id = $1)"
            : LastCaptureOfEachDatabase(lastCaptures.Databases.Count, 5 + exclusionSql.Operands.Count, onlyKnown: lastSeen is not null);

        command.CommandText = @$"
                WITH candidates AS (
                    SELECT
                        r.session_id,
                        r.database_name,
                        r.query_text,
                        r.total_elapsed_time_ms // 1000 AS elapsed_seconds,
                        r.cpu_time_ms,
                        r.reads,
                        r.writes,
                        r.wait_type,
                        r.blocking_session_id,
                        r.query_hash,
                        r.program_name,
                        r.login_name,
                        r.total_elapsed_time_ms,
                        r.collection_time,
                        {exclusionSql.ProgramPrefixPredicate} AS excluded_by_program_prefix,
                        {exclusionSql.LoginPredicate} AS excluded_by_login,
                        {exclusionSql.DatabasePredicate} AS excluded_by_database
                    FROM v_query_snapshots AS r
                    WHERE r.server_id = $1
                        AND {captureRule}
                        AND r.collection_time >= $4
                        AND r.session_id > 50
                        {MonitorSnapshotClause("r.program_name", false)}
                        {spServerDiagnosticsFilter}
                        {waitForFilter}
                        {backupsFilter}
                        {miscWaitsFilter}
                        {cdcFilter}
                        AND r.total_elapsed_time_ms >= $2
                )
                SELECT
                    r.session_id,
                    r.database_name,
                    r.query_text,
                    r.elapsed_seconds,
                    r.cpu_time_ms,
                    r.reads,
                    r.writes,
                    r.wait_type,
                    r.blocking_session_id,
                    r.query_hash,
                    r.program_name,
                    r.login_name,
                    CAST((SELECT COUNT(DISTINCT x.session_id) FROM candidates AS x WHERE x.excluded_by_program_prefix) AS INTEGER) AS excluded_by_program_prefix_count,
                    CAST((SELECT COUNT(DISTINCT x.session_id) FROM candidates AS x WHERE x.excluded_by_login AND NOT x.excluded_by_program_prefix) AS INTEGER) AS excluded_by_login_count,
                    CAST((SELECT COUNT(DISTINCT x.session_id) FROM candidates AS x WHERE x.excluded_by_database AND NOT (x.excluded_by_program_prefix OR x.excluded_by_login)) AS INTEGER) AS excluded_by_database_count,
                    r.collection_time AS newest_sample
                FROM candidates AS r
                WHERE NOT (r.excluded_by_program_prefix OR r.excluded_by_login OR r.excluded_by_database)
                {orderBy}
                LIMIT $3;";
        command.CommandText = command.CommandText.Replace("v_query_snapshots", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = thresholdMs });
        command.Parameters.Add(new DuckDBParameter { Value = maxResults });
        /* $4 is the snapshot-freshness floor, bound rather than spelled `NOW() - INTERVAL '10 MINUTES'`:
           collection_time is a naive-UTC TIMESTAMP, NOW() is TIMESTAMP WITH TIME ZONE, and the mixed
           comparison resolves the naive side in the host's TimeZone. East of UTC the floor lands in the
           future and this read returns nothing, so the long-running-query alert never fires at all. */
        command.Parameters.Add(new DuckDBParameter { Value = freshnessFloor });
        foreach (var operand in exclusionSql.Operands)
        {
            command.Parameters.Add(new DuckDBParameter { Value = operand });
        }

        for (var i = 0; i < (lastCaptures?.Databases.Count ?? 0); i++)
        {
            command.Parameters.Add(new DuckDBParameter { Value = lastCaptures!.Databases[i] });
            command.Parameters.Add(new DuckDBParameter { Value = lastCaptures.Times[i] });
        }

        var items = new List<LongRunningQueryInfo>();
        int excludedByProgramPrefix = 0;
        int excludedByLogin = 0;
        int excludedByDatabase = 0;
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new LongRunningQueryInfo
            {
                SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                /* #5320: the whole statement is judged, then cut to the alert's 300 characters here. The read used to cut
                   in SQL (SUBSTRING), so a value early in a batch whose naming text sat past the 300th character read clean. */
                QueryText = reader.IsDBNull(2) ? "" : McpHelpers.StatementPreview(reader.GetString(2), AlertStatementPreviewLength) ?? "",
                ElapsedSeconds = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                CpuTimeMs = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                Reads = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                Writes = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                WaitType = reader.IsDBNull(7) ? null : reader.GetString(7),
                BlockingSessionId = reader.IsDBNull(8) ? null : (int?)reader.GetInt32(8),
                QueryHash = reader.IsDBNull(9) ? null : reader.GetString(9),
                /* Phase-5 A reconciliation: populate ProgramName so the shared
                   BuildLongRunningQueryContext renders the ("Program", ...) detail item the
                   Dashboard's alert already had. */
                ProgramName = reader.IsDBNull(10) ? "" : reader.GetString(10),
                LoginName = reader.IsDBNull(11) ? "" : reader.GetString(11),
                /* #5642: the snapshot the row came from (the read keeps only the newest collection), for the alert's
                   newest-sample age line. collection_time is a naive-UTC store stamp. */
                NewestSampleUtc = reader.IsDBNull(15) ? null : DateTime.SpecifyKind(reader.GetDateTime(15), DateTimeKind.Utc)
            });
            /* The same three scalars on every row — read once is enough, and a read with no rows has nothing to
               fire and therefore nothing to render the counts beside (LongRunningQueryReadResult says why). */
            excludedByProgramPrefix = reader.IsDBNull(12) ? 0 : reader.GetInt32(12);
            excludedByLogin = reader.IsDBNull(13) ? 0 : reader.GetInt32(13);
            excludedByDatabase = reader.IsDBNull(14) ? 0 : reader.GetInt32(14);
        }

        return new LongRunningQueryReadResult(items, excludedByProgramPrefix, excludedByLogin, excludedByDatabase);
        }
    }

    /// <summary>The capture rule for <paramref name="known"/> databases, each bound as a name and a time from <paramref name="firstOrdinal"/> on (#13661).</summary>
    private static string LastCaptureOfEachDatabase(int known, int firstOrdinal, bool onlyKnown)
    {
        var pairs = Enumerable.Range(0, known).Select(i => FormattableString.Invariant($"(${firstOrdinal + (2 * i)}, CAST(${firstOrdinal + (2 * i) + 1} AS TIMESTAMP))"));
        var names = Enumerable.Range(0, known).Select(i => FormattableString.Invariant($"${firstOrdinal + (2 * i)}"));
        var knownRows = known == 0 ? "" : $@"
                                SELECT k.database_name, k.collection_time
                                FROM (VALUES {string.Join(", ", pairs)}) AS k(database_name, collection_time)";
        /* #13779: the read of an open alert's last captures asks for the known ones alone. */
        if (onlyKnown)
        {
            return $@"EXISTS (
                            SELECT 1
                            FROM ({knownRows}
                            ) AS lc
                            WHERE lc.database_name = r.database_name
                            AND   lc.collection_time = r.collection_time)";
        }

        var union = known == 0 ? "" : @"
                                UNION ALL";
        var others = known == 0 ? "" : $@"
                                AND   vqs.database_name NOT IN ({string.Join(", ", names)})";
        return $@"EXISTS (
                            SELECT 1
                            FROM ({knownRows}{union}
                                SELECT vqs.database_name, MAX(vqs.collection_time) AS collection_time
                                FROM v_query_snapshots AS vqs
                                WHERE vqs.server_id = $1
                                AND   vqs.collection_time >= $4{others}
                                GROUP BY vqs.database_name
                            ) AS lc
                            WHERE lc.database_name = r.database_name
                            AND   lc.collection_time = r.collection_time)";
    }
}

/* LongRunningQueryInfo and PoisonWaitDelta moved to PerformanceMonitor.Alerting (Phase-5 A0);
   the bare names resolve through the global using aliases in GlobalUsings.cs. */

public class WaitStatsRow
{
    public string WaitType { get; set; } = "";
    public long TotalWaitingTasks { get; set; }
    public long TotalWaitTimeMs { get; set; }
    public long TotalSignalWaitTimeMs { get; set; }
    public long ResourceWaitTimeMs => TotalWaitTimeMs - TotalSignalWaitTimeMs;
    public long SampleCount { get; set; }
    public double AvgWaitMsPerTask => TotalWaitingTasks > 0 ? (double)TotalWaitTimeMs / TotalWaitingTasks : 0;
    public string AvgWaitMsFormatted => AvgWaitMsPerTask < 0.1 ? "< 0.1 ms" : $"{AvgWaitMsPerTask:F1} ms";
    public string TotalWaitTimeFormatted => FormatMs(TotalWaitTimeMs);
    public string SignalWaitTimeFormatted => FormatMs(TotalSignalWaitTimeMs);
    public string ResourceWaitTimeFormatted => FormatMs(ResourceWaitTimeMs);
    public double SignalWaitPercent => TotalWaitTimeMs > 0 ? (double)TotalSignalWaitTimeMs / TotalWaitTimeMs * 100 : 0;

    private static string FormatMs(long ms)
    {
        if (ms < 1000) return $"{ms} ms";
        if (ms < 60000) return $"{ms / 1000.0:F1} sec";
        if (ms < 3600000) return $"{ms / 60000.0:F1} min";
        return $"{ms / 3600000.0:F1} hr";
    }
}

public class WaitStatsTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public double WaitTimeMsPerSecond { get; set; }
    public double SignalWaitTimeMsPerSecond { get; set; }
    public double AvgMsPerWait { get; set; }
}
