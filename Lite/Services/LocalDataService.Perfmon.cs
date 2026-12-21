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
    /// <summary>#4234: TTL memoization for <see cref="GetDistinctPerfmonCountersForPickerAsync"/> — see <see cref="LiteNameListCache"/>.</summary>
    private readonly LiteNameListCache _distinctPerfmonCountersCache = new();

    /// <summary>
    /// Gets the latest perfmon counters for a server.
    /// </summary>
    public async Task<List<PerfmonRow>> GetLatestPerfmonStatsAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* #7216: the newest-snapshot lookup has no time bound, so through the v_ view it read every archived row of perfmon_stats.
           The hot table holds the newest snapshot of any server still being collected; the view is read only for a server with no
           hot row (collection stopped and archival moved every row out), which still shows the last values it had. */
        var perfmonRelation = await HotTableHasServerAsync(connection, "perfmon_stats", serverId) ? "perfmon_stats" : "v_perfmon_stats";
        command.CommandText = $@"
SELECT
    counter_name,
    instance_name,
    cntr_value,
    delta_cntr_value,
    collection_time,
    cntr_type,
    sample_interval_seconds,
    object_name
FROM {perfmonRelation}
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM {perfmonRelation} WHERE server_id = $1)
ORDER BY lower(counter_name), counter_name, instance_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var items = new List<PerfmonRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new PerfmonRow
            {
                CounterName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                InstanceName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                Value = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                /* NULL stays NULL: a gauge row stores no delta (v62), and a 0 here would be #3642's fabricated zero. */
                DeltaValue = reader.IsDBNull(3) ? null : reader.GetInt64(3),
                CollectionTime = reader.GetDateTime(4),
                CntrType = reader.IsDBNull(5) ? null : reader.GetInt32(5),
                SampleIntervalSeconds = reader.IsDBNull(6) ? null : reader.GetInt32(6),
                ObjectName = reader.IsDBNull(7) ? null : reader.GetString(7)
            });
        }

        return items;
    }

    /// <summary>
    /// Gets the distinct perfmon counter names for a server. Uncached, so an MCP answer is never stale by
    /// <see cref="LiteNameListCache.Ttl"/>. The picker's memoized entry point is <see cref="GetDistinctPerfmonCountersForPickerAsync"/>.
    /// </summary>
    public async Task<List<string>> GetDistinctPerfmonCountersAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = @"
/* #7550: DISTINCT may only order on what it selects, so the lower-cased name rides along as a second column and the reader ignores it. */
SELECT DISTINCT counter_name, lower(counter_name) AS name_key
FROM v_perfmon_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
ORDER BY lower(counter_name), counter_name";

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
    /// Picker-only entry point for <see cref="GetDistinctPerfmonCountersAsync"/>, memoized in <see cref="_distinctPerfmonCountersCache"/>.
    /// <para>#4234: keyed on (server, window length) for <see cref="LiteNameListCache.Ttl"/>, so the full-window <c>DISTINCT</c> runs
    /// at most once per 15 minutes. MCP calls <see cref="GetDistinctPerfmonCountersAsync"/> directly. <paramref name="nowUtc"/> is
    /// the cache's clock seam: null uses the wall clock.</para>
    /// </summary>
    public async Task<List<string>> GetDistinctPerfmonCountersForPickerAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, DateTime? nowUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        var effectiveNow = nowUtc ?? DateTime.UtcNow;
        var windowLength = endTime - startTime;
        if (_distinctPerfmonCountersCache.TryGet(serverId, windowLength, endTime, effectiveNow, out var cached))
        {
            return cached;
        }

        var items = await GetDistinctPerfmonCountersAsync(serverId, hoursBack, fromDate, toDate, asOfUtc);

        _distinctPerfmonCountersCache.Set(serverId, windowLength, endTime, items, effectiveNow);
        return items;
    }

    /// <summary>
    /// Gets perfmon counter trend data for charting.
    /// <para>The per-collection point is built per object first. An object whose instances include <c>_Total</c> (Databases, Locks)
    /// contributes that row alone, since adding its other instances doubles the point. An object with no <c>_Total</c> contributes
    /// the sum of its instances. The objects are then summed, so a counter name two objects share (Transaction Delay on Database
    /// Replica and Database Mirroring, #7416) keeps both objects' rows. The interval is MAX at both layers, and the point is typed
    /// only when every row under the counter name agrees. Darling's twin is <c>DarlingTrendReader.PerfmonTrendSql</c>.</para>
    /// </summary>
    public async Task<List<PerfmonTrendPoint>> GetPerfmonTrendAsync(int serverId, string counterName, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = @"
SELECT
    collection_time,
    SUM(cntr_value) AS cntr_value,
    SUM(delta_cntr_value) AS delta_cntr_value,
    MAX(sample_interval_seconds) AS sample_interval_seconds,
    CASE WHEN MIN(min_type) = MAX(max_type) THEN MAX(max_type) END AS cntr_type
FROM (
    SELECT
        collection_time,
        CASE WHEN bool_or(instance_name = '_Total')
             THEN SUM(cntr_value) FILTER (WHERE instance_name = '_Total')
             ELSE SUM(cntr_value) END AS cntr_value,
        CASE WHEN bool_or(instance_name = '_Total')
             THEN SUM(delta_cntr_value) FILTER (WHERE instance_name = '_Total')
             ELSE SUM(delta_cntr_value) END AS delta_cntr_value,
        MAX(sample_interval_seconds) AS sample_interval_seconds,
        MIN(cntr_type) AS min_type,
        MAX(cntr_type) AS max_type
    FROM v_perfmon_stats
    WHERE server_id = $1
    AND   counter_name = $2
    AND   collection_time > $3
    AND   collection_time <= $4
    GROUP BY collection_time, object_name
) AS objects
GROUP BY collection_time
ORDER BY collection_time";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = counterName });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<PerfmonTrendPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new PerfmonTrendPoint
            {
                CollectionTime = reader.GetDateTime(0),
                Value = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                /* NULL stays NULL: a gauge's instance rows store no delta (v62), so the SUM over them is NULL, not 0. */
                DeltaValue = reader.IsDBNull(2) ? null : reader.GetInt64(2),
                /* NULL stays NULL (#3540's third state); 0 is the marker and must not be manufactured from it. */
                SampleIntervalSeconds = reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3)),
                CntrType = reader.IsDBNull(4) ? null : Convert.ToInt32(reader.GetValue(4))
            });
        }

        return items;
    }

    /// <summary>
    /// The bucketed batched-trend statement text (#4234), separate from <see cref="GetPerfmonTrendsByCountersAsync"/> so its shape
    /// is checkable without DuckDB. The bucket width is the trailing parameter, after the dynamic <c>counter_name IN (...)</c> list,
    /// so that list's numbering does not shift. Darling's twin is <c>ViewerDataService.PerfmonTrendsSql</c>.
    /// <para>#4476: a raw-row layer carries <c>lag</c>/<c>lead</c> of <c>cntr_value</c> per instance (<c>counter_name</c> joins the
    /// window because one query covers several counters) so <see cref="WaitStatisticsArtifact.ArtifactPredicateSql"/> can tell an
    /// isolated single-sample artifact (a <c>SQLServer:Wait Statistics</c> gauge instance whose one collection reads its lifetime
    /// count) from a real value before the instances are summed. Artifact rows are excluded from the per-collection SUMs via
    /// <c>FILTER (WHERE NOT is_artifact)</c>, counted, and summed into <c>artifacts_set_aside</c>, appended last so ordinals 0-7 do
    /// not move. A bucket whose every row was an artifact reads <c>cntr_value IS NULL</c> with a positive
    /// <c>artifacts_set_aside</c>, and <see cref="GetPerfmonTrendsByCountersAsync"/> drops it rather than fabricate a 0. The predicate
    /// runs in DuckDB as it is written for Postgres, so no dialect parameter is needed.</para>
    /// <para>The per-object, per-collection and MAX-interval rules are those of <see cref="GetPerfmonTrendAsync"/>, with the artifact
    /// count summed up through the layers.</para>
    /// </summary>
    internal static string PerfmonTrendsSql(int counterCount)
    {
        var nameParams = string.Join(", ", Enumerable.Range(0, counterCount).Select(i => "$" + (i + 4)));
        var widthParam = "$" + (counterCount + 4);
        var isArtifact = "COALESCE((" + WaitStatisticsArtifact.ArtifactPredicateSql(
            "cntr_type", "object_name", "prev_value", "cntr_value", "next_value") + "), false)";
        return $@"
SELECT
    counter_name,
    GREATEST(time_bucket(to_minutes(CAST({widthParam} AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    CAST(ROUND(AVG(cntr_value)) AS BIGINT) AS cntr_value,
    SUM(delta_cntr_value) FILTER (WHERE sample_interval_seconds > 0) AS delta_cntr_value,
    SUM(sample_interval_seconds) FILTER (WHERE sample_interval_seconds > 0) AS sample_interval_seconds,
    CASE WHEN MIN(cntr_type) = MAX(cntr_type) THEN MAX(cntr_type) END AS cntr_type,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count,
    SUM(artifacts) AS artifacts_set_aside
FROM (
    SELECT
        counter_name,
        collection_time,
        CAST(SUM(cntr_value) AS BIGINT) AS cntr_value,
        CAST(SUM(delta_cntr_value) AS BIGINT) AS delta_cntr_value,
        CAST(MAX(sample_interval_seconds) AS BIGINT) AS sample_interval_seconds,
        CASE WHEN MIN(min_type) = MAX(max_type) THEN MAX(max_type) END AS cntr_type,
        SUM(artifacts) AS artifacts
    FROM (
        SELECT
            counter_name,
            collection_time,
            object_name,
            CASE WHEN bool_or(instance_name = '_Total')
                 THEN SUM(cntr_value) FILTER (WHERE NOT is_artifact AND instance_name = '_Total')
                 ELSE SUM(cntr_value) FILTER (WHERE NOT is_artifact) END AS cntr_value,
            CASE WHEN bool_or(instance_name = '_Total')
                 THEN SUM(delta_cntr_value) FILTER (WHERE NOT is_artifact AND instance_name = '_Total')
                 ELSE SUM(delta_cntr_value) FILTER (WHERE NOT is_artifact) END AS delta_cntr_value,
            MAX(sample_interval_seconds) AS sample_interval_seconds,
            MIN(cntr_type) AS min_type,
            MAX(cntr_type) AS max_type,
            COUNT(*) FILTER (WHERE is_artifact) AS artifacts
        FROM (
            SELECT
                counter_name,
                collection_time,
                object_name,
                cntr_value,
                delta_cntr_value,
                sample_interval_seconds,
                cntr_type,
                instance_name,
                {isArtifact} AS is_artifact
            FROM (
                SELECT
                    counter_name,
                    collection_time,
                    object_name,
                    instance_name,
                    cntr_value,
                    delta_cntr_value,
                    sample_interval_seconds,
                    cntr_type,
                    lag(cntr_value) OVER w AS prev_value,
                    lead(cntr_value) OVER w AS next_value
                FROM v_perfmon_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   counter_name IN ({nameParams})
                WINDOW w AS (PARTITION BY object_name, counter_name, instance_name ORDER BY collection_time)
            ) AS raw
        ) AS flagged
        GROUP BY counter_name, collection_time, object_name
    ) AS objects
    GROUP BY counter_name, collection_time
) AS collections
GROUP BY counter_name, 2
ORDER BY counter_name, 2";
    }

    /// <summary>
    /// Batched sibling of <see cref="GetPerfmonTrendAsync"/>: fetches the trend for all selected counters in one query, grouped by
    /// counter name.
    /// <para>#4234: re-aggregates the per-collection SUM into buckets sized to <see cref="TrendBudget.Chart"/>'s point budget per
    /// series (<c>seriesCount</c> always 1 into <see cref="TrendBuckets.AutoMinutes"/>). <c>Value</c> is the bucket's rounded gauge
    /// average. <c>DeltaValue</c> and <c>SampleIntervalSeconds</c> are summed only over rated collections (stored interval &gt; 0),
    /// so <c>DeltaValue / SampleIntervalSeconds</c> is the rate, and both are NULL together for a bucket with no rated collection.
    /// <c>CntrType</c> keeps the MIN=MAX-agreement rule. When every bucket the call returned holds exactly one collection, each point
    /// is stamped at its raw <c>first_collection_time</c>, else at <c>bucket_start</c>. Darling's twin is
    /// <c>ViewerDataService.PerfmonTrendsSql</c> / <c>GetPerfmonTrendsByCountersAsync</c>.</para>
    /// </summary>
    public async Task<Dictionary<string, List<PerfmonTrendPoint>>> GetPerfmonTrendsByCountersAsync(int serverId, List<string> counterNames, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        using var _q = TimeQuery("GetPerfmonTrendsByCountersAsync", "v_perfmon_stats trends batched by counter, bucketed");
        var result = new Dictionary<string, List<PerfmonTrendPoint>>();
        if (counterNames.Count == 0) return result;

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        command.CommandText = PerfmonTrendsSql(counterNames.Count);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var cn in counterNames)
            command.Parameters.Add(new DuckDBParameter { Value = cn });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(string CounterName, DateTime BucketStart, DateTime FirstCollectionTime, long? Value, long? DeltaValue, long? SampleIntervalSeconds, int? CntrType, long ArtifactsSetAside)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (reader.GetInt64(7) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(6),
                /* NULL stays NULL here: a bucket whose every row was an artifact (#4476) is dropped below rather
                   than turned into a fabricated 0 — that decision needs to see the NULL. ToInt64, not
                   GetInt64/Convert.ToInt64: DuckDB's SUM over an INTEGER column (sample_interval_seconds)
                   promotes to HUGEINT, which the driver hands back as a boxed BigInteger that Convert.ToInt64 cannot
                   cast — the same reason GetPerfmonBucketsAsync's own FILTER-summed columns route through this helper. */
                reader.IsDBNull(2) ? null : ToInt64(reader.GetValue(2)),
                /* NULL stays NULL: a gauge's instance rows store no delta (v62), so the SUM is NULL, not 0. */
                reader.IsDBNull(3) ? null : ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : ToInt64(reader.GetValue(4)),
                reader.IsDBNull(5) ? null : (int)ToInt64(reader.GetValue(5)),
                reader.IsDBNull(8) ? 0 : ToInt64(reader.GetValue(8))));
        }

        foreach (var row in rows)
        {
            /* #4476: every instance summed into this bucket was set aside as an isolated single-sample
               artifact — there is no real value to plot, so the point is skipped rather than read as 0
               (the pre-#4476 IsDBNull(2) ? 0 : ... coercion this replaces). Every other NULL keeps that
               coercion, since a NULL cntr_value with no artifacts set aside is not this case. */
            if (row.Value is null && row.ArtifactsSetAside > 0)
            {
                continue;
            }

            if (!result.TryGetValue(row.CounterName, out var list))
            {
                list = new List<PerfmonTrendPoint>();
                result[row.CounterName] = list;
            }

            list.Add(new PerfmonTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                Value = row.Value ?? 0,
                DeltaValue = row.DeltaValue,
                SampleIntervalSeconds = row.SampleIntervalSeconds,
                ArtifactsSetAside = row.ArtifactsSetAside,
                CntrType = row.CntrType
            });
        }

        return result;
    }

}

public class PerfmonRow
{
    /// <summary>The snapshot this counter row belongs to (#3541 A10); every row of one snapshot shares it.</summary>
    public DateTime CollectionTime { get; set; }
    public string CounterName { get; set; } = "";
    public string InstanceName { get; set; } = "";
    public long Value { get; set; }

    /// <summary>The stored per-interval delta; <c>null</c> on a gauge row, which stores none (v62) — the
    /// reader used to coerce that to 0, which is #3642's fabricated zero on a level that has no delta.</summary>
    public long? DeltaValue { get; set; }

    /// <summary>The DMV's <c>cntr_type</c> as stored (v62, #3653 A7): the id every reader classifies by through
    /// <c>PerfmonCounterTypes</c>; <c>null</c> on a row written before the rung.</summary>
    public int? CntrType { get; set; }

    /// <summary>The seconds <see cref="DeltaValue"/> covers under the three-state rule (0 = no delta knowable, null
    /// on a gauge): the denominator of a rate row's per-second figure.</summary>
    public int? SampleIntervalSeconds { get; set; }

    /// <summary>The perfmon object the counter belongs to (#7416). The same counter and instance can come from two objects, and the tool shows which.</summary>
    public string? ObjectName { get; set; }
}

public class PerfmonTrendPoint
{
    public DateTime CollectionTime { get; set; }

    /// <summary>The raw <c>cntr_value</c> summed across the counter's instances — for a gauge, the reading the
    /// chart plots (v62); for a rate, the cumulative count the delta was taken from.</summary>
    public long Value { get; set; }

    /// <summary>The stored per-interval delta summed across instances; <c>null</c> when no instance row stored one
    /// — a gauge since v62 — rather than the 0 the reader used to manufacture.</summary>
    public long? DeltaValue { get; set; }

    /// <summary>The counter's stored <c>cntr_type</c> (v62, #3653 A7) when every instance row summed into this point agrees, else
    /// <c>null</c>: a row written before v62, or a counter whose instances carry different types (the wait-statistics object's
    /// <c>Lock waits</c> family mixes a rate, a gauge and an average, so no single type describes the SUM). The chart then classifies
    /// by the #3702 name proxy.</summary>
    public int? CntrType { get; set; }

    /// <summary>The wall-clock seconds <see cref="DeltaValue"/> covers, the only thing that makes a zero delta readable: the
    /// collector reports 0 when no delta was knowable (first sighting, counter reset, gap past the policy), so (0, 0) is "unknown"
    /// while (0, n) is "genuinely idle" (#2234). MAX, never SUM, across a counter's instance rows, because it is one sweep gap
    /// repeated per instance. Null (#3653 A7) is a row that never stored an interval (#3540). The perfmon chart plots through this
    /// field via <c>DeltaSeriesShaping</c>.</summary>
    public long? SampleIntervalSeconds { get; set; }

    /// <summary>How many instance rows this point's per-collection SUM excluded as an isolated single-sample
    /// Wait Statistics artifact (#4476) — 0 for a counter that never carries the object, or a call from
    /// <see cref="GetPerfmonTrendAsync"/> (the per-collection read the artifact exclusion has not reached).
    /// <see cref="GetPerfmonTrendsByCountersAsync"/>'s bucketed SUM is where this is nonzero.</summary>
    public long ArtifactsSetAside { get; set; }
}
