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

/// <summary>
/// One perfmon trend point: value and per-interval delta summed across the counter's instances, plus the seconds the delta
/// covers. The interval is MAX, not SUM, being one sweep gap repeated per instance (#2234). It is 0 when no delta is
/// knowable and null when none was stored (#3540, <see cref="PerformanceMonitor.Common.DeltaSeriesShaping"/>).
/// <para><see cref="CntrType"/> is the DMV type when all summed rows agree, else null and the chart falls back to the name
/// proxy (#3702). A gauge stores no delta, so <see cref="DeltaValue"/> is NULL, not 0. <see cref="Value"/> is its
/// reading.</para>
/// </summary>
public sealed record PerfmonTrendPoint(
    DateTime CollectionTime,
    long Value,
    long? DeltaValue,
    long? SampleIntervalSeconds,
    int? CntrType = null,
    long ArtifactsSetAside = 0);

public sealed partial class ViewerDataService
{
    /// <summary>#4234: TTL memoization for <see cref="GetDistinctPerfmonCountersAsync"/> — see its remarks.</summary>
    private readonly ViewerNameListCache _distinctPerfmonCountersCache = new();

    /// <summary>
    /// The perfmon picker's population read, Lite's <c>GetDistinctPerfmonCountersAsync</c> over the <c>v_perfmon_stats</c> view: every
    /// counter_name collected for the server over the window, ordered by name so the picker and pack fills see a stable list.
    /// $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public const string DistinctPerfmonCountersSql = """
        SELECT DISTINCT counter_name, lower(counter_name) AS name_key
        FROM v_perfmon_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY lower(counter_name), counter_name
        """;

    /// <summary>
    /// The trend for the selected counters in one query, as Lite's <c>GetPerfmonTrendsByCountersAsync</c>. The sums are cast
    /// to bigint because Postgres <c>SUM(bigint)</c> is numeric, which <c>GetInt64</c> rejects.
    /// <para>The point is built per object first. An object with a <c>_Total</c> instance contributes that row alone (adding
    /// the others doubles it), another its instances' sum. Objects sharing a counter name are then summed (#7416). The
    /// interval is MAX at both layers.</para>
    /// <para>The type is set only when every summed row agrees, since one name can mix a rate, a gauge and an average.</para>
    /// <para>Buckets with <c>date_bin</c> (#4234): <c>Value</c> is the gauge average, while delta and interval are summed only
    /// over rated collections (interval &gt; 0) and are NULL with none, which <c>DeltaSeriesShaping.Shape</c> reads as a line
    /// break.</para>
    /// <para>A single-sample wait-statistics artifact is found per instance by lag/lead before summing, and left out of the
    /// value and delta sums only (#4476). A bucket of only artifacts has a NULL value and is dropped, not plotted as 0. The
    /// lag/lead window is a <c>UNION ALL</c> arm over the candidate objects only, so the other counters stay on the index
    /// scan. Same shape as the MCP twin's <c>PerfmonTrendSql</c>.</para>
    /// $1 server_id, $2/$3 window (naive UTC), $4.. counter names, last $ the bucket width in minutes. New parameters and
    /// columns go last so earlier positions do not shift.
    /// </summary>
    public static string PerfmonTrendsSql(int counterCount)
    {
        var nameParams = string.Join(", ", Enumerable.Range(0, counterCount).Select(i => "$" + (i + 4)));
        var widthParam = "$" + (counterCount + 4);
        var isArtifact = "COALESCE((" + WaitStatisticsArtifact.ArtifactPredicateSql(
            "cntr_type", "object_name", "prev_value", "cntr_value", "next_value") + "), false)";
        var isWaitStatistics = WaitStatisticsArtifact.ObjectNameSuffixMatchSql("object_name");
        return $$"""
            SELECT
                counter_name,
                GREATEST(date_bin(CAST({{widthParam}} AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                CAST(ROUND(AVG(cntr_value)) AS bigint) AS cntr_value,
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
                    CAST(SUM(cntr_value) AS bigint) AS cntr_value,
                    CAST(SUM(delta_cntr_value) AS bigint) AS delta_cntr_value,
                    CAST(MAX(sample_interval_seconds) AS bigint) AS sample_interval_seconds,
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
                            false AS is_artifact
                        FROM v_perfmon_stats
                        WHERE server_id = $1
                        AND   collection_time > $2
                        AND   collection_time <= $3
                        AND   counter_name IN ({{nameParams}})
                        AND   NOT ({{isWaitStatistics}})

                        UNION ALL

                        SELECT
                            counter_name,
                            collection_time,
                            object_name,
                            cntr_value,
                            delta_cntr_value,
                            sample_interval_seconds,
                            cntr_type,
                            instance_name,
                            {{isArtifact}} AS is_artifact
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
                            AND   counter_name IN ({{nameParams}})
                            AND   {{isWaitStatistics}}
                            WINDOW w AS (PARTITION BY object_name, counter_name, instance_name ORDER BY collection_time)
                        ) AS raw
                    ) AS flagged
                    GROUP BY counter_name, collection_time, object_name
                ) AS objects
                GROUP BY counter_name, collection_time
            ) AS collections
            GROUP BY counter_name, 2
            ORDER BY counter_name, 2
            """;
    }

    /// <summary>
    /// The distinct counter names collected for one server in the window, ordered by name, for the picker's population and pack fills.
    /// <para>#4234: memoized through <see cref="_distinctPerfmonCountersCache"/>, keyed on (server, window length) for
    /// <see cref="ViewerNameListCache.Ttl"/>, so the full-window DISTINCT runs at most once per 15 minutes rather than on every 1-minute
    /// auto-refresh. <paramref name="nowUtc"/> is the cache's clock seam, null for the wall clock.</para>
    /// </summary>
    public async Task<List<string>> GetDistinctPerfmonCountersAsync(
        int serverId, DateTime startUtc, DateTime endUtc, DateTime? nowUtc = null, CancellationToken cancellationToken = default)
    {
        var effectiveNow = nowUtc ?? DateTime.UtcNow;
        var windowLength = endUtc - startUtc;
        if (_distinctPerfmonCountersCache.TryGet(serverId, windowLength, endUtc, effectiveNow, out var cached))
        {
            return cached;
        }

        var items = new List<string>();

        await using var command = _dataSource.CreateCommand(DistinctPerfmonCountersSql);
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

        _distinctPerfmonCountersCache.Set(serverId, windowLength, endUtc, items, effectiveNow);
        return items;
    }

    /// <summary>
    /// The trend for every selected counter, grouped by name. An empty selection returns an empty map without touching the
    /// store.
    /// <para>Buckets to <see cref="TrendBudget.Chart"/>'s budget per series, so <c>seriesCount</c> is 1 (#4234). Points use
    /// <c>first_collection_time</c> only when every bucket of the call holds one collection, as
    /// <see cref="GetWaitStatsTrendsByTypesAsync"/> does.</para>
    /// </summary>
    public async Task<Dictionary<string, List<PerfmonTrendPoint>>> GetPerfmonTrendsByCountersAsync(
        int serverId, List<string> counterNames, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<string, List<PerfmonTrendPoint>>();
        if (counterNames.Count == 0)
        {
            return result;
        }

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(PerfmonTrendsSql(counterNames.Count));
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
        foreach (var counterName in counterNames)
        {
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = counterName });
        }
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(string CounterName, DateTime BucketStart, DateTime FirstCollectionTime, long? Value, long? DeltaValue, long? SampleIntervalSeconds, int? CntrType, long ArtifactsSetAside)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(7) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(6),
                /* NULL stays NULL here: a bucket whose every row was an artifact (#4476) is dropped below
                   rather than turned into a fabricated 0 — that decision needs to see the NULL. */
                reader.IsDBNull(2) ? null : reader.GetInt64(2),
                /* NULL stays NULL: a gauge's instance rows store no delta (V132), so the SUM is NULL, not 0. */
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                /* NULL stays NULL (#3540's third state); 0 is the marker and must not be manufactured from it. */
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                reader.GetInt64(8)));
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

            list.Add(new PerfmonTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.Value ?? 0,
                row.DeltaValue,
                row.SampleIntervalSeconds,
                row.CntrType,
                row.ArtifactsSetAside));
        }

        return result;
    }
}

/// <summary>
/// The chart-title arithmetic for <see cref="WaitStatisticsArtifact.ChartCaption"/> (#4476): the sum of
/// <see cref="PerfmonTrendPoint.ArtifactsSetAside"/> across every point of every plotted counter's trend. A static with no WPF
/// dependency, so it is unit-testable.
/// </summary>
public static class PerfmonChartArtifactSummary
{
    /// <summary>The total artifacts set aside across every plotted counter's points, for the counters
    /// actually plotted (<paramref name="plottedCounterNames"/>) — a counter present in
    /// <paramref name="trendsByCounter"/> but not plotted (an empty trend, #4234's guard) contributes
    /// nothing.</summary>
    public static long TotalArtifactsSetAside(
        IReadOnlyDictionary<string, List<PerfmonTrendPoint>> trendsByCounter, IEnumerable<string> plottedCounterNames)
    {
        long total = 0;
        foreach (var counterName in plottedCounterNames)
        {
            if (!trendsByCounter.TryGetValue(counterName, out var trend))
            {
                continue;
            }

            foreach (var point in trend)
            {
                total += point.ArtifactsSetAside;
            }
        }

        return total;
    }
}
