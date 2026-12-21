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
/// One point on a selected perfmon counter's trend line: the raw counter value and the per-interval delta, both summed across the
/// counter's instances at each collection_time, plus the wall-clock seconds that delta covers. The interval is MAX, not SUM, because
/// it is one measured sweep gap repeated per instance (#2234). The picker plots <see cref="DeltaValue"/> through the interval
/// (<see cref="PerformanceMonitor.Common.DeltaSeriesShaping"/>, #3653 A7): a rate counter's delta divided by it, an unknowable point
/// (interval 0) as a line break. The interval is nullable under the three-state rule (#3540): <c>0</c> is "no delta knowable",
/// <c>null</c> a row that never stored one, <c>n</c> the measured gap. Copied from Lite's <c>PerfmonTrendPoint</c>.
/// <para><see cref="CntrType"/> (V132) is the counter's stored DMV type when every instance row summed into the point agrees on one,
/// else null (a pre-rung row, or the wait-statistics family whose instances mix a rate, a gauge and an average). The chart classifies
/// by it and uses the #3702 name proxy only for a null. <see cref="DeltaValue"/> is nullable too: a gauge's instance rows store no
/// delta, so their SUM is NULL and must not read as 0. <see cref="Value"/> is the gauge's reading and what a Level series plots.</para>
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
    /// The trend for all selected counters in one query, grouped by counter name and collection_time (Lite's batched
    /// <c>GetPerfmonTrendsByCountersAsync</c>). The <c>counter_name IN (...)</c> list is built from <c>$4</c> onward. The two <c>SUM</c>
    /// aggregates are CAST to bigint because Postgres' <c>SUM(bigint)</c> is numeric and the typed <c>GetInt64</c> reader throws on it.
    /// A <paramref name="counterCount"/> of 0 is prevented by the <see cref="GetPerfmonTrendsByCountersAsync"/> guard.
    /// <para>The type column (V132) is a type only where every instance row summed into the point agrees on one. The per-object layer
    /// carries <c>MIN(cntr_type)</c> and <c>MAX(cntr_type)</c> and the per-collection layer compares them across the objects, so a mixed
    /// sum (the wait-statistics object's instances are a rate, a gauge and an average under one counter name) is not classified by
    /// whichever instance sorts first. A NULL type falls to the name proxy in the chart. The type expression and the
    /// <c>NOT is_artifact</c> per-object arms (#4476) match Lite's batched and bucketed reads. Lite's single-counter
    /// <c>GetPerfmonTrendAsync</c> omits the filter.</para>
    /// <para>#4234: the per-collection SUM is re-aggregated into <c>date_bin</c> buckets, generalizing
    /// <c>DarlingTrendReader.PerfmonTrendBucketedSql</c> (the MCP <c>get_perfmon_trend</c> twin, #3960) to many counters.
    /// <c>Value</c> is the bucket's rounded gauge average. <c>DeltaValue</c> and <c>SampleIntervalSeconds</c> are summed only over rated
    /// collections (stored interval &gt; 0), so their quotient is summed deltas over summed intervals, and both are NULL for a bucket with no
    /// rated collection, which <c>DeltaSeriesShaping.Shape</c> reads as a line break. There is no peak column because neither perfmon
    /// chart plots one. The width is the trailing parameter so the counter list's numbering does not shift. <c>first_collection_time</c>
    /// and <c>collection_count</c> let <c>GetPerfmonTrendsByCountersAsync</c> tell a singleton bucket from a merged one.</para>
    /// <para>#4476: a raw-row layer under the per-collection SUM carries <c>lag</c>/<c>lead</c> of <c>cntr_value</c> per instance
    /// (partitioned by object_name, counter_name and instance_name, since this read covers several counter names) so
    /// <see cref="WaitStatisticsArtifact.ArtifactPredicateSql"/> can spot an isolated single-sample artifact (a wait-statistics gauge
    /// instance whose one collection reads its lifetime cumulative count) before the instances are summed. A C# check on the summed point
    /// cannot see the one spiking instance. Artifact rows are left out of the <c>cntr_value</c> and <c>delta_cntr_value</c> SUMs through
    /// <c>FILTER (WHERE NOT is_artifact)</c>, while the MAX interval and the type rule read every row. The per-collection layer counts the
    /// rows set aside and the bucket layer sums that into <c>artifacts_set_aside</c>, appended last so ordinals 0-7 do not move. A bucket
    /// whose every row was an artifact has a NULL <c>cntr_value</c> and a positive count, and <see cref="GetPerfmonTrendsByCountersAsync"/>
    /// drops it rather than plot a 0.</para>
    /// <para>The raw-row layer is a <c>UNION ALL</c> (#4476): the lag/lead window opens only on rows
    /// <see cref="WaitStatisticsArtifact.ObjectNameSuffixMatchSql"/> lets through and the other counters carry a plain
    /// <c>false AS is_artifact</c>. Windowing every row sorted rows that can never be an artifact and pushed the planner off its index
    /// scan onto a parallel seq scan. Same shape as the MCP twin's <c>PerfmonTrendSql</c>.</para>
    /// <para>The point is built per object first. An object whose instances include <c>_Total</c> (Databases, Locks) contributes that row
    /// alone, since adding the other instances doubles it, and an object without one contributes the sum of its instances. The
    /// per-collection layer then sums the objects, so a counter name two objects share (#7416) keeps both objects' rows. The interval is
    /// MAX at both layers and the artifact count sums up through them.</para>
    /// $1 server_id, $2/$3 window (naive UTC), $4.. counter names, last $ the bucket width in minutes.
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
    /// The value and delta trend for every selected counter in one query, grouped by counter name. An empty selection returns an empty map
    /// without touching the store.
    /// <para>#4234: buckets to <see cref="TrendBudget.Chart"/>'s point budget per series, so <c>seriesCount</c> is always 1 into
    /// <see cref="TrendBuckets.AutoMinutes"/>.</para>
    /// <para>The singleton-bucket rule of <see cref="GetWaitStatsTrendsByTypesAsync"/>: only when every bucket of the whole call holds one
    /// collection are points stamped at <c>first_collection_time</c>. One merged bucket anywhere keeps <c>bucket_start</c> throughout.</para>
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
