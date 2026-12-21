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
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One point on a selected wait type's trend line. The per-second rate divides this interval's <c>delta_wait_time_ms</c>
/// by the row's <c>sample_interval_seconds</c>, or for pre-V127 rows by the seconds since the previous collection
/// (<c>LAG</c> per type). A row whose interval is unknowable is not a point (#3540). Shape matches Lite's <c>WaitStatsTrendPoint</c>.
/// </summary>
public sealed record WaitStatsTrendPoint(
    DateTime CollectionTime,
    double WaitTimeMsPerSecond,
    double SignalWaitTimeMsPerSecond,
    double AvgMsPerWait);

public sealed partial class ViewerDataService
{
    /// <summary>#4234: TTL memoization for <see cref="GetDistinctWaitTypesAsync"/> — see its remarks.</summary>
    private readonly ViewerNameListCache _distinctWaitTypesCache = new();

    /// <summary>
    /// The wait-type picker's population: every wait_type collected over the window, heaviest total delta wait first
    /// (the picker's checked-to-top order and "Top Waits" fill rely on it). Reads the <c>v_wait_stats</c> view.
    /// <para>A wait stored under two spellings is one name (#4884): older stores hold a trailing-space spelling.
    /// The read sums per stored spelling, then merges on <c>rtrim(wait_type)</c> so the <c>rtrim</c> runs once per group.
    /// <see cref="WaitTrendsSql"/> matches both spellings.</para>
    /// $1 server_id, $2 window start, $3 window end (all naive UTC).
    /// </summary>
    public const string DistinctWaitTypesSql = """
        SELECT
            rtrim(wait_type) AS wait_type,
            SUM(total_delta) AS total_delta
        FROM
        (
            SELECT
                wait_type,
                SUM(delta_wait_time_ms) AS total_delta
            FROM v_wait_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY wait_type
        ) AS per_spelling
        GROUP BY rtrim(wait_type)
        ORDER BY SUM(total_delta) DESC
        """;

    /// <summary>
    /// The per-second trend for all selected wait types in one query, bucketed per type (#4234). The <c>LAG</c> window
    /// is partitioned by wait_type. The <c>wait_type IN (...)</c> list takes <c>$4</c> onward and the bucket width is the
    /// last parameter, so the list's numbering does not shift. <paramref name="waitTypeCount"/> = 0 is a bug
    /// <see cref="GetWaitStatsTrendsByTypesAsync"/> guards.
    /// <para>A bucket's rate is its summed wait over its summed rated seconds, never an average of per-collection rates,
    /// and a bucket with no rated collection is dropped (<c>HAVING</c>). <c>avg_ms_per_wait</c> follows the same rule and
    /// is guarded explicitly because Postgres raises <c>division_by_zero</c> when every rated collection logged zero waiting
    /// tasks. Twin: <c>DarlingDataReader.WaitTrendBucketedSql</c> (#3960).</para>
    /// <para>A wait stored under two spellings is one series (#4884). The <c>IN</c> list names each wait as <c>$n</c> and
    /// <c>$n || ' '</c>, and the <c>LAG</c> partition and bucket grouping key on <c>rtrim(wait_type)</c>.</para>
    /// <para><c>first_collection_time</c> and <c>collection_count</c> (over every row in <c>rated</c>) let the caller tell a
    /// singleton bucket from a merged one, see <c>GetWaitStatsTrendsByTypesAsync</c>.</para>
    /// $1 server_id, $2/$3 window (naive UTC), $4.. wait types, last $ the bucket width in minutes.
    /// </summary>
    public static string WaitTrendsSql(int waitTypeCount)
    {
        var typeParams = string.Join(", ", Enumerable.Range(0, waitTypeCount).Select(i => "$" + (i + 4) + ", $" + (i + 4) + " || ' '"));
        var widthParam = "$" + (waitTypeCount + 4);
        return $$"""
            WITH raw AS
            (
                SELECT
                    rtrim(wait_type) AS wait_type,
                    collection_time,
                    delta_wait_time_ms,
                    delta_signal_wait_time_ms,
                    delta_waiting_tasks,
                    /* #3540: the STORED interval where the row has one. 0 is the calculator's "no delta
                       knowable" marker and becomes NULL through NULLIF, so the rates are NULL and the reader
                       drops the row — a missing sample, never the confident 0.00 ms/sec a restart used to
                       render. NULL (a pre-V127 row) falls back to the LAG this read always used. */
                    CASE WHEN sample_interval_seconds IS NULL
                         THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (PARTITION BY rtrim(wait_type) ORDER BY collection_time))))
                         ELSE NULLIF(sample_interval_seconds, 0)
                    END AS interval_seconds
                FROM v_wait_stats
                WHERE server_id = $1
                /* A pre-V127 row takes its interval from the row before it, so the row stamped on $2 is read as that predecessor only:
                   the read below drops it, and every row it returns was collected in ($2, $3]. */
                AND   collection_time >= $2
                AND   collection_time <= $3
                AND   wait_type IN ({{typeParams}})
            ),
            rated AS
            (
                SELECT
                    wait_type,
                    collection_time,
                    CASE WHEN interval_seconds > 0 THEN delta_wait_time_ms END AS rated_wait_ms,
                    CASE WHEN interval_seconds > 0 THEN delta_signal_wait_time_ms END AS rated_signal_ms,
                    CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds,
                    CASE WHEN interval_seconds > 0 THEN delta_waiting_tasks END AS rated_tasks
                FROM raw
                WHERE collection_time > $2
            )
            SELECT
                wait_type,
                GREATEST(date_bin(CAST({{widthParam}} AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                CAST(SUM(rated_wait_ms) AS DOUBLE PRECISION) / SUM(rated_seconds) AS wait_time_ms_per_second,
                CAST(SUM(rated_signal_ms) AS DOUBLE PRECISION) / SUM(rated_seconds) AS signal_wait_time_ms_per_second,
                CASE WHEN SUM(rated_tasks) > 0 THEN CAST(SUM(rated_wait_ms) AS DOUBLE PRECISION) / SUM(rated_tasks) ELSE 0 END AS avg_ms_per_wait,
                MIN(collection_time) AS first_collection_time,
                COUNT(*) AS collection_count
            FROM rated
            GROUP BY wait_type, 2
            HAVING COUNT(rated_seconds) > 0
            ORDER BY wait_type, 2
            """;
    }

    /// <summary>
    /// The distinct wait types collected in the window, heaviest total delta wait first, for the picker's population and default selection.
    /// <para>#4234: memoized in <see cref="_distinctWaitTypesCache"/> keyed on (server, window length) for
    /// <see cref="ViewerNameListCache.Ttl"/>, so the full-window DISTINCT does not run on every auto-refresh.
    /// <paramref name="nowUtc"/> is the cache's clock seam, null uses the wall clock.</para>
    /// </summary>
    public async Task<List<string>> GetDistinctWaitTypesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, DateTime? nowUtc = null, CancellationToken cancellationToken = default)
    {
        var effectiveNow = nowUtc ?? DateTime.UtcNow;
        var windowLength = endUtc - startUtc;
        if (_distinctWaitTypesCache.TryGet(serverId, windowLength, endUtc, effectiveNow, out var cached))
        {
            return cached;
        }

        var items = new List<string>();

        await using var command = _dataSource.CreateCommand(DistinctWaitTypesSql);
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

        _distinctWaitTypesCache.Set(serverId, windowLength, endUtc, items, effectiveNow);
        return items;
    }

    /// <summary>
    /// The per-second (and avg-per-wait) trend for every selected wait type in one query, grouped by type.
    /// An empty selection returns an empty map without a store read.
    /// <para>#4234: buckets to <see cref="TrendBudget.Chart"/>'s point budget per series, so <c>seriesCount</c> into
    /// <see cref="TrendBuckets.AutoMinutes"/> is always 1.</para>
    /// <para>When every bucket in the call holds exactly one collection (<c>collection_count</c> from <see cref="WaitTrendsSql"/>),
    /// each point is stamped at its <c>first_collection_time</c>, so a raw point keeps its own timestamp. One merged bucket
    /// anywhere keeps <c>bucket_start</c> throughout, like the MCP twins.</para>
    /// </summary>
    public async Task<Dictionary<string, List<WaitStatsTrendPoint>>> GetWaitStatsTrendsByTypesAsync(
        int serverId, List<string> waitTypes, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<string, List<WaitStatsTrendPoint>>();
        if (waitTypes.Count == 0)
        {
            return result;
        }

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(WaitTrendsSql(waitTypes.Count));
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
        foreach (var waitType in waitTypes)
        {
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = waitType });
        }
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(string WaitType, DateTime BucketStart, DateTime FirstCollectionTime, double Rate, double Signal, double Avg)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A NULL rate is an unknowable interval (#3540): the row is dropped, not read as 0. */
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
                reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4)));
        }

        foreach (var row in rows)
        {
            if (!result.TryGetValue(row.WaitType, out var list))
            {
                list = new List<WaitStatsTrendPoint>();
                result[row.WaitType] = list;
            }

            list.Add(new WaitStatsTrendPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.Rate,
                row.Signal,
                row.Avg));
        }

        return result;
    }
}
