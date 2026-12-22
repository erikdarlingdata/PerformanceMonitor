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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Analysis.Baselines.AnomalyThresholds;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetAnomalyDetector
{
    /// <summary>
    /// The CPU-burn window read is the text the <c>PG_CPU_BURN_CORES</c> fact is built from, so detector and fact share one
    /// differencing. Declared here so <c>PgTargetAnomalyTests</c>, which checks every <c>public const string ...Sql</c> on this type
    /// (PostgreSQL dialect, server-scoped, window-bound, collector tables only), covers it.
    /// </summary>
    public const string CpuBurnWindowSql = PgTargetFactCollector.PgTargetKernelCpuSql;

    /// <summary>
    /// #3653 A8 option B: <see cref="CpuBurnWindowSql"/> grouped by target-local hour, with the same upstream CTEs. The top query
    /// rides per tile, and a tiled verdict reports its own tile's. Binds <c>$4..$6</c> from the analysis window's clock.
    /// </summary>
    public const string CpuBurnTileWindowSql = @"
WITH ranked AS (
    SELECT
        collection_time,
        database_name,
        query_id,
        coalesce(exec_user_time_ms, 0)   AS user_ms_total,
        coalesce(exec_system_time_ms, 0) AS system_ms_total,
        coalesce(plan_cpu_time_ms, 0)    AS plan_ms_total,
        stats_since,
        DENSE_RANK() OVER (ORDER BY collection_time) AS k
    FROM pg_kernel_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   query_id IS NOT NULL
),
series AS (
    SELECT
        collection_time,
        database_name,
        query_id,
        user_ms_total,
        system_ms_total,
        plan_ms_total,
        stats_since,
        k,
        LAG(k)               OVER identity AS prev_k,
        LAG(collection_time) OVER identity AS prev_time,
        LAG(user_ms_total)   OVER identity AS prev_user,
        LAG(system_ms_total) OVER identity AS prev_system,
        LAG(plan_ms_total)   OVER identity AS prev_plan,
        LAG(stats_since)     OVER identity AS prev_since
    FROM ranked
    WINDOW identity AS (PARTITION BY database_name, query_id ORDER BY collection_time)
),
deltas AS (
    SELECT
        collection_time,
        database_name,
        query_id,
        extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', prev_time))) AS interval_sec,
        (stats_since IS DISTINCT FROM prev_since OR user_ms_total < prev_user) AS reset_here,
        CASE WHEN stats_since IS DISTINCT FROM prev_since OR user_ms_total < prev_user
             THEN user_ms_total   ELSE user_ms_total   - prev_user   END AS user_ms,
        CASE WHEN stats_since IS DISTINCT FROM prev_since OR user_ms_total < prev_user
             THEN system_ms_total ELSE system_ms_total - prev_system END AS system_ms,
        CASE WHEN stats_since IS DISTINCT FROM prev_since OR user_ms_total < prev_user
             THEN plan_ms_total   ELSE GREATEST(plan_ms_total - prev_plan, 0) END AS plan_ms
    FROM series
    WHERE prev_k = k - 1
),
rated AS (
    SELECT *
    FROM deltas
    WHERE interval_sec > 0
),
per_collection AS (
    SELECT
        collection_time,
        interval_sec,
        SUM(user_ms)   AS user_ms,
        SUM(system_ms) AS system_ms,
        SUM(plan_ms)   AS plan_ms,
        (SUM(user_ms) + SUM(system_ms) + SUM(plan_ms)) / (interval_sec * 1000.0) AS cores_busy
    FROM rated
    GROUP BY collection_time, interval_sec
),
by_query AS (
    SELECT " + WindowTiles.LocalHourSql + @" AS local_hour, database_name, query_id, SUM(user_ms + system_ms + plan_ms) AS cpu_ms,
           ROW_NUMBER() OVER (PARTITION BY " + WindowTiles.LocalHourSql + @" ORDER BY SUM(user_ms + system_ms + plan_ms) DESC, query_id) AS rk
    FROM rated
    GROUP BY " + WindowTiles.LocalHourSql + @", database_name, query_id
),
collected AS (
    /* #8293: every collection the collector wrote, so the coverage columns count collector instants; a collection
       without a rated delta joins as NULL and is not a sample. */
    SELECT DISTINCT collection_time
    FROM pg_kernel_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
)
SELECT local_hour,
       MAX(cores_busy) AS peak_cores_busy,
       AVG(cores_busy) AS mean_cores_busy,
       CAST(count(cores_busy) AS integer) AS rated_samples,
       (array_agg(collection_time ORDER BY cores_busy DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       (SELECT query_id FROM by_query AS b WHERE b.local_hour = tiled.local_hour AND b.rk = 1) AS top_query_id,
       " + WindowTiles.CoverageColumnsSql + @"
FROM (SELECT " + WindowTiles.LocalHourSql + @" AS local_hour, collection_time, cores_busy FROM collected LEFT JOIN per_collection USING (collection_time)) AS tiled
GROUP BY local_hour
ORDER BY 1";

    /// <summary>
    /// <c>ANOMALY_PG_CPU_BURN</c>: cores busy against the <c>pg_cpu_burn_cores</c> bucket through the shared gate. /* filled by lane 28 */
    /// Each local hour is judged against its own bucket, with a whole-window fallback. Floor and fallback bar are
    /// unmeasured (Aurora has no <c>pg_stat_kcache</c>), hence <c>threshold_lineage = 0</c>. No absolute bar: no core count is
    /// collected. It grades <c>PG_CPU_BURN_CORES</c>, folds onto it and lifts <c>PG_CPU_DECOMPOSITION</c> when both fire.
    /// <para>Pair gate (#3653): the mean must clear too (same cutoff, or the floor on the fallback path), because a cores-busy
    /// series is spiky and one hot collection would fire on the peak alone. A zero-history bucket judges the peak alone.</para>
    /// </summary>
    private async partial Task DetectCpuBurnAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            /* #3653 A8 option B: per-hour tiles against the tile's own (hour, dow) bucket, never-blind fallback to
               today's window-peak path when no tile scores. */
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.PgCpuBurnCores, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            var tiles = new List<WindowTile>();
            /* top_query_id has no home in WindowTile (a family-specific extra scalar, design's "worst tile" rule),
               so it rides beside the tile list keyed by the tile's own LocalHour. */
            var topQueryIdByTile = new Dictionary<DateTime, double>();

            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            {
                using var cmd = WindowCommand(CpuBurnTileWindowSql, connection, context);
                /* #3653 A8 option B (lane L3c): the tiled read's GROUP BY key (WindowTiles.LocalHourSql) binds
                   $4..$6 from the ANALYSIS window's clock — bound here, not in PgTargetAnomalyDetector.cs, per this
                   lane's brief. WindowCommand only binds $1..$3, so this family silently never fired live (lesson 1)
                   until this fix. */
                cmd.Parameters.AddWithValue(AsNaive(map.WindowClock.TransitionAtUtc));
                cmd.Parameters.AddWithValue(map.WindowClock.OffsetBeforeMinutes);
                cmd.Parameters.AddWithValue(map.WindowClock.OffsetAfterMinutes);

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    var tile = WindowTiles.ReadTile(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4);
                    tiles.Add(tile);
                    if (!reader.IsDBNull(5))
                        topQueryIdByTile[tile.LocalHour] = Convert.ToDouble(reader.GetValue(5));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0 || whole.Peak <= 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgCpuBurnCores), PgCpuBurnCoresFloor, PgCpuBurnCoresFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakCores, meanCores;
            long ratedSamples;
            double? topQueryId;

            if (tv is null)
            {
                /* Never-blind fallback: today's whole-window path against the start bucket. */
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.PgCpuBurnCores, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;

                decision = AnomalyGate.EvaluateZScore(
                    baseline, whole.Peak, whole.Mean,
                    DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgCpuBurnCores), PgCpuBurnCoresFloor, PgCpuBurnCoresFallback, SigmaDisplayCap,
                    window: window);
                if (!decision.Fire) return;

                peakCores = whole.Peak;
                meanCores = whole.Mean;
                ratedSamples = whole.Samples;
                /* The whole-window fallback's top query: the WORST tile's own value — there is no whole-window
                   aggregate for a scalar WindowTiles.WholeWindow does not carry. */
                topQueryId = topQueryIdByTile.Count > 0 ? topQueryIdByTile.Values.Max() : null;
            }
            else
            {
                decision = tv.Value.Decision;
                baseline = tv.Value.Bucket;
                peakCores = tv.Value.Tile.Peak;
                meanCores = tv.Value.Tile.Mean;
                ratedSamples = tv.Value.Tile.Samples;
                topQueryId = topQueryIdByTile.TryGetValue(tv.Value.Tile.LocalHour, out var top) ? top : null;
                if (!decision.Fire) return;
            }

            /* unmeasured: both bars (see AnomalyThresholds) — the helper's default stamp, threshold_lineage = 0. */
            var metadata = ZScoreMetadata(baseline, decision, ratedSamples);
            metadata["peak_cores_busy"] = peakCores;
            metadata["mean_cores_busy"] = meanCores;
            metadata["mean_sigma"] = decision.MeanSigma ?? 0.0;
            if (topQueryId is { } topId)
                metadata[PgTargetScorer.KernelTopQueryIdKey] = topId;
            /* The ratio the advice states ("4.2 cores busy against a routine of 1.1 for this hour"): peak over the
               bucket's robust centre — the median when the bucket has one, the mean otherwise — the same centre the
               deviation prose names, so the sentence's two numbers agree. Stamped only when the centre is a number
               to divide by. */
            var centre = baseline.Median > 0 ? baseline.Median : baseline.Mean;
            if (centre > 0)
                metadata["baseline_ratio"] = peakCores / centre;
            if (tv is { } verdict)
                WindowTiles.AddTileMetadata(metadata, verdict, tiles, map.WindowClock);

            anomalies.Add(new Fact
            {
                Source = AnomalySource,
                Key = PgTargetFactKeys.AnomalyCpuBurn,
                Value = peakCores,
                ServerId = context.ServerId,
                Metadata = metadata,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] CPU-burn anomaly detection failed: {Message}", ex.Message);
        }
    }
}
