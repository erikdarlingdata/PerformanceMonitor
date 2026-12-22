/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
    /// The window's per-day growth rate of <c>total_bytes</c> (peak, mean, count), computed by the same rules as the baseline arm in
    /// <c>PgTargetBaselineProvider.Growth.cs</c>. The read starts before the window so the first in-window sample has a predecessor,
    /// else a short window over an hourly series holds no delta. The peak-time sort ends
    /// <c>DESC NULLS LAST, collection_time DESC</c> (#4731). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// </summary>
    public const string DatabaseGrowthWindowSql = @"
WITH totals AS (
    SELECT DISTINCT ON (collection_time) collection_time, total_bytes
    FROM pg_database_size_stats
    WHERE server_id = $1 AND collection_time >= $2 - INTERVAL '2 hours' AND collection_time <= $3
    AND   total_bytes IS NOT NULL
    ORDER BY collection_time
),
sampled AS (
    SELECT collection_time,
           total_bytes - LAG(total_bytes) OVER series AS raw_growth_bytes,
           extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER series))) AS interval_sec
    FROM totals
    WINDOW series AS (ORDER BY collection_time)
),
rated AS (
    SELECT collection_time, GREATEST(raw_growth_bytes, 0)::DOUBLE PRECISION * 86400.0 / interval_sec AS bytes_per_day
    FROM sampled
    WHERE raw_growth_bytes IS NOT NULL
    AND   interval_sec > 0
    AND   collection_time >= $2
)
SELECT MAX(bytes_per_day) AS peak_bytes_per_day,
       AVG(bytes_per_day) AS mean_bytes_per_day,
       COUNT(*)           AS sample_count,
       (SELECT collection_time FROM rated ORDER BY bytes_per_day DESC NULLS LAST, collection_time DESC LIMIT 1) AS peak_at
FROM rated";

    /// <summary>
    /// <c>ANOMALY_PG_DATABASE_GROWTH</c>: the window's peak growth rate against the <c>pg_database_growth_bytes_per_day</c> bucket.
    /// Folds onto <c>PG_DATABASE_GROWTH</c>. Both bars are unmeasured (<c>threshold_lineage = 0</c>).
    /// <para>PAIR gate: hourly growth is spiky and a short window would fire on one COPY or index build, so the window MEAN must also
    /// clear the cutoff (trusted path) or the magnitude floor (fallback path).</para>
    /// <para>Silent when the instance total is NULL (a database the role may not size), the bucket has no samples or the window has no
    /// delta. A never-grown bucket is untrustworthy and takes the fallback path, so its first real load still fires.</para>
    /// </summary>
    private async partial Task DetectDatabaseGrowthAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var baseline = await _baselineProvider.GetBaselineAsync(
                context.ServerId, MetricNames.PgDatabaseGrowthBytesPerDay, context.TimeRangeStart, context.CancellationToken);
            if (baseline.SampleCount == 0) return;

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);
            using var cmd = WindowCommand(DatabaseGrowthWindowSql, connection, context);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var windowSamples = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2));
            if (windowSamples == 0) return;

            var peakPerDay = reader.IsDBNull(0) ? 0.0 : Convert.ToDouble(reader.GetValue(0));
            var meanPerDay = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
            var peakAt = reader.IsDBNull(3) ? (DateTime?)null : reader.GetDateTime(3);
            if (peakPerDay <= 0) return;

            var decision = AnomalyGate.EvaluateZScore(
                baseline, peakPerDay, meanPerDay,
                DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgDatabaseGrowthBytesPerDay), PgDatabaseGrowthFloorBytesPerDay, PgDatabaseGrowthFallbackBytesPerDay, SigmaDisplayCap,
                window: context.TimeRangeEnd - context.TimeRangeStart);
            if (!decision.Fire) return;

            /* unmeasured: both bars (see AnomalyThresholds) — the helper's default stamp, threshold_lineage = 0. */
            var metadata = ZScoreMetadata(baseline, decision, windowSamples);
            metadata["peak_bytes_per_day"] = peakPerDay;
            metadata["mean_bytes_per_day"] = meanPerDay;
            metadata["mean_sigma"] = decision.MeanSigma ?? 0.0;
            if (peakAt is { } at)
                metadata["peak_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalSeconds);

            anomalies.Add(new Fact
            {
                Source = AnomalySource,
                Key = PgTargetFactKeys.AnomalyDatabaseGrowth,
                Value = peakPerDay,
                ServerId = context.ServerId,
                Metadata = metadata,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] Database-growth anomaly detection failed: {Message}", ex.Message);
        }
    }
}
