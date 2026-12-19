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
    /// The window's autovacuum worker busy share per sample — peak, mean and count — at the SAME grain and under the SAME rules as
    /// the <c>pg_autovacuum_workers</c> baseline arm (<c>PgTargetBaselineProvider.Maintenance.cs</c>): a sample is every row with one
    /// <c>collection_time</c>, its share is <c>workers_running</c> over <c>max_workers</c> (a NULL-pid row is an idle sample, share 0),
    /// and a sample with <c>readable</c> false or no positive <c>max_workers</c> is left out, never read as zero. The peak sample's
    /// time rides along for the advice's age clause. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC); the tiled read's
    /// local-hour key binds <c>$4..$6</c> from the analysis window's clock (<see cref="WindowTiles.LocalHourSql"/>).
    /// </summary>
    public const string MaintenanceShapeWindowSql = @"
WITH samples AS (
    SELECT collection_time,
           max(workers_running) AS running,
           max(max_workers) AS maxw,
           bool_and(readable IS DISTINCT FROM false) AS readable
    FROM pg_autovacuum_workers
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    GROUP BY collection_time
),
per_capture AS (
    SELECT collection_time, LEAST(running::DOUBLE PRECISION / maxw, 1.0) AS busy_share
    FROM samples
    WHERE readable
    AND   maxw > 0
    AND   running IS NOT NULL
)
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(busy_share) AS peak_busy_share,
       AVG(busy_share) AS avg_busy_share,
       COUNT(*)        AS sample_count,
       (array_agg(collection_time ORDER BY busy_share DESC NULLS LAST, collection_time DESC))[1] AS peak_minute,
       " + WindowTiles.CoverageColumnsSql + @"
FROM per_capture
GROUP BY " + WindowTiles.LocalHourSql + @"
ORDER BY " + WindowTiles.LocalHourSql;

    /// <summary>
    /// <c>ANOMALY_PG_MAINTENANCE_SHAPE_SHIFT</c> (#12132, <see cref="PgTargetFactKeys.MaintenanceShapeShift"/>): the window's busy share of
    /// the <c>autovacuum_max_workers</c> slots against the <c>pg_autovacuum_workers</c> bucket for the same hour of the week — the z-score
    /// shape, graded by the shared deviation ramp (registered in <c>PgTargetScorer.IsDeviationScoredAnomalyKey</c>). Folds onto
    /// <c>PG_AUTOVACUUM_WORKERS_SATURATED</c>. The body is the blocking detector's: its own <c>try</c> / <c>catch</c> fence, the per-hour
    /// tiles scored against their own (hour, day) bucket with a whole-window fallback when no tile scores, the token on every call,
    /// <c>threshold_lineage = 0</c> on the fact (both bars unmeasured, <see cref="PgAutovacuumShareFloor"/> and
    /// <see cref="PgAutovacuumShareFallback"/>).
    ///
    /// <para><b>The PAIR gate.</b> Like blocking, the window's MEAN share must clear the cutoff beside its peak, so one sample with
    /// every slot busy in a quiet window is not "the workers were busier than this hour usually sees".</para>
    ///
    /// <para><b>Silent by design</b> when the bucket has no samples (no readable sample in the last 30 days, or the table is
    /// younger than the collector), when the window has none (every sample unreadable, or none taken), and below
    /// <see cref="PgAutovacuumShareFloor"/>: an idle server's share is near zero on both sides, and a share that never reaches half
    /// the slots is ordinary vacuum traffic. A store before V379 raises 42P01, which the fence below logs like any detector failure.</para>
    /// </summary>
    private async Task DetectMaintenanceShapeAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.PgAutovacuumWorkers, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            var tiles = new List<WindowTile>();
            var peakMinuteByTile = new List<DateTime?>();
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            using (var cmd = WindowCommand(MaintenanceShapeWindowSql, connection, context))
            {
                cmd.Parameters.AddWithValue(AsNaive(map.WindowClock.TransitionAtUtc));
                cmd.Parameters.AddWithValue(map.WindowClock.OffsetBeforeMinutes);
                cmd.Parameters.AddWithValue(map.WindowClock.OffsetAfterMinutes);

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3));
                    peakMinuteByTile.Add(reader.IsDBNull(4) ? (DateTime?)null : reader.GetDateTime(4));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgAutovacuumWorkers), PgAutovacuumShareFloor, PgAutovacuumShareFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakShare;
            double avgShare;
            long windowSamples;
            DateTime? peakMinute;

            if (tv is null)
            {
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.PgAutovacuumWorkers, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;

                decision = AnomalyGate.EvaluateZScore(
                    baseline, whole.Peak, whole.Mean,
                    DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgAutovacuumWorkers), PgAutovacuumShareFloor, PgAutovacuumShareFallback, SigmaDisplayCap,
                    window: window);
                if (!decision.Fire) return;

                peakShare = whole.Peak;
                avgShare = whole.Mean;
                windowSamples = whole.Samples;
                peakMinute = whole.PeakTimeUtc;
            }
            else
            {
                decision = tv.Value.Decision;
                baseline = tv.Value.Bucket;
                peakShare = tv.Value.Tile.Peak;
                avgShare = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
                var worstIndex = tiles.FindIndex(t => t.LocalHour == tv.Value.Tile.LocalHour);
                peakMinute = worstIndex >= 0 ? peakMinuteByTile[worstIndex] : null;
                if (!decision.Fire) return;
            }

            /* unmeasured: both bars (see AnomalyThresholds) — the helper's default stamp, threshold_lineage = 0. */
            var metadata = ZScoreMetadata(baseline, decision, windowSamples);
            metadata["peak_busy_share"] = peakShare;
            metadata["avg_busy_share"] = avgShare;
            metadata["mean_sigma"] = decision.MeanSigma ?? 0.0;
            if (peakMinute is { } at)
                metadata["peak_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalSeconds);
            if (tv is { } verdict)
                WindowTiles.AddTileMetadata(metadata, verdict, tiles, map.WindowClock);

            anomalies.Add(new Fact
            {
                Source = AnomalySource,
                Key = PgTargetFactKeys.MaintenanceShapeShift,
                Value = peakShare,
                ServerId = context.ServerId,
                Metadata = metadata,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] Maintenance-shape anomaly detection failed: {Message}", ex.Message);
        }
    }
}
