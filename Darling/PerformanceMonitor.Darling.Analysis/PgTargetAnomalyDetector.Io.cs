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
    /// The window's ms per data-file read per FIFTEEN-MINUTE sample: the per-identity reset-aware difference of
    /// <c>pg_io_stats</c> (<c>object_type = 'relation'</c>), then peak, average and count over the samples clearing the reads
    /// floor. Same quantity, grain and floor as the <c>pg_io_read_latency</c> baseline arm
    /// (<c>PgTargetBaselineProvider.Io.cs</c>).
    /// <para>Quarter-hour, not hour (#3691): one sample per hour-of-week bucket per week is too few for
    /// <c>BaselineMath.RestoreThreshold</c>, so anomalies would be judged against the hour-of-day collapse. The floor is
    /// <c>PgTargetScorer.IoBaselineBucketMinimumReads</c>, the literal 250 below, pinned equal by <c>PgTargetIoTests</c>.</para>
    /// <para><c>MAX(counter)</c> per sample is the identity's last value, as a counter is monotone within one
    /// <c>stats_reset</c> epoch. A step to another epoch (a reset, or another node, #13421) is no difference and drops one sample. Reads
    /// without a recorded time (<c>track_io_timing</c> off) are in no sample, so they cannot lower one (#13574), and the sample beside one
    /// is left out, as it can hold the switch (#13662).</para>
    /// </summary>
    public const string IoLatencyWindowSql = @"
WITH sampled AS (
    SELECT backend_type, context, stats_reset,
           date_bin('15 minutes', collection_time, TIMESTAMP '2000-01-01') AS sample_start,
           MAX(reads)        AS reads,
           MAX(read_time_ms) AS read_ms,
           MIN(collection_time) AS first_at
    FROM pg_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    AND   object_type = 'relation'
    GROUP BY backend_type, context, stats_reset, date_bin('15 minutes', collection_time, TIMESTAMP '2000-01-01')
),
deltas AS (
    SELECT sample_start,
           CASE WHEN stats_reset IS NOT DISTINCT FROM LAG(stats_reset) OVER series
                THEN reads - LAG(reads) OVER series END AS raw_reads,
           CASE WHEN stats_reset IS NOT DISTINCT FROM LAG(stats_reset) OVER series
                THEN read_ms - LAG(read_ms) OVER series END AS raw_read_ms
    FROM sampled
    WINDOW series AS (PARTITION BY backend_type, context ORDER BY sample_start, first_at)
),
per_sample AS (
    SELECT sample_start,
           (SUM(GREATEST(raw_reads, 0)) FILTER (WHERE raw_read_ms > 0))::DOUBLE PRECISION AS reads,
           (SUM(raw_read_ms) FILTER (WHERE raw_read_ms > 0))::DOUBLE PRECISION            AS read_ms
    FROM deltas
    WHERE raw_reads IS NOT NULL
    AND   (raw_reads > 0 OR raw_read_ms > 0)
    GROUP BY sample_start
),
settled AS (
    /* #13662: read_ms is NULL where no read has a time. The sample next to one can hold the switch, so it is not rated. */
    SELECT sample_start, reads, read_ms,
           LAG(read_ms, 1, 0::DOUBLE PRECISION) OVER steps IS NULL OR LEAD(read_ms, 1, 0::DOUBLE PRECISION) OVER steps IS NULL AS beside_untimed
    FROM per_sample
    WINDOW steps AS (ORDER BY sample_start)
),
rated AS (
    /* #3653 A8 option B: sample_start rides as collection_time so the shared per-hour tile key
       (WindowTiles.LocalHourSql / BaselineLocalClock.LocalCollectionTimeSql, binding $4..$6) applies. */
    SELECT sample_start AS collection_time, reads, read_ms / reads AS ms_per_read
    FROM settled
    WHERE NOT beside_untimed
    AND   reads >= 250 /* PgTargetScorer.IoBaselineBucketMinimumReads — the per-sample reads floor */
),
collected AS (
    /* #8293: every quarter-hour the collector wrote, so the coverage columns count collector instants; a sample
       under the reads floor, or the window's first, joins as NULL and is not a sample. */
    SELECT DISTINCT sample_start AS collection_time
    FROM sampled
)
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(ms_per_read) AS peak_ms_per_read,
       AVG(ms_per_read) AS avg_ms_per_read,
       COUNT(ms_per_read)         AS rated_samples,
       (array_agg(collection_time ORDER BY ms_per_read DESC NULLS LAST, collection_time DESC))[1] AS peak_sample,
       (array_agg(reads ORDER BY ms_per_read DESC NULLS LAST, collection_time DESC))[1]           AS peak_sample_reads,
       " + WindowTiles.CoverageColumnsSql + @"
FROM collected
LEFT JOIN rated USING (collection_time)
GROUP BY " + WindowTiles.LocalHourSql + @"
ORDER BY " + WindowTiles.LocalHourSql;

    /// <summary>
    /// <c>ANOMALY_PG_IO_LATENCY</c>: the window's peak quarter-hour read latency (from <c>pg_io_stats</c>) against the
    /// <c>pg_io_read_latency</c> bucket, graded by the shared deviation ramp (<c>PgTargetScorer.IsDeviationScoredAnomalyKey</c>).
    /// <para><see cref="AnomalyThresholds.PgIoLatencyFloorMs"/> is the magnitude bar on the trusted path (under it a
    /// deviation is fast storage's jitter). <see cref="AnomalyThresholds.PgIoLatencyFallbackMs"/> is the bar on an
    /// untrustworthy bucket, between the regular fact's WARNING and CRITICAL, so a young store's anomaly is never a finding
    /// the fact did not make. The fact carries <c>threshold_lineage = 1</c> (measured bars, #3691), overriding the helper's
    /// unmeasured stamp.</para>
    /// <para>Folds into <c>PG_IO_READ_LATENCY_MS</c> (<c>PgTargetFactKeys.AnomalyToFamilies</c>) as its first corroborator,
    /// with no amplifier arm of its own: the impact lives in the parent, which is never capped.</para>
    /// </summary>
    private async partial Task DetectIoAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            /* #3653 A8 option B: per-hour tiles against the tile's own (hour, dow) bucket, never-blind fallback to
               today's window-peak path when no tile scores. */
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.PgIoReadLatency, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            var tiles = new List<WindowTile>();
            /* peak_sample_reads has no home in WindowTile (a family-specific extra scalar, design §2's “worst tile”
               rule), so it rides beside the tile list keyed by the SAME row — one entry per tile, in read order. */
            var peakSampleReadsByTile = new List<double>();
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            using (var cmd = WindowCommand(IoLatencyWindowSql, connection, context))
            {
                /* #3653 A8 option B: the tiled read's GROUP BY key (WindowTiles.LocalHourSql) binds $4..$6 from the
                   ANALYSIS window's clock — WindowCommand only binds $1..$3, so the tile key's clock parameters
                   ride here, exactly as PgTargetBaselineProvider's keyed/robust arms bind them. */
                cmd.Parameters.AddWithValue(AsNaive(map.WindowClock.TransitionAtUtc));
                cmd.Parameters.AddWithValue(map.WindowClock.OffsetBeforeMinutes);
                cmd.Parameters.AddWithValue(map.WindowClock.OffsetAfterMinutes);

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    tiles.Add(WindowTiles.ReadTile(reader, localHourOrdinal: 0, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4));
                    peakSampleReadsByTile.Add(reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5)));
                }
            }

            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            /* The whole-window fallback's own peak-sample-reads: whichever tile's peak is the window peak (the
               later tile on a tie, matching WholeWindow's own tie rule). */
            var wholePeakSampleReads = 0.0;
            for (var i = 0; i < tiles.Count; i++)
                if (tiles[i].Peak >= whole.Peak)
                    wholePeakSampleReads = peakSampleReadsByTile[i];

            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgIoReadLatency), PgIoLatencyFloorMs, PgIoLatencyFallbackMs, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakMsPerRead;
            double avgMsPerRead;
            DateTime? peakSample;
            double peakSampleReads;
            long ratedSamples;

            if (tv is null)
            {
                /* Never-blind fallback: today's whole-window path against the start bucket. */
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.PgIoReadLatency, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;

                decision = AnomalyGate.EvaluateZScore(
                    baseline, whole.Peak, whole.Mean,
                    DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgIoReadLatency), PgIoLatencyFloorMs, PgIoLatencyFallbackMs, SigmaDisplayCap,
                    window: window);
                if (!decision.Fire) return;

                peakMsPerRead = whole.Peak;
                avgMsPerRead = whole.Mean;
                ratedSamples = whole.Samples;
                peakSample = whole.PeakTimeUtc;
                peakSampleReads = wholePeakSampleReads;
            }
            else
            {
                decision = tv.Value.Decision;
                baseline = tv.Value.Bucket;
                peakMsPerRead = tv.Value.Tile.Peak;
                avgMsPerRead = tv.Value.Tile.Mean;
                ratedSamples = tv.Value.Tile.Samples;
                peakSample = tv.Value.Tile.PeakTimeUtc;
                var worstIndex = tiles.FindIndex(t => t.LocalHour == tv.Value.Tile.LocalHour);
                peakSampleReads = worstIndex >= 0 ? peakSampleReadsByTile[worstIndex] : 0.0;
                if (!decision.Fire) return;
            }

            var metadata = ZScoreMetadata(baseline, decision, ratedSamples);
            /* measured (§B1): the two bars above were read off the fleet — see the summary. */
            metadata["threshold_lineage"] = 1;
            metadata["peak_ms_per_read"] = peakMsPerRead;
            metadata["avg_ms_per_read"] = avgMsPerRead;
            /* The quarter-hour sample the peak came from, the reads behind it, and the admission floor those reads
               cleared (PgTargetScorer.IoBaselineBucketMinimumReads — measured as an admission floor on 2026-09-20,
               §C5, stated on the constant with its consequence for the baseline tier; a sample-admission floor, not a
               grading bar, so the lineage stamp above is 1 for the measured fire bars and now for the floor too). */
            metadata["peak_sample_reads"] = peakSampleReads;
            metadata["peak_sample_ticks"] = peakSample?.Ticks ?? 0;
            metadata["bucket_reads_floor"] = PgTargetScorer.IoBaselineBucketMinimumReads;
            if (tv is { } verdict)
                WindowTiles.AddTileMetadata(metadata, verdict, tiles, map.WindowClock);

            anomalies.Add(new Fact
            {
                Source = AnomalySource,
                Key = PgTargetFactKeys.AnomalyIoLatency,
                Value = peakMsPerRead,
                ServerId = context.ServerId,
                Metadata = metadata,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] I/O latency anomaly detection failed: {Message}", ex.Message);
        }
    }
}
