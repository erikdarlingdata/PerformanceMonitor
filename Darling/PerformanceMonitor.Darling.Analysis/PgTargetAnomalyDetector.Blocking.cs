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
    /// The window's blocked sessions per <c>pg_blocking</c> capture at the same grain and zero rule as the <c>pg_blocked_sessions</c>
    /// baseline (<c>PgTargetBaselineProvider.Blocking.cs</c>): each minute with a SUCCESS run is a sample, zero without edges, so the
    /// #3653 pair gate compares like with like. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// </summary>
    public const string BlockedSessionsWindowSql = @"
WITH looked AS (
    SELECT DISTINCT date_bin('1 minute', collection_time, TIMESTAMP '2000-01-01') AS minute
    FROM collection_log
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    AND   collector_name = 'pg_blocking'
    AND   status = 'SUCCESS'
),
blocked AS (
    SELECT date_bin('1 minute', collection_time, TIMESTAMP '2000-01-01') AS minute,
           COUNT(DISTINCT blocked_pid)::DOUBLE PRECISION AS blocked_sessions
    FROM pg_blocking_edges
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    AND   blocked_pid IS NOT NULL
    GROUP BY date_bin('1 minute', collection_time, TIMESTAMP '2000-01-01')
),
per_capture AS (
    /* #3653 A8 option B: the minute rides as collection_time so the shared per-hour tile key
       (WindowTiles.LocalHourSql / BaselineLocalClock.LocalCollectionTimeSql, binding $4..$6) applies. */
    SELECT coalesce(b.minute, l.minute)     AS collection_time,
           coalesce(b.blocked_sessions, 0)  AS blocked_sessions
    FROM looked AS l
    FULL OUTER JOIN blocked AS b ON b.minute = l.minute
)
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(blocked_sessions) AS peak_blocked_sessions,
       AVG(blocked_sessions) AS avg_blocked_sessions,
       COUNT(*)              AS sample_count,
       (array_agg(collection_time ORDER BY blocked_sessions DESC NULLS LAST, collection_time DESC))[1] AS peak_minute,
       " + WindowTiles.CoverageColumnsSql + @"
FROM per_capture
GROUP BY " + WindowTiles.LocalHourSql + @"
ORDER BY " + WindowTiles.LocalHourSql;

    /// <summary>
    /// <c>ANOMALY_PG_BLOCKING</c>: the window's blocked sessions per capture against the <c>pg_blocked_sessions</c> bucket, graded
    /// by the shared deviation ramp. Folds onto <c>PG_BLOCKING_CHAIN</c>. Both bars are unmeasured.
    ///
    /// <para>Uses the peak-and-mean pair gate: one lock handoff caught mid-flight is a spike against zeros, so the mean must also
    /// clear the cutoff (or the fallback floor). A short storm in a long window may not fire here, but <c>PG_BLOCKING_CHAIN</c>
    /// still grades it.</para>
    ///
    /// <para>Silent when the bucket or the window has no samples. A bucket of only zeros is untrustworthy
    /// (<c>EffectiveStdDev</c>) and takes the absolute-fallback path, so a never-blocking server's first storm can still fire.</para>
    /// </summary>
    private async partial Task DetectBlockingAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            /* #3653 A8 option B: per-hour tiles against the tile's own (hour, dow) bucket, never-blind fallback to
               today's window-peak path when no tile scores. */
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.PgBlockedSessions, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            var tiles = new List<WindowTile>();
            var peakMinuteByTile = new List<DateTime?>();
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            using (var cmd = WindowCommand(BlockedSessionsWindowSql, connection, context))
            {
                /* #3653 A8 option B: the tiled read's GROUP BY key (WindowTiles.LocalHourSql) binds $4..$6 from the
                   ANALYSIS window's clock — WindowCommand only binds $1..$3. */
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
                DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgBlockedSessions), PgBlockedSessionsFloor, PgBlockedSessionsFallback, SigmaDisplayCap,
                window);

            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;
            double peakBlocked;
            double avgBlocked;
            long windowSamples;
            DateTime? peakMinute;

            if (tv is null)
            {
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.PgBlockedSessions, context.TimeRangeStart, context.CancellationToken);
                if (baseline.SampleCount == 0) return;

                decision = AnomalyGate.EvaluateZScore(
                    baseline, whole.Peak, whole.Mean,
                    DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgBlockedSessions), PgBlockedSessionsFloor, PgBlockedSessionsFallback, SigmaDisplayCap,
                    window: window);
                if (!decision.Fire) return;

                peakBlocked = whole.Peak;
                avgBlocked = whole.Mean;
                windowSamples = whole.Samples;
                peakMinute = whole.PeakTimeUtc;
            }
            else
            {
                decision = tv.Value.Decision;
                baseline = tv.Value.Bucket;
                peakBlocked = tv.Value.Tile.Peak;
                avgBlocked = tv.Value.Tile.Mean;
                windowSamples = tv.Value.Tile.Samples;
                var worstIndex = tiles.FindIndex(t => t.LocalHour == tv.Value.Tile.LocalHour);
                peakMinute = worstIndex >= 0 ? peakMinuteByTile[worstIndex] : null;
                if (!decision.Fire) return;
            }

            /* unmeasured: both bars (see AnomalyThresholds) — the helper's default stamp, threshold_lineage = 0. */
            var metadata = ZScoreMetadata(baseline, decision, windowSamples);
            metadata["peak_blocked_sessions"] = peakBlocked;
            metadata["avg_blocked_sessions"] = avgBlocked;
            metadata["mean_sigma"] = decision.MeanSigma ?? 0.0;
            if (peakMinute is { } at)
                metadata["peak_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalSeconds);
            if (tv is { } verdict)
                WindowTiles.AddTileMetadata(metadata, verdict, tiles, map.WindowClock);

            anomalies.Add(new Fact
            {
                Source = AnomalySource,
                Key = PgTargetFactKeys.AnomalyBlocking,
                Value = peakBlocked,
                ServerId = context.ServerId,
                Metadata = metadata,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] Blocking anomaly detection failed: {Message}", ex.Message);
        }
    }
}
