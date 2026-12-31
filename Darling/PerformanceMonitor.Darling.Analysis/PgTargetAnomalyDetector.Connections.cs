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
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Analysis.Baselines.AnomalyThresholds;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetAnomalyDetector
{
    /// <summary>
    /// The window's new sessions per minute per capture, by the connection trend's rated intervals (#12769), one row per target-local hour.
    /// Binds <c>$4..$6</c> from the analysis window's clock.
    /// </summary>
    public static readonly string ConnectionStormTileWindowSql = DarlingPgConnectionStatsReader.NewSessionRatesCtes("<=") + @"
SELECT " + WindowTiles.LocalHourSql + @" AS local_hour,
       MAX(per_minute)    AS peak_per_minute,
       AVG(per_minute)    AS avg_per_minute,
       COUNT(per_minute)  AS sample_count,
       (array_agg(collection_time ORDER BY per_minute DESC NULLS LAST, collection_time DESC))[1] AS peak_time,
       " + WindowTiles.CoverageColumnsSql + @"
FROM session_rates
GROUP BY " + WindowTiles.LocalHourSql + @"
ORDER BY " + WindowTiles.LocalHourSql;

    /// <summary>The applications and clients with the most new connections in one capture, then the new connections it stored without a name (#13474). $1 server_id, $2 collection_time.</summary>
    public static readonly string ConnectionStormHoldersSql = @"
(SELECT 'application' AS kind, coalesce(nullif(application_name, ''), '(not set)') AS name, sum(new_connections)::bigint AS opened
 FROM pg_connection_stats
 WHERE server_id = $1 AND collection_time = $2 AND NOT is_total AND NOT is_other
 GROUP BY 2
 HAVING sum(new_connections) > 0
 ORDER BY 3 DESC, 2
 LIMIT 3)
UNION ALL
(SELECT 'client', coalesce(client_addr, '(local or hidden)'), sum(new_connections)::bigint
 FROM pg_connection_stats
 WHERE server_id = $1 AND collection_time = $2 AND NOT is_total AND NOT is_other
 GROUP BY 2
 HAVING sum(new_connections) > 0
 ORDER BY 3 DESC, 2
 LIMIT 3)
UNION ALL
(SELECT 'unnamed', '', sum(new_connections)::bigint
 FROM pg_connection_stats
 WHERE server_id = $1 AND collection_time = $2 AND NOT is_total AND is_other
 HAVING sum(new_connections) > 0)";

    /// <summary>
    /// <see cref="PgTargetFactKeys.AnomalyConnectionStorm"/> (#12769): the window's peak new sessions per minute against the
    /// <c>pg_new_sessions_per_minute</c> bucket. With no baseline it fires at <see cref="AnomalyThresholds.PgNewSessionsFallbackPerMinute"/>.
    /// Before PostgreSQL 14 the counter is null, so there is no sample and no fact.
    /// </summary>
    private async Task DetectConnectionStormAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var window = context.TimeRangeEnd - context.TimeRangeStart;
            var map = await _baselineProvider.GetBucketMapAsync(
                context.ServerId, MetricNames.PgNewSessionsPerMinute, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);

            var tiles = await ReadTilesAsync(ConnectionStormTileWindowSql, context, map, peakOrdinal: 1, meanOrdinal: 2, samplesOrdinal: 3, peakTimeOrdinal: 4);
            var whole = WindowTiles.WholeWindow(tiles);
            if (whole.Samples == 0) return;

            var tv = AnomalyGate.EvaluateTiles(
                tiles, map,
                DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgNewSessionsPerMinute), PgNewSessionsFloorPerMinute, PgNewSessionsFallbackPerMinute,
                SigmaDisplayCap, window);

            double peak, avg;
            long samples;
            DateTime? peakTime;
            AnomalyGate.ZDecision decision;
            BaselineBucket baseline;

            if (tv is null)
            {
                baseline = await _baselineProvider.GetBaselineAsync(
                    context.ServerId, MetricNames.PgNewSessionsPerMinute, context.TimeRangeStart, context.CancellationToken);

                peak = whole.Peak;
                avg = whole.Mean;
                samples = whole.Samples;
                peakTime = tiles.Where(t => t.Samples > 0).OrderByDescending(t => t.Peak).Select(t => t.PeakTimeUtc).FirstOrDefault();

                /* No baseline yet: the peak alone is judged, so a short storm in a long quiet window is not averaged away. */
                decision = AnomalyGate.EvaluateZScore(
                    baseline, peak, baseline.SampleCount == 0 ? peak : avg,
                    DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgNewSessionsPerMinute), PgNewSessionsFloorPerMinute, PgNewSessionsFallbackPerMinute,
                    SigmaDisplayCap, window: window);
            }
            else
            {
                decision = tv.Value.Decision;
                baseline = tv.Value.Bucket;
                peak = tv.Value.Tile.Peak;
                avg = tv.Value.Tile.Mean;
                samples = tv.Value.Tile.Samples;
                peakTime = tv.Value.Tile.PeakTimeUtc;
            }

            if (!decision.Fire) return;

            var metadata = ZScoreMetadata(baseline, decision, samples);
            metadata["peak_new_sessions_per_minute"] = peak;
            metadata["avg_new_sessions_per_minute"] = avg;
            if (tv is not null)
                WindowTiles.AddTileMetadata(metadata, tv.Value, tiles, map.WindowClock);
            if (peakTime is { } at)
                await AddConnectionStormHoldersAsync(context, at, metadata);

            anomalies.Add(new Fact
            {
                Source = AnomalySource,
                Key = PgTargetFactKeys.AnomalyConnectionStorm,
                Value = peak,
                ServerId = context.ServerId,
                Metadata = metadata,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] Connection-storm anomaly detection failed: {Message}", ex.Message);
        }
    }

    private async Task AddConnectionStormHoldersAsync(AnalysisContext context, DateTime captureTime, Dictionary<string, double> metadata)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);
        using var cmd = new NpgsqlCommand(ConnectionStormHoldersSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(captureTime));
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            if (reader.GetString(0) == "unnamed")
            {
                metadata[PgTargetConnectionNames.NewUnnamed] = reader.GetInt64(2);
                continue;
            }

            var prefix = reader.GetString(0) == "application" ? PgTargetConnectionNames.NewByApplication : PgTargetConnectionNames.NewByClient;
            metadata[prefix + reader.GetString(1)] = reader.GetInt64(2);
        }
    }
}
