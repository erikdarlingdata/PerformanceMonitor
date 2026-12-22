/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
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
    /// The window's per-call mean execution ms per flipped statement per collection, over the <c>PG_PLAN_REGRESSION</c>
    /// candidates so both facts share a population. Same sample rule as the keyed <c>pg_statement_mean_ms</c> arm (#3653):
    /// a collection with no calls is not a sample. The peak time ORDER BY ends <c>NULLS LAST</c> because a NULL mean sorts
    /// first under <c>DESC</c> (#4731). $1 server_id, $2/$3 window (naive UTC), $4 candidate count.
    /// </summary>
    public const string StatementMeanKeyedWindowSql = @"
WITH flipped AS (
    SELECT query_id
    FROM pg_plan_capture
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   query_id IS NOT NULL
    AND   query_id <> 0
    AND   plan_hash IS NOT NULL
    AND   plan_source = 'auto_explain'
    GROUP BY query_id
    HAVING COUNT(DISTINCT plan_hash) >= 2
),
per_collection AS (
    SELECT s.queryid,
           s.collection_time,
           SUM(s.delta_total_exec_time_ms)::DOUBLE PRECISION / SUM(s.delta_calls) AS mean_ms,
           SUM(s.delta_total_exec_time_ms)::DOUBLE PRECISION                      AS stmt_ms
    FROM pg_statement_stats AS s
    JOIN flipped AS f
      ON f.query_id = s.queryid
    WHERE s.server_id = $1
    AND   s.collection_time >= $2
    AND   s.collection_time <= $3
    GROUP BY s.queryid, s.collection_time
    HAVING SUM(s.delta_calls) > 0
)
SELECT queryid,
       MAX(mean_ms) AS peak_mean_ms,
       AVG(mean_ms) AS avg_mean_ms,
       COUNT(*)     AS sample_count,
       (ARRAY_AGG(collection_time ORDER BY mean_ms DESC NULLS LAST, collection_time DESC))[1] AS peak_time
FROM per_collection
GROUP BY queryid
ORDER BY SUM(stmt_ms) DESC
LIMIT $4";

    /// <summary>
    /// The window's server-wide per-call mean execution ms per collection, at the grain and sample rule of the
    /// <c>pg_statement_mean_ms</c> baseline arm (#3653). The ORDER BY ends <c>NULLS LAST</c> as in
    /// <see cref="StatementMeanKeyedWindowSql"/> (#4731). $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string StatementMeanWindowSql = @"
WITH per_collection AS (
    SELECT collection_time,
           SUM(delta_total_exec_time_ms)::DOUBLE PRECISION / SUM(delta_calls) AS mean_ms
    FROM pg_statement_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    AND   " + PerformanceMonitor.Collectors.PgOwnStatement.NotOwnOnStats + @"
    GROUP BY collection_time
    HAVING SUM(delta_calls) > 0
)
SELECT MAX(mean_ms) AS peak_mean_ms,
       AVG(mean_ms) AS avg_mean_ms,
       COUNT(*)     AS sample_count,
       (SELECT collection_time FROM per_collection ORDER BY mean_ms DESC NULLS LAST, collection_time DESC LIMIT 1) AS peak_time
FROM per_collection";

    /// <summary>
    /// <c>ANOMALY_PG_PLAN_REGRESSION</c>: peak per-call statement mean against the <c>pg_statement_mean_ms</c> bucket,
    /// folding onto <c>PG_PLAN_REGRESSION</c> (#3691, #3798).
    /// <para>Keyed per <c>queryid</c> because the server-wide mean dilutes a per-statement step to nothing. It runs only as
    /// the cold fallback when no candidate has a trustworthy keyed bucket, else the keyed verdict stands, fire or silence.
    /// The peak AND the window mean must clear the bar (#3653), since a one-minute delta mean is spiky. One fact, for the
    /// statement furthest beyond normal. The fold matches on family and database, not statement, so the graph edge compares
    /// the ids. <c>threshold_lineage = 0</c> because the sigma bars are chosen, not measured.</para>
    /// </summary>
    private async partial Task DetectPlanRegressionAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var candidates = new List<(long QueryId, double PeakMeanMs, double AvgMeanMs, long Samples, DateTime? PeakTime)>();
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            {
                using var cmd = WindowCommand(StatementMeanKeyedWindowSql, connection, context);
                cmd.Parameters.AddWithValue(PgTargetFactCollector.TopStatementCount);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    if (reader.IsDBNull(0)) continue;
                    candidates.Add((
                        QueryId: Convert.ToInt64(reader.GetValue(0)),
                        PeakMeanMs: reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
                        AvgMeanMs: reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2)),
                        Samples: reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)),
                        PeakTime: reader.IsDBNull(4) ? null : reader.GetDateTime(4)));
                }
            }

            /* #3901: the flip set's own-normals in ONE keyed read (an empty set reads nothing) — asking per candidate
               re-read the 30-day slice of pg_statement_stats once per statement. */
            var keys = candidates.ConvertAll(candidate => candidate.QueryId.ToString(CultureInfo.InvariantCulture));
            var keyedBaselines = await _baselineProvider.GetBaselinesAsync(
                context.ServerId, MetricNames.PgStatementMeanMs, keys, context.TimeRangeStart, context.CancellationToken);

            var verdicts = new Dictionary<string, double>(StringComparer.Ordinal);
            var withoutBaseline = 0;
            var trustworthy = 0;
            var fired = 0;
            (long QueryId, double PeakMeanMs, double AvgMeanMs, long Samples, DateTime? PeakTime, BaselineBucket Baseline, AnomalyGate.ZDecision Decision)? worst = null;

            foreach (var candidate in candidates)
            {
                var key = candidate.QueryId.ToString(CultureInfo.InvariantCulture);
                var keyed = keyedBaselines[key];

                /* No trustworthy own-normal for this statement: recorded, never graded (lane 34's rule) — the
                   server-wide series is not a stand-in for one statement's history, it is the fallback for a server
                   that has none at all. */
                if (keyed.SampleCount == 0 || !keyed.IsTrustworthy || candidate.Samples == 0)
                {
                    verdicts[OwnNormalMetadataPrefix + key] = 0;
                    withoutBaseline++;
                    continue;
                }

                trustworthy++;

                /* unmeasured: PgStatementMeanMsFloor (see AnomalyThresholds) and the two cutoffs reused by name; the
                   absolute-fallback bar is unreachable by construction on this arm — the trust check above precedes
                   the gate, so a statement without an own-normal is never handed an absolute grade silently. */
                var keyedDecision = AnomalyGate.EvaluateZScore(
                    keyed, candidate.PeakMeanMs, candidate.AvgMeanMs,
                    DefaultDeviationThreshold, HeavyTailModifiedZThreshold, PgStatementMeanMsFloor, double.PositiveInfinity, SigmaDisplayCap,
                    window: context.TimeRangeEnd - context.TimeRangeStart);

                if (!keyedDecision.Fire)
                {
                    verdicts[OwnNormalMetadataPrefix + key] = 1;
                    continue;
                }

                verdicts[OwnNormalMetadataPrefix + key] = 2;
                fired++;
                if (worst is null || keyedDecision.Sigma > worst.Value.Decision.Sigma
                    || (keyedDecision.Sigma == worst.Value.Decision.Sigma && candidate.PeakMeanMs > worst.Value.PeakMeanMs))
                {
                    worst = (candidate.QueryId, candidate.PeakMeanMs, candidate.AvgMeanMs, candidate.Samples, candidate.PeakTime, keyed, keyedDecision);
                }
            }

            /* The sighted instrument decides whenever it can see: one trustworthy keyed bucket is enough, and its
                silence is a verdict (§D5 — the server-wide ratio never reached the multiple in a measured week, so
                letting it speak after the keyed series said no would be the weak instrument overruling the strong). */
            if (trustworthy > 0)
            {
                if (worst is null) return;
                EmitKeyedPlanRegressionAnomaly(context, anomalies, worst.Value, verdicts, candidates.Count, fired, withoutBaseline);
                return;
            }

            await DetectServerWidePlanRegressionAnomaly(context, anomalies, candidates.Count, withoutBaseline);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] Plan-regression anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// The keyed arm's fact. <c>queryid</c> goes on <see cref="Fact.ObjectName"/> because a 64-bit id is not exact in a
    /// double. <c>candidates_*</c> tell "one statement of six" from "the only one we could judge".
    /// </summary>
    private void EmitKeyedPlanRegressionAnomaly(
        AnalysisContext context,
        List<Fact> anomalies,
        (long QueryId, double PeakMeanMs, double AvgMeanMs, long Samples, DateTime? PeakTime, BaselineBucket Baseline, AnomalyGate.ZDecision Decision) worst,
        Dictionary<string, double> verdicts,
        int candidateCount,
        int fired,
        int withoutBaseline)
    {
        /* unmeasured: the cutoffs and the floor above — the helper's default stamp, threshold_lineage = 0. */
        var metadata = ZScoreMetadata(worst.Baseline, worst.Decision, worst.Samples);
        metadata["peak_mean_ms"] = worst.PeakMeanMs;
        metadata["avg_mean_ms"] = worst.AvgMeanMs;
        metadata["mean_sigma"] = worst.Decision.MeanSigma ?? 0.0;
        metadata["ratio"] = worst.Baseline.Mean > 0 ? worst.PeakMeanMs / worst.Baseline.Mean : 0.0;
        metadata[PgTargetScorer.PlanAnomalySeriesKey] = 1;
        metadata["server_wide"] = 0;
        metadata["candidates_evaluated"] = candidateCount;
        metadata["candidates_fired"] = fired;
        metadata["candidates_without_baseline"] = withoutBaseline;
        foreach (var (name, value) in verdicts)
            metadata[name] = value;
        if (worst.PeakTime is { } at)
            metadata["peak_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalSeconds);

        anomalies.Add(new Fact
        {
            Source = AnomalySource,
            Key = PgTargetFactKeys.AnomalyPlanRegression,
            Value = worst.PeakMeanMs,
            ServerId = context.ServerId,
            ObjectName = worst.QueryId.ToString(CultureInfo.InvariantCulture),
            Metadata = metadata,
        });
    }

    /// <summary>
    /// The cold fallback arm (#3798, <c>series = 0</c>): the server-wide per-call mean against the unkeyed bucket, a blunt
    /// reading for a young server. It runs inside the caller's catch. <c>candidates_without_baseline</c> says why it answered.
    /// </summary>
    private async Task DetectServerWidePlanRegressionAnomaly(AnalysisContext context, List<Fact> anomalies, int candidateCount, int withoutBaseline)
    {
        var baseline = await _baselineProvider.GetBaselineAsync(
            context.ServerId, MetricNames.PgStatementMeanMs, context.TimeRangeStart, context.CancellationToken);
        if (baseline.SampleCount == 0) return;

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken);
        using var cmd = WindowCommand(StatementMeanWindowSql, connection, context);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return;

        var windowSamples = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2));
        if (windowSamples == 0) return;

        var peakMeanMs = reader.IsDBNull(0) ? 0.0 : Convert.ToDouble(reader.GetValue(0));
        var avgMeanMs = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
        var peakTime = reader.IsDBNull(3) ? (DateTime?)null : reader.GetDateTime(3);

        /* unmeasured: PgStatementMeanMsFloor / PgStatementMeanMsFallback (see AnomalyThresholds); the heavy-tail
           robust cutoff is used by reference as the shared query-duration cutoff, not re-declared. */
        var decision = AnomalyGate.EvaluateZScore(
            baseline, peakMeanMs, avgMeanMs,
            DefaultDeviationThreshold, HeavyTailModifiedZThreshold, PgStatementMeanMsFloor, PgStatementMeanMsFallback, SigmaDisplayCap,
            window: context.TimeRangeEnd - context.TimeRangeStart);
        if (!decision.Fire) return;

        /* unmeasured: both bars — the helper's default stamp, threshold_lineage = 0. */
        var metadata = ZScoreMetadata(baseline, decision, windowSamples);
        metadata["peak_mean_ms"] = peakMeanMs;
        metadata["avg_mean_ms"] = avgMeanMs;
        metadata["mean_sigma"] = decision.MeanSigma ?? 0.0;
        metadata[PgTargetScorer.PlanAnomalySeriesKey] = 0;
        metadata["candidates_evaluated"] = candidateCount;
        metadata["candidates_without_baseline"] = withoutBaseline;
        metadata["server_wide"] = 1;
        if (peakTime is { } at)
            metadata["peak_age_s"] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalSeconds);

        anomalies.Add(new Fact
        {
            Source = AnomalySource,
            Key = PgTargetFactKeys.AnomalyPlanRegression,
            Value = peakMeanMs,
            ServerId = context.ServerId,
            Metadata = metadata,
        });
    }
}
