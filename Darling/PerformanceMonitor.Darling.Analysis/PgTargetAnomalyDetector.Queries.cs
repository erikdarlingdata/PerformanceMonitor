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
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Analysis.Baselines.AnomalyThresholds;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetAnomalyDetector
{
    /// <summary>
    /// The window's top <c>$4</c> statements by execution time, each with its window share and per-collection peak and mean
    /// share. Same sample rule as <c>PgTargetBaselineProvider.Statements.cs</c>: a collection where nothing ran is no sample, and
    /// one where only others ran is a 0. Stored deltas only, because <c>LAG</c> would span gaps. $1 server_id, $2 and $3 window
    /// (naive UTC), $4 candidate count.
    /// </summary>
    public const string StatementShareWindowSql = @"
WITH per_collection AS (
    SELECT queryid,
           collection_time,
           SUM(delta_total_exec_time_ms)::DOUBLE PRECISION AS stmt_ms
    FROM pg_statement_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
    AND   " + PerformanceMonitor.Collectors.PgOwnStatement.NotOwnOnStats + @"
    GROUP BY queryid, collection_time
),
collections AS (
    SELECT collection_time, SUM(stmt_ms) AS collection_ms
    FROM per_collection
    GROUP BY collection_time
    HAVING SUM(stmt_ms) > 0
),
candidates AS (
    SELECT queryid,
           SUM(stmt_ms)             AS stmt_ms,
           SUM(SUM(stmt_ms)) OVER () AS window_ms
    FROM per_collection
    GROUP BY queryid
    HAVING SUM(stmt_ms) > 0
    ORDER BY SUM(stmt_ms) DESC
    LIMIT $4
)
SELECT w.queryid,
       w.stmt_ms / w.window_ms                              AS window_share,
       MAX(coalesce(p.stmt_ms, 0) / c.collection_ms)        AS peak_share,
       AVG(coalesce(p.stmt_ms, 0) / c.collection_ms)        AS mean_share,
       COUNT(c.collection_time)                             AS sample_count
FROM candidates AS w
CROSS JOIN collections AS c
LEFT JOIN per_collection AS p
  ON p.queryid = w.queryid
 AND p.collection_time = c.collection_time
GROUP BY w.queryid, w.stmt_ms, w.window_ms
ORDER BY w.stmt_ms DESC";

    /// <summary>The metadata key prefix under which the anomaly records EVERY candidate's verdict against its own normal,
    /// <c>own_normal_&lt;queryid&gt;</c>: 0 no trustworthy own-normal yet (young store, first seen, or a share too steady to have a dispersion),
    /// 1 within its own normal, 2 beyond it (fired). The card's advice reads its own statement's entry so a context card can say WHICH of the
    /// three it is. The <c>queryid</c> rides in the key's text, never as a double.</summary>
    internal const string OwnNormalMetadataPrefix = "own_normal_";

    /// <summary>
    /// <see cref="PgTargetFactKeys.AnomalyBadActorShare"/>: one statement's share of execution time against its own hour-of-week
    /// baseline, because the absolute share bars are routine. A statement at its usual 60% is the workload.
    ///
    /// <para>One anomaly per pass, for the candidate furthest beyond its normal, with its <c>queryid</c> on
    /// <see cref="Fact.ObjectName"/> because the key is one const and a 64-bit id is not exact in a double. Every verdict is
    /// recorded on the fact.</para>
    ///
    /// <para>The gate is the trusted path only: an untrustworthy own bucket records <c>own_normal = 0</c> and is not graded. Both
    /// peak and mean per-collection share must clear the cutoff (#3653), the peak with <c>BadActorShareConcerning</c> as its
    /// magnitude floor. #7396: the window share must clear the same line, or a tiny statement in a quiet collection would
    /// fire.</para>
    ///
    /// <para>The sigma cutoffs are unmeasured for statement share, so the fact carries <c>threshold_lineage = 0</c>.</para>
    ///
    /// <para>Silent when there are no statement rows, no trustworthy own-normal or nothing beyond it. All candidates are read as
    /// one keyed set (#3901).</para>
    /// </summary>
    private async partial Task DetectBadActorShareAnomalies(AnalysisContext context, List<Fact> anomalies)
    {
        try
        {
            var candidates = new List<(long QueryId, double WindowShare, double PeakShare, double MeanShare, long Samples)>();
            await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisAnomaly, context.CancellationToken))
            {
                using var cmd = WindowCommand(StatementShareWindowSql, connection, context);
                cmd.Parameters.AddWithValue(PgTargetFactCollector.TopStatementCount);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    if (reader.IsDBNull(0)) continue;
                    candidates.Add((
                        QueryId: Convert.ToInt64(reader.GetValue(0)),
                        WindowShare: reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
                        PeakShare: reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2)),
                        MeanShare: reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3)),
                        Samples: reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4))));
                }
            }
            if (candidates.Count == 0) return;

            /* #3901: every candidate's own-normal in ONE keyed read — the arm reads the 30-day slice once for the set,
               where asking per candidate re-read it (and recomputed every collection's total) once per statement. */
            var keys = candidates.ConvertAll(candidate => candidate.QueryId.ToString(CultureInfo.InvariantCulture));
            var baselines = await _baselineProvider.GetBaselinesAsync(
                context.ServerId, MetricNames.PgStatementShare, keys, context.TimeRangeStart, context.CancellationToken);

            var anomaly = BuildBadActorShareAnomaly(context, candidates, baselines);
            if (anomaly is not null) anomalies.Add(anomaly);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgTargetAnomalyDetector] Bad-actor share anomaly detection failed: {Message}", ex.Message);
        }
    }

    /// <summary>The loop of <see cref="DetectBadActorShareAnomalies"/> after its two reads (#7396): each candidate against its own
    /// normal through <see cref="EvaluateCandidate"/>, the worst one that fires stamped into the fact. Static and fed the candidate
    /// rows and the keyed baselines, so a test drives the argument order of the <see cref="EvaluateCandidate"/> call and the
    /// <c>baseline_robust_sigma</c> stamp without a database. Null when no candidate fires.</summary>
    internal static Fact? BuildBadActorShareAnomaly(
        AnalysisContext context,
        List<(long QueryId, double WindowShare, double PeakShare, double MeanShare, long Samples)> candidates,
        IReadOnlyDictionary<string, BaselineBucket> baselines)
    {
        var verdicts = new Dictionary<string, double>(StringComparer.Ordinal);
        var withoutBaseline = 0;
        var fired = 0;
        (long QueryId, double WindowShare, double PeakShare, double MeanShare, long Samples, BaselineBucket Baseline, AnomalyGate.ZDecision Decision)? worst = null;

        foreach (var candidate in candidates)
        {
            var key = candidate.QueryId.ToString(CultureInfo.InvariantCulture);
            var baseline = baselines[key];

            /* No trustworthy own-normal: recorded, never graded — the ruling's "first seen; no own-normal yet". */
            if (baseline.SampleCount == 0 || !baseline.IsTrustworthy || candidate.Samples == 0)
            {
                verdicts[OwnNormalMetadataPrefix + key] = 0;
                withoutBaseline++;
                continue;
            }

            var decision = EvaluateCandidate(
                baseline, candidate.WindowShare, candidate.PeakShare, candidate.MeanShare,
                context.TimeRangeEnd - context.TimeRangeStart);

            if (!decision.Fire)
            {
                verdicts[OwnNormalMetadataPrefix + key] = 1;
                continue;
            }

            verdicts[OwnNormalMetadataPrefix + key] = 2;
            fired++;
            if (worst is null || decision.Sigma > worst.Value.Decision.Sigma
                || (decision.Sigma == worst.Value.Decision.Sigma && candidate.WindowShare > worst.Value.WindowShare))
            {
                worst = (candidate.QueryId, candidate.WindowShare, candidate.PeakShare, candidate.MeanShare, candidate.Samples, baseline, decision);
            }
        }

        if (worst is null) return null;
        var (queryId, windowShare, peakShare, meanShare, samples, bucket, verdict) = worst.Value;

        /* unmeasured: the cutoffs above — the helper's default stamp, threshold_lineage = 0. */
        var metadata = ZScoreMetadata(bucket, verdict, samples);
        metadata["window_share"] = windowShare;
        metadata["peak_share"] = peakShare;
        metadata["mean_share"] = meanShare;
        metadata["mean_sigma"] = verdict.MeanSigma ?? 0.0;
        /* #7396: the robust dispersion the sigma was measured in when the bucket had one (0 when it fell back to the
           classical frame), so the card's routine clause names the SAME frame as its "times its usual variation". */
        metadata["baseline_robust_sigma"] = bucket.EffectiveRobustSigma;
        metadata["ratio"] = bucket.Mean > 0 ? windowShare / bucket.Mean : 0.0;
        metadata["candidates_evaluated"] = candidates.Count;
        metadata["candidates_fired"] = fired;
        metadata["candidates_without_baseline"] = withoutBaseline;
        foreach (var (name, value) in verdicts)
            metadata[name] = value;

        return new Fact
        {
            Source = AnomalySource,
            Key = PgTargetFactKeys.AnomalyBadActorShare,
            Value = windowShare,
            ServerId = context.ServerId,
            ObjectName = queryId.ToString(CultureInfo.InvariantCulture),
            Metadata = metadata,
        };
    }

    /// <summary>One candidate's verdict against its own normal: the peak and mean pair gate, then the window-share floor
    /// (#7396). Separate so a test can drive the arithmetic.
    ///
    /// <para>Without the floor, peak and unweighted mean let a tiny statement in a near-idle collection hold nearly all of a
    /// tiny total and fire.</para></summary>
    internal static AnomalyGate.ZDecision EvaluateCandidate(BaselineBucket baseline, double windowShare, double peakShare, double meanShare, TimeSpan window)
    {
        var decision = AnomalyGate.EvaluateZScore(
            baseline, peakShare, meanShare,
            DefaultDeviationThreshold, ModifiedZThresholdFor(MetricNames.PgStatementShare),
            PgTargetScorer.BadActorShareConcerning, double.PositiveInfinity, SigmaDisplayCap,
            window: window);

        return windowShare < PgTargetScorer.BadActorShareConcerning ? decision with { Fire = false } : decision;
    }
}
