/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetBaselineProvider
{
    /// <summary>
    /// <c>pg_sampled_wait_ms_per_sec</c>: stock PostgreSQL's all-types sampled wait rate per collection,
    /// <c>Δsample_count × profile_period_ms</c> summed over every (event_type, event, query_id) series, CPU/Running
    /// excluded, over the milliseconds the sampler was watching. It matches the wait partial's stock read
    /// (<c>PgTargetFactCollector.PgWaitSamplingSql</c>) and the detector window read
    /// (<c>PgTargetAnomalyDetector.SampledWaitRateWindowSql</c>). It has its own metric name, never
    /// <c>pg_wait_ms_per_sec</c>, because a sample count quantised at the sampling period has a different noise
    /// distribution from the engine's measured microsecond sum and pooling them is the unit error #3689 §5 refused.
    ///
    /// <para>The denominator is <c>sampled_ms</c> (V133), and NULL means the whole interval. The #3604 service sampler
    /// watches 30 s of each 300 s cycle and stores <c>sampled_ms = 30000</c> on every row of a collection. The
    /// <c>pg_wait_sampling</c> extension arm watches the whole interval and stores NULL, as does every pre-V133 row. So the
    /// observed time is <c>coalesce(sampled_ms / 1000, LAG interval)</c>, never a guessed 30 s. A window that straddles the
    /// V133 install holds pre-install collections that read about 10× low on the sampler arm, and the detector reads its
    /// window the same way, so the two agree (<c>sampled_ms_known</c> on the fact).</para>
    ///
    /// <para>The differencing is the reader's. Per series, <c>LAG(sample_count)</c> per consecutive collection. A count
    /// that went backwards is taken whole, never <c>GREATEST</c>'s silent zero (<c>DarlingPgWaitSamplingReader</c>). A
    /// series is differenced from its newest row at or before the window's first collection within the lookback. One with
    /// no such row is credited its whole count when it was not in the profile then, and nothing at its first row otherwise
    /// (#12055, #12233, <c>DarlingPgWaitSamplingReader.PrevCountSql</c>). The window functions run after the
    /// <c>GROUP BY collection_time</c>, so the gap is the <c>LAG</c> over the grouped collection times. The first
    /// collection has no predecessor and drops out of <c>clean</c>. <c>::DOUBLE PRECISION</c> on the value.</para>
    ///
    /// <para><c>pg_wait_sampling</c> is in <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> because its
    /// user-editable 30-day schedule default was the only thing covering the window.</para>
    /// </summary>
    private static partial string? SampledWaitBaselineQuery() => @"
WITH " + DarlingPgWaitSamplingReader.FirstSnapshotCte + @",
" + PgWaitSamplingLookback.Cte + @",
series AS (
    SELECT w.collection_time, w.event_type, w.sample_count, w.profile_period_ms, w.sampled_ms,
           " + DarlingPgWaitSamplingReader.PrevCountSql + @" AS prev_count
    FROM pg_wait_sampling AS w
    CROSS JOIN first_snapshot AS f
    CROSS JOIN lookback AS l
    WHERE server_id = $1 AND " + PgWaitSamplingLookback.ScanFrom + @" AND collection_time < $3
),
per_collection AS (
    SELECT collection_time,
           MAX(sampled_ms) AS sampled_ms,
           CAST(coalesce(SUM(
               CASE WHEN prev_count IS NULL THEN NULL
                    WHEN sample_count < prev_count THEN sample_count
                    ELSE sample_count - prev_count
               END * profile_period_ms) FILTER (WHERE lower(event_type) IS DISTINCT FROM 'cpu'), 0) AS DOUBLE PRECISION) AS total_wait_ms,
           extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS interval_sec
    FROM series
    WHERE collection_time >= $2
    GROUP BY collection_time
),
clean AS (
    SELECT collection_time,
           total_wait_ms / CAST(coalesce(sampled_ms / 1000.0, interval_sec) AS DOUBLE PRECISION) AS v
    FROM per_collection
    WHERE interval_sec > 0
    AND   coalesce(sampled_ms / 1000.0, interval_sec) > 0
)," + RobustTierScaffold;
}
