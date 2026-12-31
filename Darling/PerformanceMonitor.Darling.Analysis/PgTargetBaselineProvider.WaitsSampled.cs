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
    /// <c>pg_sampled_wait_ms_per_sec</c>: stock PostgreSQL's sampled wait rate per collection, <c>Δsample_count ×
    /// profile_period_ms</c> over all series but CPU/Running and the idle <see cref="PgIdleWaits"/> wait, over the watched time. It matches
    /// <c>PgTargetFactCollector.PgWaitSamplingSql</c> and <c>PgTargetAnomalyDetector.SampledWaitRateWindowSql</c>. It is never
    /// pooled with <c>pg_wait_ms_per_sec</c>: sample counts and measured microseconds differ in noise (#3689).
    /// <para>Watched time is <c>coalesce(sampled_ms / 1000, LAG interval)</c>, never a guessed constant. <c>sampled_ms</c> (V133)
    /// is NULL when the whole interval was watched (the extension arm) and on pre-V133 rows, where the sampler arm reads low.
    /// The detector window reads alike (<c>sampled_ms_known</c>).</para>
    /// <para>Per series, <c>LAG(sample_count)</c>, from the newest row at or before the window's first collection within the
    /// lookback. A count that went backwards is taken whole, never zeroed. A series with no earlier row is credited whole if it
    /// was not in the profile then, else nothing at its first row (#12055, #12233, <c>DarlingPgWaitSamplingReader.PrevCountSql</c>).
    /// The gap is the <c>LAG</c> over grouped collection times, and the first collection drops out.</para>
    /// <para><c>pg_wait_sampling</c> is in <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c>, so an edited schedule
    /// cannot shorten the baseline window.</para>
    /// </summary>
    private static partial string? SampledWaitBaselineQuery() => @"
WITH " + DarlingPgWaitSamplingReader.FirstSnapshotCte + @",
" + PgWaitSamplingLookback.Cte + @",
series AS (
    SELECT w.collection_time, w.event_type, w.event, w.sample_count, w.profile_period_ms, w.sampled_ms,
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
               END * profile_period_ms) FILTER (WHERE lower(event_type) IS DISTINCT FROM 'cpu' AND " + PgIdleWaits.SampledNotIdleSql + @"), 0) AS DOUBLE PRECISION) AS total_wait_ms,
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
