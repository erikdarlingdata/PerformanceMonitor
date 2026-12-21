/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetBaselineProvider
{
    /// <summary>
    /// <c>pg_io_read_latency</c>: ms per data-file read per FIFTEEN-MINUTE sample, from reset-aware <c>pg_io_stats</c> counter differences
    /// per (backend_type, context) identity, <c>object_type = 'relation'</c>, summed over identities and rated only for samples that clear the reads floor.
    /// <para>The arm ends in <c>clean(collection_time, v)</c> then the one <c>PgBaselineProvider.RobustTierScaffold</c>, with <c>&gt;= $2 AND &lt; $3</c>,
    /// <c>::DOUBLE PRECISION</c> on the value, <c>server_id = $1</c> and no bare <c>now()</c> (#3691).</para>
    ///
    /// <para>Quarter-hour grain, not hour: the scaffold keys each row by hour-of-day x day-of-week, so one row per hour gave four or five samples per
    /// bucket, under <c>BaselineMath.RestoreThreshold</c> (15), and <c>BaselineMath.SelectBucket</c> collapsed to the hour-of-day tier on every pass.
    /// Four samples an hour gives about 17 to 20 per bucket. The ms-per-read quotient survives re-bucketing, but the per-sample reads population shrinks,
    /// so the floor moved with the grain. <c>date_bin('15 minutes', collection_time, TIMESTAMP '2000-01-01')</c> uses a fixed origin, so the samples are
    /// :00 / :15 / :30 / :45 for every server. A one-minute quotient would be noisier and no floor could apply.</para>
    ///
    /// <para>Differencing: <c>MAX(counter)</c> per identity per sample is its last value in the quarter-hour. The difference clamped at 0 is the sample's
    /// operations, so a reset drops one sample's contribution rather than the series. The first sample of an identity has no predecessor and is not in
    /// <c>per_sample</c>. Samples under the floor (the literal 250, equal to <c>PgTargetScorer.IoBaselineBucketMinimumReads</c>, pinned by
    /// <c>PgTargetIoTests</c>) are not rated, since a quotient over a handful of reads is noise. With <c>track_io_timing</c> off every rated sample is 0 ms,
    /// the bucket describes nothing and the detector's floor keeps it silent.</para>
    /// </summary>
    private static partial string? IoReadLatencyBaselineQuery() => @"
WITH sampled AS (
    SELECT backend_type, context,
           date_bin('15 minutes', collection_time, TIMESTAMP '2000-01-01') AS sample_start,
           MAX(reads)        AS reads,
           MAX(read_time_ms) AS read_ms
    FROM pg_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   object_type = 'relation'
    GROUP BY backend_type, context, date_bin('15 minutes', collection_time, TIMESTAMP '2000-01-01')
),
deltas AS (
    SELECT sample_start,
           reads   - LAG(reads)   OVER series AS raw_reads,
           read_ms - LAG(read_ms) OVER series AS raw_read_ms
    FROM sampled
    WINDOW series AS (PARTITION BY backend_type, context ORDER BY sample_start)
),
per_sample AS (
    SELECT sample_start,
           SUM(GREATEST(raw_reads, 0))::DOUBLE PRECISION   AS reads,
           SUM(GREATEST(raw_read_ms, 0))::DOUBLE PRECISION AS read_ms
    FROM deltas
    WHERE raw_reads IS NOT NULL
    GROUP BY sample_start
),
clean AS (
    SELECT sample_start AS collection_time, read_ms / reads AS v
    FROM per_sample
    WHERE reads >= 250 /* PgTargetScorer.IoBaselineBucketMinimumReads — the per-sample reads floor */
)," + RobustTierScaffold;
}
