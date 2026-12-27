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
    /// <c>pg_io_read_latency</c>: ms per data-file read per FIFTEEN-MINUTE sample, from reset-aware <c>pg_io_stats</c>
    /// differences per (backend_type, context), <c>object_type = 'relation'</c>.
    /// <para>Ends in <c>clean(collection_time, v)</c> then <c>PgBaselineProvider.RobustTierScaffold</c>, with
    /// <c>&gt;= $2 AND &lt; $3</c>, <c>server_id = $1</c> and no bare <c>now()</c> (#3691).</para>
    /// <para>Quarter-hour grain: hourly rows leave buckets under <c>BaselineMath.RestoreThreshold</c>, collapsing to the
    /// hour-of-day tier. The fixed <c>date_bin</c> origin aligns samples across servers.</para>
    /// <para>A difference is clamped at 0, and a step to another <c>stats_reset</c> (a reset or another node) drops one sample. Samples under 250 reads are not rated
    /// (<c>PgTargetScorer.IoBaselineBucketMinimumReads</c>, pinned by <c>PgTargetIoTests</c>). Reads
    /// without a recorded time (<c>track_io_timing</c> off) are in no sample, so they cannot lower one (#13574), and the sample beside one
    /// is left out, as it can hold the switch (#13662).</para>
    /// </summary>
    private static partial string? IoReadLatencyBaselineQuery() => @"
WITH sampled AS (
    SELECT backend_type, context, stats_reset,
           date_bin('15 minutes', collection_time, TIMESTAMP '2000-01-01') AS sample_start,
           MAX(reads)        AS reads,
           MAX(read_time_ms) AS read_ms,
           MIN(collection_time) AS first_at
    FROM pg_io_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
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
clean AS (
    SELECT sample_start AS collection_time, read_ms / reads AS v
    FROM settled
    WHERE NOT beside_untimed
    AND   reads >= 250 /* PgTargetScorer.IoBaselineBucketMinimumReads — the per-sample reads floor */
)," + RobustTierScaffold;
}
