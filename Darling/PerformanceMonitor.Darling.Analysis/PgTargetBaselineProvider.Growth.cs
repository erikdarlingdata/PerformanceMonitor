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
    /// <c>pg_database_growth_bytes_per_day</c>: the instance total's growth between consecutive hourly <c>pg_database_size_stats</c> samples, rated per DAY.
    /// A size is a level, not a counter, so there is no reset trap and a drop is a real shrink. One <c>total_bytes</c> per <c>collection_time</c>
    /// (<c>DISTINCT ON</c>, since the collector denormalises it onto every row). NULL totals are excluded because the collector writes NULL on every
    /// row when any database could not be sized, and a sum over the sized ones is not the instance total. Shrinks are clamped to zero, since a
    /// VACUUM FULL's reclaim is not a growth event.
    ///
    /// <para>The arm ends in <c>clean(collection_time, v)</c> then the one <see cref="PgBaselineProvider.RobustTierScaffold"/>, with no
    /// <c>EXTRACT</c> of its own (the scaffold keys through <c>$4..$6</c>). <c>pg_database_size_stats</c> is in
    /// <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> because BaselineSupplyTests derives that set from the arms' text (#3691).</para>
    ///
    /// <para>The bucket is thin by construction. The collector is hourly, so 30 days hold about 720 samples, about four per hour-of-week bucket.
    /// <c>BaselineMath.SelectBucket</c> collapses to the hour-only or flat tier for months, and the advice states the tier and leans on
    /// <c>AnomalyThresholds.PgDatabaseGrowthFloorBytesPerDay</c> until the bucket matures.</para>
    /// </summary>
    private static partial string? DatabaseGrowthBytesPerDayBaselineQuery() => @"
WITH totals AS (
    SELECT DISTINCT ON (collection_time) collection_time, total_bytes
    FROM pg_database_size_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   total_bytes IS NOT NULL
    ORDER BY collection_time
),
sampled AS (
    SELECT collection_time,
           total_bytes - LAG(total_bytes) OVER series AS raw_growth_bytes,
           extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER series))) AS interval_sec
    FROM totals
    WINDOW series AS (ORDER BY collection_time)
),
clean AS (
    SELECT collection_time, GREATEST(raw_growth_bytes, 0)::DOUBLE PRECISION * 86400.0 / interval_sec AS v
    FROM sampled
    WHERE raw_growth_bytes IS NOT NULL
    AND   interval_sec > 0
)," + PgBaselineProvider.RobustTierScaffold;
}
