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
    /// <c>pg_database_growth_bytes_per_day</c>: instance total growth between hourly <c>pg_database_size_stats</c> samples, rated per
    /// day. A size is a level, so a drop is a real shrink, clamped to zero (VACUUM FULL reclaim is not growth). One
    /// <c>total_bytes</c> per <c>collection_time</c> (<c>DISTINCT ON</c>, it repeats on every row). NULL totals are excluded: any
    /// unsized database makes it NULL, and a partial sum is not the instance total.
    /// <para>The arm ends in <c>clean(collection_time, v)</c> then <see cref="PgBaselineProvider.RobustTierScaffold"/> with no
    /// <c>EXTRACT</c> of its own (keys via <c>$4..$6</c>). <c>DarlingRetentionHorizons.BaselineServingRawCollectors</c> lists the table because
    /// BaselineSupplyTests derives that set from the arms' text (#3691).</para>
    /// <para>Buckets are thin (hourly collector), so <c>BaselineMath.SelectBucket</c> falls back to hour-only or flat tiers for months,
    /// and the advice states the tier and leans on <c>AnomalyThresholds.PgDatabaseGrowthFloorBytesPerDay</c>.</para>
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
