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
    /// <c>pg_wal_bytes_per_sec</c>: the reset-aware WAL counter difference over the collection's own gap from
    /// <c>pg_write_stats</c>, the <c>PgTps</c> arm's shape on the write table.
    ///
    /// <para><c>sampled</c> is <c>PgTargetFactCollector.PgTargetWalVolumeSql</c>'s differencing with the half-open upper
    /// bound (<c>&lt; $3</c>): per-sample <c>LAG</c> on <c>wal_bytes</c> and <c>GREATEST(raw, 0)</c>, so a rewound counter
    /// (a <c>wal_stats_reset</c> mid-series) adds nothing. The reset is clamped, not counted, because a bucket has no
    /// metadata to carry a reset count. The fact, the detector window peak and this bucket share one unit, bytes of WAL
    /// per second per collection.</para>
    ///
    /// <para>Untracked rows are not samples (<c>wal_bytes IS NOT NULL</c>). An Aurora series (typed NULL, since
    /// <c>pg_stat_wal</c> is not implemented there) or a pre-14 one gives an empty bucket (<c>SampleCount</c> 0) rather
    /// than a distribution of zeros with a zero MAD. The detector gates on trackedness first, so on Aurora this query does
    /// not run. A tracked but idle server stays in as small real values. There is no restart-signature exclusion, for the
    /// reason the <c>pg_tps</c> arm gives: the reset is explicit and the rewind clamped.</para>
    /// </summary>
    private static partial string? WalBytesPerSecBaselineQuery() => @"
WITH sampled AS (
    SELECT collection_time,
           CASE WHEN NOT " + PostmasterRestart.OtherNodeWalSql + @" THEN wal_bytes - LAG(wal_bytes) OVER series END AS raw_wal_bytes,
           extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER series))) AS interval_sec
    FROM pg_write_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
    AND   wal_bytes IS NOT NULL
    WINDOW series AS (ORDER BY collection_time)
),
clean AS (
    SELECT collection_time, GREATEST(raw_wal_bytes, 0)::DOUBLE PRECISION / interval_sec AS v
    FROM sampled
    WHERE raw_wal_bytes IS NOT NULL
    AND   interval_sec > 0
)," + PgBaselineProvider.RobustTierScaffold;
}
