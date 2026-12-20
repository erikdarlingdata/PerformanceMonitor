/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V381 (#12135): partitioned parent tables in <c>collect.pg_autovacuum_stats</c>. Autovacuum never analyzes a partitioned
/// parent, so its statistics stay at the last manual ANALYZE while the planner reads them. Three nullable columns:
/// <c>is_partitioned_parent</c> (the row is a parent, not an ordinary table), <c>parent_reltuples</c> (the estimate the
/// parent's last ANALYZE left, -1 when never analyzed) and <c>partition_live_tuples</c> (the sum of the leaf partitions'
/// live tuples at the sample). No new table, no new hypertable, no new retention entry. Nullable, no default and no backfill:
/// NULL is what a row written before the rung, or on a server older than PostgreSQL 14, holds. A nullable ADD COLUMN with no
/// default is catalog-only on a compressed hypertable. An older build never names the columns, so it reads a parent row as an
/// ordinary table with no pending work (live tuples 0, thresholds -1) and lists it in the autovacuum health read.
/// </summary>
public static class PgAutovacuumPartitionedParent
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 381;

    /// <summary>The column the probe looks for: the last one the rung adds.</summary>
    public const string SentinelColumn = "partition_live_tuples";

    /// <summary>The rung's script: catalog-only column additions.</summary>
    public const string MigrationSql = """
/* V381 (#12135): partitioned parent rows beside the ordinary tables. */
ALTER TABLE collect.pg_autovacuum_stats
    ADD COLUMN IF NOT EXISTS is_partitioned_parent boolean,
    ADD COLUMN IF NOT EXISTS parent_reltuples bigint,
    ADD COLUMN IF NOT EXISTS partition_live_tuples bigint;
""";
}
