/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V381 (#12135): partitioned parents in <c>collect.pg_autovacuum_stats</c>. Autovacuum never analyzes a partitioned parent, so its
/// statistics stay at the last manual ANALYZE. Columns: <c>is_partitioned_parent</c>, <c>parent_reltuples</c> (-1 never analyzed),
/// <c>partition_live_tuples</c> (leaf sum at the sample). NULL for rows before the rung or below PostgreSQL 14. A nullable ADD
/// COLUMN with no default is catalog-only on a compressed hypertable. An older build lists a parent row in autovacuum health as an
/// ordinary table.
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
