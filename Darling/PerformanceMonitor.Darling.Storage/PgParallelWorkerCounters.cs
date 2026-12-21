/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V386 (#12134): the PostgreSQL 18 <c>pg_stat_database</c> counters <c>parallel_workers_to_launch</c> and
/// <c>parallel_workers_launched</c>, kept on <c>collect.pg_database_stats</c> to show queries that got fewer workers than planned.
/// Two nullable bigint columns with no default (a catalog-only ADD COLUMN). NULL is a row from before the rung or a server older than 18.
/// </summary>
public static class PgParallelWorkerCounters
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 386;

    /// <summary>The column the probe looks for: the last one the rung adds.</summary>
    public const string SentinelColumn = "parallel_workers_launched";

    /// <summary>The rung's script: catalog-only column additions.</summary>
    public const string MigrationSql = """
/* V386 (#12134): pg_stat_database parallel worker counters (PostgreSQL 18). */
ALTER TABLE collect.pg_database_stats
    ADD COLUMN IF NOT EXISTS parallel_workers_to_launch bigint,
    ADD COLUMN IF NOT EXISTS parallel_workers_launched bigint;
""";
}
