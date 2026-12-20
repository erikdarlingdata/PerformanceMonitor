/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V386 (#12134): the two parallel worker counters PostgreSQL 18 added to <c>pg_stat_database</c>,
/// <c>parallel_workers_to_launch</c> and <c>parallel_workers_launched</c>, kept on <c>collect.pg_database_stats</c> so a
/// fact can tell a queue of queries planned for N workers that got fewer (<c>max_parallel_workers</c> or
/// <c>max_worker_processes</c> exhausted). Two nullable bigint columns, no default and no backfill: a catalog-only ADD
/// COLUMN, so nothing is rewritten, and NULL is what a row written before the rung, or read from a server older than 18,
/// holds. An older build never names the columns, so a rollback reads nothing differently.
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
