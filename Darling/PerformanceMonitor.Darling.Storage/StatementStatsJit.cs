/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V369 (#12054): JIT counters and execution time spread on <c>collect.pg_statement_stats</c>. Nullable, no default or backfill
/// (catalog-only). <c>jit_functions</c> and <c>jit_time_ms</c> need pg_stat_statements 1.10 (PostgreSQL 15+).
/// <c>stddev_exec_time_ms</c> is <c>stddev_time</c> before 1.8. <c>jit_time_ms</c> is generation + inlining + optimization +
/// emission, never deform time (PostgreSQL 17 counts it inside generation). NULL means an older row or no such column, and zero
/// is never written for a column the source lacks. JIT figures are cumulative and differenced. A standard deviation cannot be,
/// so the reader rebuilds it from sum of squares <c>calls x (stddev^2 + mean^2)</c>.
/// </summary>
public static class StatementStatsJit
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 369;

    /// <summary>The column the schema probe looks for: the last one the rung adds.</summary>
    public const string SentinelColumnName = "stddev_exec_time_ms";

    /// <summary>The rung's script: three nullable columns appended in the order the collector's payload gives them.</summary>
    public const string MigrationSql = """
/* V369 (#12054): cumulative JIT function count and JIT time (pg_stat_statements 1.10 and later) and the extension's stddev of execution time. NULL where the source has none. */
ALTER TABLE collect.pg_statement_stats
    ADD COLUMN IF NOT EXISTS jit_functions bigint,
    ADD COLUMN IF NOT EXISTS jit_time_ms double precision,
    ADD COLUMN IF NOT EXISTS stddev_exec_time_ms double precision;
""";
}
