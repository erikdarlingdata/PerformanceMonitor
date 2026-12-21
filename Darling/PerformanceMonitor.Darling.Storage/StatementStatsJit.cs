/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V369 (#12054): the JIT counters and the spread of execution time on <c>collect.pg_statement_stats</c>. Three nullable columns, no
/// default and no backfill, a catalog change only (V249's shape). <c>jit_functions</c> and <c>jit_time_ms</c> need pg_stat_statements
/// 1.10 (PostgreSQL 15) and later. <c>stddev_exec_time_ms</c> is the extension's standard deviation (<c>stddev_time</c> before 1.8).
/// <c>jit_time_ms</c> is generation plus inlining plus optimization plus emission, never the deform time (PostgreSQL 17 already counts
/// it inside generation), as one column instead of one per phase to limit growth of a table written every minute. NULL means the row
/// predates the rung or the extension lacks the column. Zero is never written for a column the source does not report.
/// The JIT figures are cumulative like <c>wal_bytes</c> and the reader differences them over the window. A standard deviation cannot
/// be summed or differenced, so the reader rebuilds the window's spread from a sum of squares, <c>calls x (stddev^2 + mean^2)</c>,
/// using the stored <c>mean_exec_time_ms</c> and <c>calls</c>. An older build's column list leaves the columns NULL.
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
