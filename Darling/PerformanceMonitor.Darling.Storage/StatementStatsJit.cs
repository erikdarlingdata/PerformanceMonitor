/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V367 (#12054): the JIT counters and the spread of execution time on <c>collect.pg_statement_stats</c>. <c>jit_functions</c> and the four
/// <c>jit_*_time_ms</c> columns are pg_stat_statements 1.10 (PostgreSQL 15) and later, <c>jit_deform_time_ms</c> is 1.11 (PostgreSQL 17) and later, and <c>stddev_exec_time_ms</c> is the extension's own
/// standard deviation (<c>stddev_time</c> before 1.8). Seven nullable columns, no default and no backfill, a catalog change only (V249's shape).
/// NULL is the honest value for a row stored before this rung and for a target whose extension has no such column, and zero is never written
/// for a column the source does not report. The JIT figures are cumulative like <c>wal_bytes</c> and the reader differences them over the
/// window. <c>stddev_exec_time_ms</c> is stored as the view reports it and the reader takes the latest value, because a standard deviation
/// cannot be summed or differenced. An older build writes its own column list, so the columns stay NULL for the rows it writes.
/// </summary>
public static class StatementStatsJit
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 367;

    /// <summary>The column the schema probe looks for: the last one the rung adds.</summary>
    public const string SentinelColumnName = "jit_deform_time_ms";

    /// <summary>The rung's script: seven nullable columns appended in the order the collector's payload gives them.</summary>
    public const string MigrationSql = """
/* V367 (#12054): cumulative JIT counters (pg_stat_statements 1.10 and later) and the extension's stddev of execution time. NULL where the source has none. */
ALTER TABLE collect.pg_statement_stats
    ADD COLUMN IF NOT EXISTS jit_functions bigint,
    ADD COLUMN IF NOT EXISTS jit_generation_time_ms double precision,
    ADD COLUMN IF NOT EXISTS jit_inlining_time_ms double precision,
    ADD COLUMN IF NOT EXISTS jit_optimization_time_ms double precision,
    ADD COLUMN IF NOT EXISTS jit_emission_time_ms double precision,
    ADD COLUMN IF NOT EXISTS stddev_exec_time_ms double precision,
    ADD COLUMN IF NOT EXISTS jit_deform_time_ms double precision;
""";
}
