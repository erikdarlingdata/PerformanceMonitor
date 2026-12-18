/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V367 (#12051, #12053): the PostgreSQL counters the collectors read and did not keep. Fourteen nullable columns on
/// <c>collect.pg_database_stats</c> (conflicts, checksum failures, the tuple counters, session time, active time,
/// idle-in-transaction time and the session drop counts) and eight on <c>collect.pg_table_bloat_stats</c> (scans, rows read,
/// rows inserted, updated and deleted, and HOT updates). No new table, so no new hypertable, no new retention entry and no
/// move in the compression schedule. Nullable, no default and no backfill: NULL is what a row written before the rung, or
/// by a server too old for the column, holds. A nullable ADD COLUMN with no default is catalog-only on a compressed
/// hypertable. An older build never names the columns, so a rollback reads nothing differently.
/// </summary>
public static class PgStatCounters
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 367;

    /// <summary>The column the probe looks for: the last one the rung adds to <c>pg_table_bloat_stats</c>.</summary>
    public const string SentinelColumn = "n_tup_hot_upd";

    /// <summary>The rung's script: catalog-only column additions.</summary>
    public const string MigrationSql = """
/* V367 (#12053): pg_stat_database counters. */
ALTER TABLE collect.pg_database_stats
    ADD COLUMN IF NOT EXISTS conflicts bigint,
    ADD COLUMN IF NOT EXISTS checksum_failures bigint,
    ADD COLUMN IF NOT EXISTS tup_returned bigint,
    ADD COLUMN IF NOT EXISTS tup_fetched bigint,
    ADD COLUMN IF NOT EXISTS tup_inserted bigint,
    ADD COLUMN IF NOT EXISTS tup_updated bigint,
    ADD COLUMN IF NOT EXISTS tup_deleted bigint,
    ADD COLUMN IF NOT EXISTS session_time double precision,
    ADD COLUMN IF NOT EXISTS active_time double precision,
    ADD COLUMN IF NOT EXISTS idle_in_transaction_time double precision,
    ADD COLUMN IF NOT EXISTS sessions bigint,
    ADD COLUMN IF NOT EXISTS sessions_abandoned bigint,
    ADD COLUMN IF NOT EXISTS sessions_fatal bigint,
    ADD COLUMN IF NOT EXISTS sessions_killed bigint;

/* V367 (#12051): pg_stat_user_tables access counters. */
ALTER TABLE collect.pg_table_bloat_stats
    ADD COLUMN IF NOT EXISTS seq_scan bigint,
    ADD COLUMN IF NOT EXISTS seq_tup_read bigint,
    ADD COLUMN IF NOT EXISTS idx_scan bigint,
    ADD COLUMN IF NOT EXISTS idx_tup_fetch bigint,
    ADD COLUMN IF NOT EXISTS n_tup_ins bigint,
    ADD COLUMN IF NOT EXISTS n_tup_upd bigint,
    ADD COLUMN IF NOT EXISTS n_tup_del bigint,
    ADD COLUMN IF NOT EXISTS n_tup_hot_upd bigint;
""";
}
