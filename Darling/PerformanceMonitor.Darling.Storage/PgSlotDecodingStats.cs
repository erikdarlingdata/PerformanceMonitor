/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V397 (#12755): <c>collect.pg_replication_slot_stats</c> gains the decoding counters of <c>pg_stat_replication_slots</c> (PostgreSQL 14+),
/// nullable, no default and no backfill, a catalog-only change. NULL is a physical slot, an older major or a row from before the rung.
/// A rollback reads nothing differently.
/// </summary>
public static class PgSlotDecodingStats
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 397;

    /// <summary>The rung's script. A store that created the table from this build's text already has the columns.</summary>
    public const string MigrationSql = """
/* V397 (#12755): decoding cost per logical replication slot. */
ALTER TABLE collect.pg_replication_slot_stats
    ADD COLUMN IF NOT EXISTS spill_txns bigint,
    ADD COLUMN IF NOT EXISTS spill_count bigint,
    ADD COLUMN IF NOT EXISTS spill_bytes bigint,
    ADD COLUMN IF NOT EXISTS stream_txns bigint,
    ADD COLUMN IF NOT EXISTS stream_count bigint,
    ADD COLUMN IF NOT EXISTS stream_bytes bigint,
    ADD COLUMN IF NOT EXISTS total_txns bigint,
    ADD COLUMN IF NOT EXISTS total_bytes bigint,
    ADD COLUMN IF NOT EXISTS stats_reset timestamp;
""";
}
