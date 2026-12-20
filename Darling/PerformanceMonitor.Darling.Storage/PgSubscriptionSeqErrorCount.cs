/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V389 (#12284): <c>collect.pg_subscription_stats.sync_seq_error_count</c>, the cumulative errors of PostgreSQL 19's sequence synchronization worker from
/// <c>pg_stat_subscription_stats.sync_seq_error_count</c>, beside <c>sync_error_count</c> (the table copy errors, #12280). One nullable bigint column, no default and no
/// backfill: a catalog-only ADD COLUMN, so nothing is rewritten, and NULL is what a row from a server below 19 or from before the rung holds. An older build never names
/// the column, so a rollback reads nothing differently.
/// </summary>
public static class PgSubscriptionSeqErrorCount
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 389;

    /// <summary>The rung's script: a catalog-only column addition. A store that created the table from this build's V372 text already has the column, so the rung changes nothing there.</summary>
    public const string MigrationSql = """
/* V389 (#12284): the sequence synchronization worker's cumulative error count, PostgreSQL 19 and later. */
ALTER TABLE collect.pg_subscription_stats
    ADD COLUMN IF NOT EXISTS sync_seq_error_count bigint;
""";
}
