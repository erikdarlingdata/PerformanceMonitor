/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V383 (#12136): <c>collect.pg_slru_stats</c>, one row per SLRU cache per collection with the cumulative <c>pg_stat_slru</c> counters and the cache's own
/// <c>stats_reset</c>. A new empty table and its (server, time) index, nothing scanned and no existing table altered. An older build never reads or
/// writes it, so a rollback reads nothing differently. The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns,
/// which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgSlruStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 383;

    public const string TableName = "pg_slru_stats";

    /// <summary>
    /// The <c>reset_here</c> expression both reads share (#12136): the interval ending at a row is left out when it is not the cache's first row in the window and the cache's
    /// <c>stats_reset</c> moved, the instance's <c>postmaster_start_time</c> moved (a restart, or a failover or re-point of the same target to another instance whose counters
    /// differ even with <c>stats_reset</c> NULL or equal on both), or a counter went down. Needs a <c>series</c> window over <c>pg_slru_stats</c>. NULL-safe by IS DISTINCT FROM.
    /// </summary>
    public const string ResetGuardSql = @"(ROW_NUMBER() OVER series > 1
         AND (stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series
              OR postmaster_start_time IS DISTINCT FROM LAG(postmaster_start_time) OVER series
              OR blks_hit < LAG(blks_hit) OVER series
              OR blks_read < LAG(blks_read) OVER series))";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_slru_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    name text,
    blks_zeroed bigint,
    blks_hit bigint,
    blks_read bigint,
    blks_written bigint,
    blks_exists bigint,
    flushes bigint,
    truncates bigint,
    stats_reset timestamp,
    postmaster_start_time timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_slru_stats_time
    ON collect.pg_slru_stats(server_id, collection_time);
""";
}
