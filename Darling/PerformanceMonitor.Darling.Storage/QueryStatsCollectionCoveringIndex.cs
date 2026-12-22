/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V355 (#11275): <c>ux_query_stats_collection</c> on <see cref="QueryStatsCollectionSummary"/> gains
/// <c>INCLUDE (n, sum_elapsed, sum_exec, max_interval)</c>, same key and <c>NULLS NOT DISTINCT</c>, so the one-server duration trend
/// read is index-only. The unique index is widened, not joined by a second covering index, which costs more bytes and WAL.
/// <para><see cref="MigrationSql"/> builds under <see cref="BuildName"/>, drops the old index and renames to
/// <see cref="QueryStatsCollectionSummary.KeyIndexName"/> in the ladder's transaction (no <c>CONCURRENTLY</c>), so a unique index
/// always exists and <c>ON CONFLICT</c> infers it from the key columns. The build holds SHARE (blocks writes, not reads), DROP and
/// RENAME hold ACCESS EXCLUSIVE briefly. <c>lock_timeout</c> is V348's (<see cref="PgMigrations.MigrationCommandTimeoutSeconds"/>
/// less 20 s). The ladder runs before the collectors start.</para>
/// <para>The summary is a plain table on every store (V286), so there is no TimescaleDB branch.</para>
/// <para>Idempotent: nothing happens when the INCLUDE columns exist. A failed build rolls back, a hand-made
/// <see cref="BuildName"/> index is dropped first, and a missing old index is built and renamed. Rollback needs no step.</para>
/// </summary>
public static class QueryStatsCollectionCoveringIndex
{
    /// <summary>The rung that widens the index.</summary>
    public const int Version = 355;

    /// <summary>The index's name while it is built, before the swap renames it to <see cref="QueryStatsCollectionSummary.KeyIndexName"/>.</summary>
    public const string BuildName = "ux_query_stats_collection_cov";

    /// <summary>The rung: the lock timeout, then the guarded build, drop and rename. The one place the definition is written.</summary>
    public static readonly string MigrationSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + @"s';
DO $$
BEGIN
    IF to_regclass('collect.query_stats_collection') IS NULL
       OR EXISTS
          (
              SELECT 1
              FROM pg_index AS i
              WHERE i.indexrelid = to_regclass('collect.ux_query_stats_collection')
              AND   i.indnatts > i.indnkeyatts
          )
    THEN
        RETURN;
    END IF;

    DROP INDEX IF EXISTS collect.ux_query_stats_collection_cov;

    CREATE UNIQUE INDEX ux_query_stats_collection_cov
        ON collect.query_stats_collection (server_id, collection_time, database_name)
        INCLUDE (n, sum_elapsed, sum_exec, max_interval)
        NULLS NOT DISTINCT;

    DROP INDEX IF EXISTS collect.ux_query_stats_collection;

    ALTER INDEX collect.ux_query_stats_collection_cov RENAME TO ux_query_stats_collection;
END
$$;";
}
