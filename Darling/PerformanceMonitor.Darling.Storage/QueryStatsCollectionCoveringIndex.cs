/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V355 (#11275): <c>ux_query_stats_collection</c> on the per-collection summary (<see cref="QueryStatsCollectionSummary"/>) gains
/// <c>INCLUDE (n, sum_elapsed, sum_exec, max_interval)</c>, with the same key <c>(server_id, collection_time, database_name)</c> and the same
/// <c>NULLS NOT DISTINCT</c>. The plan-cache duration trend's week and day reads take one server's whole hours from the summary. Rows of every
/// server share a heap page, so the read with the key alone fetches about one heap page per seven rows it wants. With the four measures in the
/// index the same read is an index-only scan, and the table is all-visible on a store that is vacuumed. A separate covering index measured worse
/// (about twice the index bytes and three times the added WAL on the collector's upsert) for the same read plan, so the unique index itself is
/// widened.
///
/// <para><b>The swap.</b> <see cref="MigrationSql"/> builds the new index under <see cref="BuildName"/>, drops the old one and renames the new
/// one to <see cref="QueryStatsCollectionSummary.KeyIndexName"/>, all in the ladder's own transaction (<c>CONCURRENTLY</c> cannot run in it, the
/// reason V280, V293 and V348 give). A unique index therefore exists at every moment any other session can see: the collector's
/// <c>ON CONFLICT (server_id, collection_time, database_name)</c> infers its arbiter from the key columns, not from a name, and the key is the
/// same. What it costs is a lock: the build holds SHARE on the summary, which blocks the collector's upsert (and every other write) and not reads
/// for the build's length, the DROP and the RENAME hold ACCESS EXCLUSIVE from their statement to the commit, a few milliseconds. The rung's
/// <c>lock_timeout</c> is V348's (<see cref="PgMigrations.MigrationCommandTimeoutSeconds"/> less 20 s) so a held lock fails the start instead of
/// waiting out the command bound. The ladder runs at service start, before the collectors do, so nothing writes during the build in practice.</para>
///
/// <para><b>Both store kinds.</b> The summary is a plain table on every store (V286), so the rung is one statement list and needs no
/// TimescaleDB branch. A fresh store runs V286's text and then this rung, which swaps its fresh empty index in no time.</para>
///
/// <para><b>Idempotent.</b> The rung does nothing when the index already carries the INCLUDE columns. The ladder's transaction rolls a failed
/// build back, so no <see cref="BuildName"/> index survives one, and a hand-made one is dropped first. When the old index is missing the new
/// one is built and renamed.</para>
///
/// <para><b>Rolling back.</b> An older build reads the same rows through the same key and the same name, and the extra INCLUDE columns change no
/// read it makes, so a rollback needs no step and no README line.</para>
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
