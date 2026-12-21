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
/// <c>INCLUDE (n, sum_elapsed, sum_exec, max_interval)</c> with the same key and <c>NULLS NOT DISTINCT</c>. Rows of every server share
/// a heap page, so the plan-cache duration trend's one-server read fetched about one heap page per seven rows. With the measures in the
/// index it is an index-only scan. A separate covering index measured worse (about twice the index bytes and three times the added WAL
/// on the collector's upsert), so the unique index itself is widened.
/// <para><see cref="MigrationSql"/> builds the new index under <see cref="BuildName"/>, drops the old one and renames the new one to
/// <see cref="QueryStatsCollectionSummary.KeyIndexName"/> in the ladder's transaction (<c>CONCURRENTLY</c> cannot run in it, as V280,
/// V293 and V348 note). A unique index exists at every moment, and the collector's <c>ON CONFLICT</c> infers its arbiter from the key
/// columns, not a name. The build holds SHARE on the summary, which blocks writes and not reads for the build's length. The DROP and
/// RENAME hold ACCESS EXCLUSIVE for a few milliseconds. The rung's <c>lock_timeout</c> is V348's
/// (<see cref="PgMigrations.MigrationCommandTimeoutSeconds"/> less 20 s). The ladder runs before the collectors start.</para>
/// <para>The summary is a plain table on every store (V286), so there is no TimescaleDB branch.</para>
/// <para>Idempotent: nothing happens when the index already carries the INCLUDE columns. A failed build rolls back, so no
/// <see cref="BuildName"/> index survives, and a hand-made one is dropped first. A missing old index is built and renamed.</para>
/// <para>Rolling back needs no step: an older build reads through the same key and name.</para>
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
