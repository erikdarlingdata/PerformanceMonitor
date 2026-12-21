/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V361 (#11493): <c>collect.query_store_comparison_hourly</c>, the per-id hourly rollup of the Query Store wide table that the
/// statement comparison serves its whole hours from, its <c>(hour, server_id)</c> index, and three ledger columns on
/// <c>collect.query_store_compose_stamp_built</c>: <c>cmp_built_seq</c> (the <c>late_seq</c> a pair's comparison rows were built
/// against) and <c>cmp_fe_min</c> / <c>cmp_fe_max</c> (the oldest and newest <c>first_execution_time</c> the pair rolled up).
///
/// <para><see cref="QueryStoreComposeStamp"/> builds the table in the hour's own transaction beside the stamp, from the same wide
/// rows. The V173 and V251 row triggers that bump <c>late_seq</c> are the only writer-side hook, so no trigger or index is added to
/// the wide table and the collector's in-place updates stay HOT.</para>
///
/// <para><b>Rows.</b> One per (hour, server, database, query hash, query id) of the wide rows with <c>execution_count &gt; 0</c>: the
/// execution-count sum, execution-weighted duration, CPU and reads sums as <c>double precision</c> (integer-valued, so exact below
/// 2^53), and <c>max(query_text)</c>. Naive UTC. No unique index: the builder's GROUP BY and one-transaction DELETE and INSERT hold the
/// grain.</para>
///
/// <para><b>The ledger columns</b> are NULL on every pair built before the rung and on a pair a build that predates the table rewrote,
/// so the planner rebuilds those hours and a reader does not trust the table for them. <c>cmp_fe_min</c> and <c>cmp_fe_max</c> are NULL
/// for a pair with no rolled rows.</para>
///
/// <para>The ledger ALTER takes an ACCESS EXCLUSIVE lock on the table the late-row triggers write, so <see cref="PgMigrations"/> runs
/// it under V296's lock timeout. <b>No Lite twin:</b> Lite has no compose stamp.</para>
/// </summary>
public static class QueryStoreComparisonHourly
{
    /// <summary>The store schema version that has <see cref="Table"/> and the ledger's comparison columns.</summary>
    public const int Version = 361;

    /// <summary>The per-id hourly rollup (V361, #11493).</summary>
    public const string Table = "collect.query_store_comparison_hourly";

    /// <summary>The <c>(hour, server_id)</c> index. The probe's sentinel.</summary>
    public const string IndexName = "ix_query_store_comparison_hourly_hour_server";

    /// <summary>The rung's script, run after V296's lock timeout.</summary>
    public const string MigrationSql = """
/* V361 (#11493): one row per (hour, server, database, query hash, query id) of the wide Query Store table, built by the hourly pass beside the stamp
   rows. Plain table on every store kind. Naive UTC. */
CREATE TABLE IF NOT EXISTS collect.query_store_comparison_hourly
(
    hour timestamp NOT NULL,
    server_id integer NOT NULL,
    database_name text,
    query_hash text,
    query_id bigint,
    exec_count bigint NOT NULL,
    duration_weight double precision,
    cpu_weight double precision,
    reads_weight double precision,
    inline_text text
);

/* No unique index, as the sibling hourly tables. One index serves the build (hour =), the cleanup (hour <) and the read (hour = ANY and server_id =). */
CREATE INDEX IF NOT EXISTS ix_query_store_comparison_hourly_hour_server
ON collect.query_store_comparison_hourly (hour, server_id);

/* The ledger's sixth sequence and the first-execution range of the rolled rows. NULL on a pair built before V361. */
ALTER TABLE collect.query_store_compose_stamp_built
    ADD COLUMN IF NOT EXISTS cmp_built_seq bigint,
    ADD COLUMN IF NOT EXISTS cmp_fe_min timestamp,
    ADD COLUMN IF NOT EXISTS cmp_fe_max timestamp;
""";
}
