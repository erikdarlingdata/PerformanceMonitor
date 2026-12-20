/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V372 (#12101): <c>collect.pg_subscription_stats</c>, one row per logical replication subscription per five-minute run, with the apply worker's state, the lag in
/// seconds and the cumulative apply and sync error counts. A new empty table and its (server, time) index, nothing scanned and no existing table altered. An older
/// build never reads or writes it, so a rollback reads nothing differently. The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload
/// columns, which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts. The text follows the collector's current columns, so it includes
/// <c>sync_seq_error_count</c> (V389, <see cref="PgSubscriptionSeqErrorCount"/>) and a store that ran the older text gets the column from V389's idempotent ADD COLUMN.
/// </summary>
public static class PgSubscriptionStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 372;

    public const string TableName = "pg_subscription_stats";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_subscription_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    subscription_name text,
    database_name text,
    enabled boolean,
    apply_pid bigint,
    sync_worker_count integer,
    received_lsn text,
    latest_end_lsn text,
    last_msg_receipt_time timestamp,
    latest_end_time timestamp,
    lag_seconds double precision,
    apply_error_count bigint,
    sync_error_count bigint,
    stats_reset timestamp,
    sync_seq_error_count bigint
);

CREATE INDEX IF NOT EXISTS idx_pg_subscription_stats_time
    ON collect.pg_subscription_stats(server_id, collection_time);
""";
}
