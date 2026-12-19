/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V375 (#12099): <c>collect.pg_standby_stats</c>, one row per minute per PostgreSQL standby with the standby's own view of replication (WAL receiver status,
/// the written, flushed and replayed positions, the replay pause state, replay lag in bytes and seconds, and the recovery-conflict cancel counters, cumulative, and the standby's recovery_min_apply_delay in seconds).
/// A new empty table and its (server, time) index, nothing scanned and no existing table altered. An older build never reads or writes it, so a rollback
/// reads nothing differently. The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns, which
/// <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgStandbyStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 375;

    public const string TableName = "pg_standby_stats";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_standby_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    receiver_status text,
    sender_host text,
    slot_name text,
    written_lsn text,
    flushed_lsn text,
    replay_lsn text,
    last_msg_receipt_time timestamp,
    latest_end_time timestamp,
    last_replay_time timestamp,
    replay_pause_state text,
    replay_lag_bytes bigint,
    replay_lag_seconds double precision,
    confl_tablespace bigint,
    confl_lock bigint,
    confl_snapshot bigint,
    confl_bufferpin bigint,
    confl_deadlock bigint,
    confl_logicalslot bigint,
    apply_delay_seconds double precision
);

CREATE INDEX IF NOT EXISTS idx_pg_standby_stats_time
    ON collect.pg_standby_stats(server_id, collection_time);
""";
}
