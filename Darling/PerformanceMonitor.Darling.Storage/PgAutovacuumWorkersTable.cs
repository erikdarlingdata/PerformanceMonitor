/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V379 (#12132): <c>collect.pg_autovacuum_workers</c>, one row per running autovacuum worker per one-minute sample (one row with a NULL pid when none runs), with the
/// worker's vacuum progress and the sample's worker count against <c>autovacuum_max_workers</c>. A new empty table and its (server, time) index, nothing scanned and
/// no existing table altered. An older build never reads or writes it, so a rollback reads nothing differently. The text of the CREATE is what
/// <c>PgSchemaGenerator</c> emits from the collector's payload columns, which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgAutovacuumWorkersTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 379;

    public const string TableName = "pg_autovacuum_workers";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_autovacuum_workers (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    pid integer,
    datname text,
    relid bigint,
    relation text,
    is_analyze boolean,
    phase text,
    heap_blks_total bigint,
    heap_blks_scanned bigint,
    heap_blks_vacuumed bigint,
    index_vacuum_count bigint,
    max_dead_tuples bigint,
    num_dead_tuples bigint,
    max_dead_tuple_bytes bigint,
    dead_tuple_bytes bigint,
    to_prevent_wraparound boolean,
    backend_start timestamp,
    xact_start timestamp,
    workers_running integer,
    max_workers integer,
    autovacuum_on boolean,
    readable boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_autovacuum_workers_time
    ON collect.pg_autovacuum_workers(server_id, collection_time);
""";
}
