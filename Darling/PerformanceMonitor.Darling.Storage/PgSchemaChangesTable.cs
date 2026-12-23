/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V402 (#12809): PostgreSQL schema change tracking. <c>collect.pg_schema_changes</c> is the change log, a collector table whose CREATE is what
/// <c>PgSchemaGenerator</c> emits. <c>pg_schema_object_state</c> and <c>pg_schema_capture_state</c> are plain tables that hold the current state,
/// outside the collector catalog and never purged by age. All three are new, so a rollback reads nothing differently.
/// </summary>
public static class PgSchemaChangesTable
{
    /// <summary>The store schema version that has the three tables.</summary>
    public const int Version = 402;

    public const string TableName = "pg_schema_changes";

    public const string ObjectStateTableName = "pg_schema_object_state";

    public const string CaptureStateTableName = "pg_schema_capture_state";

    /// <summary>The rung's script: the change log and its time index, and the two state tables.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_schema_changes (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    object_kind text,
    object_oid bigint,
    schema_name text,
    object_name text,
    parent_name text,
    change_kind text,
    previous_name text,
    detail text
);

CREATE INDEX IF NOT EXISTS idx_pg_schema_changes_time
    ON collect.pg_schema_changes(server_id, collection_time);

CREATE TABLE IF NOT EXISTS collect.pg_schema_object_state (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    object_kind text NOT NULL,
    object_oid bigint NOT NULL,
    schema_name text,
    object_name text,
    parent_oid bigint,
    parent_name text,
    definition text,
    definition_hash text,
    first_seen_at timestamp,
    changed_at timestamp,
    PRIMARY KEY (server_id, database_name, object_kind, object_oid)
);

CREATE TABLE IF NOT EXISTS collect.pg_schema_capture_state (
    server_id integer NOT NULL,
    database_name text NOT NULL,
    database_oid bigint,
    server_major integer,
    baseline_at timestamp,
    last_complete_read_at timestamp,
    PRIMARY KEY (server_id, database_name)
);
""";
}
