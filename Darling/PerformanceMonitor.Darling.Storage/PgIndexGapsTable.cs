/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V380 (#12137): <c>collect.pg_index_gaps</c>, one row per duplicate index, overlapping index or foreign key without a supporting index per database per daily run. A new empty
/// table and its (server, time) index, nothing scanned and no existing table altered. An older build never reads or writes it, so a rollback reads nothing differently. The text of the
/// CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns, which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgIndexGapsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 380;

    public const string TableName = "pg_index_gaps";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_index_gaps (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    table_name text,
    kind text,
    index_name text,
    covering_index_name text,
    index_columns text,
    covering_columns text,
    constraint_name text,
    referenced_schema text,
    referenced_table text,
    index_bytes bigint,
    covering_bytes bigint,
    table_bytes bigint,
    index_is_unique boolean,
    index_backs_constraint boolean,
    droppable boolean,
    is_partitioned boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_index_gaps_time
    ON collect.pg_index_gaps(server_id, collection_time);
""";
}
