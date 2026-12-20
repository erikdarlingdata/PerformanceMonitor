/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V378 (#12133): <c>collect.pg_wraparound_tables</c>, the 20 relations with the oldest frozen transaction id or MultiXact id in each database, one capture an hour. A new
/// empty table and its (server, time) index, nothing scanned and no existing table altered. An older build never reads or writes it, so a rollback reads nothing differently.
/// The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns, which
/// <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgWraparoundTablesTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 378;

    public const string TableName = "pg_wraparound_tables";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_wraparound_tables (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    relation_name text,
    relkind text,
    owner_schema text,
    owner_table text,
    xid_age bigint,
    multixid_age bigint,
    relpages bigint,
    is_temp boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_wraparound_tables_time
    ON collect.pg_wraparound_tables(server_id, collection_time);
""";
}
