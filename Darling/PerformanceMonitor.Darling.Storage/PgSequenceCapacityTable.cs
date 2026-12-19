/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V368 (#12052): <c>collect.pg_sequence_capacity</c>, one row per sequence per database per daily run, with the facts the sequence and key headroom read judges
/// from (the owning column and its type, the last value, the minimum, maximum and increment, the cycle flag and whether the monitoring role could read the last
/// value). A new empty table and its (server, time) index, nothing scanned and no existing table altered. An older build never reads or writes it, so a rollback
/// reads nothing differently. The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns, which
/// <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgSequenceCapacityTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 368;

    public const string TableName = "pg_sequence_capacity";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_sequence_capacity (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    schema_name text,
    sequence_name text,
    owner_schema text,
    owner_table text,
    owner_column text,
    owner_kind text,
    column_type text,
    data_type text,
    last_value bigint,
    min_value bigint,
    max_value bigint,
    increment_by bigint,
    cycle boolean,
    readable boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_sequence_capacity_time
    ON collect.pg_sequence_capacity(server_id, collection_time);
""";
}
