/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V399 (#12757): <c>collect.pg_function_stats</c>, one row per function per database per capture. A new empty table and its (server, time) index. An older build
/// never reads or writes it, so a rollback reads nothing differently. The CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns.
/// </summary>
public static class PgFunctionStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 399;

    public const string TableName = "pg_function_stats";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_function_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    function_oid bigint,
    schema_name text,
    function_name text,
    identity_arguments text,
    language_name text,
    calls bigint,
    total_time_ms double precision,
    self_time_ms double precision,
    stats_reset timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_function_stats_time
    ON collect.pg_function_stats(server_id, collection_time);
""";
}
