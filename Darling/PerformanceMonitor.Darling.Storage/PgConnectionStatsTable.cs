/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V400 (#12769): <c>collect.pg_connection_stats</c>, who holds a PostgreSQL server's connections, one capture a minute. The CREATE
/// text is what <c>PgSchemaGenerator</c> emits.
/// </summary>
public static class PgConnectionStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 400;

    public const string TableName = "pg_connection_stats";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_connection_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    is_total boolean,
    is_other boolean,
    state text,
    database_name text,
    username text,
    application_name text,
    client_addr text,
    connections bigint,
    new_connections bigint,
    long_idle_connections bigint,
    max_state_seconds bigint,
    total_connections bigint,
    groups_total bigint,
    sessions_established bigint,
    state_is_redacted boolean
);

CREATE INDEX IF NOT EXISTS idx_pg_connection_stats_time
    ON collect.pg_connection_stats(server_id, collection_time);
""";
}
