/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V398 (#12756): <c>collect.pg_progress</c>, one row per running index build, ANALYZE, CLUSTER, base backup or COPY per one-minute
/// sample, none when nothing runs. The CREATE text is what <c>PgSchemaGenerator</c> emits.
/// </summary>
public static class PgProgressTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 398;

    public const string TableName = "pg_progress";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_progress (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    pid integer,
    backend_start timestamp,
    query_start timestamp,
    datname text,
    relid bigint,
    relation text,
    operation text,
    command text,
    phase text,
    done bigint,
    total bigint,
    unit text,
    current_locker_pid integer
);

CREATE INDEX IF NOT EXISTS idx_pg_progress_time
    ON collect.pg_progress(server_id, collection_time);
""";
}
