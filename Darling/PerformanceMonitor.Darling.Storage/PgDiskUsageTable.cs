/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V373 (#12096, #12097): <c>collect.pg_disk_usage</c>, one row per PostgreSQL server per five-minute snapshot with the WAL archiver's counters and backlog and the
/// size of what PostgreSQL itself keeps on disk (<c>pg_wal</c>, temp files, the log directory, tablespaces). A new empty table and its (server, time) index,
/// nothing scanned and no existing table altered. An older build never reads or writes it, so a rollback reads nothing differently. The text of the CREATE is
/// what <c>PgSchemaGenerator</c> emits from the collector's payload columns, which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgDiskUsageTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 373;

    public const string TableName = "pg_disk_usage";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_disk_usage (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    archive_mode text,
    archived_count bigint,
    failed_count bigint,
    last_archived_time timestamp,
    last_failed_wal text,
    last_failed_time timestamp,
    archiver_stats_reset timestamp,
    archive_ready_files bigint,
    archive_status_readable boolean,
    wal_dir_bytes bigint,
    wal_dir_files bigint,
    wal_readable boolean,
    temp_dir_bytes bigint,
    temp_dir_files bigint,
    temp_readable boolean,
    log_dir_bytes bigint,
    log_dir_files bigint,
    log_readable boolean,
    logging_collector boolean,
    tablespaces text,
    tablespaces_readable boolean,
    tablespace_measured_at timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_disk_usage_time
    ON collect.pg_disk_usage(server_id, collection_time);
""";
}
