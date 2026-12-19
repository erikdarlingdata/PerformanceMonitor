/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V376 (#12100): <c>collect.pg_host_stats</c>, one row per self-hosted PostgreSQL server per five-minute snapshot with the host's CPU, memory, load average and free
/// disk, read through the optional <c>system_stats</c> extension. A new empty table and its (server, time) index, nothing scanned and no existing table altered. An older
/// build never reads or writes it, so a rollback reads nothing differently. The text of the CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload
/// columns, which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgHostStatsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 376;

    public const string TableName = "pg_host_stats";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_host_stats (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    cpu_busy_percent double precision,
    cpu_user_percent double precision,
    cpu_system_percent double precision,
    cpu_iowait_percent double precision,
    cpu_count integer,
    cpu_cores integer,
    memory_total_bytes bigint,
    memory_used_bytes bigint,
    memory_free_bytes bigint,
    memory_cache_bytes bigint,
    swap_total_bytes bigint,
    swap_used_bytes bigint,
    load_avg_1m double precision,
    load_avg_5m double precision,
    load_avg_15m double precision,
    data_dir_mount text,
    data_dir_total_bytes bigint,
    data_dir_used_bytes bigint,
    data_dir_free_bytes bigint,
    disks text
);

CREATE INDEX IF NOT EXISTS idx_pg_host_stats_time
    ON collect.pg_host_stats(server_id, collection_time);
""";
}
