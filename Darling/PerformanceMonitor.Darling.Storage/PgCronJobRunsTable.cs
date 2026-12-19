/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V372 (#12103): <c>collect.pg_cron_job_runs</c>, the pg_cron job list and the finished runs of each job, with the (server, time) index. A new empty table, nothing
/// scanned and no existing table altered. An older build never reads or writes it, so a rollback reads nothing differently. The text of the CREATE is what
/// <c>PgSchemaGenerator</c> emits from the collector's payload columns, which <c>PgSchemaGeneratorTests.EveryPostgresRung_IsIdenticalToTheGeneratedSchema</c> asserts.
/// </summary>
public static class PgCronJobRunsTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 374;

    public const string TableName = "pg_cron_job_runs";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_cron_job_runs (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    job_id bigint,
    job_name text,
    schedule text,
    job_database text,
    job_username text,
    active boolean,
    run_id bigint,
    status text,
    return_message text,
    start_time timestamp,
    end_time timestamp
);

CREATE INDEX IF NOT EXISTS idx_pg_cron_job_runs_time
    ON collect.pg_cron_job_runs(server_id, collection_time);
""";
}
