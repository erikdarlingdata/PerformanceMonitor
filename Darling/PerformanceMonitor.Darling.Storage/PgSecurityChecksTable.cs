/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V403 (#12816): <c>collect.pg_security_checks</c>, one row per check per database per capture. A new empty table and its (server, time) index. An older
/// build never reads or writes it, so a rollback reads nothing differently. The CREATE is what <c>PgSchemaGenerator</c> emits from the collector's payload columns.
/// </summary>
public static class PgSecurityChecksTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 403;

    public const string TableName = "pg_security_checks";

    /// <summary>The rung's script: the table and its time index.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS collect.pg_security_checks (
    collection_id bigint NOT NULL,
    collection_time timestamp NOT NULL,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    database_name text,
    check_name text,
    scope text,
    state text,
    item_count bigint,
    items text,
    reason text
);

CREATE INDEX IF NOT EXISTS idx_pg_security_checks_time
    ON collect.pg_security_checks(server_id, collection_time);
""";
}
