/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V390 (#12299): the Azure resource id of a PostgreSQL flexible server, and the memory percent Azure Monitor reports for it.
/// Two nullable columns with no default and no backfill, so the script is a catalog change only and rewrites nothing.
/// <c>config.config_monitored_servers.azure_resource_id</c> is NULL for every existing row, which is "no Azure Monitor read", exactly as before.
/// <c>collect.pg_cpu_utilization.memory_percent</c> is NULL on every Aurora row, because Performance Insights reports memory in bytes.
/// The CHECK is a coarse backstop behind a <c>pg_constraint</c> guard, as V169's is: it stops a blind write from storing a value no surface would
/// accept. The exact rules, with their messages, live in <c>AzureResourceSettings</c>. An older build never names either column, so a rollback
/// reads nothing differently. No new table, so the hypertable count is unchanged.
/// </summary>
public static class PgAzureResourceId
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 390;

    /// <summary>The name of the guarded CHECK on the resource id.</summary>
    public const string ConstraintName = "config_monitored_servers_azure_resource_id_check";

    /// <summary>The rung's script: two catalog-only columns and the guarded shape CHECK.</summary>
    public const string MigrationSql = """
/* V390 (#12299): the Azure resource id of a flexible server, and Azure Monitor's memory percent. */
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS azure_resource_id text;
ALTER TABLE collect.pg_cpu_utilization ADD COLUMN IF NOT EXISTS memory_percent double precision;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'config_monitored_servers_azure_resource_id_check'
                     AND conrelid = 'config.config_monitored_servers'::regclass) THEN
        ALTER TABLE config.config_monitored_servers
            ADD CONSTRAINT config_monitored_servers_azure_resource_id_check CHECK (
                azure_resource_id IS NULL OR (
                    char_length(azure_resource_id) <= 400
                    AND azure_resource_id ~* '^/subscriptions/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/resourcegroups/[a-z0-9_().-]+/providers/microsoft\.dbforpostgresql/flexibleservers/[a-z0-9-]+$'));
    END IF;
END $$;
""";
}
