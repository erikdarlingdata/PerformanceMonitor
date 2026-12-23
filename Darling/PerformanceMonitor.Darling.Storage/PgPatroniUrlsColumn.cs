/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V408 (#12875): <c>config.config_monitored_servers.patroni_urls</c>, one nullable text column with no default, so the script is catalog-only.
/// NULL means no Patroni read. The CHECK bounds the length behind a <c>pg_constraint</c> guard; the exact rules live in <c>PatroniUrlsSetting</c>.
/// </summary>
public static class PgPatroniUrlsColumn
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 408;

    /// <summary>The name of the guarded CHECK on the addresses.</summary>
    public const string ConstraintName = "config_monitored_servers_patroni_urls_check";

    /// <summary>The rung's script: one catalog-only column and the guarded length CHECK.</summary>
    public const string MigrationSql = """
/* V408 (#12875): a PostgreSQL server's Patroni addresses. */
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS patroni_urls text;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'config_monitored_servers_patroni_urls_check'
                     AND conrelid = 'config.config_monitored_servers'::regclass) THEN
        ALTER TABLE config.config_monitored_servers
            ADD CONSTRAINT config_monitored_servers_patroni_urls_check CHECK (
                patroni_urls IS NULL OR char_length(patroni_urls) <= 1000);
    END IF;
END $$;
""";
}
