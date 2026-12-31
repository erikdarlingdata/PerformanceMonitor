/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V413 (#13213): <c>config.config_monitored_servers.google_resource_name</c>, the Google resource name of a Cloud SQL or AlloyDB
/// server. NULL means no Google Cloud read. The CHECK is a coarse backstop: the exact rules live in <see cref="GoogleResourceSettings"/>.
/// </summary>
public static class PgGoogleResourceName
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 413;

    /// <summary>The name of the guarded CHECK on the resource name.</summary>
    public const string ConstraintName = "config_monitored_servers_google_resource_name_check";

    /// <summary>The rung's script: one catalog-only column and the guarded shape CHECK.</summary>
    public const string MigrationSql = """
/* V413 (#13213): the Google resource name of a Cloud SQL or AlloyDB server. */
ALTER TABLE config.config_monitored_servers ADD COLUMN IF NOT EXISTS google_resource_name text;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'config_monitored_servers_google_resource_name_check'
                     AND conrelid = 'config.config_monitored_servers'::regclass) THEN
        ALTER TABLE config.config_monitored_servers
            ADD CONSTRAINT config_monitored_servers_google_resource_name_check CHECK (
                google_resource_name IS NULL OR (
                    char_length(google_resource_name) <= 400
                    AND google_resource_name ~ '^projects/[a-z0-9.:/-]+$'));
    END IF;
END $$;
""";
}
