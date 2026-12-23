/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V406: <c>config.config_monitored_servers</c> gains the four PgBouncer settings of a server entry (#12844), nullable, no default
/// and no backfill, a catalog-only change. NULL means the entry has no PgBouncer set.
/// </summary>
public static class PgBouncerSettingColumns
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 406;

    /// <summary>The rung's script.</summary>
    public const string MigrationSql = """
/* V406: the PgBouncer settings of a server entry. The password column is a secret. */
ALTER TABLE config.config_monitored_servers
    ADD COLUMN IF NOT EXISTS pgbouncer_addresses text,
    ADD COLUMN IF NOT EXISTS pgbouncer_username text,
    ADD COLUMN IF NOT EXISTS pgbouncer_encrypted_password text,
    ADD COLUMN IF NOT EXISTS pgbouncer_encrypt_mode text;
""";
}
