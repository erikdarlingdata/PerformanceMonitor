/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V405: <c>collect.pg_log_events</c> gains the client address of a log line, nullable, no default and no backfill, a catalog-only
/// change. NULL means the line does not carry it. A rollback reads nothing differently.
/// </summary>
public static class PgLogClientAddressColumn
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 405;

    /// <summary>The rung's script. A store that created the table from this build's text already has the column.</summary>
    public const string MigrationSql = """
/* V405: the client address of a log line. NULL means the line does not carry it. */
ALTER TABLE collect.pg_log_events
    ADD COLUMN IF NOT EXISTS client_address text;
COMMENT ON COLUMN collect.pg_log_events.client_address IS 'Client address the log line carries, without the port. NULL means the line does not carry it.';
""";
}
