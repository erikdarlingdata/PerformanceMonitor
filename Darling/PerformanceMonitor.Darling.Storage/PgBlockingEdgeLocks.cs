/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V391 (#12276): the lock each blocked backend waits for, on <c>collect.pg_blocking_edges</c>: its lock type and mode, the relation oid and, when the lock's
/// database is the one the collector is connected to, the relation name. Four nullable columns, no default and no backfill: a catalog-only ADD COLUMN, so nothing is
/// rewritten, and NULL is what a row stored before the rung (or one whose blocked backend had no ungranted lock row at the read) holds. An older build never names
/// the columns, so a rollback reads nothing differently, and the rows it stores leave them NULL.
/// </summary>
public static class PgBlockingEdgeLocks
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 391;

    /// <summary>The rung's script: a catalog-only column addition. A store that created the table from this build's V71 text already has the columns, so the rung changes nothing there.</summary>
    public const string MigrationSql = """
/* V391 (#12276): the lock the blocked backend waits for. */
ALTER TABLE collect.pg_blocking_edges
    ADD COLUMN IF NOT EXISTS blocked_lock_type text,
    ADD COLUMN IF NOT EXISTS blocked_lock_mode text,
    ADD COLUMN IF NOT EXISTS blocked_lock_relation_oid bigint,
    ADD COLUMN IF NOT EXISTS blocked_lock_relation_name text;
""";
}
