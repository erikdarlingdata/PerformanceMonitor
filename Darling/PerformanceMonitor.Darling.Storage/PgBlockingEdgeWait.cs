/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V396 (#12692): <c>collect.pg_blocking_edges.blocked_wait_ms</c>, how long the blocked backend has waited for its lock, from <c>pg_locks.waitstart</c>.
/// One nullable bigint column, a catalog-only ADD COLUMN. NULL is not measured (a row from before the rung, PostgreSQL 13, a wait that just began):
/// readers then use the blocked query's duration. A rollback reads nothing differently.
/// </summary>
public static class PgBlockingEdgeWait
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 396;

    /// <summary>The rung's script: a catalog-only column addition. A store that created the table from this build's text already has the column.</summary>
    public const string MigrationSql = """
/* V396 (#12692): how long the blocked backend has waited for its lock. */
ALTER TABLE collect.pg_blocking_edges
    ADD COLUMN IF NOT EXISTS blocked_wait_ms bigint;
""";
}
