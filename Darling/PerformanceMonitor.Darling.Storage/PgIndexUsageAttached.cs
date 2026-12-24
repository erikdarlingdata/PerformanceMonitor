/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V395 (#12640): <c>collect.pg_index_usage_stats.is_attached</c>, true when the index is attached to a partitioned index and so cannot be dropped on its own.
/// One nullable boolean column, a catalog-only ADD COLUMN. NULL is a row from before the rung: unknown, not "not attached". A rollback reads nothing differently.
/// </summary>
public static class PgIndexUsageAttached
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 395;

    /// <summary>The rung's script: a catalog-only column addition. A store that created the table from this build's text already has the column.</summary>
    public const string MigrationSql = """
/* V395 (#12640): whether the index is attached to a partitioned index. */
ALTER TABLE collect.pg_index_usage_stats
    ADD COLUMN IF NOT EXISTS is_attached boolean;
""";
}
