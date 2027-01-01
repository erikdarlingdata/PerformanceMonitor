/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V424 (#14506): <c>postmaster_start_time</c> on <c>collect.pg_database_stats</c>, the start time of the server that answered (naive UTC).
/// It tells two nodes of a cluster endpoint apart where <c>stats_reset</c> is NULL. One nullable column with no default (a catalog-only
/// ADD COLUMN). NULL is a row from before the rung.
/// </summary>
public static class PgDatabaseStatsStartTime
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 424;

    /// <summary>The rung's script: a catalog-only column addition.</summary>
    public const string MigrationSql = """
/* V424 (#14506): the start time of the PostgreSQL server that answered a pg_stat_database sample. */
ALTER TABLE collect.pg_database_stats
    ADD COLUMN IF NOT EXISTS postmaster_start_time timestamp;
""";
}
