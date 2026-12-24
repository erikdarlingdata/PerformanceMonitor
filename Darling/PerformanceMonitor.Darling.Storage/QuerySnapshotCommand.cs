/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V350 (#10165): <c>sys.dm_exec_requests.command</c>. With the backups switch on, Long-Running Query drops BACKUP and RESTORE
/// commands. NULL is unknown: the row stays unless its wait or text names a backup.
/// <para>Nullable with no DEFAULT (catalog-only on a compressed hypertable), appended LAST so fresh and upgraded stores share
/// column order. The view refresh re-expands <c>v_query_snapshots</c>' <c>SELECT *</c>.</para>
/// </summary>
public static class QuerySnapshotCommand
{
    /// <summary>The rung that adds the column.</summary>
    public const int Version = 350;

    public const string MigrationSql = @"
ALTER TABLE collect.query_snapshots ADD COLUMN IF NOT EXISTS command text;
CREATE OR REPLACE VIEW v_query_snapshots AS SELECT * FROM query_snapshots;";
}
