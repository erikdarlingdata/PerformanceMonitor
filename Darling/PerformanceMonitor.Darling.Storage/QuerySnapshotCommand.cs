/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V350 (#10165): <c>collect.query_snapshots.command</c>, the request's <c>sys.dm_exec_requests.command</c>.
/// <see cref="PerformanceMonitor.Collectors.QuerySnapshotsCollector"/> stores it, and the Long-Running Query read drops a request
/// whose command starts with BACKUP or RESTORE when the backups switch is on. NULL means unknown: the read keeps the row unless its
/// wait or text names a backup.
/// <para>Nullable with no DEFAULT, so the ADD COLUMN is catalog-only on a compressed hypertable. It is appended LAST in the collector's
/// payload order so a fresh store (generated from the payload columns, where this ALTER no-ops) and an upgraded one share one column
/// order. The trailing view refresh re-expands <c>v_query_snapshots</c>' pinned <c>SELECT *</c>.</para>
/// <para>Rolling back needs no step: an older build's COPY names its own columns and no older read names this one.</para>
/// </summary>
public static class QuerySnapshotCommand
{
    /// <summary>The rung that adds the column.</summary>
    public const int Version = 350;

    public const string MigrationSql = @"
ALTER TABLE collect.query_snapshots ADD COLUMN IF NOT EXISTS command text;
CREATE OR REPLACE VIEW v_query_snapshots AS SELECT * FROM query_snapshots;";
}
