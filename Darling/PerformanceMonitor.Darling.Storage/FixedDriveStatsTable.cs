/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V417 (#13309): <c>collect.fixed_drive_stats</c>, the free space of each fixed drive on a SQL Server host. The table comes from
/// <see cref="PgSchemaGenerator"/>, so an upgraded store and a fresh one share one column order.
/// </summary>
public static class FixedDriveStatsTable
{
    /// <summary>The rung that creates the table.</summary>
    public const int Version = 417;

    /// <summary>The table and its (server_id, collection_time) index, the rung's text.</summary>
    public static readonly string MigrationSql = PgInstanceEventsTable.InCollect(FixedDriveStatsCollector.Instance);
}
