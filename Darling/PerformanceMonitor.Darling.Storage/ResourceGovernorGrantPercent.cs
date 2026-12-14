/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V349 (#11042): <c>collect.resource_governor_stats.request_max_memory_grant_percent</c>, the workload group's per-request memory grant cap as
/// a percent. <see cref="PerformanceMonitor.Collectors.ResourceGovernorStatsCollector"/> stores the server's <c>_numeric</c> column where it has
/// one (SQL Server 2019 and later, Managed Instance), which holds a fractional cap such as 12.5, and the integer column elsewhere. It is a
/// setting, not a counter: stored as read, never differenced, and the same on every row of one group until someone alters the group. NULL on a
/// row stored before this rung, and NULL means unknown.
///
/// <para>Nullable with no DEFAULT. The table is a plain table on every store
/// (<see cref="PerformanceMonitor.Collectors.ResourceGovernorStatsCollector.StaysPlainTable"/>), never a hypertable, so there is no compressed
/// chunk and the ADD COLUMN is catalog-only. <b>Appended LAST</b> in the collector's payload order, so a fresh store (generated from the payload
/// columns, where this ALTER no-ops) and an upgraded one share one column order. The table has no <c>v_</c> passthrough view.</para>
///
/// <para><b>Rolling back.</b> One nullable column. An older build's COPY names its own columns, so the column stays NULL on the rows it writes,
/// and no older read names it, so a rollback needs no step and no README line.</para>
/// </summary>
public static class ResourceGovernorGrantPercent
{
    /// <summary>The rung that adds the column.</summary>
    public const int Version = 349;

    public const string MigrationSql = @"
ALTER TABLE collect.resource_governor_stats ADD COLUMN IF NOT EXISTS request_max_memory_grant_percent double precision;";
}
