/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V349 (#11042): <c>collect.resource_governor_stats.request_max_memory_grant_percent</c>, the group's per-request grant cap.
/// The collector stores the <c>_numeric</c> column where the server has one (a fractional cap such as 12.5), else the integer column.
/// A setting, never differenced. NULL means unknown.
///
/// <para>Nullable with no DEFAULT: the table is plain on every store
/// (<see cref="PerformanceMonitor.Collectors.ResourceGovernorStatsCollector.StaysPlainTable"/>), so the ADD COLUMN is catalog-only.
/// Appended LAST in the payload order so a fresh store (where this ALTER no-ops) and an upgraded one share one column order.</para>
///
/// <para>Rollback needs no step: an older build's COPY names its own columns, and no older read names this one.</para>
/// </summary>
public static class ResourceGovernorGrantPercent
{
    /// <summary>The rung that adds the column.</summary>
    public const int Version = 349;

    public const string MigrationSql = @"
ALTER TABLE collect.resource_governor_stats ADD COLUMN IF NOT EXISTS request_max_memory_grant_percent double precision;";
}
