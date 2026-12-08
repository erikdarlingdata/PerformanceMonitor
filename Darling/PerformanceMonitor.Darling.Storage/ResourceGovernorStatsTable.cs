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
/// V344 (#10539): <c>collect.resource_governor_stats</c>, one row per workload group per run with its pool's counters, written by
/// <see cref="ResourceGovernorStatsCollector"/>. Generated from the definition's payload columns by <see cref="PgSchemaGenerator"/>, so a
/// store upgraded by this rung and a fresh store (V1 creates every catalog table) share one column order. <c>CREATE TABLE IF NOT EXISTS</c>
/// makes it a no-op on a fresh store. It is a plain table on every store (<see cref="ResourceGovernorStatsCollector.StaysPlainTable"/>), so it
/// is never converted to a hypertable and the hypertable grid does not move. The retention purge comes from the catalog and the schedule
/// defaults as a time-sliced DELETE through the <c>(server_id, collection_time)</c> index, and it is not in the gated raw purge's coverage, so
/// it keeps the schedule's retention.
///
/// <para><b>Pool columns repeat per group row.</b> The pool columns (<c>pool_name</c>, <c>pool_statistics_start_time</c>,
/// <c>pool_total_cpu_usage_ms</c>, <c>min_cpu_percent</c>, <c>max_cpu_percent</c>, <c>cap_cpu_percent</c>, <c>max_memory_kb</c>,
/// <c>used_memory_kb</c>, <c>out_of_memory_count</c>), the pool delta <c>delta_pool_cpu_usage_ms</c> included, are the pool's and repeat
/// on every group row of that pool. A reader takes them once per <c>(server_id, pool_id, collection_time)</c> and never sums them over
/// rows. A group new in an existing pool is a baseline row (<c>sample_interval_seconds</c> 0) that still carries the pool's delta. A pool
/// with no workload group has no row.</para>
///
/// <para><b>Rolling back.</b> A new table. An older build never reads or writes it, so a rollback needs no step and no README line.</para>
/// </summary>
public static class ResourceGovernorStatsTable
{
    /// <summary>The rung that creates the table.</summary>
    public const int Version = 344;

    /// <summary>The table and its <c>(server_id, collection_time)</c> index, resolved in <c>collect</c> through the migration's search path.</summary>
    public static readonly string MigrationSql =
        "/* V344: resource_governor_stats collector (#10539). Generated from the collector definition. */\n"
        + PgSchemaGenerator.CreateTable(ResourceGovernorStatsCollector.Instance) + "\n"
        + (PgSchemaGenerator.CreateIndex(ResourceGovernorStatsCollector.Instance) ?? string.Empty) + "\n";
}
