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
/// V409 (#12844): <c>collect.pg_pgbouncer_pools</c>, <c>collect.pg_pgbouncer_stats</c> and
/// <c>collect.pg_pgbouncer_clients</c>. The text comes from <see cref="PgSchemaGenerator"/>, so an upgraded store and a fresh
/// one share one column order.
/// </summary>
public static class PgBouncerTables
{
    /// <summary>The rung that creates the tables.</summary>
    public const int Version = 409;

    /// <summary>The pools table and its index, in <c>collect</c>.</summary>
    public static readonly string PoolsSql = InCollect(PgBouncerPoolsCollector.Instance);

    /// <summary>The stats table and its index, in <c>collect</c>.</summary>
    public static readonly string StatsSql = InCollect(PgBouncerStatsCollector.Instance);

    /// <summary>The clients table and its index, in <c>collect</c>.</summary>
    public static readonly string ClientsSql = InCollect(PgBouncerClientsCollector.Instance);

    /// <summary>All three tables, the rung's text.</summary>
    public static readonly string MigrationSql = PoolsSql + "\n\n" + StatsSql + "\n\n" + ClientsSql;

    private static string InCollect(ICollectorSchemaInfo collector) =>
        (PgSchemaGenerator.CreateTable(collector) + "\n\n" + PgSchemaGenerator.CreateIndex(collector))
            .Replace($"CREATE TABLE IF NOT EXISTS {collector.TargetTable} (", $"CREATE TABLE IF NOT EXISTS collect.{collector.TargetTable} (", System.StringComparison.Ordinal)
            .Replace($"ON {collector.TargetTable}(", $"ON collect.{collector.TargetTable}(", System.StringComparison.Ordinal);
}
