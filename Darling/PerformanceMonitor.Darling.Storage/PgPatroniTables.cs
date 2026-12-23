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
/// V407 (#12875): <c>collect.pg_patroni_cluster</c> (<see cref="PgPatroniClusterCollector"/>) and
/// <c>collect.pg_patroni_history</c> (<see cref="PgPatroniHistoryCollector"/>). The text comes from
/// <see cref="PgSchemaGenerator"/>, so an upgraded store and a fresh one share one column order.
/// </summary>
public static class PgPatroniTables
{
    /// <summary>The rung that creates the tables.</summary>
    public const int Version = 407;

    /// <summary>The cluster snapshot table and its index, in <c>collect</c>.</summary>
    public static readonly string ClusterSql = InCollect(PgPatroniClusterCollector.Instance);

    /// <summary>The history table and its index, in <c>collect</c>.</summary>
    public static readonly string HistorySql = InCollect(PgPatroniHistoryCollector.Instance);

    /// <summary>Both tables, the rung's text.</summary>
    public static readonly string MigrationSql = ClusterSql + "\n\n" + HistorySql;

    private static string InCollect(ICollectorSchemaInfo collector) =>
        (PgSchemaGenerator.CreateTable(collector) + "\n\n" + PgSchemaGenerator.CreateIndex(collector))
            .Replace($"CREATE TABLE IF NOT EXISTS {collector.TargetTable} (", $"CREATE TABLE IF NOT EXISTS collect.{collector.TargetTable} (", System.StringComparison.Ordinal)
            .Replace($"ON {collector.TargetTable}(", $"ON collect.{collector.TargetTable}(", System.StringComparison.Ordinal);
}
