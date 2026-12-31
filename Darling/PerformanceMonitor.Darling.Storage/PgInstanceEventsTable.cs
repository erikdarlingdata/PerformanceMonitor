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
/// V370 (#12056): <c>collect.pg_instance_events</c> (RDS <c>DescribeEvents</c>, <see cref="PgInstanceEventsCollector"/>),
/// <c>collect.pg_instance_metrics</c> (newest CloudWatch datapoint per signal, <see cref="PgInstanceMetricsCollector"/>) and
/// <c>collect.pg_instance_cluster</c> (cluster shape and queued maintenance, <see cref="PgInstanceClusterCollector"/>).
/// The tables come from <see cref="PgSchemaGenerator"/>, so an upgraded store and a fresh one share one column order.
/// The rung text must stay byte-identical to a fresh store's (<c>PgSchemaGeneratorTests</c>). The viewer probe's sentinel is <see cref="IndexName"/>.
/// </summary>
public static class PgInstanceEventsTable
{
    /// <summary>The rung that creates the table.</summary>
    public const int Version = 370;

    /// <summary>The index the generator emits for the table, and the viewer probe's sentinel.</summary>
    public const string IndexName = "idx_pg_instance_events_time";

    /// <summary>The index the generator emits for the CloudWatch signals table (#12056).</summary>
    public const string MetricsIndexName = "idx_pg_instance_metrics_time";

    /// <summary>The events table and its index, in <c>collect</c>.</summary>
    public static readonly string EventsSql = InCollect(PgInstanceEventsCollector.Instance);

    /// <summary>The CloudWatch signals table and its index, in <c>collect</c> (#12056). Created by this rung as well, because V370 is unmerged and the two tables ship together.</summary>
    public static readonly string MetricsSql = InCollect(PgInstanceMetricsCollector.Instance);

    /// <summary>The index the generator emits for the cluster shape and pending maintenance table (#12056).</summary>
    public const string ClusterIndexName = "idx_pg_instance_cluster_time";

    /// <summary>The cluster shape and pending maintenance table and its index, in <c>collect</c> (#12056). Created by this rung as well, for the same reason as <see cref="MetricsSql"/>.</summary>
    public static readonly string ClusterSql = InCollect(PgInstanceClusterCollector.Instance);

    /// <summary>The three tables and their indexes, the rung's text.</summary>
    public static readonly string MigrationSql = EventsSql + "\n\n" + MetricsSql + "\n\n" + ClusterSql;

    internal static string InCollect(ICollectorSchemaInfo collector) =>
        (PgSchemaGenerator.CreateTable(collector) + "\n\n" + PgSchemaGenerator.CreateIndex(collector))
            .Replace($"CREATE TABLE IF NOT EXISTS {collector.TargetTable} (", $"CREATE TABLE IF NOT EXISTS collect.{collector.TargetTable} (", System.StringComparison.Ordinal)
            .Replace($"ON {collector.TargetTable}(", $"ON collect.{collector.TargetTable}(", System.StringComparison.Ordinal);
}
