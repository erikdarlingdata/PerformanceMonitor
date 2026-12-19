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
/// V370 (#12056): <c>collect.pg_instance_events</c>, <c>collect.pg_instance_metrics</c> and <c>collect.pg_instance_cluster</c>. The first is one row per control-plane event of an Aurora or RDS PostgreSQL instance (failover,
/// restart, parameter change, maintenance, low storage), written by <see cref="PgInstanceEventsCollector"/> from RDS <c>DescribeEvents</c>. The second is the newest CloudWatch datapoint of each instance
/// signal per collection, written by <see cref="PgInstanceMetricsCollector"/> from <c>GetMetricData</c>. The third is the cluster shape and the queued maintenance actions, one
/// snapshot per collection, written by <see cref="PgInstanceClusterCollector"/>.
///
/// <para><b>The table</b> is generated from the definition's payload columns by <see cref="PgSchemaGenerator"/>, so a store upgraded by this
/// rung and a fresh store (V1 creates every catalog table) share one column order. <c>CREATE TABLE IF NOT EXISTS</c> makes it a no-op on a
/// fresh store. It is a plain table on every store (<see cref="PgInstanceEventsCollector.StaysPlainTable"/>): an instance reports a handful of
/// events a day, so the hypertable grid does not move. The retention purge is a time-sliced DELETE through the <c>(server_id, collection_time)</c> index.</para>
///
/// <para><b>The sentinel</b> for the viewer probe is the generator's own index, <see cref="IndexName"/> on <c>(server_id, collection_time)</c>, which
/// the retention purge also uses. The rung text is the generator's table and index with <c>collect.</c> in front of each name, so it stays
/// byte-identical to what a fresh store creates (<c>PgSchemaGeneratorTests</c> holds every collector rung to that).</para>
///
/// <para><b>Rolling back.</b> A new table and an index. An older build never reads or writes them, so a rollback reads nothing differently.</para>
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

    private static string InCollect(ICollectorSchemaInfo collector) =>
        (PgSchemaGenerator.CreateTable(collector) + "\n\n" + PgSchemaGenerator.CreateIndex(collector))
            .Replace($"CREATE TABLE IF NOT EXISTS {collector.TargetTable} (", $"CREATE TABLE IF NOT EXISTS collect.{collector.TargetTable} (", System.StringComparison.Ordinal)
            .Replace($"ON {collector.TargetTable}(", $"ON collect.{collector.TargetTable}(", System.StringComparison.Ordinal);
}
