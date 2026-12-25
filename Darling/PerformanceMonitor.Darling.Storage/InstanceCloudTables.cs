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
/// V415 (#13241): <c>collect.instance_cloud_metrics</c>, <c>collect.instance_cloud_events</c> and <c>collect.instance_cloud_state</c>, what
/// a cloud provider's API knows about a SQL Server instance. The tables come from <see cref="PgSchemaGenerator"/>, so an upgraded store
/// and a fresh one share one column order.
/// </summary>
public static class InstanceCloudTables
{
    /// <summary>The rung that creates the tables.</summary>
    public const int Version = 415;

    /// <summary>The three tables and their indexes, the rung's text.</summary>
    public static readonly string MigrationSql =
        PgInstanceEventsTable.InCollect(InstanceCloudMetricsCollector.Instance) + "\n\n"
        + PgInstanceEventsTable.InCollect(InstanceCloudEventsCollector.Instance) + "\n\n"
        + PgInstanceEventsTable.InCollect(InstanceCloudStateCollector.Instance);
}
