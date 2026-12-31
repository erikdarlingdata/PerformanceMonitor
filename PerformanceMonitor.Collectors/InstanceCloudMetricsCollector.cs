/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>Storage, I/O, memory and replica lag figures of the instance.</summary>
public sealed class InstanceCloudMetricsCollector : InstanceCloudCollectorBase<PgInstanceMetricsCollector.Row>
{
    public static InstanceCloudMetricsCollector Instance { get; } = new();

    private InstanceCloudMetricsCollector()
        : base("instance_cloud_metrics", PgInstanceMetricsCollector.Instance)
    {
    }
}
