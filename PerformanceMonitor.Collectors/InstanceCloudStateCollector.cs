/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>The instance, its replicas and their maintenance, a whole snapshot per collection time.</summary>
public sealed class InstanceCloudStateCollector : InstanceCloudCollectorBase<PgInstanceClusterCollector.Row>
{
    public static InstanceCloudStateCollector Instance { get; } = new();

    private InstanceCloudStateCollector()
        : base("instance_cloud_state", PgInstanceClusterCollector.Instance)
    {
    }
}
