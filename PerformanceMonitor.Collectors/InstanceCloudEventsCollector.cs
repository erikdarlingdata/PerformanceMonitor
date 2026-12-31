/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>Restarts, failovers, maintenance and changes of the instance, one row per event.</summary>
public sealed class InstanceCloudEventsCollector : InstanceCloudCollectorBase<PgInstanceEventsCollector.Row>
{
    public static InstanceCloudEventsCollector Instance { get; } = new();

    private InstanceCloudEventsCollector()
        : base("instance_cloud_events", PgInstanceEventsCollector.Instance)
    {
    }
}
