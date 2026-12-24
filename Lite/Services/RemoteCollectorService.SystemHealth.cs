/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /// <summary>
    /// Collects raw system_health Extended Events via <see cref="SystemHealthEventsCollector"/>. system_health is always
    /// on, so no session is created or started here. Not collected on Azure SQL DB.
    /// </summary>
    private Task<int> CollectSystemHealthEventsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(SystemHealthEventsCollector.Instance, server, cancellationToken);
}
