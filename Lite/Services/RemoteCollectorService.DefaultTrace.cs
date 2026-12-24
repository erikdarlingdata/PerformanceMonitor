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
    /// Collects the built-in Default Trace events via the shared <see cref="DefaultTraceEventsCollector"/> definition.
    /// Read-only: a disabled default trace yields zero rows. Not collected on Azure SQL DB.
    /// </summary>
    private Task<int> CollectDefaultTraceEventsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(DefaultTraceEventsCollector.Instance, server, cancellationToken);
}
