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
    /// Collects per-table and per-index size, usage and locking statistics via the shared <see cref="IndexObjectStatsCollector"/>
    /// definition, which holds the dedicated per-database budget (#1135).
    /// </summary>
    private Task<int> CollectIndexObjectStatsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, cancellationToken);
}
