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
    /// Collects what each marked agent identity holds, via the shared <see cref="AgentPermissionSnapshotsCollector"/> (#14085). With no
    /// identity marked for the server, the statement reads nothing and no row is stored. Not collected on Azure SQL Database.
    /// </summary>
    private Task<int> CollectAgentPermissionSnapshotsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(AgentPermissionSnapshotsCollector.Instance, server, cancellationToken);
}
