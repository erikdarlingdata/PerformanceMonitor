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
    /// Collects the SQL Agent service status snapshot via the shared <see cref="AgentStatusCollector"/> (#1433), the facts behind the
    /// Job History tab header and the "Agent Not Running" alert. Not collected on Azure SQL DB or AWS RDS: the shared AppliesTo
    /// is the gate. It does not gate on msdb access (#2559), since that is a grant: a missing grant fails into PERMISSIONS.
    /// </summary>
    private Task<int> CollectAgentStatusAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(AgentStatusCollector.Instance, server, cancellationToken);
}
