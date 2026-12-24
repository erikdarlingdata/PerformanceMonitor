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
    /// Collects retained SQL Agent job-run history via the shared <see cref="JobHistoryCollector"/> definition. Read-only.
    /// Not collected on Azure SQL DB: the definition's AppliesTo is the gate. It does not gate on msdb access (#2559), since that
    /// is a grant: a missing grant fails into PERMISSIONS and a granted permission takes effect on the next cycle.
    /// </summary>
    private Task<int> CollectJobHistoryAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(JobHistoryCollector.Instance, server, cancellationToken);
}
