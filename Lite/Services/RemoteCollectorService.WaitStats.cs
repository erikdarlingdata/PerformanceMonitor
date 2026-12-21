/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    private readonly Lazy<HashSet<string>> _ignoredWaitTypes;

    /// <summary>
    /// Loads the wait types to ignore from <see cref="IgnoredWaitTypes"/> (per-user copy, then the bundled fallback) so
    /// collection and the wait-stats tab use one list. Lazy&lt;T&gt; makes it thread-safe across parallel server tasks.
    /// Warns on an empty set so a missing list is visible (#1240).
    /// </summary>
    private HashSet<string> LoadIgnoredWaitTypes()
    {
        var waits = IgnoredWaitTypes.Load();
        if (waits.Count == 0)
        {
            _logger?.LogWarning("ignored_wait_types.json not found or empty (per-user or bundled); wait-stat filtering disabled");
        }
        return waits;
    }

    /// <summary>
    /// Collects wait statistics from sys.dm_os_wait_stats via <see cref="WaitStatsCollector"/>.
    /// </summary>
    private Task<int> CollectWaitStatsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(WaitStatsCollector.Instance, server, cancellationToken);
}
