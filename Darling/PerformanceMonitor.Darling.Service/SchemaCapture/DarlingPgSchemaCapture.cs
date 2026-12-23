/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>#12809: the pass of the <c>pg_schema_changes</c> collector. It answers a successful run of no rows until the pass itself is here.</summary>
public static class DarlingPgSchemaCapture
{
    public static Task<CollectorRunResult> RunAsync(DarlingCollectorRunner runner, ServerRuntime server, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(runner);
        ArgumentNullException.ThrowIfNull(server);
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new CollectorRunResult(0, 0, 0, CollectorContext.NoMeasurements));
    }
}
