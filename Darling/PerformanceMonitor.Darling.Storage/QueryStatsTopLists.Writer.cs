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
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

public static partial class QueryStatsTopLists
{
    /// <summary>What one tick did: the lists it found due, built, left for the next tick and failed to build, and whether a manual refresh held the lock.</summary>
    public sealed record TickResult(int Due, int Built, int Deferred, int Failed, bool Skipped);

    /// <summary>Builds the lists that are due. <paramref name="full"/> looks for missing older days too.</summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource source, DateTime nowUtc, bool full, ILogger? logger, CancellationToken cancellationToken)
        => Task.FromResult(new TickResult(0, 0, 0, 0, false));
}
