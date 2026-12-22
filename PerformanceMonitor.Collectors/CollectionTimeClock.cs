/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Makes the <c>collection_time</c> of one (server, collector) pair strictly increase within this process (#3936). A bare
/// <c>DateTime.UtcNow</c> can repeat (overlapping or very close runs), which leaves "newest reading" ambiguous.
/// <para>The CPU scheduler readers combine all rows of one <c>collection_time</c> (#5710), because stored collections can
/// be split across same-instant rows.</para>
/// <para>Per-process only, like <see cref="CollectionIdGenerator"/>: two hosts monitoring one server can still collide,
/// and those readers then add the snapshots together.</para>
/// <para>Never pruned, like <c>DarlingWorker</c>'s <c>_detachedCollectorGates</c>.</para>
/// </summary>
public static class CollectionTimeClock
{
    private static readonly ConcurrentDictionary<(int ServerId, string CollectorName), long> s_lastTicks = new();

    /// <summary>
    /// Returns <paramref name="now"/>, floored to the microsecond, unless that is not STRICTLY greater than the last value handed
    /// out for this (server, collector) pair, in which case it returns that value plus one microsecond
    /// (<see cref="StoredResolutionTicks"/>). Lock-free compare-and-swap via
    /// <see cref="ConcurrentDictionary{TKey,TValue}.AddOrUpdate{TArg}"/>, safe from concurrent server bodies.
    /// </summary>
    public static DateTime NextStrictlyAfter(int serverId, string collectorName, DateTime now)
    {
        var seedTicks = now.Ticks - now.Ticks % StoredResolutionTicks;
        var resultTicks = s_lastTicks.AddOrUpdate(
            (serverId, collectorName),
            addValueFactory: static (_, seed) => seed,
            updateValueFactory: static (_, lastTicks, seed) => seed > lastTicks ? seed : lastTicks + StoredResolutionTicks,
            factoryArgument: seedTicks);

        return new DateTime(resultTicks, now.Kind);
    }

    /// <summary>
    /// The finest instant PostgreSQL's <c>timestamp</c> and DuckDB's <c>TIMESTAMP</c> keep: one microsecond, ten .NET ticks. Both
    /// truncate anything finer on write, so flooring first and stepping a whole microsecond is what makes "strictly after" hold in
    /// the store, not just in memory.
    /// </summary>
    private const long StoredResolutionTicks = TimeSpan.TicksPerMicrosecond;
}
