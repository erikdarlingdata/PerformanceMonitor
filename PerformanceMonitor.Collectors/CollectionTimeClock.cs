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
/// Guarantees that the <c>collection_time</c> stamped onto one (server, collector) pair's rows strictly increases within this
/// process (#3936). Both hosts capture it once per run as a bare <c>DateTime.UtcNow</c>, so a config reload that rebuilds a
/// server's run loop while an earlier body is still writing, or two runs closer than the clock's resolution, stamp the SAME
/// instant. For a one-row-per-run, no-watermark collector (cpu_scheduler_stats is the reported case) that makes "the newest
/// reading" ambiguous, and <c>ORDER BY collection_time DESC LIMIT 1</c> can return either snapshot from one read to the next.
///
/// <para>The fix is at the stamping site: nudging the instant forward by the smallest amount when it would collide with the
/// pair's last stamp makes every <c>collection_time</c> unique by construction. The CPU scheduler readers combine all the rows of
/// one <c>collection_time</c> into one (#5710), because stored collections can be split across same-instant rows.</para>
///
/// <para>Per-process only, like <see cref="CollectionIdGenerator"/>. Two hosts monitoring the same server independently (a
/// misconfiguration) can still collide, and the CPU scheduler readers then add the two snapshots together.</para>
///
/// <para>Never pruned: one <c>long</c> per (server, collector) pair ever run, the shape of <c>DarlingWorker</c>'s
/// <c>_detachedCollectorGates</c> and <c>_queryStoreGates</c>.</para>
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
