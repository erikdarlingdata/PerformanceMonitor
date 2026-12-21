/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The process's shared tier of baseline buckets (#3941): every successful compute any <see cref="PgBaselineProvider"/>
/// handed this object has made, so the scheduled pass, <c>analyze_server</c> and <c>compare_analysis</c> ask the store
/// for a (server, metric[, member]) series once per analysis hour.
///
/// <para>A cache and not shared providers, because the hosts read the store as different roles (worker owner, MCP
/// <c>mcp</c>, web <c>viewer</c>, #3914) and a provider carries its data source. Each provider keeps its own first tier
/// and consults this one on a miss. One instance per process.</para>
///
/// <para>An entry answers only the analysis hour it was computed for (the compute's window ends at that hour) and is dead
/// <see cref="PgBaselineProvider.CacheTtl"/> after the compute. Except (#4248, #4298, #4731): a daily-cache arm
/// (<see cref="PgBaselineProvider.IsDailyCacheArm"/>) is bounded by its key's analysis day, not the TTL.
/// <see cref="PgBaselineProvider.IsFresh"/> serves both the live check and the sweep so neither evicts a fresh daily entry.</para>
///
/// <para>Only a successful compute is shared, so one caller's timeout never blanks another's baselines. The provider's
/// type is part of the key, so the two engines never answer for each other. Thresholds and registration do not
/// invalidate: the buckets are statistics of stored rows, and removing a server leaves its history and hash id.</para>
/// </summary>
public sealed class BaselineCache
{
    private readonly ConcurrentDictionary<EntryKey, PgBaselineProvider.CachedBaseline> _entries = new();
    private long _lastSweepTicks = DateTime.UtcNow.Ticks;

    /// <summary>#9972: the baseline computes that outlive the pass that started them, one set for the process, so every
    /// provider handed this tier joins a running compute and counts toward the same limit.</summary>
    internal KeptBaselineComputes KeptComputes { get; } = new();

    /// <summary>A shared entry's identity: the provider kind (engine), the provider's own cache key
    /// (<c>{server}:{metric}[:{member}]</c>) and the analysis hour — the whole of what the compute's answer is a
    /// function of, besides the stored rows.</summary>
    private readonly record struct EntryKey(string Kind, int ServerId, string CacheKey, DateTime AnalysisHour);

    /// <summary>How many entries the tier holds right now, live or not yet swept.</summary>
    internal int Count => _entries.Count;

    internal bool TryGet(
        string kind, int serverId, string cacheKey, DateTime analysisHour,
        [NotNullWhen(true)] out PgBaselineProvider.CachedBaseline? entry)
    {
        if (_entries.TryGetValue(new EntryKey(kind, serverId, cacheKey, analysisHour), out entry)
            && IsLive(entry, DateTime.UtcNow))
        {
            return true;
        }

        entry = null;
        return false;
    }

    /// <summary>Shares a SUCCESSFUL compute — the caller never hands a failed one (null buckets) here.</summary>
    internal void Put(string kind, int serverId, string cacheKey, PgBaselineProvider.CachedBaseline entry)
    {
        _entries[new EntryKey(kind, serverId, cacheKey, entry.ComputedAt)] = entry;
        SweepIfDue(DateTime.UtcNow);
    }

    /// <summary>Drops every entry for <paramref name="serverId"/>, of every kind and hour.</summary>
    internal void Invalidate(int serverId)
    {
        foreach (var key in _entries.Keys.Where(k => k.ServerId == serverId).ToList())
        {
            _entries.TryRemove(key, out _);
        }
    }

    internal void Clear() => _entries.Clear();

    private static bool IsLive(PgBaselineProvider.CachedBaseline entry, DateTime nowUtc)
        => PgBaselineProvider.IsFresh(entry, nowUtc);

    /// <summary>At most once per quarter of <see cref="PgBaselineProvider.CacheTtl"/>, drops the entries no lookup can
    /// take any more, so the tier holds little beyond one TTL of computes. Without it the tier would grow for the life of
    /// the process: the keyed series follow each server's top statements, whose ids change from pass to pass.</summary>
    internal void SweepIfDue(DateTime nowUtc)
    {
        if (SweepIsDue(ref _lastSweepTicks, nowUtc))
        {
            RemoveDead(_entries, nowUtc);
        }
    }

    /// <summary>The sweep's gate, shared with each provider's own cache: true at most once per quarter of
    /// <see cref="PgBaselineProvider.CacheTtl"/> per <paramref name="lastSweepTicks"/>, and to one caller only.</summary>
    internal static bool SweepIsDue(ref long lastSweepTicks, DateTime nowUtc)
    {
        var last = Interlocked.Read(ref lastSweepTicks);
        return nowUtc.Ticks - last >= PgBaselineProvider.CacheTtl.Ticks / 4
               && Interlocked.CompareExchange(ref lastSweepTicks, nowUtc.Ticks, last) == last;
    }

    /// <summary>Drops every entry of <paramref name="entries"/> no lookup can take any more (a full
    /// <see cref="PgBaselineProvider.CacheTtl"/> old), and says how many.</summary>
    internal static int RemoveDead<TKey>(ConcurrentDictionary<TKey, PgBaselineProvider.CachedBaseline> entries, DateTime nowUtc)
        where TKey : notnull
    {
        var removed = 0;
        foreach (var pair in entries)
        {
            /* The pair, not the key: a compute that replaced this entry since the enumeration read it stays. */
            if (!IsLive(pair.Value, nowUtc) && entries.TryRemove(pair))
            {
                removed++;
            }
        }

        return removed;
    }
}

/// <summary>
/// #9972: baseline computes that run on a provider's own token (<see cref="PgBaselineProvider.GetOrComputeKeptAsync"/>,
/// <see cref="PgBaselineProvider.GetKeyedChunkKeptAsync"/>), so the detector deadline of an on-demand pass stops the
/// detector's wait and not the compute. One compute runs per <see cref="FlightKey"/>: a later caller joins it.
///
/// <para>A compute that outlives its pass holds one pooled store connection for at most
/// <see cref="PgBaselineProvider.SharedComputeTimeout"/>, so without a limit a run of calls could hold more than the pool
/// has. <see cref="MaxInFlight"/> computes run at once across every provider sharing this object. A caller past it gets
/// null and computes on its own token.</para>
/// </summary>
internal sealed class KeptBaselineComputes
{
    /// <summary>The most computes that run on a provider's own token at once: one pass's detectors' worth.</summary>
    internal const int MaxInFlight = PgAnomalyDetector.MaxDetectorParallelism;

    /// <summary>A compute's identity: the store it reads (the data source, so two roles never join each other's compute),
    /// the provider kind, the provider's cache key (for a keyed set, <see cref="PgBaselineProvider.KeyedFlightKeyFor"/>) and
    /// the key time.</summary>
    internal readonly record struct FlightKey(object Store, string Kind, string CacheKey, DateTime KeyTime);

    private readonly ConcurrentDictionary<FlightKey, Lazy<Task<IReadOnlyList<PgBaselineProvider.CachedBaseline>?>>> _flights = new();
    private int _inFlight;

    /// <summary>How many computes hold a slot right now.</summary>
    internal int InFlight => Volatile.Read(ref _inFlight);

    /// <summary>The computes running right now. A test waits on these instead of on a clock.</summary>
    internal Task[] Running() => _flights.Values.Where(flight => flight.IsValueCreated).Select(flight => (Task)flight.Value).ToArray();

    /// <summary>
    /// The compute already running for <paramref name="key"/>, or <paramref name="compute"/> started when a slot is free.
    /// Null when <see cref="MaxInFlight"/> are running and none is this key's. The slot is released when the compute ends.
    /// </summary>
    internal Task<IReadOnlyList<PgBaselineProvider.CachedBaseline>?>? JoinOrStart(
        FlightKey key, Func<Task<IReadOnlyList<PgBaselineProvider.CachedBaseline>?>> compute)
    {
        if (_flights.TryGetValue(key, out var running))
        {
            return running.Value;
        }

        if (Interlocked.Increment(ref _inFlight) > MaxInFlight)
        {
            Interlocked.Decrement(ref _inFlight);
            return null;
        }

        var mine = new Lazy<Task<IReadOnlyList<PgBaselineProvider.CachedBaseline>?>>(() => Task.Run(async () =>
        {
            try
            {
                return await compute();
            }
            finally
            {
                _flights.TryRemove(key, out _);
                Interlocked.Decrement(ref _inFlight);
            }
        }, CancellationToken.None));

        var flight = _flights.GetOrAdd(key, mine);
        if (!ReferenceEquals(flight, mine))
        {
            /* Another caller started this key's compute first: this one joins it and holds no slot. */
            Interlocked.Decrement(ref _inFlight);
        }

        return flight.Value;
    }
}
