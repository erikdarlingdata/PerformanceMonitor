/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.Concurrent;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// In-process memoization of <see cref="QueryStoreFetchProbe"/>'s verdict, so a reference confirmed resolved-and-current
/// recently never reaches the store's probe round trip.
///
/// <para><b>Why.</b> #3189 measured the touch-and-probe's final <c>SELECT</c> at 52.7% of <c>query_store</c> wall time: 30,950,148
/// references examined in 24 hours to find 437,876 (1.4%) missing. The touch guard (#3216) only gates the WRITE, the verdict SELECT
/// is unconditional (<see cref="QueryStoreLivenessTouchGuard"/>). Recurrence measured on top-N samples: 77.3% of plan ids and 80.1%
/// of query ids recur between windows two hours apart, a lower bound.</para>
///
/// <para><b>Correctness.</b> An entry is trusted for at most <see cref="QueryStoreLivenessTouchGuard.GuardHours"/>, the staleness
/// the touch guard already accepts for the same rows. The key is <c>(serverId, databaseName, id, hash)</c>, so an in-place plan
/// rewrite is a MISS and falls through to a real probe that reports <c>HashStale</c>. A reference that is <c>!Resolved || HashStale</c>
/// is never confirmed, so it is probed every cycle.</para>
///
/// <para><b>No <c>collectorName</c> in the key.</b> The carryover dictionaries track which collector owes a fetch (#2902). This cache
/// answers "does the STORE resolve this id", independent of who asks.</para>
///
/// <para>Unbounded, not an LRU: entries are small, the id population is dimension-shaped (see <see cref="QueryStorePlanMap"/>), and an
/// unreferenced id is just inert memory. If that matters, a periodic sweep on the expiry would fix it.</para>
/// </summary>
public sealed class QueryStoreProbeCache
{
    private readonly record struct Key(int ServerId, string DatabaseName, long Id, string? Hash);

    private readonly ConcurrentDictionary<Key, DateTime> _confirmedAtUtc = new();

    /// <summary>
    /// True when this exact (server, database, id, hash) was confirmed resolved-and-current within <paramref name="ttl"/> of
    /// <paramref name="nowUtc"/>, so the caller may treat it as <c>Resolved: true, HashStale: false</c> without a round trip.
    /// </summary>
    public bool IsFresh(int serverId, string databaseName, long id, string? hash, DateTime nowUtc, TimeSpan ttl)
    {
        if (databaseName is null)
        {
            throw new ArgumentNullException(nameof(databaseName));
        }

        return _confirmedAtUtc.TryGetValue(new Key(serverId, databaseName, id, hash), out var confirmedAtUtc)
            && nowUtc - confirmedAtUtc < ttl;
    }

    /// <summary>
    /// Records that a real probe just confirmed this (server, database, id, hash) resolved and current. Call ONLY for
    /// <c>Resolved: true, HashStale: false</c>, anything else must keep being probed. <paramref name="nowUtc"/> is the instant the
    /// entry counts from. Both sides pass <see cref="FetchProbeVerdict.ConfirmedAtUtc"/>, the store's stamp for the row, so an entry
    /// expires when the touch guard lets the row be written again. Otherwise every entry confirmed in a process's first cycle would
    /// expire together and the rows would be probed and written in one wave each guard window.
    /// </summary>
    public void Confirm(int serverId, string databaseName, long id, string? hash, DateTime nowUtc)
    {
        if (databaseName is null)
        {
            throw new ArgumentNullException(nameof(databaseName));
        }

        _confirmedAtUtc[new Key(serverId, databaseName, id, hash)] = nowUtc;
    }

    /// <summary>
    /// Splits <paramref name="references"/> into what a fresh cache entry answers and what needs a real probe, given the shared TTL.
    /// Ids not selected are implicitly resolved-and-current. A pure partition: no store I/O, no cache mutation.
    /// </summary>
    public List<(long Id, string? Hash)> SelectNeedingProbe(
        int serverId,
        string databaseName,
        IReadOnlyList<(long Id, string? Hash)> references,
        DateTime nowUtc,
        TimeSpan ttl)
    {
        if (references is null)
        {
            throw new ArgumentNullException(nameof(references));
        }

        var needingProbe = new List<(long Id, string? Hash)>(references.Count);
        foreach (var reference in references)
        {
            if (!IsFresh(serverId, databaseName, reference.Id, reference.Hash, nowUtc, ttl))
            {
                needingProbe.Add(reference);
            }
        }

        return needingProbe;
    }
}
