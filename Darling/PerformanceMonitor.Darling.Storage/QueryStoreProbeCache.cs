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
/// In-process memoization of <see cref="QueryStoreFetchProbe"/>'s verdict, so a recently confirmed reference skips the
/// store round trip. The touch guard (#3216) gates only the write, the verdict SELECT is unconditional (#3189).
/// <para>An entry is trusted for at most <see cref="QueryStoreLivenessTouchGuard.GuardHours"/>. The key is
/// <c>(serverId, databaseName, id, hash)</c>, so an in-place plan rewrite is a MISS and a real probe reports
/// <c>HashStale</c>. A <c>!Resolved || HashStale</c> reference is never confirmed.</para>
/// <para>No collector name in the key (the carryover dictionaries track who owes a fetch, #2902): the question is whether
/// the STORE resolves the id.</para>
/// <para>Unbounded: entries are small and the id population is dimension-shaped (<see cref="QueryStorePlanMap"/>).</para>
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
    /// Records that a real probe confirmed this key. Call ONLY for <c>Resolved: true, HashStale: false</c>, anything else must
    /// keep being probed. Both sides pass <see cref="FetchProbeVerdict.ConfirmedAtUtc"/> as <paramref name="nowUtc"/>, the
    /// store's row stamp, so entries expire with the touch guard and not all together in one wave.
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
