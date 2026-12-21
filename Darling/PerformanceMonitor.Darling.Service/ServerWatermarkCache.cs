/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One cached watermark entry for a (server, collector) pair (#4197 part b). <see cref="FromUtcColumn"/> is not recomputable
/// from <see cref="Value"/>: it decides which column a definition's dedup compares against, so caching the value without its
/// frame could compare a UTC-stamped value against a local-stamped one (#3778).
/// </summary>
internal readonly record struct ServerWatermarkEntry(
    DateTime? Value,
    bool FromUtcColumn,
    long? NumericValue);

/// <summary>
/// In-memory cache of each server's per-collector watermark, keyed like <see cref="DarlingCollectorRunner"/>'s other
/// per-server-and-collector dictionaries (#4197 part b). It holds the answer and does not read it: the first read for a pair, or
/// the first after <see cref="InvalidateServer"/>/<see cref="Invalidate"/>, goes to the store through the runner's
/// <c>GetLastCollectedTimeAsync</c> family. Query Store's per-database watermark is cached by <c>DatabaseWatermarkCache</c>.
///
/// <para><b>Advance:</b> after a batch COMMITS, the caller calls <see cref="Advance"/> with the max watermark over the rows the
/// batch wrote, and the cache keeps the GREATER of that and its value. A batch that writes zero rows must not call it.</para>
///
/// <para><b>Invalidate:</b> any fault in a run (collection, dedup, write, or cancel) drops the entry so the next run re-seeds
/// from the store. A watermark that advances past uncommitted rows skips events (data loss), while one that lags only
/// re-collects duplicates.</para>
/// </summary>
internal sealed class ServerWatermarkCache
{
    private readonly ConcurrentDictionary<(int ServerId, string Collector), ServerWatermarkEntry> _entries = new();

    /// <summary>Returns the cached entry, or <c>null</c> on a cache miss (never seeded, or invalidated).</summary>
    public ServerWatermarkEntry? TryGet(int serverId, string collector)
        => _entries.TryGetValue((serverId, collector), out var entry) ? entry : null;

    /// <summary>
    /// Seeds the cache with a store-read value. Overwrites any existing entry unconditionally — callers
    /// only seed after a miss, so there is nothing to compare against.
    /// </summary>
    public void Seed(int serverId, string collector, DateTime? value, bool fromUtcColumn, long? numericValue)
        => _entries[(serverId, collector)] = new ServerWatermarkEntry(value, fromUtcColumn, numericValue);

    /// <summary>
    /// Advances the cached watermark to the greater of the batch's own max value and what is cached. It never moves backwards
    /// except through <see cref="Invalidate"/> plus a reseed from the store's true MAX. A miss seeds with the batch's value.
    /// </summary>
    public void Advance(int serverId, string collector, DateTime? batchMaxValue, bool fromUtcColumn, long? batchMaxNumericValue)
    {
        var key = (serverId, collector);

        _entries.AddOrUpdate(
            key,
            addValueFactory: static (_, seed) => seed,
            updateValueFactory: static (_, existing, seed) =>
            {
                var value = Greater(existing.Value, seed.Value);
                var numeric = Greater(existing.NumericValue, seed.NumericValue);

                /* The frame flag belongs to whichever value is now newer; on a tie (or when the batch
                   contributed nothing new) the existing frame stands, since re-adopting the incoming
                   frame on an unchanged value would be free to flip without cause. */
                var fromUtc = seed.Value.HasValue && seed.Value == value ? seed.FromUtcColumn : existing.FromUtcColumn;

                return new ServerWatermarkEntry(value, fromUtc, numeric);
            },
            factoryArgument: new ServerWatermarkEntry(batchMaxValue, fromUtcColumn, batchMaxNumericValue));
    }

    /// <summary>Drops one (server, collector) entry — a fault in that run, so the next call re-seeds.</summary>
    public void Invalidate(int serverId, string collector)
        => _entries.TryRemove((serverId, collector), out _);

    /// <summary>
    /// Drops every cached entry for a server on a reconnect (like <see cref="DarlingCollectorRunner"/>'s
    /// <c>OnServerReconnected</c>) or a re-add under the same <c>server_id</c>, where the store's real MAX may sit anywhere
    /// relative to what was cached.
    /// </summary>
    public void InvalidateServer(int serverId)
    {
        foreach (var key in _entries.Keys)
        {
            if (key.ServerId == serverId)
            {
                _entries.TryRemove(key, out _);
            }
        }
    }

    private static DateTime? Greater(DateTime? left, DateTime? right)
    {
        if (left is null)
        {
            return right;
        }

        if (right is null)
        {
            return left;
        }

        return left.Value >= right.Value ? left : right;
    }

    private static long? Greater(long? left, long? right)
    {
        if (left is null)
        {
            return right;
        }

        if (right is null)
        {
            return left;
        }

        return left.Value >= right.Value ? left : right;
    }
}
