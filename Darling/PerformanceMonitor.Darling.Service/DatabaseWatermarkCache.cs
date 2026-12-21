/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One cached per-database Query Store watermark. <see cref="Value"/> is the newest <c>last_execution_time</c> over every
/// row with <c>collection_time</c> above <see cref="SeedFloor"/>. <see cref="Witness"/> is a lower bound on the
/// <c>collection_time</c> of a row whose value equals <see cref="Value"/>, or null when not known (#4749).
/// <see cref="SeededAt"/> is the run clock at the store read that seeded the entry. <c>Advance</c> never moves it.
/// </summary>
internal readonly record struct DatabaseWatermarkEntry(DateTime? Value, DateTime? Witness, DateTime SeedFloor, DateTime SeededAt);

/// <summary>
/// What one item's batch would contribute to the cache, computed at read time and landed only after the
/// batch's COPY transaction commits.
/// </summary>
internal readonly record struct StagedDatabaseWatermark(DateTime? BatchMax, bool Foreign, DateTime CollectionTime);

/// <summary>
/// Exact per-(server, database) cache of the Query Store per-item watermark. On a hit it returns what the bounded store read
/// (<c>MAX(last_execution_time) WHERE collection_time &gt; floor</c>) would return. When that cannot be proven it misses and
/// the caller reads the store.
///
/// <para>Hit rule, for this cycle's floor F: no entry misses. F below the seeding floor misses. Seeded at least
/// <see cref="ReseedInterval"/> ago misses. Value null hits with null, because every write since the seed went through
/// <see cref="Advance"/> and none carried a value. Value set and witness above F hits with the value, because the witness
/// row is inside the read. Value set and witness null or not above F misses.</para>
///
/// <para>Assumption: the only writers of <c>query_store_stats</c> are the runner's live path (both arms advance this cache,
/// #5514), the backfill (which invalidates it) and retention (whole days, so it never removes a witness row inside a
/// three-hour floor). A new writer must invalidate this cache. A point-in-time restore or an async-replica failover of an
/// external store can leave the cached value too high for up to <see cref="ReseedInterval"/>, and the hourly re-seed limits
/// it. The same re-seed makes an unsupported second writer's deletion non-fatal. Age is measured on the run's collection
/// clock, and only a store read (<see cref="Seed"/>) resets it.</para>
///
/// <para>Values are truncated to microseconds and returned with Kind Unspecified, as the store read returns them.
/// <see cref="Advance"/> on a missing entry never seeds, and bumps that key's generation so an earlier store read cannot land
/// after a newer batch committed.</para>
///
/// <para>Generations are per key, plus a per-server epoch. A seed lands only if the token captured before its store read
/// (<see cref="TokenFor"/>) still equals the key's current token. A bump on one server or database must not reject another's
/// seed, or a mixed fleet would never fill the cache.</para>
/// </summary>
internal sealed class DatabaseWatermarkCache
{
    private readonly object _gate = new();
    private readonly Dictionary<(int ServerId, string Database), DatabaseWatermarkEntry> _entries = new();
    private readonly Dictionary<(int ServerId, string Database), long> _keyGeneration = new();
    private readonly Dictionary<int, long> _serverEpoch = new();

    /// <summary>The longest an entry may answer without a fresh store read.</summary>
    internal static readonly TimeSpan ReseedInterval = TimeSpan.FromHours(1);

    internal static DateTime Micro(DateTime v) =>
        DateTime.SpecifyKind(new DateTime(v.Ticks - v.Ticks % TimeSpan.TicksPerMicrosecond), DateTimeKind.Unspecified);

    /// <summary>
    /// The state a store read must still find unchanged when it lands: the server's epoch and the key's
    /// generation. A bump on one server or database does not change another key's token.
    /// </summary>
    internal readonly record struct SeedToken(long Epoch, long KeyGeneration);

    /// <summary>Captures the token for a key. Call it BEFORE the store read that will seed the key.</summary>
    public SeedToken TokenFor(int serverId, string database)
    {
        lock (_gate)
        {
            return TokenLocked(serverId, database);
        }
    }

    private SeedToken TokenLocked(int serverId, string database) =>
        new(_serverEpoch.GetValueOrDefault(serverId), _keyGeneration.GetValueOrDefault((serverId, database)));

    private void BumpKey(int serverId, string database)
    {
        var k = (serverId, database);
        _keyGeneration[k] = _keyGeneration.GetValueOrDefault(k) + 1;
    }

    public bool TryGet(int serverId, string database, DateTime floor, DateTime now, out DateTime? value)
    {
        lock (_gate)
        {
            value = null;
            if (!_entries.TryGetValue((serverId, database), out var e) || Micro(floor) < e.SeedFloor)
            {
                return false;
            }

            if (now - e.SeededAt >= ReseedInterval)
            {
                return false;
            }

            if (e.Value is null)
            {
                return true;
            }

            if (e.Witness is DateTime w && w > Micro(floor))
            {
                value = e.Value;
                return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Lands a store read's answer. <paramref name="witness"/> is the newest <c>collection_time</c> among the rows at
    /// <paramref name="value"/> inside the read (#4749). It is the row's own stamp, never the read's time, which would keep
    /// serving the value after the row left the floor. It is kept only for a non-null value.
    /// </summary>
    public void Seed(
        int serverId, string database, DateTime? value, DateTime floor, DateTime now, SeedToken token,
        DateTime? witness = null)
    {
        lock (_gate)
        {
            if (TokenLocked(serverId, database) != token)
            {
                return;
            }

            _entries[(serverId, database)] = new DatabaseWatermarkEntry(
                value is DateTime v ? Micro(v) : null,
                value is not null && witness is DateTime w ? Micro(w) : null,
                Micro(floor), now);
        }
    }

    public void Advance(int serverId, string database, DateTime? batchMax, DateTime batchCollectionTime)
    {
        lock (_gate)
        {
            if (!_entries.TryGetValue((serverId, database), out var e))
            {
                BumpKey(serverId, database);
                return;
            }

            if (batchMax is not DateTime raw)
            {
                return;
            }

            var m = Micro(raw);
            var ct = Micro(batchCollectionTime);
            if (e.Value is null || m > e.Value)
            {
                _entries[(serverId, database)] = e with { Value = m, Witness = ct };
            }
            else if (m == e.Value)
            {
                _entries[(serverId, database)] = e with { Witness = e.Witness is DateTime w && w > ct ? w : ct };
            }
        }
    }

    /// <summary>
    /// Drops one key's entry and bumps only that key's generation, so it rejects an in-flight seed for the same
    /// key and no other. That makes a per-database invalidate harmless to every other server and database.
    /// </summary>
    public void Invalidate(int serverId, string database)
    {
        lock (_gate)
        {
            BumpKey(serverId, database);
            _entries.Remove((serverId, database));
        }
    }

    /// <summary>Drops every entry of one server and bumps that server's epoch; other servers are untouched.</summary>
    public void InvalidateServer(int serverId)
    {
        lock (_gate)
        {
            _serverEpoch[serverId] = _serverEpoch.GetValueOrDefault(serverId) + 1;
            foreach (var k in _entries.Keys.Where(k => k.ServerId == serverId).ToList())
            {
                _entries.Remove(k);
            }
        }
    }
}
