/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The 5-minute shared cache behind <c>get_store_host</c>, whose live read cost scales with the store (#3199).
/// <para>One entry and one gate per login role, because the profile's notes name the role that read it (#12835).</para>
/// <para>Each entry is an immutable <see cref="CacheEntry"/> behind a <c>volatile</c> reference: a tuple field could tear on the
/// lock-free fast path.</para>
/// <para>A failed gather is never cached, and <c>finally</c> releases the gate so the next call retries.</para>
/// </summary>
public sealed class StoreHostProfileCache : IDisposable
{
    /// <summary>The production singleton, registered once per host start (<c>DarlingMcpHostService.cs</c>,
    /// <c>DarlingWebEndpoints.cs</c>'s direct-call dispatch) so every caller of one login role shares a 5-minute window.
    /// A test builds its own instance instead, with an injected clock.</summary>
    public static readonly StoreHostProfileCache Shared = new(TimeSpan.FromMinutes(5));

    private sealed record CacheEntry(HostProfile Profile, DateTime GatheredAtUtc);

    private sealed class RoleSlot : IDisposable
    {
        public readonly SemaphoreSlim Gate = new(1, 1);
        public volatile CacheEntry? Entry;

        public void Dispose() => Gate.Dispose();
    }

    private readonly TimeSpan _ttl;
    private readonly Func<DateTime> _utcNow;

    /* Keyed by user name only, never a connection string: one slot per role the service connects with. */
    private readonly ConcurrentDictionary<string, RoleSlot> _slots = new(StringComparer.Ordinal);

    /// <summary>Public, not internal (unlike the rest of this file's neighbors, which favor <c>internal</c>):
    /// <c>GetStoreHost</c> is a public <c>[McpServerTool]</c> method — the SDK's own convention, matched by
    /// every other DI-service-typed parameter it takes (<c>PostgresConfig</c>, <c>DarlingAnalysisService</c>)
    /// — and a parameter type may never be less accessible than the method it appears on (CS0051).</summary>
    public StoreHostProfileCache(TimeSpan ttl, Func<DateTime>? utcNow = null)
    {
        _ttl = ttl;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    /// <summary>Returns the cached profile of <paramref name="postgres"/>'s login role when fresh, otherwise calls
    /// <paramref name="gather"/> once, even under concurrent callers of that role, and caches the result. The caller opens the connection <paramref name="gather"/> needs inside
    /// the delegate, so a hit opens none.
    /// <para>Internal because <see cref="HostProfile"/> is internal (CS0051).</para></summary>
    internal async Task<(HostProfile Profile, DateTime GatheredAtUtc)> GetOrGatherAsync(
        NpgsqlDataSource postgres, Func<CancellationToken, Task<HostProfile>> gather, CancellationToken cancellationToken)
    {
        var role = new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Username ?? string.Empty;
        var slot = _slots.GetOrAdd(role, static _ => new RoleSlot());

        if (TryGetFresh(slot) is { } fresh)
        {
            return (fresh.Profile, fresh.GatheredAtUtc);
        }

        /* #4203: an explicit check ahead of the gate, not left to SemaphoreSlim.WaitAsync's own cancellation
           path — the semaphore throws TaskCanceledException, a subclass callers checking the exact
           OperationCanceledException type (WebReadCancellationPinTests' ratchet) would not match, where
           ThrowIfCancellationRequested throws the base type directly. */
        cancellationToken.ThrowIfCancellationRequested();

        await slot.Gate.WaitAsync(cancellationToken);
        try
        {
            /* Re-check after winning the gate: a caller that lost the race to whoever gathered while this
               call waited should reuse that result rather than gathering a second time. */
            if (TryGetFresh(slot) is { } freshAfterWait)
            {
                return (freshAfterWait.Profile, freshAfterWait.GatheredAtUtc);
            }

            var profile = await gather(cancellationToken);
            var entry = new CacheEntry(profile, _utcNow());
            slot.Entry = entry;
            return (entry.Profile, entry.GatheredAtUtc);
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    private CacheEntry? TryGetFresh(RoleSlot slot)
    {
        var entry = slot.Entry;
        return entry is not null && _utcNow() - entry.GatheredAtUtc < _ttl ? entry : null;
    }

    /// <summary>CA1001 (owns the disposable gates). Safe for <see cref="Shared"/> with two hosts holding it:
    /// both register it as a DI instance, which the container never disposes.</summary>
    public void Dispose()
    {
        foreach (var slot in _slots.Values)
        {
            slot.Dispose();
        }
    }
}
