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

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The 5-minute shared cache behind <c>get_store_host</c>: <see cref="DarlingStoreHostProfile.GatherAsync"/> reads live
/// <c>pg_settings</c> and <c>pg_database_size</c>, whose cost scales with the store (#3199), so a burst of MCP calls
/// should cost one live read.
/// <para>One immutable <see cref="CacheEntry"/> behind a single <c>volatile</c> reference: a tuple field can tear under
/// concurrent access, and the lock-free fast path (a fresh hit never touches the gate) needs an atomic read.</para>
/// <para>A failed gather is never cached: the entry is assigned only after <c>gather</c> returns and <c>finally</c>
/// always releases the gate, so the next call can try again.</para>
/// </summary>
public sealed class StoreHostProfileCache : IDisposable
{
    /// <summary>The production singleton, registered once per host start (<c>DarlingMcpHostService.cs</c>,
    /// <c>DarlingWebEndpoints.cs</c>'s direct-call dispatch) so every caller shares the same 5-minute window.
    /// A test builds its own instance instead, with an injected clock.</summary>
    public static readonly StoreHostProfileCache Shared = new(TimeSpan.FromMinutes(5));

    private sealed record CacheEntry(HostProfile Profile, DateTime GatheredAtUtc);

    private readonly TimeSpan _ttl;
    private readonly Func<DateTime> _utcNow;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private volatile CacheEntry? _entry;

    /// <summary>Public, not internal (unlike the rest of this file's neighbors, which favor <c>internal</c>):
    /// <c>GetStoreHost</c> is a public <c>[McpServerTool]</c> method — the SDK's own convention, matched by
    /// every other DI-service-typed parameter it takes (<c>PostgresConfig</c>, <c>DarlingAnalysisService</c>)
    /// — and a parameter type may never be less accessible than the method it appears on (CS0051).</summary>
    public StoreHostProfileCache(TimeSpan ttl, Func<DateTime>? utcNow = null)
    {
        _ttl = ttl;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    /// <summary>Returns the cached profile when fresh, otherwise calls <paramref name="gather"/> once, even under
    /// concurrent callers, and caches the result. The caller opens the connection <paramref name="gather"/> needs inside
    /// the delegate, so a hit opens none.
    /// <para>Internal because <see cref="HostProfile"/> is internal (CS0051).</para></summary>
    internal async Task<(HostProfile Profile, DateTime GatheredAtUtc)> GetOrGatherAsync(
        Func<CancellationToken, Task<HostProfile>> gather, CancellationToken cancellationToken)
    {
        if (TryGetFresh() is { } fresh)
        {
            return (fresh.Profile, fresh.GatheredAtUtc);
        }

        /* #4203: an explicit check ahead of the gate, not left to SemaphoreSlim.WaitAsync's own cancellation
           path — the semaphore throws TaskCanceledException, a subclass callers checking the exact
           OperationCanceledException type (WebReadCancellationPinTests' ratchet) would not match, where
           ThrowIfCancellationRequested throws the base type directly. */
        cancellationToken.ThrowIfCancellationRequested();

        await _gate.WaitAsync(cancellationToken);
        try
        {
            /* Re-check after winning the gate: a caller that lost the race to whoever gathered while this
               call waited should reuse that result rather than gathering a second time. */
            if (TryGetFresh() is { } freshAfterWait)
            {
                return (freshAfterWait.Profile, freshAfterWait.GatheredAtUtc);
            }

            var profile = await gather(cancellationToken);
            var entry = new CacheEntry(profile, _utcNow());
            _entry = entry;
            return (entry.Profile, entry.GatheredAtUtc);
        }
        finally
        {
            _gate.Release();
        }
    }

    private CacheEntry? TryGetFresh()
    {
        var entry = _entry;
        return entry is not null && _utcNow() - entry.GatheredAtUtc < _ttl ? entry : null;
    }

    /// <summary>CA1001 (owns the disposable <see cref="_gate"/>). Safe for <see cref="Shared"/> with two hosts holding it:
    /// both register it as a DI instance, which the container never disposes.</summary>
    public void Dispose() => _gate.Dispose();
}
