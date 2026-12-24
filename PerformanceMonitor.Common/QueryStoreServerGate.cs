/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;

namespace PerformanceMonitor.Common;

/// <summary>
/// Per-server mutual exclusion between the tick's <c>query_store</c> collection and the first-contact backfill (#2058,
/// #2165), which both run heavy text extraction on the monitored server.
///
/// <para>Nothing ever waits: both skip when it is held, so one slow server cannot stall the rest (#2148).</para>
///
/// <para>Skipping is safe only because Query Store collection is watermark-driven (#1960). Do not reuse this gate for a
/// collector with a wall-clock window, where a skipped pass loses data.</para>
///
/// <para>The tick wins by cadence, not preemption. One gate per server in each host's keyed dictionary.
/// <see cref="AbandonableStep"/> bounds how long a step holds a loop, this bounds what runs beside it.</para>
/// </summary>
public sealed class QueryStoreServerGate
{
    /* A plain interlocked flag rather than a SemaphoreSlim, because this gate NEVER waits. A semaphore buys
       blocking acquire, timeouts and async waits — all three of which this design deliberately refuses — while
       costing a disposable kernel-backed object per monitored server that nothing ever disposes (the registries
       are never pruned, by design, so one gate per server lives for the process). CompareExchange gives the one
       operation actually needed, owns nothing, and cannot be released more times than it was taken. */
    private int _taken;

    /// <summary>
    /// True while either loop holds this server's gate. Diagnostic only — never branch on it and then acquire,
    /// which is a race; use <see cref="TryAcquire"/>, whose result IS the decision.
    /// </summary>
    public bool IsHeld => Volatile.Read(ref _taken) == 1;

    /// <summary>
    /// Returns a lease on the server's gate, or <c>null</c> when the other loop holds it: skip this server this cycle.
    ///
    /// <para>The tick disposes with <c>using</c>. The backfill hands the lease to its <see cref="AbandonableStep"/>
    /// (<c>holdUntilStepEnds</c>), because an abandoned slice still executes on the server.</para>
    /// </summary>
    public IDisposable? TryAcquire() =>
        Interlocked.CompareExchange(ref _taken, 1, 0) == 0 ? new Lease(this) : null;

    /// <summary>
    /// A lease that guards nothing, for a caller whose collector is not gated.
    ///
    /// <para>Keeps <c>null</c> from <see cref="TryAcquire"/> meaning only "the other loop holds the gate, skip", so a call
    /// site that decides whether to gate and acquires in one expression need not re-test its predicate.</para>
    /// </summary>
    public static IDisposable NotGated { get; } = new NoOpLease();

    private sealed class NoOpLease : IDisposable
    {
        public void Dispose()
        {
            /* Nothing held, nothing to release — and safe to dispose repeatedly, since it is a shared
               singleton that every non-gated collector run disposes. */
        }
    }

    private sealed class Lease : IDisposable
    {
        private QueryStoreServerGate? _gate;

        internal Lease(QueryStoreServerGate gate) => _gate = gate;

        /// <summary>
        /// Releases once only. A second dispose would otherwise clear a flag a different loop had since taken. Interlocked
        /// because the tick and the backfill dispose their own leases on different threads.
        /// </summary>
        public void Dispose() => Interlocked.Exchange(ref _gate, null)?.Release();
    }

    private void Release() => Volatile.Write(ref _taken, 0);
}
