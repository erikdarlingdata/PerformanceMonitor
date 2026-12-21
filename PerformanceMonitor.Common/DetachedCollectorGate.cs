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
/// Per-(server, collector) single-flight gate for a collector detached from the sequential per-server body (Darling's
/// <c>RunDueCollectorsAsync</c>) because its cost is bimodal, with occasional heavy-tailed runs driven by data volume on the
/// monitored server. Awaited inline, such a run blocks every other due collector and can push the sweep past its 60-second
/// budget (BODY_OVERRUN). #2701 detached <c>query_store</c> and #2717 <c>plan_correction</c> for this reason.
///
/// <para>Generic on purpose and not <see cref="QueryStoreServerGate"/>, whose exclusion is between two specific loops. Keyed
/// by (server, collector) so different detached collectors never share a gate. Only two overlapping runs of the same
/// collector on the same server need excluding, to avoid doubling load and writing overlapping rows.</para>
///
/// <para>Never blocks: <see cref="TryAcquire"/> only, and a held gate skips the tick. Add a collector here only if a skipped
/// tick defers work rather than losing it. A collector with a wall-clock-derived window must not be detached this way.</para>
/// </summary>
public sealed class DetachedCollectorGate
{
    /* Same CompareExchange-flag shape as QueryStoreServerGate and for the same reason: this gate never
       waits, so a SemaphoreSlim would buy blocking/async-wait machinery nothing here ever uses, at the
       cost of a kernel-backed object per (server, collector) pair that nothing disposes (the registry is
       never pruned, by design — one gate per pair lives for the process). */
    private int _taken;

    /// <summary>
    /// True while a detached run holds this (server, collector) slot. Diagnostic only — never branch on
    /// it and then acquire, which is a race; use <see cref="TryAcquire"/>, whose result IS the decision.
    /// </summary>
    public bool IsHeld => Volatile.Read(ref _taken) == 1;

    /// <summary>
    /// Takes the slot if it is free, returning a lease, or <c>null</c> when a previous detached run holds it, which the caller
    /// treats as "skip this tick".
    /// </summary>
    public IDisposable? TryAcquire() =>
        Interlocked.CompareExchange(ref _taken, 1, 0) == 0 ? new Lease(this) : null;

    /// <summary>
    /// A lease that guards nothing, for a caller whose collector is not gated. It keeps <c>null</c> from
    /// <see cref="TryAcquire"/> meaning only "gate busy, skip", so a call site can decide whether to gate and whether it got the
    /// gate in one expression. Mirrors <see cref="QueryStoreServerGate.NotGated"/>.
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
        private DetachedCollectorGate? _gate;

        internal Lease(DetachedCollectorGate gate) => _gate = gate;

        /// <summary>
        /// Releases once and only once. The release is Interlocked because the acquiring tick and its detached continuation dispose
        /// on different threads, and a double release must not clear a flag a different tick has since taken.
        /// </summary>
        public void Dispose() => Interlocked.Exchange(ref _gate, null)?.Release();
    }

    private void Release() => Volatile.Write(ref _taken, 0);
}
