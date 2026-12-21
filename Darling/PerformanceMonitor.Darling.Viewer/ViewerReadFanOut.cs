/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// How many of this project's store reads are in flight together, declared by the site that fans them out and read by
/// <see cref="ViewerCommandDeadlines.CurrentInteractiveReadSeconds"/> when it stamps a command's deadline (#3004).
///
/// <para>The interactive ceiling (#2901) was measured for one read alone. Reads awaited together under
/// <c>Task.WhenAll</c> contend, and ten concurrent 30-day reads each took many times longer (#3004), so the deadline
/// needs the width. It travels in an <see cref="AsyncLocal{T}"/> instead of the signature because it belongs to the
/// call, not the method. Each task captures the width its fan-out site declared, and a write branches the context.</para>
///
/// <para>Nesting multiplies: a read two scopes deep contends with the product of both widths, clamped at
/// <see cref="MaxConcurrentReads"/> because a pool cannot serve more reads than it has permits.</para>
///
/// <para>This is not a throttle (#3016). The reads in a scope all start at once, and the width only stops the deadline
/// cutting reads the store was always going to take that long to serve. The per-server fan-outs split their work into
/// <see cref="Lanes{T}"/> so the width they declare is real concurrency, since a count above
/// <see cref="MaxConcurrentReads"/> only adds reads that wait <c>ConnectionTimeoutSeconds</c> for a permit and fail.</para>
/// </summary>
public static class ViewerReadFanOut
{
    /// <summary>
    /// The declared width for the current execution context. Zero — the default for a context no scope
    /// has touched — means "nobody declared a fan-out", which <see cref="CurrentWidth"/> reports as one.
    /// </summary>
    private static readonly AsyncLocal<int> s_width = new();

    /// <summary>
    /// The most reads run against the store at once: the smaller of the pool's permits
    /// (<see cref="ViewerStorePool.MaxPoolSize"/>) and the width the contention allowance was measured at
    /// (<see cref="ViewerCommandDeadlines.MeasuredFanOutWidth"/>). Neither implies the other (#3016). Past the permits a
    /// read queues in Npgsql and fails without reaching a command deadline. Past the measured width the deadline is an
    /// extrapolation. They differ only on a bring-your-own store, where the operator owns the pool size.
    /// </summary>
    public static int MaxConcurrentReads => ConcurrentReadsFor(ViewerStorePool.MaxPoolSize);

    /// <summary>
    /// <see cref="MaxConcurrentReads"/> against an EXPLICIT pool size — the pure form, so the bound can be
    /// pinned at pool sizes this process is not configured for.
    /// </summary>
    public static int ConcurrentReadsFor(int maxPoolSize) =>
        Math.Clamp(maxPoolSize, 1, ViewerCommandDeadlines.MeasuredFanOutWidth);

    /// <summary>
    /// Splits <paramref name="items"/> into at most <see cref="MaxConcurrentReads"/> lanes, one task per lane walking
    /// its lane sequentially, so the fan-out is bounded by the pool, not the fleet (#3016).
    ///
    /// <para>Lanes are contiguous, so concatenating results in lane order reproduces the input order, and balanced to
    /// within one item, so the fan-out is not as slow as one long lane.</para>
    ///
    /// <para>An empty input returns no lanes, so <c>Task.WhenAll</c> over them is a no-op. <see cref="Of(int)"/> given
    /// zero reports a width of one.</para>
    /// </summary>
    public static IReadOnlyList<IReadOnlyList<T>> Lanes<T>(IReadOnlyList<T> items)
    {
        ArgumentNullException.ThrowIfNull(items);

        var count = items.Count;
        if (count == 0)
        {
            return Array.Empty<IReadOnlyList<T>>();
        }

        var laneCount = Math.Min(count, MaxConcurrentReads);
        var lanes = new List<IReadOnlyList<T>>(laneCount);

        /* Balanced contiguous split: the first (count % laneCount) lanes take one extra item, so no lane
           is ever more than one item longer than another and every item lands in exactly one lane. */
        var quotient = count / laneCount;
        var remainder = count % laneCount;
        var next = 0;

        for (var lane = 0; lane < laneCount; lane++)
        {
            var size = quotient + (lane < remainder ? 1 : 0);
            var slice = new List<T>(size);

            for (var i = 0; i < size; i++)
            {
                slice.Add(items[next++]);
            }

            lanes.Add(slice);
        }

        return lanes;
    }

    /// <summary>
    /// How many concurrent reads the read being constructed is one of. One when no enclosing site declared otherwise,
    /// so an unscoped read keeps #2901's single-read ceiling.
    /// </summary>
    public static int CurrentWidth
    {
        get
        {
            var declared = s_width.Value;

            return declared < 1 ? 1 : declared;
        }
    }

    /// <summary>
    /// Declares that store reads created inside the returned scope run concurrently, so each deadline covers contention
    /// with the other <paramref name="concurrentReads"/> - 1.
    ///
    /// <para>Pass the actual width, since the clamp to <see cref="MaxConcurrentReads"/> is this type's job. A raw fleet count
    /// over-declares, because reads past the permits queue and fail rather than contend (#3016). Fleet-many work splits
    /// through <see cref="Lanes{T}"/> first and declares the lane count.</para>
    /// </summary>
    public static Scope Of(int concurrentReads) => new(concurrentReads);

    /// <summary>
    /// The lifetime of a declared width. A struct because a fan-out site is on the refresh path and this
    /// should not allocate; <c>using var</c> disposes it the same either way.
    /// </summary>
    public readonly struct Scope : IDisposable
    {
        private readonly int _restore;

        internal Scope(int concurrentReads)
        {
            _restore = s_width.Value;

            /* Both factors are clamped into 1..cap BEFORE the multiply, so the product cannot overflow
               and cannot be dragged below 1 by a caller passing 0 or a negative count. The cap is read
               once so a re-publish between the two reads cannot produce a product above either value. */
            var cap = MaxConcurrentReads;
            var declared = Math.Clamp(concurrentReads, 1, cap);
            var enclosing = Math.Clamp(_restore, 1, cap);

            s_width.Value = Math.Clamp(declared * enclosing, 1, cap);
        }

        /// <summary>
        /// Ends the declared width early, once the reads it describes are joined, so later store reads are not priced
        /// as contending with finished ones and a nested fan-out does not multiply against a stale count. Idempotent
        /// and safe to pair with <c>using</c>: both write the same saved value.
        /// </summary>
        public void Release() => s_width.Value = _restore;

        /// <summary>
        /// Restores the enclosing width on this context. Reads already in flight branched their context at creation and
        /// keep the width they were given.
        /// </summary>
        public void Dispose() => Release();
    }
}
