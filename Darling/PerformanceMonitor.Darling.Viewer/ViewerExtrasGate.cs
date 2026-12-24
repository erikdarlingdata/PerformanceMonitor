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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #11968: caps how many of the Overview's extras reads hold a store connection at once (<see cref="MaxAtOnce"/>), so the pool
/// (<see cref="ViewerStorePool.MaxPoolSize"/>) always has connections free for the band tiers and the fleet summaries read.
/// A permit is never held while waiting for another permit, so the reads cannot deadlock on it.
/// </summary>
internal sealed class ViewerExtrasGate
{
    /// <summary>The most extras reads in flight together.</summary>
    internal const int MaxAtOnce = 4;

    /// <summary>The gate every extras read of the process shares: a refresh that starts while the one before it is still reading shares the same four.</summary>
    internal static ViewerExtrasGate Shared { get; } = new(MaxAtOnce);

    private readonly SemaphoreSlim _permits;
    private int _inFlight;
    private int _peak;

    internal ViewerExtrasGate(int maxAtOnce)
    {
        _permits = new SemaphoreSlim(maxAtOnce, maxAtOnce);
    }

    /// <summary>The most reads that held a permit at the same moment since the gate was made, for a test.</summary>
    internal int Peak => Volatile.Read(ref _peak);

    /// <summary>Runs <paramref name="read"/> once a permit is free and gives the permit back when it ends, however it ends.</summary>
    internal async Task<T> RunAsync<T>(Func<Task<T>> read, CancellationToken cancellationToken = default)
    {
        await _permits.WaitAsync(cancellationToken);
        try
        {
            var now = Interlocked.Increment(ref _inFlight);
            int seen;
            while (now > (seen = Volatile.Read(ref _peak)) && Interlocked.CompareExchange(ref _peak, now, seen) != seen)
            {
            }

            try
            {
                return await read();
            }
            finally
            {
                Interlocked.Decrement(ref _inFlight);
            }
        }
        finally
        {
            _permits.Release();
        }
    }
}
