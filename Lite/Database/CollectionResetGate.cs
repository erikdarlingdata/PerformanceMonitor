/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Keeps the size-triggered database reset from deleting <c>monitor.duckdb</c> under a running collection (#2594).
/// <para>Not the read/write lock: <see cref="ReaderWriterLockSlim"/> is thread-affine, cannot be held across an <c>await</c>,
/// and would block the alert and mute stores' write lock for as long as the slowest collector runs.</para>
/// <para><c>MainWindow.ConnectToServer</c> runs collectors on a bare <c>Task.Run</c>, outside
/// <c>CollectionBackgroundService</c>'s collect-then-archive sequence. Collections run concurrently and only a reset excludes
/// them, so this is a many-readers/one-writer gate on <see cref="SemaphoreSlim"/>.</para>
/// </summary>
public static class CollectionResetGate
{
    /// <summary>
    /// Held by a reset while it drains collections, exports, swaps the file and reinitializes the database (not through the
    /// compaction that follows, #5733), and momentarily by a collection as it registers. A collection that arrives during a reset
    /// waits here.
    /// </summary>
    private static readonly SemaphoreSlim s_resetExclusive = new(1, 1);

    private static int s_collectionsInFlight;

    /// <summary>
    /// How long the reset waits for in-flight collections to finish before giving up for this tick. A reopen after a
    /// fatal error does not give up, and warns after each wait this long (<c>DuckDbInitializer.ReopenGateWarningInterval</c>).
    /// </summary>
    internal static readonly TimeSpan DrainTimeout = TimeSpan.FromMinutes(3);

    /// <summary>How often the drain wait re-checks. Short enough not to add meaningful latency to a reset.</summary>
    private static readonly TimeSpan DrainPollInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>Collections currently registered. Exposed for tests and diagnostics.</summary>
    public static int CollectionsInFlight => Volatile.Read(ref s_collectionsInFlight);

    /// <summary>
    /// Registers a collection. Dispose the result when the collection is finished — including its
    /// <c>collection_log</c> write, which is the last thing it does and the write that failed in the field.
    /// </summary>
    public static async Task<IDisposable> BeginCollectionAsync(CancellationToken cancellationToken = default)
    {
        /* Taken and released immediately rather than held: it exists to make "a reset is running" a state a
           starting collection cannot slip past, not to serialise collections against each other. */
        await s_resetExclusive.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            Interlocked.Increment(ref s_collectionsInFlight);
        }
        finally
        {
            s_resetExclusive.Release();
        }

        return new CollectionScope();
    }

    /// <summary>
    /// Takes the gate for a destructive reset, waiting for in-flight collections to drain. Returns null when a collection is still
    /// running after <see cref="DrainTimeout"/>, which is a deferral: the reset is size-triggered and the next tick tries again.
    /// </summary>
    public static async Task<IDisposable?> TryBeginResetAsync(CancellationToken cancellationToken = default)
    {
        if (!await s_resetExclusive.WaitAsync(TimeSpan.Zero, cancellationToken).ConfigureAwait(false))
        {
            /* Another reset holds it. Nothing to do — that one will finish the work this one wanted. */
            return null;
        }

        var deadline = DateTime.UtcNow + DrainTimeout;

        while (Volatile.Read(ref s_collectionsInFlight) > 0)
        {
            if (DateTime.UtcNow >= deadline || cancellationToken.IsCancellationRequested)
            {
                s_resetExclusive.Release();
                return null;
            }

            await Task.Delay(DrainPollInterval, cancellationToken).ConfigureAwait(false);
        }

        return new ResetScope();
    }

    /// <summary>Test seam: drops any state a failed test left behind.</summary>
    internal static void ResetForTests()
    {
        Volatile.Write(ref s_collectionsInFlight, 0);

        while (s_resetExclusive.CurrentCount == 0)
        {
            s_resetExclusive.Release();
        }
    }

    private sealed class CollectionScope : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            /* Idempotent: a double dispose would drive the counter negative and let a reset run while a
               collection is still writing, which is the whole failure this type exists to prevent. */
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                Interlocked.Decrement(ref s_collectionsInFlight);
            }
        }
    }

    private sealed class ResetScope : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                s_resetExclusive.Release();
            }
        }
    }
}
