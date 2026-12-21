/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// A small process-wide limit on how many EXPENSIVE archive reads run at once (#5377): the cache-miss reads of the <c>v_{table}</c>
/// archive views and the forced-plan alert's read of <c>v_query_store_stats</c>. One DuckDB engine serves the process and a read over
/// the Parquet-backed views scans the whole archive. Concurrent reads share its threads, so each finishes later than in line.
/// Waiters queue as an <c>await</c> holding no lock and no thread.
///
/// <para>Lock order: this limiter FIRST, then the process-wide database read lock, and the read lock is released first. A read that
/// held the read lock while waiting here would deadlock a pending CHECKPOINT or archive writer (<c>ReaderWriterLockSlim</c> parks
/// new readers behind a waiting writer), because only a read behind the writer could free the slot. In this order no wait-for cycle
/// forms. The slot is taken with a token, so a cancelled waiter leaves promptly and releases nothing.</para>
///
/// <para>Not thread-affine: a <see cref="SemaphoreSlim"/> slot may be released from any thread. The read lock is entered only AFTER
/// the slot, on the thread that runs the read (the premise <c>DuckDbInitializer.LockReleaser</c> documents).</para>
/// </summary>
internal sealed class ArchiveReadLimiter
{
    /// <summary>The width of the process-wide limiter: two archive reads at a time.</summary>
    internal const int SharedWidth = 2;

    /// <summary>The one limiter every archive-view read shares. The alert engine's reads take <see cref="Alerts"/> instead (#11847).</summary>
    internal static ArchiveReadLimiter Shared { get; } = new(SharedWidth);

    /// <summary>The width of the alert limiter: one archive read at a time (#11847).</summary>
    internal const int AlertWidth = 1;

    /// <summary>
    /// The limiter the alert engine's collected-store reads take instead of <see cref="Shared"/> (#11847). Their own one slot keeps
    /// the shared two for the tab the user is looking at, and keeps the alert reads one at a time.
    /// </summary>
    internal static ArchiveReadLimiter Alerts { get; } = new(AlertWidth);

    private readonly SemaphoreSlim _slots;

    internal ArchiveReadLimiter(int width)
    {
        Width = width;
        _slots = new SemaphoreSlim(width, width);
    }

    /// <summary>How many reads may hold a slot at once.</summary>
    internal int Width { get; }

    /// <summary>How many slots are free right now.</summary>
    internal int Available => _slots.CurrentCount;

    /// <summary>
    /// Waits for a slot. Throws <see cref="OperationCanceledException"/> when <paramref name="cancellationToken"/>
    /// fires first, having taken nothing. Dispose the result to give the slot back (a second dispose is a no-op).
    /// </summary>
    internal async Task<IDisposable> EnterAsync(CancellationToken cancellationToken)
    {
        /* #11847: the wait is added to the tally of the read that asked, when one is open (a tab switch or an MCP call). Outside one this is a null check. */
        var tally = ReadLockWaitTally.Current;
        var waitStarted = tally is null ? 0 : Stopwatch.GetTimestamp();
        await _slots.WaitAsync(cancellationToken).ConfigureAwait(false);
        tally?.RecordSlotWait(Stopwatch.GetTimestamp() - waitStarted);
        return new Slot(_slots);
    }

    private sealed class Slot(SemaphoreSlim slots) : IDisposable
    {
        private int _released;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
                slots.Release();
        }
    }
}
