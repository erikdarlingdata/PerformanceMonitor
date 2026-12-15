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
/// One Query Store by Duration read at a time per server tab (#11695). The tab reads its grid (the refresh pass and the slicer's
/// range pick) and its strip (an un-awaited load that outlives the pass that started it), so a superseded pass, a timer tick or a
/// range pick could start a second read of the same view while the first still held the store read lock. A read that arrives while
/// another runs waits for it and starts when it ends. The reads are queued in arrival order.
///
/// <para>#11757: a read takes the token of the pass that started it. A read still waiting when its token is cancelled leaves the
/// queue with <see cref="OperationCanceledException"/> and never runs, and it never holds the slot. A read that is running keeps the
/// slot until it returns: the read's own statement is what the token interrupts.</para>
/// </summary>
internal sealed class QueryStoreReadGate
{
    private readonly SemaphoreSlim _one = new(1, 1);

    /// <summary>
    /// Runs <paramref name="read"/> once every read that entered the gate before it has ended, however they ended. The time the read
    /// waited here is added to the current <see cref="ReadLockWaitTally"/> (#11757), so a load line names it apart from the read.
    /// A <paramref name="ct"/> that is cancelled while the read waits, or before it arrives, throws
    /// <see cref="OperationCanceledException"/> and the read never starts.
    /// </summary>
    internal async Task<T> RunAsync<T>(Func<Task<T>> read, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(read);
        var enteredAt = Stopwatch.GetTimestamp();
        await _one.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ReadLockWaitTally.Current?.RecordGateWait(Stopwatch.GetTimestamp() - enteredAt);
            return await read().ConfigureAwait(false);
        }
        finally
        {
            _one.Release();
        }
    }
}
