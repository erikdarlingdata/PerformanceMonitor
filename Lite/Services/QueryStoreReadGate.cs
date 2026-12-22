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
/// One Query Store by Duration read at a time per server tab (#11695), so a superseded pass, timer tick or range pick
/// does not start a second read while the first holds the store read lock. Later reads wait in arrival order.
/// <para>#11757: a read takes the token of the pass that started it. A waiting read whose token is cancelled leaves the
/// queue with <see cref="OperationCanceledException"/> and never holds the slot. A running read keeps it until it
/// returns.</para>
/// </summary>
internal sealed class QueryStoreReadGate
{
    private readonly SemaphoreSlim _one = new(1, 1);

    /// <summary>
    /// Runs <paramref name="read"/> once every read that entered the gate before it has ended, however they ended. The wait is added to
    /// the current <see cref="ReadLockWaitTally"/> (#11757), so a load line names it apart from the read. A <paramref name="ct"/>
    /// cancelled while the read waits, or before it arrives, throws <see cref="OperationCanceledException"/> and the read never starts.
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
