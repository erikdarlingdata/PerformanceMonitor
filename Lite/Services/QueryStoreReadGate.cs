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

namespace PerformanceMonitorLite.Services;

/// <summary>
/// One Query Store by Duration read at a time per server tab (#11695). The tab reads its grid (the refresh pass and the slicer's
/// range pick) and its strip (an un-awaited load that outlives the pass that started it), and neither read takes a token, so a
/// superseded pass, a timer tick or a range pick could start a second read of the same view while the first still held the store
/// read lock. A read that arrives while another runs waits for it and starts when it ends. The reads are queued in arrival order.
/// </summary>
internal sealed class QueryStoreReadGate
{
    private readonly SemaphoreSlim _one = new(1, 1);

    /// <summary>Runs <paramref name="read"/> once every read that entered the gate before it has ended, however they ended.</summary>
    internal async Task<T> RunAsync<T>(Func<Task<T>> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        await _one.WaitAsync().ConfigureAwait(false);
        try
        {
            return await read().ConfigureAwait(false);
        }
        finally
        {
            _one.Release();
        }
    }
}
