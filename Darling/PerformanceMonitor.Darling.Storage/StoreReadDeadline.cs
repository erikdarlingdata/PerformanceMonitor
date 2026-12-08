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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11067: a store read under a deadline the caller stops waiting at. Npgsql does not stop a connection open that is waiting in startup
/// or authentication when its token is cancelled: the open ends only on the connection's own Timeout (15 s unless the connection string
/// sets one), which can be past a section's deadline. The caller answers at the deadline, and the abandoned read goes on to that Timeout,
/// sees its cancelled token at its next step, and closes its connection through its own disposal.
/// </summary>
internal static class StoreReadDeadline
{
    /// <summary>
    /// Runs <paramref name="read"/> with <paramref name="token"/> and waits for it until <paramref name="token"/> is cancelled. A cancel
    /// throws <see cref="OperationCanceledException"/> at once, even while the read is still waiting on an open. The abandoned read's own
    /// failure is observed, so it never surfaces as an unobserved task exception.
    /// </summary>
    internal static async Task<T> WithinAsync<T>(Func<CancellationToken, Task<T>> read, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(read);
        var task = read(token);
        try
        {
            return await task.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!task.IsCompleted)
        {
            _ = task.ContinueWith(static t => _ = t.Exception, CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            throw;
        }
    }
}
