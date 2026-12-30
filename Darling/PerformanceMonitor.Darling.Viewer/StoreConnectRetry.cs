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
/// The Viewer's first connection (#14180): tries again while the store cannot be reached, one attempt at a time.
/// </summary>
internal static class StoreConnectRetry
{
    /// <summary>The wait between the end of a failed attempt and the start of the next.</summary>
    internal static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Runs <paramref name="attempt"/> until it returns, and returns its result. Only <see cref="ViewerStoreUnreachableException"/> leads to another
    /// attempt. Any other exception, and a cancelled <paramref name="cancellationToken"/>, ends the run.
    /// </summary>
    /// <param name="onFirstFailure">Called once, for the first unreachable answer. It runs on the caller's context.</param>
    internal static async Task<T> RunAsync<T>(
        Func<CancellationToken, Task<T>> attempt,
        Func<CancellationToken, Task> delay,
        Action<ViewerStoreUnreachableException> onFirstFailure,
        CancellationToken cancellationToken)
    {
        bool failedBefore = false;
        while (true)
        {
            try
            {
                var result = await attempt(cancellationToken);
                cancellationToken.ThrowIfCancellationRequested();
                return result;
            }
            catch (ViewerStoreUnreachableException ex)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!failedBefore)
                {
                    failedBefore = true;
                    onFirstFailure(ex);
                }
            }

            await delay(cancellationToken);
        }
    }
}
