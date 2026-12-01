/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #10112: says whether a store retention pass is running in this process (the hourly retention re-evaluation, the daily purge), so the
/// hourly relation-size measurement (<see cref="StoreRelationSizesWriter"/>) waits for it to end instead of sizing every relation beside it.
/// A counter, so two passes at once keep it busy until both end. Whatever minute the passes run at, the measurement defers.
/// </summary>
internal static class StoreMaintenanceBusy
{
    private static int s_running;

    /// <summary>True while any pass that entered has not ended.</summary>
    internal static bool IsBusy => Volatile.Read(ref s_running) > 0;

    /// <summary>Marks a pass running until the returned scope is disposed.</summary>
    internal static IDisposable Enter()
    {
        Interlocked.Increment(ref s_running);
        return new Scope();
    }

    private sealed class Scope : IDisposable
    {
        private int _ended;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _ended, 1) == 0)
            {
                Interlocked.Decrement(ref s_running);
            }
        }
    }
}
