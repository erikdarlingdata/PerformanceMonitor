/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12514: lets one failed vacuum-advice read per server reach the log above debug level per <see cref="MinGap"/>, so a store that keeps failing
/// does not write a warning on every call. The caller passes the clock.
/// </summary>
internal sealed class VacuumReadFailureLogGate
{
    /// <summary>The least time between two warnings for the same server.</summary>
    internal static readonly TimeSpan MinGap = TimeSpan.FromHours(1);

    private readonly object _lock = new();
    private readonly Dictionary<int, DateTime> _lastLoggedUtc = [];

    /// <summary>True when a warning for this server is due now, and records it.</summary>
    internal bool IsDue(int serverId, DateTime nowUtc)
    {
        lock (_lock)
        {
            /* now < last: the clock stepped back, and waiting for it to catch up would silence the log for the size of the step. */
            if (_lastLoggedUtc.TryGetValue(serverId, out var last) && nowUtc >= last && nowUtc - last < MinGap)
            {
                return false;
            }

            _lastLoggedUtc[serverId] = nowUtc;
            return true;
        }
    }
}
