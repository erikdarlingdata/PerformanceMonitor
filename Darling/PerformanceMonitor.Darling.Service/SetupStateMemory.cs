/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11768: logs once when a collector enters or leaves a setup state. One per server
/// (<c>ServerLoopState.PerformanceInsightsOff</c>), in memory. Runs are on pool threads: <c>TryAdd</c> picks the entry.
/// </summary>
internal sealed class SetupStateMemory
{
    private readonly ConcurrentDictionary<string, bool> _in = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>True when the collector was not in the state, so the caller logs the entry. False on every later run in it.</summary>
    public bool TryEnter(string collectorName) => _in.TryAdd(collectorName, true);

    /// <summary>True when the collector was in the state and now is not, so the caller logs the clear. False for a collector that was not in it.</summary>
    public bool TryLeave(string collectorName) => _in.TryRemove(collectorName, out _);
}
