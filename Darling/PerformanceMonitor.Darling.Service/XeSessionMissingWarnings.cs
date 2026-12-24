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
/// #4964: collectors on one server that already logged their missing-session line at Warning. The first failing run logs
/// at Warning and later runs log at Debug until a run succeeds. Every run still records SESSION_MISSING.
/// One instance per server, keyed by collector name. Kept in memory, so a restart warns again. The first-wins
/// <c>TryAdd</c> decides which of two simultaneous failures is first.
/// </summary>
internal sealed class XeSessionMissingWarnings
{
    private readonly ConcurrentDictionary<string, bool> _warned = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// True when this failure is the collector's first since its last success, so the run logs its line at Warning.
    /// False for every failure after it, which logs the same line at Debug.
    /// </summary>
    public bool TryMarkWarned(string collectorName) => _warned.TryAdd(collectorName, true);

    /// <summary>
    /// Ends the collector's run of failures when one of its runs succeeds, so its next failure is a first one again.
    /// A collector that never failed has nothing to clear.
    /// </summary>
    public void Clear(string collectorName) => _warned.TryRemove(collectorName, out _);
}
