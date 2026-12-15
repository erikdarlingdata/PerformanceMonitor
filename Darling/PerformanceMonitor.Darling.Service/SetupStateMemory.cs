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
/// #11768: the collectors of one server that are in a setup state, so the service log says so once when a collector enters it and
/// once when it leaves, and not on every cycle between. The same once-per-state shape as <see cref="XeSessionMissingWarnings"/>,
/// with the leaving reported too: <see cref="TryLeave"/> says whether the collector was in the state, so the caller logs the
/// clear only when there was something to clear.
///
/// <para>One instance per server (<c>ServerLoopState.PerformanceInsightsOff</c>), keyed by collector name. Kept in memory: a
/// restart logs the entry again. The sweep's per-server body runs on a pool thread, so the map is a
/// <see cref="ConcurrentDictionary{TKey, TValue}"/> and the first-wins <c>TryAdd</c> decides which of two simultaneous runs is the
/// entry.</para>
/// </summary>
internal sealed class SetupStateMemory
{
    private readonly ConcurrentDictionary<string, bool> _in = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>True when the collector was not in the state, so the caller logs the entry. False on every later run in it.</summary>
    public bool TryEnter(string collectorName) => _in.TryAdd(collectorName, true);

    /// <summary>True when the collector was in the state and now is not, so the caller logs the clear. False for a collector that was not in it.</summary>
    public bool TryLeave(string collectorName) => _in.TryRemove(collectorName, out _);
}
