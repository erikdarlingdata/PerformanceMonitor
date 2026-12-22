/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #9535: plans one server's fetch phase skipped on their own (lock or command timeout on a single-key ask), so the next run asks for
/// them last and a too-slow plan does not spend every run's budget. Holds at most <c>capacity</c> identities (the per-run plan cap),
/// dropping the oldest. A key leaves when a fetch command answers it.
/// </summary>
internal sealed class PlanFetchLaterKeys<TId> where TId : notnull
{
    private readonly int _capacity;
    private readonly Dictionary<TId, long> _order = [];
    private readonly object _gate = new();
    private long _sequence;

    internal PlanFetchLaterKeys(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        _capacity = capacity;
    }

    /// <summary>How many plans are held.</summary>
    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _order.Count;
            }
        }
    }

    internal bool Contains(TId id)
    {
        lock (_gate)
        {
            return _order.ContainsKey(id);
        }
    }

    /// <summary>Holds <paramref name="id"/> as the newest entry, dropping the oldest when the set is full.</summary>
    internal void Remember(TId id)
    {
        lock (_gate)
        {
            _order[id] = ++_sequence;
            if (_order.Count <= _capacity)
            {
                return;
            }

            var oldest = default(TId);
            var oldestSequence = long.MaxValue;
            foreach (var (held, sequence) in _order)
            {
                if (sequence < oldestSequence)
                {
                    oldest = held;
                    oldestSequence = sequence;
                }
            }

            _order.Remove(oldest!);
        }
    }

    /// <summary>Drops <paramref name="id"/>: a fetch command answered it.</summary>
    internal void Forget(TId id)
    {
        lock (_gate)
        {
            _order.Remove(id);
        }
    }
}
