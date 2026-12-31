/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// Which items a sweep leaves out because they failed before (#13646), with the rule of the plan force checks (#13433): a failed item is tried again
/// on the next pass, then sits out one pass more after each failure, up to <see cref="MaxPassesSkipped"/>. Kept in memory, one sweep at a time.
/// </summary>
public sealed class InvestigationSweepBackoff
{
    /// <summary>The most passes an item that keeps failing is left out between two attempts.</summary>
    public const int MaxPassesSkipped = 9;

    private readonly object _gate = new();
    private readonly Dictionary<Guid, (int Count, int Skip)> _failures = new();

    /// <summary>The items of <paramref name="due"/> to try on this pass, in their order with the ones that failed before last. An item that is not
    /// due any more is forgotten.</summary>
    public IReadOnlyList<T> Take<T>(IReadOnlyList<T> due, Func<T, Guid> idOf)
    {
        lock (_gate)
        {
            foreach (var gone in _failures.Keys.Except(due.Select(idOf)).ToList())
            {
                _failures.Remove(gone);
            }

            var now = new List<T>();
            foreach (var item in due.OrderBy(d => _failures.GetValueOrDefault(idOf(d)).Count))
            {
                var (count, skip) = _failures.GetValueOrDefault(idOf(item));
                if (skip > 0)
                {
                    _failures[idOf(item)] = (count, skip - 1);
                }
                else
                {
                    now.Add(item);
                }
            }

            return now;
        }
    }

    /// <summary>Records how an item's attempt ended.</summary>
    public void Record(Guid id, bool failed)
    {
        lock (_gate)
        {
            if (failed)
            {
                var count = _failures.GetValueOrDefault(id).Count;
                _failures[id] = (count + 1, Math.Min(count, MaxPassesSkipped));
            }
            else
            {
                _failures.Remove(id);
            }
        }
    }
}
