/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The next Query Store backfill slice window per server, shared by both products' workers (#4771). Slices that hit the
/// command timeout halve the span, floored at <see cref="QueryStoreBackfillState.MinAdaptiveSpan"/> (#2111).
/// <para>A completed slice keeps its span, and <see cref="QueryStoreBackfillState.WidenAfterConsecutiveSuccesses"/> in a
/// row widen it one step, up to <see cref="QueryStoreBackfillState.MaxSliceSpan"/>.</para>
/// <para>Per server, not per database, as in <see cref="QueryStoreBackfillFailureLedger"/>. Thread-safe like the
/// ledger.</para>
/// </summary>
public sealed class QueryStoreBackfillSliceSpans
{
    private readonly object _gate = new();

    /// <summary>Only servers that are narrower than the full span; a server at the full span has no entry.</summary>
    private readonly Dictionary<int, (TimeSpan Span, int Successes)> _entries = [];

    /// <summary>The span the server's next slice should use: the full <see cref="QueryStoreBackfillState.MaxSliceSpan"/>
    /// until a slice fails.</summary>
    public TimeSpan Current(int serverId)
    {
        lock (_gate)
        {
            return _entries.TryGetValue(serverId, out var entry) ? entry.Span : QueryStoreBackfillState.MaxSliceSpan;
        }
    }

    /// <summary>A failed slice halves the server's span (floored at <see cref="QueryStoreBackfillState.MinAdaptiveSpan"/>)
    /// and ends any run of completed slices.</summary>
    public void RecordFailure(int serverId)
    {
        lock (_gate)
        {
            var span = _entries.TryGetValue(serverId, out var entry) ? entry.Span : QueryStoreBackfillState.MaxSliceSpan;
            _entries[serverId] = (QueryStoreBackfillState.AdaptiveSpan(span, 1), 0);
        }
    }

    /// <summary>A completed slice keeps the span that just worked. The
    /// <see cref="QueryStoreBackfillState.WidenAfterConsecutiveSuccesses"/>th completed slice in a row widens it by
    /// one halving step, up to <see cref="QueryStoreBackfillState.MaxSliceSpan"/>, and starts a new run.</summary>
    public void RecordCompletion(int serverId)
    {
        lock (_gate)
        {
            /* No entry means the server is already at the full span: nothing to widen. */
            if (!_entries.TryGetValue(serverId, out var entry))
            {
                return;
            }

            var successes = entry.Successes + 1;
            if (successes < QueryStoreBackfillState.WidenAfterConsecutiveSuccesses)
            {
                _entries[serverId] = (entry.Span, successes);
                return;
            }

            var widened = TimeSpan.FromTicks(Math.Min(QueryStoreBackfillState.MaxSliceSpan.Ticks, entry.Span.Ticks << 1));
            if (widened >= QueryStoreBackfillState.MaxSliceSpan)
            {
                _entries.Remove(serverId);
            }
            else
            {
                _entries[serverId] = (widened, 0);
            }
        }
    }
}
