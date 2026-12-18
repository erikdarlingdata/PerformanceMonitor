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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The per-cycle bound on slow-statement rows (#12049). On a target whose <c>log_min_duration_statement</c> is 0 every
/// statement is a log line and so a stored row, and one 5-minute read can hold more of them than any reader can page. A
/// read that finds more than <see cref="MaxRowsPerCycle"/> keeps the slowest <see cref="MaxRowsPerCycle"/> (the ones an
/// operator turned the threshold on to see), drops the rest, and records how many on its collection-log row under
/// <see cref="DroppedMeasurement"/>, which <c>get_pg_log_events</c> reads back so a quiet-looking window says it was cut.
/// Other families are never touched: their volume is bounded by their own settings.
/// </summary>
public static class PgSlowStatementCap
{
    /// <summary>The most slow-statement rows one collection cycle stores for one target.</summary>
    public const int MaxRowsPerCycle = 500;

    /// <summary>The collection-log measurement label: slow-statement rows a cycle read and did not store (#12049). Recorded only above zero.</summary>
    public const string DroppedMeasurement = "slow_statements_dropped";

    /// <summary>
    /// Cuts the slow-statement rows in <paramref name="events"/> to <see cref="MaxRowsPerCycle"/>, keeping the slowest (a row with no
    /// duration ranks last, ties keep the earlier line) and leaving every row in its log order. Returns how many were dropped, 0 when
    /// the cycle was under the cap and nothing changed.
    /// </summary>
    public static int Apply(List<PgLogEvent> events, int maxRows = MaxRowsPerCycle)
    {
        ArgumentNullException.ThrowIfNull(events);

        var slow = new List<int>();
        for (var i = 0; i < events.Count; i++)
        {
            if (string.Equals(events[i].Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal))
            {
                slow.Add(i);
            }
        }

        if (slow.Count <= maxRows)
        {
            return 0;
        }

        var keep = slow
            .OrderByDescending(i => events[i].Metrics.DurationMs ?? long.MinValue)
            .ThenBy(i => i)
            .Take(maxRows)
            .ToHashSet();

        var kept = new List<PgLogEvent>(events.Count - (slow.Count - maxRows));
        for (var i = 0; i < events.Count; i++)
        {
            if (!string.Equals(events[i].Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal) || keep.Contains(i))
            {
                kept.Add(events[i]);
            }
        }

        var dropped = events.Count - kept.Count;
        events.Clear();
        events.AddRange(kept);
        return dropped;
    }
}
