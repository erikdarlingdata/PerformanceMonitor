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
/// <see cref="PgLogEventsCollector.SlowStatementsDroppedMeasurement"/>, which <c>get_pg_log_events</c> reads back so a quiet-looking window says it was cut.
/// Other families are never touched: their volume is bounded by their own settings.
/// </summary>
public static class PgSlowStatementCap
{
    /// <summary>The most slow-statement rows one collection cycle stores for one target.</summary>
    public const int MaxRowsPerCycle = 500;

    /// <summary>
    /// The identity hash of the last slow-statement row in <paramref name="events"/> (log order), or null when there is none. A self-hosted
    /// read stages it so the next read, which covers the last <see cref="PgServerLogTail.ResumeOverlapBytes"/> of this one again, can tell
    /// which slow rows this read already stored or dropped (#12049).
    /// </summary>
    public static string? LastSlowHash(IReadOnlyList<PgLogEvent> events)
    {
        ArgumentNullException.ThrowIfNull(events);

        for (var i = events.Count - 1; i >= 0; i--)
        {
            if (string.Equals(events[i].Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal) && events[i].RawLineHash.Length > 0)
            {
                return events[i].RawLineHash;
            }
        }

        return null;
    }

    /// <summary>
    /// Removes the slow-statement rows the previous read already covered (#12049): every slow row up to and including the first one whose
    /// <c>RawLineHash</c> is <paramref name="coveredThroughHash"/>, the last slow row the previous read saw. The resume overlap hands those
    /// rows back, each already stored or already counted as dropped, so ranking them again would count the same rows as dropped every
    /// cycle and let them take cap slots from new rows. A hash that is not in the read (rotation, a gap, nothing staged yet) removes
    /// nothing. Other families are untouched: the store dedupes them on their identity hash. Returns how many rows were removed.
    /// </summary>
    public static int DropCovered(List<PgLogEvent> events, string? coveredThroughHash)
    {
        ArgumentNullException.ThrowIfNull(events);

        if (string.IsNullOrEmpty(coveredThroughHash))
        {
            return 0;
        }

        var boundary = events.FindIndex(e =>
            string.Equals(e.Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal)
            && string.Equals(e.RawLineHash, coveredThroughHash, StringComparison.Ordinal));
        if (boundary < 0)
        {
            return 0;
        }

        var kept = new List<PgLogEvent>(events.Count);
        for (var i = 0; i < events.Count; i++)
        {
            if (i <= boundary && string.Equals(events[i].Family, PgLogFamilies.SlowStatement, StringComparison.Ordinal))
            {
                continue;
            }

            kept.Add(events[i]);
        }

        var removed = events.Count - kept.Count;
        events.Clear();
        events.AddRange(kept);
        return removed;
    }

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
