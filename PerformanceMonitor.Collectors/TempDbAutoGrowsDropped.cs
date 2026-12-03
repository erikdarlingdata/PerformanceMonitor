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
/// #10366: the read side of <see cref="DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement"/>.
/// The collector keeps the newest 50 sub-second tempdb auto-grows per cycle and records the rest only as that
/// count in <c>collection_log.error_message</c>, so <c>get_default_trace_events</c> (Darling and Lite) sums it
/// over the window and returns it beside <c>by_event</c>. Without it a caller reads 50 stored grows per cycle as
/// the whole count during an auto-growth storm.
///
/// <para>One SQL text for both stores (PostgreSQL and DuckDB take the same <c>$n</c> parameters), the sum in C#
/// through <see cref="CollectorMeasurementNote.TryReadCount"/>, which is the grammar's own inverse and reads a
/// whole token only. The stored rows are one per cycle that dropped anything, so the sum reads few rows.</para>
/// </summary>
public static class TempDbAutoGrowsDropped
{
    /// <summary>
    /// The one line that says what the count is. Returned only when something was dropped, beside the count,
    /// as <c>tempdb_autogrows_note</c>.
    /// </summary>
    public const string Note =
        "Stored sub-second tempdb auto-grows are capped at 50 per collection cycle. tempdb_autogrows_dropped is how many the cap dropped in this window, so add it to the stored tempdb auto-grows for the full count. by_event counts every database, so read it with database_name = tempdb for the stored tempdb figure.";

    /// <summary>
    /// The notes of the cycles in a window that dropped tempdb auto-grows. <c>$1</c> server_id, <c>$2</c>/<c>$3</c>
    /// the window on <c>collection_time</c> (naive UTC, start exclusive and end inclusive, the window edge every instant-row read here keeps, so
    /// a cycle stamped exactly on the start is counted once across back-to-back windows). The collector name is the whole of
    /// the key's prefix, so on Darling <c>idx_collection_log_watermark (server_id, collector_name, collection_time
    /// DESC)</c> serves the range, and on Lite the <c>(server_id, collection_time)</c> index serves it with the
    /// collector name narrowing the rows compared. The window is the cycle's own collection time, not the event
    /// time: a cycle runs after its events, so an event on the window's edge is counted with the cycle that
    /// read it.
    /// </summary>
    public static readonly string Sql =
        "SELECT error_message\n"
        + "FROM collection_log\n"
        + "WHERE server_id = $1\n"
        + "AND   collector_name = '" + DefaultTraceEventsCollector.Instance.Name + "'\n"
        + "AND   collection_time > $2\n"
        + "AND   collection_time <= $3\n"
        + "AND   error_message LIKE '%" + DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement + "=%'";

    /// <summary>The sum of the dropped count across the notes the <see cref="Sql"/> read returned.</summary>
    public static long Sum(IEnumerable<string?> notes)
    {
        ArgumentNullException.ThrowIfNull(notes);

        long total = 0;
        foreach (var note in notes)
        {
            if (CollectorMeasurementNote.TryReadCount(
                    note, DefaultTraceEventsCollector.SubSecondTempDbAutoGrowsDroppedMeasurement, out var count) && count > 0)
            {
                total += count;
            }
        }

        return total;
    }

    /// <summary>
    /// Whether a database selection reaches tempdb, the only database the cap drops rows for. A selection of
    /// other databases did not drop anything, so its answer carries no count. <paramref name="chosen"/> empty or
    /// null is every database, minus <paramref name="excluded"/>.
    /// </summary>
    public static bool CoversTempDb(IReadOnlyCollection<string>? chosen, IReadOnlyCollection<string>? excluded)
    {
        const string tempDb = "tempdb";

        if (chosen is { Count: > 0 })
        {
            foreach (var name in chosen)
            {
                if (string.Equals(name, tempDb, StringComparison.Ordinal))
                {
                    return true;
                }
            }

            return false;
        }

        if (excluded is { Count: > 0 })
        {
            foreach (var name in excluded)
            {
                if (string.Equals(name, tempDb, StringComparison.Ordinal))
                {
                    return false;
                }
            }
        }

        return true;
    }

    /// <summary>The <c>tempdb_autogrows_note</c> value for a count: the line when something was dropped, else null.</summary>
    public static string? NoteFor(long dropped) => dropped > 0 ? Note : null;
}
