/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #8464: whether any collector has run against a server. A collector writes a <c>collection_log</c> row for every attempt, so a server whose
/// login lacks VIEW SERVER STATE holds PERMISSIONS rows and no SUCCESS row. Its newest success is null, as for a server no collector has reached,
/// and the two must read differently (Offline against awaiting its first collection). This probe is true when the log holds a collector row for
/// the server. Cycle and analysis-pass rows do not count (<see cref="CollectionCycleRow.NotCycleRowSql"/>).
/// </summary>
public static class CollectionAttemptSql
{
    /// <summary>Whether the log holds any collector row for the <c>servers</c> row aliased <c>s</c>, as a select-list expression with
    /// no alias of its own. The EXISTS stops at the first row it finds on <c>idx_collection_log_time (server_id, collection_time)</c>,
    /// one index probe, and it reads every retained row's chunk, so it is not bounded to the window a surface reads its newest
    /// success over: a server tried and refused for longer than the window has still been tried.</summary>
    public const string Attempted =
        "EXISTS (SELECT 1 FROM v_collection_log cl WHERE cl.server_id = s.server_id AND cl." + CollectionCycleRow.NotCycleRowSql + ")";

    /// <summary><see cref="Attempted"/> as of the naive UTC instant in <c>$2</c>: a later attempt does not count (#14556). A null
    /// <c>$2</c> counts every retained row.</summary>
    public const string AttemptedBy =
        "EXISTS (SELECT 1 FROM v_collection_log cl WHERE cl.server_id = s.server_id AND cl." + CollectionCycleRow.NotCycleRowSql
        + " AND ($2::timestamp IS NULL OR cl.collection_time <= $2::timestamp))";
}
