/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #7896: how the CPU spike drill-down's <c>queries_at_spike</c> read tells one request from the next on the same session,
/// shared by the Lite (DuckDB) and Darling (PostgreSQL) readers.
/// <para>(session_id, request_id) does not name a request: <c>request_id</c> is 0 outside MARS and unique only among a
/// session's concurrent requests. The snapshot stores no request start, but <c>collection_time - total_elapsed_time_ms</c> is one.</para>
/// <para>That computed start jitters by each run's stamp-to-DMV latency, so a fixed bucket splits a request whose starts
/// straddle an edge. The key is a gap rule: within (session_id, request_id), snapshots ordered by computed start belong to one
/// request while each start is within <see cref="StartGapSeconds"/> of the one before it. Rows with no computed start group
/// as one key per (session_id, request_id), as a NULL <c>request_id</c> does.</para>
/// </summary>
public static class QueriesAtSpikeRequestKey
{
    /// <summary>The largest difference, in whole seconds, between two snapshots' computed starts that still reads as one request. A
    /// string so both readers can splice it into their <c>const</c> SQL.</summary>
    public const string StartGapSeconds = "2";
}
