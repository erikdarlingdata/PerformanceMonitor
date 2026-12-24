/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #7896: how the CPU spike drill-down's <c>queries_at_spike</c> read tells requests on a session apart, shared by the
/// Lite and Darling readers.
/// <para>(session_id, request_id) does not name a request: <c>request_id</c> is 0 outside MARS. The snapshot stores no
/// request start, but <c>collection_time - total_elapsed_time_ms</c> is one.</para>
/// <para>That start jitters with stamp-to-DMV latency, so a fixed bucket would split requests at an edge. Within
/// (session_id, request_id), snapshots ordered by computed start are one request while each start is within
/// <see cref="StartGapSeconds"/> of the one before. Rows with no computed start group as one key per pair, as a NULL
/// <c>request_id</c> does.</para>
/// </summary>
public static class QueriesAtSpikeRequestKey
{
    /// <summary>The largest difference, in whole seconds, between two snapshots' computed starts that still reads as one request. A
    /// string so both readers can splice it into their <c>const</c> SQL.</summary>
    public const string StartGapSeconds = "2";
}
