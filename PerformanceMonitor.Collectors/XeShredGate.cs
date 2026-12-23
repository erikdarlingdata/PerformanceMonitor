/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Shared gate for <c>blocked_process_report</c>, <c>deadlocks</c> (#4200) and <c>long_query_completions</c> (#12802), which
/// each shred an XE ring buffer.
///
/// <para><c>sys.dm_xe_session_targets.execution_count</c> (Azure SQL DB: <c>sys.dm_xe_database_session_targets</c>) counts events
/// delivered, so an unchanged count means nothing arrived. The read finds the session by
/// name then the target by address (#9517), casts no XML, and runs in <c>BuildQuery</c> before the cast in the same batch.</para>
///
/// <para>Four cases always shred, as <see cref="QueryStoreOpenIntervalState"/> does for a stale or absent stamp: a NULL counter
/// (session, target or DMV row missing), a 0 counter (#6868: an Azure SQL Managed Instance never moves it off 0), no stored prior,
/// or a counter different from the prior (grew, or fell after a restart). Only a non-zero exact match skips.
/// <c>long_query_completions</c> also needs the same session create time and a stored position that was not truncated.</para>
/// </summary>
public static class XeShredGate
{
    /// <summary>
    /// The state key for a server-scoped session. Azure SQL DB's per-database sessions each get their own key via
    /// <see cref="KeyFor"/>, because each dispatches independently (like <c>PerDatabaseWatermarkColumn</c> on both
    /// collectors).
    /// </summary>
    public const string StateKey = "xe_execution_count";

    /// <summary>
    /// The state key for one database's session (Azure SQL DB), or the plain server-scoped
    /// <see cref="StateKey"/> when <paramref name="databaseName"/> is null.
    /// </summary>
    public static string KeyFor(string? databaseName) =>
        databaseName is null ? StateKey : StateKey + ":" + databaseName;

    /// <summary>
    /// The stored prior for this server (or <paramref name="databaseName"/> on Azure SQL DB), or null when there is none.
    /// An absent key, a blank value and an unparsable value all read as no prior and take the full-shred path in
    /// <see cref="ShouldShred"/>.
    /// </summary>
    public static long? ReadLast(IReadOnlyDictionary<string, string> state, string? databaseName)
    {
        if (state.TryGetValue(KeyFor(databaseName), out var raw)
            && long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value))
        {
            return value;
        }

        return null;
    }

    /// <summary>
    /// The pure decision: shred unless the current and prior execution_count are both known, equal and non-zero.
    /// The real gate is an IF in the collector's own T-SQL on the same values, so the shred is skipped without a round
    /// trip. This mirrors that IF for a test that needs no SQL Server. The <c>long_query_completions</c> IF also compares
    /// the session's create time (#12802), which this does not take.
    /// </summary>
    public static bool ShouldShred(long? currentExecutionCount, long? lastExecutionCount) =>
        currentExecutionCount is null
        || currentExecutionCount.Value == 0
        || lastExecutionCount is null
        || currentExecutionCount.Value != lastExecutionCount.Value;

    /// <summary>Renders a current count for <see cref="CollectorContext.PendingState"/>.</summary>
    public static string ToStateValue(long executionCount) =>
        executionCount.ToString(CultureInfo.InvariantCulture);
}
