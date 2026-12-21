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
/// Shared gate for <c>blocked_process_report</c> and <c>deadlocks</c> (#4200): each reads a dedicated XE ring-buffer
/// session and shreds its <c>target_data</c> every cycle, though a healthy estate finds nothing new almost every time.
///
/// <para>The signal is <c>sys.dm_xe_session_targets.execution_count</c> (Azure SQL DB:
/// <c>sys.dm_xe_database_session_targets</c>), which counts events delivered to the target. Each session carries one
/// event type (<c>DarlingXeSessions.cs</c>), so it is an exact "did anything arrive since the last run?". The read finds
/// the session by name, then the target by its address (#9517), and casts no XML. Both collectors read it in
/// <c>BuildQuery</c> before the cast, in the same batch, and skip the shred when it has not moved.</para>
///
/// <para>Four shapes always shred, as <see cref="QueryStoreOpenIntervalState"/> does for a stale or absent stamp:
/// the counter is NULL (session or target missing, or no DMV row), the counter is 0 (#6868: an Azure SQL Managed Instance
/// never moves it off 0 even with events in the ring buffer), there is no stored prior, or the counter differs from the
/// prior (grew, or fell after a session restart). Only a non-zero exact match skips.</para>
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
    /// trip. This mirrors that IF for a test that needs no SQL Server.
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
