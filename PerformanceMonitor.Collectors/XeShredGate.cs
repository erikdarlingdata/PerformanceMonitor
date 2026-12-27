/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Shared gate for <c>blocked_process_report</c>, <c>deadlocks</c> (#4200), <c>attention</c> and
/// <c>long_query_completions</c> (#12802), which each shred an XE ring buffer.
///
/// <para><c>sys.dm_xe_session_targets.execution_count</c> (Azure SQL DB: <c>sys.dm_xe_database_session_targets</c>) counts events
/// delivered, so an unchanged count means nothing arrived. The read finds the session by
/// name then the target by address (#9517), casts no XML, and runs in <c>BuildQuery</c> before the cast in the same batch.</para>
///
/// <para>Only a non-zero exact match of the counter in the same session skips. A NULL counter or create time (session, target
/// or DMV row missing, or nothing stored), a 0 counter (#6868: an Azure SQL Managed Instance never moves it off 0), a different
/// counter, or a create time more than a second from the stored one all shred: a restarted or recreated session starts its
/// counter over and can land on the stored value (#12812). The create time comes from the stored ring position, or from
/// <see cref="CreatedStateKey"/> where a collector stores no position. <c>long_query_completions</c> also reads when the stored position was truncated, and
/// <c>attention</c> when its event counter moved.</para>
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
    /// The rule as a T-SQL condition that is true when the read can be skipped. A NULL on any side makes it not true. Needs
    /// <c>@execution_count</c>, <c>@ring_created</c>, <c>@last_execution_count</c> and <c>@last_created</c>.
    /// </summary>
    public const string UnchangedSql = @"@execution_count = @last_execution_count
AND @execution_count <> 0
AND ABS(DATEDIFF_BIG(MILLISECOND, @last_created, @ring_created)) <= 1000";

    /// <summary><see cref="UnchangedSql"/> mirrored in C#, for a test that needs no SQL Server.</summary>
    public static bool ShouldShred(long? currentExecutionCount, long? lastExecutionCount, DateTime? currentCreated, DateTime? lastCreated) =>
        currentExecutionCount is null
        || currentExecutionCount.Value == 0
        || lastExecutionCount is null
        || currentExecutionCount.Value != lastExecutionCount.Value
        || currentCreated is null
        || lastCreated is null
        || (currentCreated.Value - lastCreated.Value).Duration() > RingBufferLoss.RestartTolerance;

    /// <summary>The session create time in the stored ring position, or null with none or an unreadable one.</summary>
    public static DateTime? ReadLastCreated(IReadOnlyDictionary<string, string> state, string? databaseName) =>
        state.TryGetValue(RingBufferLossAccounting.KeyFor(databaseName), out var raw)
            ? RingBufferLoss.TryParseState(raw)?.Created
            : null;

    /// <summary>The create time's own state key, for a run that stores no ring position (<c>attention</c>, and <c>deadlocks</c> on an Azure logical-server registration).</summary>
    public const string CreatedStateKey = "xe_session_created";

    /// <summary><see cref="CreatedStateKey"/> in the same per-database form as <see cref="KeyFor"/>.</summary>
    public static string CreatedKeyFor(string? databaseName) =>
        databaseName is null ? CreatedStateKey : CreatedStateKey + ":" + databaseName;

    /// <summary>The create time under <see cref="CreatedKeyFor"/>, or null with none or an unreadable one.</summary>
    public static DateTime? ReadOwnCreated(IReadOnlyDictionary<string, string> state, string? databaseName) =>
        state.TryGetValue(CreatedKeyFor(databaseName), out var raw)
        && DateTime.TryParseExact(raw, "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var created)
            ? created
            : null;

    /// <summary>1 when the capture session was created or restarted since the last run, so its buffer started empty (#13020). A run that
    /// stores a ring position says so with <see cref="RingBufferLossAccounting.UnknownMeasurement"/> instead.</summary>
    public const string SessionRestartedMeasurement = "xe_session_restarted";

    /// <summary>True when the stored create time and <paramref name="created"/> are both known and differ by more than the tolerance.</summary>
    public static bool Restarted(CollectorContext context, DateTime? created) =>
        created is { } current
        && ReadOwnCreated(context.State, context.CurrentDatabaseName) is { } prior
        && (current - prior).Duration() > RingBufferLoss.RestartTolerance;

    /// <summary>Stages <see cref="SessionRestartedMeasurement"/> when the session <see cref="Restarted"/>.</summary>
    public static void StageRestart(CollectorContext context, DateTime? created)
    {
        if (Restarted(context, created))
        {
            context.StagedItemMeasurements.Measure(SessionRestartedMeasurement, 1);
        }
    }

    /// <summary>Stages <paramref name="created"/> under <see cref="CreatedKeyFor"/>, blank when the run read none. Call beside <see cref="StageCount"/>.</summary>
    public static void StageOwnCreated(CollectorContext context, DateTime? created) =>
        context.StagedItemState[CreatedKeyFor(context.CurrentDatabaseName)] =
            created?.ToString("o", CultureInfo.InvariantCulture) ?? string.Empty;

    /// <summary>
    /// Stages the count for the next run. A run that stores a create time but has no count blanks the stored one, so a count
    /// is never compared beside another run's create time.
    /// </summary>
    public static void StageCount(CollectorContext context, long? executionCount, bool createdStored)
    {
        if (executionCount is null && !createdStored)
        {
            return;
        }

        context.StagedItemState[KeyFor(context.CurrentDatabaseName)] =
            executionCount is { } count ? ToStateValue(count) : string.Empty;
    }

    /// <summary>Renders a current count for <see cref="CollectorContext.PendingState"/>.</summary>
    public static string ToStateValue(long executionCount) =>
        executionCount.ToString(CultureInfo.InvariantCulture);
}
