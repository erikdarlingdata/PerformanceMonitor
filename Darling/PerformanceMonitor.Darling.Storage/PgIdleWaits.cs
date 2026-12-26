/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The wait that background workers sleep in. It has a row in the wait reads and no part in their window totals (#13286).</summary>
public static class PgIdleWaits
{
    /// <summary>The SQL condition over <c>pg_wait_sampling</c> that keeps every row but the generic Extension / Extension wait. A NULL column keeps the row.</summary>
    public const string SampledNotIdleSql = "NOT (event_type IS NOT DISTINCT FROM 'Extension' AND event IS NOT DISTINCT FROM 'Extension')";

    /// <summary><see cref="SampledNotIdleSql"/> over the column names of <c>pg_wait_stats</c>.</summary>
    public const string EngineNotIdleSql = "NOT (wait_type IS NOT DISTINCT FROM 'Extension' AND wait_event IS NOT DISTINCT FROM 'Extension')";

    /// <summary>True for the generic Extension / Extension wait. An extension that names its own event is a real wait. Case is ignored, because the fact reads lower the names.</summary>
    public static bool IsIdleExtensionWait(string? eventType, string? waitEvent) =>
        string.Equals(eventType, "Extension", System.StringComparison.OrdinalIgnoreCase)
        && string.Equals(waitEvent, "Extension", System.StringComparison.OrdinalIgnoreCase);
}
