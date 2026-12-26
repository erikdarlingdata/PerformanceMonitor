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
    /// <summary>True for the generic Extension / Extension wait. An extension that names its own event is a real wait.</summary>
    public static bool IsIdleExtensionWait(string? eventType, string? waitEvent) =>
        eventType == "Extension" && waitEvent == "Extension";
}
