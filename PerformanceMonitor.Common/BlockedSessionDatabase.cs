/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>The database name a blocked-session series shows, on every surface.</summary>
public static class BlockedSessionDatabase
{
    /// <summary>The series of blocked sessions whose database name the collector could not find (#13802, #13819).</summary>
    public const string Unknown = "(unknown database)";
}
