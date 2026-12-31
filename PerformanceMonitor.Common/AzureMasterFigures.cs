/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// An Azure SQL Database server added without a database name is connected to <c>master</c> (#13667). Its CPU, waits, memory, tempdb and
/// counters are <c>master</c>'s own, because each database there reports only itself. These are the sentences that say so.
/// </summary>
public static class AzureMasterFigures
{
    private const int AzureSqlDatabaseEngineEdition = 5;

    /// <summary>One line for a screen.</summary>
    public const string ScreenNote = "CPU, waits, latches, memory and tempdb are those of the master database.";

    /// <summary>The whole text, for a tooltip, a tool's reply and the note on adding a server.</summary>
    public const string Detail =
        "This Azure SQL Database server was added without a database name, so CPU, waits, latches, memory, tempdb and performance counters are those of its master database. "
        + "Queries, blocking, deadlocks, sessions, file I/O and sizes cover each database it collects. "
        + "To see the CPU, waits and memory of a database, add that database as its own server.";

    /// <summary>True for an Azure SQL Database server whose entry names no database, or names <c>master</c>.</summary>
    public static bool AppliesTo(int? engineEdition, string? databaseName) =>
        engineEdition == AzureSqlDatabaseEngineEdition
        && (string.IsNullOrWhiteSpace(databaseName) || string.Equals(databaseName.Trim(), "master", StringComparison.OrdinalIgnoreCase));
}
