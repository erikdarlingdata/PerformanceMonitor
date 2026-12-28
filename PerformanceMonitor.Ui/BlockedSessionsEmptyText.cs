/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Ui;

/// <summary>What the Blocked Sessions chart says when its range was watched and empty, and for sessions without a database name (#13802).</summary>
public static class BlockedSessionsEmptyText
{
    /// <summary>The series of blocked sessions whose database name the collector could not find.</summary>
    public const string UnknownDatabase = "(unknown database)";

    public static string For(bool databasesPicked) => databasesPicked
        ? "No blocked sessions in this window for the selected databases."
        : "No blocked sessions in this window.";
}
