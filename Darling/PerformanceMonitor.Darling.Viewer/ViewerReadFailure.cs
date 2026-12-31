/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What a surface says after its own read failed, so it does not look like a quiet range (#13606).</summary>
internal static class ViewerReadFailure
{
    /// <summary>In place of the rows or the lines, when there are none to keep.</summary>
    internal static string Text(string what) => $"The read of {what} failed, and the log has the error.";

    /// <summary>Above rows that an earlier read left.</summary>
    internal static string EarlierRows(string what) => $"The read of {what} failed, so these rows are from an earlier read.";
}
