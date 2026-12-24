/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>The sentence an empty deadlock grid shows. The grid lists processes parsed from each report, so it can be empty
/// while the window has deadlocks (#12805).</summary>
public static class DeadlockGridEmptyText
{
    public const string NoDeadlocks = "No deadlocks in this window.";

    public const string NoneForChosenDatabases = "No deadlocks for the chosen databases in this window.";

    /// <param name="reports">Deadlocks read.</param>
    /// <param name="processes">Processes parsed from their reports.</param>
    /// <param name="shown">Processes left after the database filter.</param>
    public static string For(int reports, int processes, int shown)
    {
        if (reports > 0 && processes == 0)
        {
            return reports == 1
                ? "1 deadlock in this window, but its report has no process details."
                : $"{reports:N0} deadlocks in this window, but their reports have no process details.";
        }

        return processes > 0 && shown == 0 ? NoneForChosenDatabases : NoDeadlocks;
    }
}
