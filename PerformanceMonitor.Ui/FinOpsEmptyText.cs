/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Ui;

/// <summary>The sentences the FinOps cards show when they have no rows, shared by both apps' pages so each reason is worded once.</summary>
public static class FinOpsEmptyText
{
    /// <summary>
    /// Shown when the "Top Databases by Total CPU" card has rows and the Avg card has none. A database earns a Total row
    /// from CPU or file I/O alone, but an Avg row only with at least one execution. Both cards read the trailing 24 hours.
    /// </summary>
    public const string TopAvgCpuPerExecution = "No database recorded an execution in the last 24 hours, so there is no CPU per execution to rank.";
}
