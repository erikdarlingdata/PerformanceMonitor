/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// #2235: top-queries and top-procedures min/max CPU and elapsed are LIFETIME extremes for the plan's cache life:
/// <c>sys.dm_exec_query_stats</c> high-water marks never fall, so a windowed <c>MAX()</c> still returns the lifetime value.
/// Windowing is not derivable across grouped plans, so the columns are labeled. A max above the windowed total PROVES it
/// predates the window.
/// </summary>
public static class QueryStatExtremes
{
    /// <summary>
    /// The conditional annotation for one result row, or null. Fires only on the provable case (an extreme larger than the
    /// whole window's total): a lifetime max inside the window's total is indistinguishable from a windowed one. Unit-agnostic:
    /// compare like with like (both ms or both µs).
    /// </summary>
    public static string? LifetimeExtremeNote(
        double totalCpu, double maxCpu, double totalElapsed, double maxElapsed)
    {
        var cpuExceeds = maxCpu > totalCpu;
        var elapsedExceeds = maxElapsed > totalElapsed;
        if (!cpuExceeds && !elapsedExceeds)
        {
            return null;
        }

        var which = (cpuExceeds, elapsedExceeds) switch
        {
            (true, true) => "max_cpu_ms and max_elapsed_ms exceed",
            (true, false) => "max_cpu_ms exceeds",
            _ => "max_elapsed_ms exceeds",
        };

        return $"{which} this window's total: min/max (like max_dop) are lifetime extremes for the plan's time in cache, and this extreme predates the window; use total and avg for what happened in the window";
    }
}
