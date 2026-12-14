/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>
/// The sentence an event-list read (get_memory_pressure_events, get_default_trace_events) adds to its
/// <see cref="McpResponseBudget.PageCutNote(int, int, string, string, string)"/> when the page of events it chose still ran past the
/// response budget (#11243). The page's own row cap (<c>limit</c>) is a separate statement the tool keeps: this one is about size.
/// Shared by Lite and Darling so both products word the cut the same way.
/// </summary>
public static class McpEventListBudget
{
    /// <summary>
    /// The <c>limit_note</c> of a page the response budget cut below its row cap (#11243). The row-cap wording says to raise <c>limit</c>,
    /// but once the budget has cut the page a larger limit returns no more rows, and it names the requested limit while the page holds
    /// fewer events. This one names the events kept, the window's total, and leaves the way to the older events to <c>budget_note</c>.
    /// </summary>
    public static string BudgetCutLimitNote(long shownEvents, long totalEvents) =>
        string.Create(CultureInfo.InvariantCulture,
            $"Showing the newest {shownEvents} of {totalEvents} events in the window. The older {Math.Max(0, totalEvents - shownEvents)} are left out, and the reply ran out of room before the row cap did. budget_note says how to read them. summary counts the whole window.");

    /// <summary>
    /// Names the events left off (<paramref name="leftOff"/>, "oldest"), the <c>limit</c> that fits a page, and the ways to the events not
    /// shown: a shorter <c>hours_back</c>, and an earlier <c>as_of</c> when <paramref name="oldestShownUtc"/> is known, so the window ends
    /// at the oldest event the reply carries. Asking for the same window with a smaller limit returns the same newest events, so the
    /// limit is offered only as the size that fits, never as the way to the events left off.
    /// </summary>
    public static string CutRemedy(int kept, string leftOff, DateTime? oldestShownUtc)
    {
        var reach = oldestShownUtc is DateTime oldest
            ? $"narrow hours_back or set as_of to {oldest.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)} to read the events before it"
            : "narrow hours_back";
        return string.Create(CultureInfo.InvariantCulture,
            $"The {leftOff} events of the page were left off. Set limit to {kept:#,0} or lower so a page fits the budget. To read the events left off, {reach}.");
    }
}
