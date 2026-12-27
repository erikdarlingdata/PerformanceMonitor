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
/// <see cref="McpResponseBudget.PageCutNote(int, int, string, string, string)"/> when the page still ran past the response budget
/// (#11243). The row cap (<c>limit</c>) is a separate statement the tool keeps. Shared by Lite and Darling.
/// </summary>
public static class McpEventListBudget
{
    /// <summary>
    /// The <c>limit_note</c> of a page the response budget cut below its row cap (#11243). Raising <c>limit</c> returns no more
    /// rows once the budget cut the page, so this names the events kept and the window's total, and leaves the way to the older
    /// events to <c>budget_note</c>.
    /// </summary>
    public static string BudgetCutLimitNote(long shownEvents, long totalEvents)
    {
        var leftOut = Math.Max(0, totalEvents - shownEvents);
        return string.Create(CultureInfo.InvariantCulture,
            $"Showing the newest {shownEvents:#,0} of {totalEvents:#,0} events in the window. {CountText.Plural(leftOut, "older event")} {CountText.WasOrWere(leftOut)} left out, and the reply ran out of room before the row cap did. budget_note says how to read the older events. summary counts the whole window.");
    }

    /// <summary>
    /// The <c>limit_note</c> of a page the row cap (<paramref name="limit"/>) cut while the response budget did not (#12519): the events
    /// shown of the window's total, how many older events were left out, and the ways to read them. <paramref name="maxLimit"/> is the
    /// tool's largest accepted <c>limit</c>.
    /// </summary>
    public static string RowCapLimitNote(long shownEvents, long totalEvents, int? limit, int maxLimit)
    {
        var leftOut = Math.Max(0, totalEvents - shownEvents);
        return string.Create(CultureInfo.InvariantCulture,
            $"Showing the newest {shownEvents:#,0} of {totalEvents:#,0} events in the window (limit {limit:#,0}); {CountText.Plural(leftOut, "older event")} {CountText.WasOrWere(leftOut)} left out. Raise limit (max {maxLimit:#,0}) or narrow the window with hours_back and as_of to see them. summary counts the whole window.");
    }

    /// <summary>
    /// Names the events left off (<paramref name="leftOff"/>, "oldest"), the <c>limit</c> that fits a page, and the ways to the
    /// events not shown: a shorter <c>hours_back</c>, and an earlier <c>as_of</c> when <paramref name="oldestShownUtc"/> is known.
    /// A smaller limit returns the same newest events, so it is offered only as the size that fits.
    /// When <paramref name="newestShownUtc"/> is the same instant, the <c>as_of</c> is the one just before it (#13456).
    /// </summary>
    public static string CutRemedy(int kept, string leftOff, DateTime? oldestShownUtc, DateTime? newestShownUtc = null)
    {
        var reach = oldestShownUtc is DateTime oldest
            ? $"narrow hours_back or set as_of to {(newestShownUtc == oldest ? McpResponseBudget.JustBefore(oldest) : oldest.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFF'Z'", CultureInfo.InvariantCulture))} to read the events before it"
                + (newestShownUtc == oldest ? " (the events returned all have one time, and any others at that time are skipped)" : string.Empty)
            : "narrow hours_back";
        return string.Create(CultureInfo.InvariantCulture,
            $"The {leftOff} events of the page were left off. Set limit to {kept:#,0} or lower so a page fits the budget. To read the events left off, {reach}.");
    }
}
