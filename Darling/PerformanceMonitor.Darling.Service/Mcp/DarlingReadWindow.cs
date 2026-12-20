/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The window validators every Darling read calls (#5814): each runs the shared <see cref="McpHelpers"/> check and, when it
/// passes, notes the window the read will run with on the <see cref="ReadScope"/>. The window is the one after the
/// arguments resolved, so a call that left <c>hours_back</c> out notes the default it reads, and the slow-read row records
/// that window rather than none. A refused window notes nothing. Outside a read scope the note is ignored. The checks and
/// their messages are the shared ones, word for word: these only add the note.
/// </summary>
internal static class DarlingReadWindow
{
    /// <summary><see cref="McpHelpers.ValidateWindow(int, string, out DateTime)"/>, then the note.</summary>
    internal static string? Validate(int hoursBack, string? asOf, out DateTime endUtc) =>
        Noted(McpHelpers.ValidateWindow(hoursBack, asOf, out endUtc), hoursBack, endUtc);

    /// <summary><see cref="McpHelpers.ValidateWindow(int, string, int, out DateTime)"/>, then the note.</summary>
    internal static string? Validate(int hoursBack, string? asOf, int maxHours, out DateTime endUtc) =>
        Noted(McpHelpers.ValidateWindow(hoursBack, asOf, maxHours, out endUtc), hoursBack, endUtc);

    /// <summary><see cref="McpHelpers.ValidateUncappedWindow"/>, then the note.</summary>
    internal static string? ValidateUncapped(int hoursBack, string? asOf, out DateTime endUtc) =>
        Noted(McpHelpers.ValidateUncappedWindow(hoursBack, asOf, out endUtc), hoursBack, endUtc);

    /// <summary><see cref="McpHelpers.ValidateHoursBack(int)"/> for a read with no <c>as_of</c>: the window ends now.</summary>
    internal static string? ValidateHoursBack(int hoursBack) =>
        Noted(McpHelpers.ValidateHoursBack(hoursBack), hoursBack, DateTime.UtcNow);

    /// <summary><see cref="McpHelpers.ValidateHoursBack(int, int)"/> for a read with no <c>as_of</c>: the window ends now.</summary>
    internal static string? ValidateHoursBack(int hoursBack, int maxHours) =>
        Noted(McpHelpers.ValidateHoursBack(hoursBack, maxHours), hoursBack, DateTime.UtcNow);

    /// <summary><see cref="McpHelpers.ValidateDaysBack"/> for a read whose days end now.</summary>
    internal static string? ValidateDaysBack(int daysBack, int maxDaysBack) =>
        Noted(McpHelpers.ValidateDaysBack(daysBack, maxDaysBack), daysBack * 24.0, DateTime.UtcNow);

    /// <summary>
    /// #12276: a window named by its two ends, for the read that lets a brushed range stand in for <c>hours_back</c> and <c>as_of</c>.
    /// <paramref name="isRange"/> is false (and the answer null) when the caller sent neither end, so the caller falls through to
    /// <see cref="Validate(int, string, out DateTime)"/>. Both ends or neither. <c>hours_back</c> and <c>as_of</c> are refused beside
    /// them, never read as one more bound. The range is (start, end], the half-open shape every windowed read places an instant by.
    /// The end is after the start, the span is at most <paramref name="maxHours"/> (the read's longest <c>hours_back</c>), and the
    /// start is not before <paramref name="nowUtc"/> minus <paramref name="retentionDays"/>, because a range the store no longer
    /// holds is refused, not answered as an empty quiet one. A refused range notes nothing.
    /// </summary>
    internal static string? ValidateRange(
        string? windowStart, string? windowEnd, int? hoursBack, string? asOf, int maxHours, int retentionDays, DateTime nowUtc,
        out bool isRange, out DateTime startUtc, out DateTime endUtc)
    {
        startUtc = default;
        endUtc = default;
        var hasStart = !string.IsNullOrWhiteSpace(windowStart);
        var hasEnd = !string.IsNullOrWhiteSpace(windowEnd);
        isRange = hasStart || hasEnd;
        if (!isRange)
        {
            return null;
        }

        if (hasStart != hasEnd)
        {
            return McpHelpers.Refusal(hasStart ? "window_end" : "window_start",
                "window_start and window_end go together: send both or neither.");
        }

        if (hoursBack is not null)
        {
            return McpHelpers.Refusal("hours_back", "hours_back cannot be sent with window_start and window_end: the two ends are the window. Send hours_back (with as_of) or the two ends, not both.");
        }

        if (!string.IsNullOrWhiteSpace(asOf))
        {
            return McpHelpers.Refusal("as_of", "as_of cannot be sent with window_start and window_end: window_end is the window's end. Send as_of (with hours_back) or the two ends, not both.");
        }

        if (McpHelpers.ParseWindowBound("window_start", windowStart!, out startUtc) is { } badStart)
        {
            return badStart;
        }

        if (McpHelpers.ParseWindowBound("window_end", windowEnd!, out endUtc) is { } badEnd)
        {
            return badEnd;
        }

        if (endUtc <= startUtc)
        {
            return McpHelpers.Refusal("window_end", "window_end must be after window_start.");
        }

        if ((endUtc - startUtc).TotalHours > maxHours)
        {
            return McpHelpers.Refusal("window_end", $"The range from window_start to window_end is longer than {maxHours} hours, the longest window this read answers. Use a shorter range.");
        }

        if (startUtc < nowUtc.AddDays(-retentionDays))
        {
            return McpHelpers.Refusal("window_start", $"window_start is before the {retentionDays} days of history the store keeps for this read. Use a later start.");
        }

        Noted(null, (endUtc - startUtc).TotalHours, endUtc);
        return null;
    }

    private static string? Noted(string? error, double hours, DateTime endUtc)
    {
        if (error is null)
        {
            ReadScope.NoteWindow(hours, endUtc);
        }

        return error;
    }
}
