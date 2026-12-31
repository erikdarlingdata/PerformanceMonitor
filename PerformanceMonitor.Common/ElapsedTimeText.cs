/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The elapsed time an Active Queries row shows. The collector stores <c>dd hh:mm:ss.fff</c>. A grid shows the clock alone
/// until the request is a day old. The stored text and the MCP tools keep the day count.
/// </summary>
public static class ElapsedTimeText
{
    /// <summary>
    /// <paramref name="formatted"/> without a leading <c>00 </c> day count; any other text, a day count of one or more included, as it is.
    /// Null reads as empty.
    /// </summary>
    public static string WithoutZeroDays(string? formatted)
    {
        if (string.IsNullOrEmpty(formatted))
            return "";
        return formatted.Length > 3 && formatted.StartsWith("00 ", System.StringComparison.Ordinal) ? formatted[3..] : formatted;
    }

    /// <summary>
    /// #13855: what a grid cell draws for <paramref name="formatted"/>. A day count of one or more gets its unit and loses the
    /// milliseconds (<c>24 d 20:31:23</c>). The largest count <c>total_elapsed_time</c> can hold reads as "over" it. Other
    /// text is drawn as it is. Sorting, filters, copy and export keep the value itself.
    /// </summary>
    public static string Shown(string? formatted)
    {
        var text = WithoutZeroDays(formatted);
        var parts = text.Split(' ', System.StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length != 2
            || !int.TryParse(parts[0], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var days)
            || days == 0
            || !System.TimeSpan.TryParse(parts[1], System.Globalization.CultureInfo.InvariantCulture, out var clock))
        {
            return text;
        }

        var shown = $"{days} d {clock.ToString(@"hh\:mm\:ss", System.Globalization.CultureInfo.InvariantCulture)}";
        return ElapsedTimeCeiling.IsAtCeiling((long)(System.TimeSpan.FromDays(days) + clock).TotalMilliseconds) ? "over " + shown : shown;
    }
}
