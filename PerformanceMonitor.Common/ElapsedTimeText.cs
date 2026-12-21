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
}
