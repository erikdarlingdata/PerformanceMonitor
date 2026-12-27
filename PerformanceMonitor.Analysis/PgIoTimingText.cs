/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>The sentences that say when <c>track_io_timing</c> or <c>track_wal_io_timing</c> changed and where it is not known, for the I/O
/// tools, the web page, the Viewer and the findings (#13450, #13574, #13615).</summary>
public static class PgIoTimingText
{
    /// <summary>How many of the newest changes a sentence names.</summary>
    public const int NamedChanges = 3;

    /// <summary>The value moved to <paramref name="On"/> somewhere between two settings snapshots. <paramref name="OtherNode"/>: another
    /// node of the cluster took over in that time, so the two snapshots can be of two servers (#13421). Null: that is not known.</summary>
    public readonly record struct Change(DateTime AfterUtc, DateTime SeenUtc, bool On, bool? OtherNode = false);

    /// <summary>When the setting changed, or null when it did not. <paramref name="newest"/> is oldest first and may leave out changes
    /// before the last <see cref="NamedChanges"/>, <paramref name="total"/> counts all of them.</summary>
    public static string? ChangeSentence(string setting, IReadOnlyList<Change> newest, int total, Func<DateTime, string> formatTime)
    {
        ArgumentNullException.ThrowIfNull(newest);
        ArgumentNullException.ThrowIfNull(formatTime);
        if (newest.Count == 0)
        {
            return null;
        }

        var parts = newest.TakeLast(NamedChanges)
            .Select(c => c.OtherNode != false
                ? $"{(c.On ? "off" : "on")} at {formatTime(c.AfterUtc)} and {(c.On ? "on" : "off")} at {formatTime(c.SeenUtc)}, "
                    + (c.OtherNode is null ? "and it is not known whether another node took over between them" : "with a step to another node between them")
                : $"switched {(c.On ? "on" : "off")} between {formatTime(c.AfterUtc)} and {formatTime(c.SeenUtc)}");
        var earlier = total - NamedChanges;
        return $"{setting} was {string.Join(", then ", parts)}."
            + (earlier > 0 ? $" It also changed {(earlier == 1 ? "once" : earlier + " times")} before that." : "");
    }

    /// <summary>The clause for a recorded time that belongs to no interval with the setting known to be on.</summary>
    public static string NoWholeInterval(string setting) =>
        $"no settings snapshots show {setting} on over a whole interval";

    /// <summary>The read of the settings history failed.</summary>
    public static string UnreadSentence(string setting) =>
        $"The settings history could not be read, so it is not known whether {setting} was on.";

    /// <summary>No settings snapshot speaks for any part of the time.</summary>
    public static string UnknownSentence(string setting) =>
        $"No settings snapshot covers this time, so it is not known whether {setting} was on.";

    /// <summary>Which part of the time has no known setting, or null when neither end is given.</summary>
    public static string? UnknownPartSentence(string setting, DateTime? beforeUtc, DateTime? afterUtc, Func<DateTime, string> formatTime)
    {
        ArgumentNullException.ThrowIfNull(formatTime);
        return (beforeUtc, afterUtc) switch
        {
            ({ } before, { } after) => $"The {setting} setting is not known before {formatTime(before)} or after {formatTime(after)}.",
            ({ } before, null) => $"The {setting} setting is not known before {formatTime(before)}.",
            (null, { } after) => $"The {setting} setting is not known after {formatTime(after)}.",
            _ => null,
        };
    }
}
