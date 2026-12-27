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

/// <summary>The sentences that say when <c>track_io_timing</c> changed and where it is not known, for the I/O tools, the web page, the Viewer
/// and the I/O latency findings (#13450, #13574).</summary>
public static class PgIoTimingText
{
    /// <summary>How many of the newest changes a sentence names.</summary>
    public const int NamedChanges = 3;

    /// <summary>The value moved to <paramref name="On"/> somewhere between two settings snapshots.</summary>
    public readonly record struct Change(DateTime AfterUtc, DateTime SeenUtc, bool On);

    /// <summary>When the setting changed, or null when it did not. <paramref name="newest"/> is oldest first and may leave out changes
    /// before the last <see cref="NamedChanges"/>, <paramref name="total"/> counts all of them.</summary>
    public static string? ChangeSentence(IReadOnlyList<Change> newest, int total, Func<DateTime, string> formatTime)
    {
        ArgumentNullException.ThrowIfNull(newest);
        ArgumentNullException.ThrowIfNull(formatTime);
        if (newest.Count == 0)
        {
            return null;
        }

        var parts = newest.TakeLast(NamedChanges)
            .Select(c => $"switched {(c.On ? "on" : "off")} between {formatTime(c.AfterUtc)} and {formatTime(c.SeenUtc)}");
        var earlier = total - NamedChanges;
        return $"track_io_timing was {string.Join(", then ", parts)}."
            + (earlier > 0 ? $" It also changed {(earlier == 1 ? "once" : earlier + " times")} before that." : "");
    }

    /// <summary>Which part of the time has no known setting, or null when neither end is given.</summary>
    public static string? UnknownPartSentence(DateTime? beforeUtc, DateTime? afterUtc, Func<DateTime, string> formatTime)
    {
        ArgumentNullException.ThrowIfNull(formatTime);
        return (beforeUtc, afterUtc) switch
        {
            ({ } before, { } after) => $"The track_io_timing setting is not known before {formatTime(before)} or after {formatTime(after)}.",
            ({ } before, null) => $"The track_io_timing setting is not known before {formatTime(before)}.",
            (null, { } after) => $"The track_io_timing setting is not known after {formatTime(after)}.",
            _ => null,
        };
    }
}
