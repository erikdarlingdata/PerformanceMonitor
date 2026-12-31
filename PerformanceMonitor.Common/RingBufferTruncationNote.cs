/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>
/// The counts a ring-buffer collector notes on its run when the XE ring buffer was truncated (#6441), and their reader. SQL Server caps the
/// XML at about 4 MB keeping the OLDEST events, so a watermark collector stores 0 rows and records SUCCESS: only these counts say it is
/// blind.
/// It lives in Common because the readers cannot reference Collectors.
/// </summary>
public static class RingBufferTruncationNote
{
    /// <summary>1 when the ring buffer's XML carried <c>truncated="1"</c>. Written only when it did.</summary>
    public const string TruncatedLabel = "ring_buffer_truncated";

    /// <summary>The target's own <c>eventCount</c> attribute less the events the truncated XML holds.</summary>
    public const string EventsHiddenLabel = "ring_buffer_events_hidden";

    /// <summary>Seconds between the newest event the truncated XML holds and the server's clock at the read.</summary>
    public const string NewestVisibleAgeLabel = "newest_visible_event_age_s";

    /// <summary>
    /// Whether <paramref name="note"/> carries <c>ring_buffer_truncated=</c> above zero, and the other two counts
    /// when it does (0 when absent). The pairs are read anywhere in the note.
    /// </summary>
    public static bool TryParse(string? note, out long eventsHidden, out long newestVisibleAgeSeconds)
    {
        eventsHidden = 0;
        newestVisibleAgeSeconds = 0;
        if (string.IsNullOrWhiteSpace(note))
        {
            return false;
        }

        long truncated = 0;
        foreach (var token in note.Split(new[] { ' ', ';' }, StringSplitOptions.RemoveEmptyEntries))
        {
            var eq = token.IndexOf('=', StringComparison.Ordinal);
            if (eq <= 0
                || !long.TryParse(token.AsSpan(eq + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var value))
            {
                continue;
            }

            var label = token.AsSpan(0, eq);
            if (label.SequenceEqual(TruncatedLabel))
            {
                truncated = value;
            }
            else if (label.SequenceEqual(EventsHiddenLabel))
            {
                eventsHidden = value;
            }
            else if (label.SequenceEqual(NewestVisibleAgeLabel))
            {
                newestVisibleAgeSeconds = value;
            }
        }

        if (truncated > 0)
        {
            return true;
        }

        eventsHidden = 0;
        newestVisibleAgeSeconds = 0;
        return false;
    }

    /// <summary>
    /// The plain sentence for a truncated read, or null when the note does not say the ring buffer was truncated.
    /// Used by the collection-health note and the health-parser reads, so both say the same thing.
    /// </summary>
    public static string? Describe(string? note)
    {
        if (!TryParse(note, out var hidden, out var ageSeconds))
        {
            return null;
        }

        return string.Format(
            CultureInfo.InvariantCulture,
            "the Extended Events ring buffer this collector reads is truncated (SQL Server cuts its XML at about 4 MB and drops the NEWEST events): {0} hidden from the read and the newest visible event is {1} old, so newer events are not being collected",
            $"{CountText.Plural(hidden, "event")} {(hidden == 1 ? "is" : "are")}",
            FormatAge(ageSeconds));
    }

    /// <summary>The one line a web panel shows for that answer (#14230). Its full text stands behind "More detail".</summary>
    public const string PanelLine = "SQL Server cut off the ring buffer that was read for this range, so some events may be missing.";

    /// <summary>
    /// The health-parser reads' answer (Lite and Darling) for an empty category when the window's system_health runs say the ring buffer
    /// was truncated (#6441). With <paramref name="eventsRead"/> above 0 the first clause says so, with
    /// <paramref name="noneQualifiedBecause"/> (#6650). <paramref name="stretch"/> is the truncated runs that read the
    /// window (inside it and the first after its end) (#6827).
    /// </summary>
    public static string HealthParserMessage(
        string eventType, string serverName, int hoursBack, string truncation, TruncatedStretch stretch,
        int eventsRead = 0, string? noneQualifiedBecause = null)
    {
        var first = eventsRead > 0
            ? $"{CountText.Plural(eventsRead, eventType + " event")} {(eventsRead == 1 ? "was" : "were")} read for {serverName} in the last {CountText.Plural(hoursBack, "hour")}, and {noneQualifiedBecause ?? "none qualified"}"
            : $"No {eventType} events were found for {serverName} in the last {CountText.Plural(hoursBack, "hour")}";

        /* #6827: a read over a window answers for the runs that read it, not for the collector's newest run today. */
        var who = stretch.Count == 1
            ? string.Format(CultureInfo.InvariantCulture, "the system_health collection run at {0}, which read events of this window,", FormatStamp(stretch.First))
            : string.Format(
                CultureInfo.InvariantCulture,
                "{0:N0} system_health collection runs that read events of this window (the first at {1}, the last at {2})",
                stretch.Count, FormatStamp(stretch.First), FormatStamp(stretch.Last));

        return first + string.Format(
            CultureInfo.InvariantCulture,
            ", and this is NOT an all-clear: {0} reported that {1}. Events of this type may exist on the server and not be stored here. Restarting the system_health session empties its ring buffer, and collection resumes until the buffer fills again.",
            who,
            truncation);
    }

    /// <summary>
    /// #6827: the truncated system_health runs that read a read's window (inside it, or the first after its end): how
    /// many, when the first and the last ran (naive UTC), and the note of the newest (the hidden-event count and age
    /// <see cref="Describe"/> turns into a sentence).
    /// </summary>
    public readonly record struct TruncatedStretch(int Count, DateTime First, DateTime Last, string NewestNote)
    {
        /// <summary>
        /// The truncated stretch of <paramref name="runs"/> (naive UTC, run note), or null. SQL only pre-filters on the label, so only
        /// notes <see cref="TryParse"/> calls truncated count. A time tie for the newest note goes to the greater one,
        /// so both products name the same.
        /// </summary>
        public static TruncatedStretch? FromRuns(IEnumerable<(DateTime CollectionTime, string? Note)> runs)
        {
            ArgumentNullException.ThrowIfNull(runs);
            var count = 0;
            var first = DateTime.MaxValue;
            var last = DateTime.MinValue;
            string? newest = null;
            foreach (var (time, note) in runs)
            {
                if (!TryParse(note, out _, out _))
                {
                    continue;
                }

                count++;
                if (time < first)
                {
                    first = time;
                }

                if (time > last || (time == last && string.CompareOrdinal(note, newest) > 0))
                {
                    last = time;
                    newest = note;
                }
            }

            return count == 0 ? null : new TruncatedStretch(count, first, last, newest!);
        }
    }

    /* With seconds: the web page leaves a stamp without them in UTC (localizeIsoText). */
    private static string FormatStamp(DateTime utc) =>
        utc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC";

    /// <summary>An age in seconds as <c>5 h 23 min</c>, <c>20 min</c> or <c>45 s</c>.</summary>
    public static string FormatAge(long seconds)
    {
        if (seconds < 0)
        {
            seconds = 0;
        }

        if (seconds < 60)
        {
            return seconds.ToString(CultureInfo.InvariantCulture) + " s";
        }

        var minutes = seconds / 60;
        if (minutes < 60)
        {
            return minutes.ToString(CultureInfo.InvariantCulture) + " min";
        }

        var hours = minutes / 60;
        if (hours < 48)
        {
            return string.Format(CultureInfo.InvariantCulture, "{0} h {1} min", hours, minutes % 60);
        }

        return string.Format(CultureInfo.InvariantCulture, "{0:N0} d {1} h", hours / 24, hours % 24);
    }
}
