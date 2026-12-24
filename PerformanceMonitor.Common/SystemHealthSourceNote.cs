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
/// Which source the system_health collector's newest run read, from its collection_log note (#6453): <c>event_file_events=N</c>
/// means the event_file was read to the end, <c>event_file_fallback=1</c> means ring buffer
/// (<c>SystemHealthEventsCollector</c>, #6441). Only the file read proves a running session: the ring buffer path records SUCCESS
/// for a dead session or cut buffer too, so SUCCESS with no rows is not a clear negative.
/// <para>Spelled here because readers cannot reference Collectors. A Lite test holds it to the collector's note.</para>
/// </summary>
public static class SystemHealthSourceNote
{
    /// <summary>The rows stored by a pass that read the event_file target to the end. Written only then: a pass the per-pass cap stopped writes nothing here, so it is never taken for a clear negative.</summary>
    public const string EventFileEventsLabel = "event_file_events";

    /// <summary>
    /// True when <paramref name="note"/> (the newest SUCCESS run's note, null otherwise) carries
    /// <c>event_file_events=</c>: that run read the event_file target, which only runs against a started session.
    /// False for no note, a ring buffer read, a fallback, and any note without the label.
    /// </summary>
    public static bool ReadThroughEventFile(string? note)
    {
        if (string.IsNullOrWhiteSpace(note))
        {
            return false;
        }

        foreach (var token in note.Split(new[] { ' ', ';' }, StringSplitOptions.RemoveEmptyEntries))
        {
            var eq = token.IndexOf('=', StringComparison.Ordinal);
            if (eq > 0
                && token.AsSpan(0, eq).SequenceEqual(EventFileEventsLabel)
                && long.TryParse(token.AsSpan(eq + 1), NumberStyles.None, CultureInfo.InvariantCulture, out _))
            {
                return true;
            }
        }

        return false;
    }
}
