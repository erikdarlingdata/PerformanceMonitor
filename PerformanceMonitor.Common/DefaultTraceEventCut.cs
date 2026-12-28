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

namespace PerformanceMonitor.Common;

/// <summary>One kind of Default Trace event whose older events the grid leaves out (#13918).</summary>
/// <param name="EventName">The trace event's name.</param>
/// <param name="CompleteSinceUtc">From this time on the grid holds every event of the name.</param>
/// <param name="FirstUtc">The oldest event of the name in the range, which the grid leaves out.</param>
public sealed record DefaultTraceEventCut(string EventName, DateTime CompleteSinceUtc, DateTime FirstUtc);

/// <summary>The Default Trace grid's count line and its tooltip, the same in the Viewer and Lite (#13918).</summary>
public static class DefaultTraceCountText
{
    /// <summary>How many of its newest events every kind of event keeps in the grid.</summary>
    public const int NewestPerEvent = 2000;

    /// <summary>The count line: the events shown and which kinds have older ones left out. Empty for an empty grid.</summary>
    public static string For(int shown, IReadOnlyList<DefaultTraceEventCut> cuts)
    {
        if (shown == 0)
            return "";

        var count = CountText.Plural(shown, "event");
        return cuts.Count switch
        {
            0 => count,
            <= 2 => $"{count}, older {string.Join(" and ", Ordered(cuts).Select(c => c.EventName))} left out",
            _ => $"{count}, older events of {CountText.Grouped(cuts.Count)} kinds left out",
        };
    }

    /// <summary>From when each cut kind is complete, one line per kind. Null when nothing is left out.</summary>
    /// <param name="cuts">The kinds with older events left out.</param>
    /// <param name="time">Formats a UTC time the way the grid shows its own times.</param>
    public static string? ToolTip(IReadOnlyList<DefaultTraceEventCut> cuts, Func<DateTime, string> time)
    {
        if (cuts.Count == 0)
            return null;

        var lines = Ordered(cuts).Select(c => $"{c.EventName}: complete since {time(c.CompleteSinceUtc)}");
        return $"Every kind of event shows at least its newest {CountText.Grouped(NewestPerEvent)} events.\n"
            + string.Join("\n", lines)
            + "\nPick a shorter range or a database filter to see older ones.";
    }

    private static IEnumerable<DefaultTraceEventCut> Ordered(IReadOnlyList<DefaultTraceEventCut> cuts) =>
        cuts.OrderBy(static c => c.EventName, StringComparer.Ordinal);
}
