/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #8133: the fleet Overview's card area while its first read is in flight. An empty card area looks like an empty fleet,
/// so the area says it is loading until the read returns or fails.
/// </summary>
public static class FleetOverviewLoadingText
{
    public const string Loading = "Loading the fleet…";

    /// <summary>#13911: the Needs attention line while <paramref name="parts"/> are still being read, empty when none are.</summary>
    public static string StillReading(System.Collections.Generic.IReadOnlyList<string> parts) =>
        parts.Count == 0 ? "" : "Still loading " + string.Join(", ", parts) + "…";

    /// <summary>#13925: the Needs attention line for <paramref name="parts"/> that could not be read, empty when all were.</summary>
    public static string NotRead(System.Collections.Generic.IReadOnlyList<string> parts) =>
        parts.Count == 0 ? "" : "Could not read " + string.Join(", ", parts);

    /// <summary>Shown while a read is in flight and no card is drawn yet; once cards exist a refresh repaints them in place.</summary>
    public static bool Shows(bool readInFlight, int cardCount) => readInFlight && cardCount == 0;
}
