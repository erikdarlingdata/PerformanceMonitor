/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #8549: the status bar text between a time range pick and the picked range's data landing. A pick made during a
/// refresh is only queued (<c>_refreshRequested</c>), so the in-flight load paints the old window. The status says the
/// picked range is loading, and a load with another refresh queued behind it does not stamp itself "refreshed".
/// </summary>
public static class ViewerRangeRefreshStatus
{
    /// <summary>The status line from the pick until the picked range's load stamps "refreshed" (or reports its failure).</summary>
    public static string Loading(string serverName, TimeRangeSpec spec) => $"{serverName}: loading {spec.Name}…";

    /// <summary>
    /// Whether a load that has just finished says "refreshed". It does not when another refresh is queued behind it: the queued one
    /// reads the window the picker names now, and the status stays on "loading" until that one lands.
    /// </summary>
    public static bool StampsRefreshed(bool refreshQueued) => !refreshQueued;
}
