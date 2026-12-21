/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// Where the Blocking charts' blocked-process-report data starts once the server's <c>blocked process threshold (s)</c>
/// is taken into account (#5098). The collector can log runs for days before the threshold is switched on, and the XE
/// session captures nothing until then, so zeros drawn for that stretch are not coverage. The threshold's history comes
/// from the daily <c>server_config</c> snapshots, so resolution is about a day. Shared by Lite and the desktop viewer.
/// </summary>
public static class BlockingThresholdCoverage
{
    /// <summary>
    /// Combines the collector's coverage with the threshold's history.
    /// </summary>
    /// <param name="collectorCoverage">The collector's coverage start, or null when it has none.</param>
    /// <param name="earliestReport">The earliest report in the window, read with the chart's own predicate, or null.</param>
    /// <param name="onAtWindowStart">True when the newest snapshot at or before the window's start read above zero.</param>
    /// <param name="firstOnInWindow">The first snapshot in the window that read above zero, or null.</param>
    /// <param name="sawZeroSnapshot">True when a snapshot read zero before the threshold was seen on.</param>
    /// <returns>
    /// With the threshold on at the start, with no snapshots, or with no zero snapshot, the earlier of the coverage and the
    /// report. Otherwise the earlier of the report and the later of the coverage and the threshold's start (the first
    /// snapshot that read on, or the earliest report when every snapshot read zero).
    /// </returns>
    public static DateTime? Combine(
        DateTime? collectorCoverage, DateTime? earliestReport, bool onAtWindowStart, DateTime? firstOnInWindow, bool sawZeroSnapshot)
    {
        DateTime? thresholdStart = null;
        if (!onAtWindowStart)
        {
            /* The start moves only when a zero was seen. A nonzero in-window snapshot with no zero before it says nothing about when the
               threshold went on: the earlier snapshots may simply have been purged, or never taken. */
            thresholdStart = sawZeroSnapshot ? (firstOnInWindow ?? earliestReport) : null;
        }

        var covered = Later(collectorCoverage, thresholdStart);
        return Earlier(earliestReport, covered);
    }

    private static DateTime? Later(DateTime? a, DateTime? b) =>
        a is null ? b : b is null ? a : a > b ? a : b;

    private static DateTime? Earlier(DateTime? a, DateTime? b) =>
        a is null ? b : b is null ? a : a < b ? a : b;
}
