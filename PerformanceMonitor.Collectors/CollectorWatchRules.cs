/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>What both products' <see cref="WatchedRange"/> reads take from the collector definitions (#12948).</summary>
public static class CollectorWatchRules
{
    /// <summary>
    /// A run that looked: SUCCESS, and neither one that gave up at its time budget nor a blocked process report run on a server whose
    /// threshold is 0, which raises no report to read. Reads <c>status</c>, <c>rows_collected</c> and <c>error_message</c>.
    /// </summary>
    public const string GoodRunPredicateSql =
        "(status = 'SUCCESS' AND NOT COALESCE(" + EnumeratedCollectorDriver.AbandonedByNotePredicateSql + ", false)"
        + " AND NOT " + ThresholdOffPredicateSql + ")";

    /// <summary>A run after which nothing was recorded for a later run to catch up on: the capture session is missing, or the blocked
    /// process threshold is 0 (#12948). Reads <c>status</c> and <c>error_message</c>.</summary>
    public const string LostRunPredicateSql = "(status = 'SESSION_MISSING' OR " + ThresholdOffPredicateSql + ")";

    private const string ThresholdOffPredicateSql =
        "(COALESCE(error_message, '') LIKE '%" + BlockedProcessReportCollector.ThresholdOffMeasurement + "=1%')";

    /// <summary>True when the collector's next run stores what happened since its last one, so a hole between runs hides nothing.</summary>
    public static bool CatchesUp(string collectorName) =>
        CollectorCatalog.Find(collectorName) is { WatermarkColumn: not null };

    /// <summary>How far back that run reads at most, or null for no limit. query_store alone clamps its watermark.</summary>
    public static TimeSpan? MaxCatchup(string collectorName) =>
        string.Equals(collectorName, QueryStoreCollector.Instance.Name, StringComparison.OrdinalIgnoreCase) ? WatermarkPolicy.MaxCatchup : null;
}
