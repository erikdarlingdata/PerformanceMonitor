/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #4348: the statement filter for plans a Lite window fetches live from the monitored server and shows or saves. Those
/// plans are not collected, so the collection-time filter never sees them. Every display site that calls a live plan
/// fetch (<c>LocalDataService.FetchQueryPlanOnDemandAsync</c>, <c>FetchProcedurePlanOnDemandAsync</c>,
/// <c>FetchQueryStorePlanAsync</c>) passes the result through <see cref="Filter"/> at the call, not inside
/// <c>LocalDataService</c>. <c>StatementScrubLivePlanDisplayTests</c> scans every caller.
/// </summary>
internal static class LivePlanDisplay
{
    /// <summary>
    /// The plan with the statements the filter names withheld (values and literals too), the same instance when nothing
    /// is named, or the whole-document marker when the plan cannot be judged. Null and empty pass through.
    /// </summary>
    public static string? Filter(string? planXml) => SensitiveStatements.Xml(planXml);

    /// <summary>
    /// <see cref="Filter"/> on a thread-pool thread: the judge parses the whole plan and can spend seconds on a large
    /// one, so it never runs on the dispatcher (#5554).
    /// </summary>
    public static Task<string?> FilterAsync(string? planXml)
        => string.IsNullOrEmpty(planXml) ? Task.FromResult(planXml) : Task.Run(() => Filter(planXml));
}
