/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// get_collection_health's <c>collector_detail_note</c>, shared by both products so the words cannot drift. It says how many
/// collectors are named only, how many have a row, and how to get the rest.
/// </summary>
public static class CollectorDetailNote
{
    /// <summary>#13491: the status of a listed collector with a run time and no run in the health window, when the log holds an older run. It is not a health band.</summary>
    public const string NoRecentRunStatus = "NO_RECENT_RUN";

    /// <summary>#13491: the status of such a row: <see cref="NoRecentRunStatus"/>, or NEVER_RUN when the log holds no run.</summary>
    public static string NoRunStatus(bool everRan) => everRan ? NoRecentRunStatus : CollectorHealthClassifier.NeverRun;

    /// <summary>#13491: the sentence such a row carries.</summary>
    public static string NoRunMessage(bool everRan) =>
        everRan ? $"No run in the last {CollectionHealthWindow.Days} days." : "No run recorded.";

    /// <summary>The note when <c>full_detail=true</c>: nothing was cut.</summary>
    public const string FullDetail = "full_detail=true: every field is served for every collector below.";

    /// <summary>
    /// #14511: the default answer's note. Of <paramref name="shownCount"/> collectors that run on the server,
    /// <paramref name="healthyCount"/> and <paramref name="healthyZeroCount"/> are names only and the rest have a row.
    /// </summary>
    public static string BuildDefault(int healthyCount, int healthyZeroCount, int shownCount, int notCollectedCount, int noRunCount)
    {
        var rowCount = shownCount - healthyCount - healthyZeroCount;
        var note = $"Of {CountText.Plural(shownCount, "collector")}, {healthyCount} healthy and {healthyZeroCount} healthy with zero rows, where zero is normal, are listed by name. {rowCount} {(rowCount == 1 ? "needs" : "need")} a look.";
        if (notCollectedCount > 0)
        {
            note += $" {notCollectedCount} more {(notCollectedCount == 1 ? "is" : "are")} not collected on this server.";
        }

        if (noRunCount > 0)
        {
            note += $" {noRunCount} more had no run in the window.";
        }

        if (rowCount > 0)
        {
            note += " In a row a missing key means null, false or 0.";
        }

        return note + " collector_name gives one collector in full, full_detail=true all of them.";
    }
}
