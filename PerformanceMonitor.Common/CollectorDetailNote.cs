/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// get_collection_health's <c>collector_detail_note</c>, shared by both products so the words cannot drift. It says how the
/// default cut shaped the rows: how many of the collectors that run on the server are healthy and compacted, how many need a
/// look and carry the leaner partial shape, and, when the reply also lists collectors the server does not run, how many of
/// those sit below as not collected, so the note's count and the reply's <c>collectors_total</c> describe the same list.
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

    /// <summary>
    /// The default cut's note. <paramref name="compactCount"/> healthy rows of the <paramref name="shownCount"/> collectors
    /// that run on the server are compacted, <paramref name="partialCount"/> need a look, and
    /// <paramref name="notCollectedCount"/> more rows below are collectors the server does not run, counted in
    /// <c>collectors_total</c> but not here. <paramref name="noRunCount"/> rows below are collectors with no run in the window.
    /// </summary>
    public static string Build(int compactCount, int shownCount, int partialCount, int notCollectedCount, int explainedZeroCount = 0, int noRunCount = 0)
    {
        var note =
            $"{compactCount} of {CountText.Plural(shownCount, "collector")} below {(compactCount == 1 ? "is" : "are")} HEALTHY with nothing to report (no errors, denials, session/extension-missing runs or abandoned cycles this window, and no newest run that did not look) and {(compactCount == 1 ? "is" : "are")} compacted to collector/status/compact/total_runs/rows_stored/avg_duration_ms/last_success. "
            + $"{partialCount} {(partialCount == 1 ? "needs" : "need")} a look (failing, stale, stopped, erroring, denied, regressed, an unexplained zero, or a newest run that did not look) and {(partialCount == 1 ? "carries" : "carry")} a leaner partial_detail shape instead of full detail: in a partial row a missing key means null, false or 0, and only collector, status, partial_detail, total_runs and errors are always present.";
        /* #9086: a HEALTHY collector that stored nothing and says why is counted apart, so the "need a look" count agrees with the rows. It carries
           the partial shape because its output_finding is the reason. Nothing is added when there is none, so the note reads as before. */
        if (explainedZeroCount > 0)
        {
            note += $" {explainedZeroCount} {(explainedZeroCount == 1 ? "is" : "are")} HEALTHY and stored nothing ({(explainedZeroCount == 1 ? "the row says why in output_finding" : "each row says why in output_finding")}), so {(explainedZeroCount == 1 ? "it" : "they")} {(explainedZeroCount == 1 ? "is" : "are")} not counted as needing a look and {(explainedZeroCount == 1 ? "carries" : "carry")} the same partial_detail shape.";
        }

        if (notCollectedCount > 0)
        {
            note += $" {CountText.Plural(notCollectedCount, "more row")} below {(notCollectedCount == 1 ? "is" : "are")} not collected on this server ({(notCollectedCount == 1 ? "the row says why" : "each row says why")}) and {(notCollectedCount == 1 ? "is" : "are")} counted in collectors_total but not above.";
        }

        if (noRunCount > 0)
        {
            note += $" {CountText.Plural(noRunCount, "more row")} below had no run in the window ({(noRunCount == 1 ? "the row says so" : "each row says so")}) and {(noRunCount == 1 ? "is" : "are")} counted in collectors_total but not above.";
        }

        return note + " Pass full_detail=true for every field on every collector.";
    }
}
