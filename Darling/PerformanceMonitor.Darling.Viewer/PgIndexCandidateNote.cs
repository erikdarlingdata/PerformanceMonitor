/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12277: the sentence above the Index candidates grid. It gives each source its state in words and its reason, so an empty list
/// says "no candidate" only when every source that can run read clean, and a list cut at the panel's limit says how many exist.
/// </summary>
public static class PgIndexCandidateNote
{
    /// <summary>What each source state means after the source's name. <c>used</c> says nothing.</summary>
    private static string? StateText(string state) => state switch
    {
        "empty" => "found nothing",
        "unavailable" => "gave no answer for this range",
        "not_collected" => "is not collected on this server",
        "precondition" => "is waiting on a setup step on the monitored server",
        _ => null,
    };

    private static string Label(string name) => name switch
    {
        PgIndexCandidates.SourceQualstats => "Sampled predicates (pg_qualstats)",
        PgIndexCandidates.SourceForeignKey => "Foreign keys without an index",
        _ => name,
    };

    /// <param name="sources">The state of each source the read named.</param>
    /// <param name="total">Every candidate the read ranked.</param>
    /// <param name="listed">How many the panel lists (the first <paramref name="listed"/> of them).</param>
    /// <param name="notes">The sentences for a part of the read that failed (the existing indexes, the write counters, a cut predicate read).</param>
    public static string Compose(IReadOnlyList<PgIndexCandidateComposition.SourceResult> sources, int total, int listed, IReadOnlyList<string> notes)
    {
        var tail = notes.Count == 0 ? string.Empty : " " + string.Join(" ", notes);

        if (total > 0)
        {
            var count = total > listed ? $"The top {listed} of {total} ranked candidates" : $"{total} ranked {(total == 1 ? "candidate" : "candidates")}";
            /* A source that did not read clean costs candidates the list could have had, so it is named beside them. */
            return $"{count} for this window (best first), none checked against the planner yet. Tick up to {PgIndexCandidateSelection.MaxChecked} of one database "
                 + "and press Check selected. Nothing is executed and no index is built." + SourceSentences(sources, onlyUnread: true)
                 + (sources.Any(s => s.State == "unavailable") ? " This is not an all-clear." : string.Empty) + tail;
        }

        var status = PgIndexCandidateComposition.TopStatus(sources, 0);
        var head = status == "empty" && !sources.Any(s => s.PartlyWatched)
            ? "No index candidate in this window: every source that can run found nothing."
            : "No index candidate in this window, and this is not an all-clear.";
        return head + SourceSentences(sources, onlyUnread: false) + tail;
    }

    private static string SourceSentences(IReadOnlyList<PgIndexCandidateComposition.SourceResult> sources, bool onlyUnread)
    {
        var parts = sources
            .Where(s => StateText(s.State) is not null && (!onlyUnread || s.State is "unavailable" or "not_collected" or "precondition"))
            .Select(s => $"{Label(s.Name)} {StateText(s.State)}" + (string.IsNullOrWhiteSpace(s.Reason) ? "." : $". {s.Reason}"));
        var text = string.Join(" ", parts);
        return text.Length == 0 ? string.Empty : " " + text;
    }
}
