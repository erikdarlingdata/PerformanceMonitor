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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Collapses a multi-run finding read into one entry per diagnostic chain for the MCP get_analysis_findings twins
/// (#2000). The engine re-persists the same stories every analysis cycle, so a multi-hour read returns each chain dozens
/// of times, each re-carrying the full advice prose. Grouping is by (story_path_hash, incident_id): the story hash is
/// what muting keys on and the incident id separates episodes of the same chain. Each group keeps its latest occurrence
/// as the representative (advice is frozen into StoryText at analysis time) plus occurrence stats, because severity moves
/// within a group. This shapes the read only. The store keeps every occurrence and the viewer timelines are untouched.
/// </summary>
public static class FindingOccurrences
{
    /// <summary>
    /// The store-read row cap the MCP findings tools pass instead of the stores' default 100, which covered only the most
    /// recent engine runs and silently dropped older ones, so occurrence stats under it would lie. Sized for the deepest
    /// legal read (McpHelpers.MaxHoursBack, 7 days) at the busiest cadence. A read that fills the cap has lost its oldest
    /// rows to the newest-first LIMIT, so both tools disclose that in the response (truncation_note).
    /// </summary>
    public const int WindowCoveringLimit = 10_000;

    /// <summary>
    /// One group per (story_path_hash, incident_id), still-firing chains first (latest last-seen, then representative
    /// severity). The representative is the latest occurrence, tie-broken by severity then finding id.
    /// </summary>
    public static List<FindingOccurrenceGroup> Collapse(IReadOnlyList<AnalysisFinding> findings)
    {
        if (findings is null || findings.Count == 0)
            return new List<FindingOccurrenceGroup>();

        return findings
            .GroupBy(f => (f.StoryPathHash, f.IncidentId))
            .Select(g =>
            {
                var latest = g
                    .OrderByDescending(f => f.AnalysisTime)
                    .ThenByDescending(f => f.Severity)
                    .ThenByDescending(f => f.FindingId)
                    .First();

                /* Group time range spans every occurrence's window, skipping the null ends a
                   partially-populated row may carry (both fields are nullable on the model). */
                var starts = g.Where(f => f.TimeRangeStart.HasValue).Select(f => f.TimeRangeStart!.Value).ToList();
                var ends = g.Where(f => f.TimeRangeEnd.HasValue).Select(f => f.TimeRangeEnd!.Value).ToList();

                return new FindingOccurrenceGroup
                {
                    Latest = latest,
                    Occurrences = g.Count(),
                    FirstSeen = g.Min(f => f.AnalysisTime),
                    LastSeen = g.Max(f => f.AnalysisTime),
                    PeakSeverity = g.Max(f => f.Severity),
                    TimeRangeStart = starts.Count > 0 ? starts.Min() : null,
                    TimeRangeEnd = ends.Count > 0 ? ends.Max() : null
                };
            })
            .OrderByDescending(x => x.LastSeen)
            .ThenByDescending(x => x.Latest.Severity)
            .ToList();
    }
}

/// <summary>
/// One deduplicated diagnostic chain from <see cref="FindingOccurrences.Collapse"/>: the latest
/// occurrence as the representative, plus the stats that summarize the collapsed timeline.
/// </summary>
public sealed class FindingOccurrenceGroup
{
    /// <summary>The group's most recent occurrence — the representative the consumer renders.</summary>
    public required AnalysisFinding Latest { get; init; }

    /// <summary>How many persisted rows (engine cycles) this group collapsed.</summary>
    public required int Occurrences { get; init; }

    /// <summary>Earliest analysis_time in the group — when the chain first fired in the window.</summary>
    public required DateTime FirstSeen { get; init; }

    /// <summary>Latest analysis_time in the group — when the chain last fired.</summary>
    public required DateTime LastSeen { get; init; }

    /// <summary>The highest severity any occurrence reached; the latest severity rides on <see cref="Latest"/>.</summary>
    public required double PeakSeverity { get; init; }

    /// <summary>Earliest analyzed-window start across the group (null when no occurrence carried one).</summary>
    public DateTime? TimeRangeStart { get; init; }

    /// <summary>Latest analyzed-window end across the group (null when no occurrence carried one).</summary>
    public DateTime? TimeRangeEnd { get; init; }
}
