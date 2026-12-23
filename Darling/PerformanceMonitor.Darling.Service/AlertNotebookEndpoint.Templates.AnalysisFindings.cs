/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json.Nodes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

internal static partial class AlertNotebookEndpoint
{
    /// <summary>Analysis-finding alert (<c>Analysis: &lt;category&gt; [&lt;hash8&gt;]</c>) template version
    /// (#4223). Bumped only if this template's SHAPE changes.</summary>
    internal const int AnalysisFindingTemplateVersion = 1;

    /// <summary>Analysis-finding alert: header, status, a summary of the pre-fetched
    /// <see cref="AnalysisFinding"/> (<see cref="PrefetchAnalysisFindingAsync"/> matched the metric's hash suffix against recent
    /// findings), and a <c>get_analysis_findings</c> evidence read for the same server and window. A finding that aged out, was
    /// superseded, or whose hash did not parse (<see cref="AuthoredContext.FindingMissing"/>) degrades to a note (#2710), never an
    /// exception or a silent empty notebook.</summary>
    private static JsonArray BuildAnalysisFindingCells(
        string? metric, string? serverName, string? asOf, DateTime windowStart, DateTime windowEnd,
        AlertIncident? incident, DarlingAlertReader.AlertHistoryReadRow? row, string status, AuthoredContext context)
    {
        var cells = new JsonArray
        {
            HeaderCell(metric, serverName, incident, row),
            StatusCell(status),
        };

        if (context.FindingMissing || context.Finding is null)
        {
            cells.Add(AnalysisFindingMissingNoteCell());
            return cells;
        }

        cells.Add(AnalysisFindingSummaryCell(context.Finding));
        cells.Add(AuthoredReadCell(
            "get_analysis_findings", "Finding evidence", serverName, asOf,
            ("hours", "24"), ("include_drilldown", "true"), ("full_text", "true")));
        return cells;
    }

    /// <summary>The finding's own fields, built from the pre-fetched <see cref="AnalysisFinding"/> with no store read.
    /// <c>analysis_findings</c> carries the analysis-time timestamp and the finding's time range, not a first/last-seen pair or
    /// occurrence count (<see cref="DarlingMcpTools.GetAnalysisFindings"/> computes those over the read window, which the evidence
    /// read cell covers), so this cell states only what the fetched row carries.</summary>
    private static JsonObject AnalysisFindingSummaryCell(AnalysisFinding finding) => new()
    {
        ["type"] = "markdown",
        ["text"] = AnalysisFindingSummaryText(finding),
    };

    private static string AnalysisFindingSummaryText(AnalysisFinding finding)
    {
        var lines = new System.Collections.Generic.List<string>
        {
            $"**Category:** {FindingCategoryNames.DisplayName(finding.Category)}",
            $"**Severity:** {finding.Severity.ToString("F1", CultureInfo.InvariantCulture)}"
                + $" (confidence {finding.Confidence.ToString("F2", CultureInfo.InvariantCulture)})",
            $"**Story:** {finding.StoryPath}",
        };

        if (!string.IsNullOrEmpty(finding.DatabaseName))
        {
            /* A database name comes from the monitored server: shown as literal text, so a name written as a markdown
               link is not a clickable link in the notebook. */
            lines.Add(finding.DatabaseName.Contains('`', StringComparison.Ordinal) || finding.DatabaseName.Contains('\n', StringComparison.Ordinal)
                || finding.DatabaseName.Contains('\r', StringComparison.Ordinal)
                ? "**Database:**\n" + LiteralBlock(finding.DatabaseName)
                : $"**Database:** `{finding.DatabaseName}`");
        }

        if (finding.TimeRangeStart is DateTime start && finding.TimeRangeEnd is DateTime end)
        {
            lines.Add(
                $"**Window:** {start.ToString("o", CultureInfo.InvariantCulture)} \u2013 "
                    + $"{end.ToString("o", CultureInfo.InvariantCulture)}");
        }

        lines.Add($"**Last analyzed:** {finding.AnalysisTime.ToString("o", CultureInfo.InvariantCulture)}");
        lines.Add($"**Facts in chain:** {finding.FactCount.ToString(CultureInfo.InvariantCulture)}");

        if (!string.IsNullOrEmpty(finding.StoryText))
        {
            lines.Add(string.Empty);

            /* A JSON story shows as its parts, each still literal because it can quote text from the monitored server. */
            string[] parts = FactAdvice.TryReadStoryText(finding.StoryText) is { } advice
                ? [advice.Headline, advice.Investigation, advice.Remediation]
                : [finding.StoryText];
            foreach (var part in parts)
            {
                if (!string.IsNullOrEmpty(part))
                {
                    lines.Add(LiteralBlock(part, "text"));
                }
            }
        }

        return string.Join("\n\n", lines);
    }

    /// <summary>
    /// Text from the monitored server as a markdown code block, which the notebook renders verbatim so a link, bold or heading in the
    /// text stays as typed. The fence is one backtick longer than the longest backtick run in the text (three at least), so the text
    /// cannot close it. An <paramref name="info"/> of "text" wraps the block as prose in the body font instead of scrolling sideways.
    /// </summary>
    private static string LiteralBlock(string text, string info = "")
    {
        var longest = 0;
        var run = 0;
        foreach (var ch in text)
        {
            run = ch == '`' ? run + 1 : 0;
            longest = Math.Max(longest, run);
        }

        var fence = new string('`', Math.Max(3, longest + 1));
        return fence + info + "\n" + text + "\n" + fence;
    }

    /// <summary>The note a finding that could not be matched gets — never an error (#2710's degrade rule):
    /// the alert already fired and is real history; the finding it named may simply have aged out of
    /// retention, been muted, or been superseded by a later occurrence of the same chain since this alert
    /// fired.</summary>
    private static JsonObject AnalysisFindingMissingNoteCell() => new()
    {
        ["type"] = "markdown",
        ["text"] = "This analysis finding is no longer in the store; it may have aged out or been superseded "
            + "since this alert fired.",
    };
}
