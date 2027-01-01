/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>The <c>root_fact</c> filter, the <c>summary</c> row and the cut notes of both products' <c>get_analysis_findings</c> (#14512).</summary>
public static class AnalysisFindingsForms
{
    /// <summary>The chains a full reply returns when the caller names no limit. A summary has no default limit.</summary>
    public const int DefaultLimit = 18;

    /// <summary>The bytes the names in <c>findings_left_out</c> may take, so a window of hundreds of chains still has room for findings.</summary>
    public const int LeftOutNameBytes = 6_000;

    public static List<AnalysisFinding> WithRootFact(IReadOnlyList<AnalysisFinding> findings, string rootFact) =>
        findings.Where(f => string.Equals(f.RootFactKey, rootFact, StringComparison.OrdinalIgnoreCase)).ToList();

    /// <summary>The distinct root fact keys, in the order the findings themselves are returned.</summary>
    public static List<string> RootFactKeys(IReadOnlyList<AnalysisFinding> findings) =>
        FindingOccurrences.Collapse(findings).Select(g => g.Latest.RootFactKey).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

    /// <summary>The message and hints of the <c>empty</c> answer for a key with no finding in a window where others fired.
    /// <paramref name="listed"/> keys of <paramref name="keys"/> are named.</summary>
    public static (string Message, object Hints) NoMatch(string rootFact, IReadOnlyList<string> keys, int listed, bool readCapCut)
    {
        var message = new StringBuilder();
        message.Append(CultureInfo.InvariantCulture, $"No finding in the requested time range has the root_fact {rootFact}. {keys.Count} other {(keys.Count == 1 ? "key" : "keys")} fired in it, listed in hints.root_fact_keys");
        message.Append(listed < keys.Count
            ? string.Create(CultureInfo.InvariantCulture, $" ({keys.Count - listed} more did not fit in the reply: use a smaller hours_back).")
            : ".");
        if (readCapCut)
        {
            message.Append(CultureInfo.InvariantCulture, $" The window held more than the {FindingOccurrences.WindowCoveringLimit}-row read cap, so its oldest occurrences were not checked: use a smaller hours_back.");
        }

        return (message.ToString(), new { root_fact_keys = keys.Take(listed).ToArray() });
    }

    public static JsonNode SummaryRow(FindingOccurrenceGroup group, Func<DateTime, string?> formatInstant)
    {
        var finding = group.Latest;
        return new JsonObject
        {
            ["root_fact"] = finding.RootFactKey,
            ["category_name"] = FindingCategoryNames.DisplayName(finding.Category),
            ["severity"] = Math.Round(finding.Severity, 2),
            ["headline"] = Headline(finding),
            ["occurrences"] = group.Occurrences,
            ["first_seen"] = formatInstant(group.FirstSeen),
            ["last_seen"] = formatInstant(group.LastSeen),
        };
    }

    /// <summary>A left-out finding by the key that reads it back through <c>root_fact</c>, and the headline its own row carries.</summary>
    public static FindingLabel LabelFor(AnalysisFinding finding) =>
        new(finding.Category, Headline(finding), RootFact: finding.RootFactKey);

    private static string Headline(AnalysisFinding finding) => FactAdvice.GetComposedForFinding(finding)?.Headline ?? finding.RootFactKey;

    /// <summary>What <c>findings_truncated_note</c> says: the chains past the limit, then what the response budget cut from the page. Null when
    /// neither cut anything.</summary>
    public static string? CutNote(int totalFindings, int pageCount, PackedFindings packed, bool summary, string? rootFact)
    {
        ArgumentNullException.ThrowIfNull(packed);
        var notes = new List<string>();
        if (totalFindings > pageCount)
        {
            var scope = rootFact is null ? "" : $" with root_fact {rootFact}";
            notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"TRUNCATED: {totalFindings} diagnostic chains{scope} were active in this window; only the top {pageCount} (still-firing first, then by severity) are returned. Raise limit, or narrow hours_back, to see the rest."));
        }

        if (packed.LeftOut.Count > 0)
        {
            var remedy = summary
                ? "Narrow hours_back, or pass root_fact."
                : "Read one with root_fact, or list every finding with summary=true.";
            var unnamed = packed.UnnamedCount > 0
                ? string.Create(CultureInfo.InvariantCulture, $", except {packed.UnnamedCount} there was no room to name")
                : "";
            notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"SIZE: {packed.LeftOut.Count} of those {pageCount} findings did not fit under the {McpResponseBudget.DefaultBytes:#,0}-byte response budget: findings_left_out names them by root_fact and headline{unnamed}. {remedy}"));
        }

        if (packed.TrimmedCount > 0)
        {
            notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"SIZE: {packed.TrimmedCount} returned {(packed.TrimmedCount == 1 ? "finding was" : "findings were")} trimmed to fit the response budget (each one's trimmed field names what was cut). Read one whole with root_fact."));
        }

        return notes.Count == 0 ? null : string.Join(" ", notes);
    }
}
