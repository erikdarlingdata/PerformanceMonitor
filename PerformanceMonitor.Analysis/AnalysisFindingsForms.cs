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

/// <summary>The <c>root_fact</c> and <c>story_path_hash</c> filters, the <c>summary</c> row and the cut notes of both products' <c>get_analysis_findings</c> (#14512).</summary>
public static class AnalysisFindingsForms
{
    /// <summary>The chains a full reply returns when the caller names no limit. A summary has no default limit.</summary>
    public const int DefaultLimit = 18;

    /// <summary>The bytes the names in <c>findings_left_out</c> may take, so a window of hundreds of chains still has room for findings.</summary>
    public const int LeftOutNameBytes = 6_000;

    /// <summary>The characters of a caller's filter value a message repeats.</summary>
    private const int FilterPreviewLength = 100;

    /// <summary>The cut chains <c>findings_truncated_note</c> names itself. <c>findings_left_out</c> and the <c>trimmed</c> rows hold the rest.</summary>
    private const int HashesInNote = 10;

    /// <summary>The findings with this root fact key (any case) and this story path hash (exact). A null filter matches all.</summary>
    public static IReadOnlyList<AnalysisFinding> Matching(IReadOnlyList<AnalysisFinding> findings, string? rootFact, string? storyPathHash) =>
        rootFact is null && storyPathHash is null
            ? findings
            : findings.Where(f => (rootFact is null || string.Equals(f.RootFactKey, rootFact, StringComparison.OrdinalIgnoreCase))
                && (storyPathHash is null || string.Equals(f.StoryPathHash, storyPathHash, StringComparison.Ordinal))).ToList();

    /// <summary>The distinct root fact keys, in the order the findings themselves are returned.</summary>
    public static List<string> RootFactKeys(IReadOnlyList<AnalysisFinding> findings) =>
        FindingOccurrences.Collapse(findings).Select(g => g.Latest.RootFactKey).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

    /// <summary>The message and hints of the answer for a filter with no finding in a window where others fired.
    /// <paramref name="listed"/> keys of <paramref name="keys"/> are named.</summary>
    public static (string Message, object Hints) NoMatch(string? rootFact, string? storyPathHash, IReadOnlyList<string> keys, int listed, bool readCapCut)
    {
        var message = new StringBuilder();
        message.Append(CultureInfo.InvariantCulture, $"No finding in the requested time range has the {FilterText(rootFact, storyPathHash)}. {keys.Count} {(storyPathHash is null ? "other " : "")}{(keys.Count == 1 ? "key" : "keys")} fired in it, listed in hints.root_fact_keys");
        message.Append(listed < keys.Count
            ? string.Create(CultureInfo.InvariantCulture, $" ({keys.Count - listed} more did not fit in the reply: use a smaller hours_back).")
            : ".");
        if (storyPathHash is not null)
        {
            message.Append(" summary=true without story_path_hash lists the hash of each finding.");
        }

        if (readCapCut)
        {
            message.Append(CultureInfo.InvariantCulture, $" The window held more than the {FindingOccurrences.WindowCoveringLimit}-row read cap, so its oldest occurrences were not checked: use a smaller hours_back.");
        }

        return (message.ToString(), new { root_fact_keys = keys.Take(listed).ToArray() });
    }

    private static string FilterText(string? rootFact, string? storyPathHash) =>
        string.Join(" and ", new[] { ("root_fact", rootFact), ("story_path_hash", storyPathHash) }
            .Where(filter => filter.Item2 is not null)
            .Select(filter => filter.Item1 + " " + McpHelpers.Truncate(filter.Item2, FilterPreviewLength)));

    public static JsonNode SummaryRow(FindingOccurrenceGroup group, Func<DateTime, string?> formatInstant)
    {
        var finding = group.Latest;
        return new JsonObject
        {
            ["root_fact"] = finding.RootFactKey,
            ["story_path_hash"] = finding.StoryPathHash,
            ["category_name"] = FindingCategoryNames.DisplayName(finding.Category),
            ["severity"] = Math.Round(finding.Severity, 2),
            ["headline"] = Headline(finding),
            ["occurrences"] = group.Occurrences,
            ["first_seen"] = formatInstant(group.FirstSeen),
            ["last_seen"] = formatInstant(group.LastSeen),
        };
    }

    private static string Headline(AnalysisFinding finding) => FactAdvice.GetComposedForFinding(finding)?.Headline ?? finding.RootFactKey;

    /// <summary>
    /// The reply of <paramref name="groups"/> under <paramref name="budgetBytes"/>. The only finding that matches comes back whole at any size.
    /// So does each incident of one <paramref name="storyPathHash"/> from the newest run: as_of cannot separate incidents of one run, but it
    /// reaches an older one, which then is in the newest run of its own window.
    /// </summary>
    public static string Pack(
        IReadOnlyList<JsonNode> rows, IReadOnlyList<FindingOccurrenceGroup> groups, int totalFindings, bool summary, string? rootFact, string? storyPathHash,
        Func<DateTime, string?> formatInstant, int budgetBytes, Func<PackedFindings, string?, string> build)
    {
        ArgumentNullException.ThrowIfNull(build);
        var byHash = storyPathHash is not null && !summary;
        var labels = groups.Select(g => new FindingLabel(
            g.Latest.Category, Headline(g.Latest), StoryPathHash: g.Latest.StoryPathHash, RootFact: g.Latest.RootFactKey,
            LastSeen: byHash ? formatInstant(g.LastSeen) : null)).ToList();
        string Reply(PackedFindings packed) => build(packed, CutNote(totalFindings, groups.Count, packed, summary, rootFact, storyPathHash));

        return byHash || totalFindings == 1
            ? AnalysisFindingsBudget.PackWhole(rows, labels, groups.Count(g => g.LastSeen == groups[0].LastSeen), Reply, budgetBytes, LeftOutNameBytes).Json
            : AnalysisFindingsBudget.Pack(rows, labels, Reply, budgetBytes, LeftOutNameBytes).Json;
    }

    /// <summary>What <c>findings_truncated_note</c> says: the chains past the limit, then what the response budget cut from the page. Null when
    /// neither cut anything.</summary>
    private static string? CutNote(int totalFindings, int pageCount, PackedFindings packed, bool summary, string? rootFact, string? storyPathHash)
    {
        var notes = new List<string>();
        if (totalFindings > pageCount)
        {
            var scope = rootFact is null && storyPathHash is null ? "" : $" with {FilterText(rootFact, storyPathHash)}";
            notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"TRUNCATED: {totalFindings} diagnostic chains{scope} were active in this window; only the top {pageCount} (still-firing first, then by severity) are returned. Raise limit, or narrow hours_back, to see the rest."));
        }

        if (packed.LeftOut.Count > 0)
        {
            var unnamed = packed.UnnamedCount > 0
                ? string.Create(CultureInfo.InvariantCulture, $", except {packed.UnnamedCount} there was no room to name")
                : "";
            var names = storyPathHash is not null && !summary ? "last_seen" : "root_fact, story_path_hash and headline";
            notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"SIZE: {packed.LeftOut.Count} of those {pageCount} findings did not fit under the {McpResponseBudget.DefaultBytes:#,0}-byte response budget: findings_left_out names them by {names}{unnamed}."));
        }

        if (packed.TrimmedCount > 0)
        {
            notes.Add(string.Create(CultureInfo.InvariantCulture,
                $"SIZE: {packed.TrimmedCount} returned {(packed.TrimmedCount == 1 ? "finding was" : "findings were")} trimmed to fit the response budget (each one's trimmed field names what was cut)."));
        }

        if (packed.LeftOut.Count > 0 || packed.TrimmedCount > 0)
        {
            notes.Add(Remedy(packed, summary, rootFact, storyPathHash));
        }

        return notes.Count == 0 ? null : string.Join(" ", notes);
    }

    private static string Remedy(PackedFindings packed, bool summary, string? rootFact, string? storyPathHash)
    {
        if (summary)
        {
            return "Narrow hours_back" + (rootFact is null && storyPathHash is null ? ", or pass root_fact." : ".");
        }

        if (storyPathHash is not null)
        {
            return "They are other incidents of this story_path_hash. Read one with the same story_path_hash, as_of set to its last_seen and hours_back=1.";
        }

        if (rootFact is null)
        {
            return "Read one whole with story_path_hash, or list every finding with summary=true.";
        }

        var hashes = packed.CutHashes();
        var more = hashes.Count > HashesInNote ? string.Create(CultureInfo.InvariantCulture, $" and {hashes.Count - HashesInNote} more") : "";
        return $"Read one whole with story_path_hash. The chains not whole here: {string.Join(", ", hashes.Take(HashesInNote))}{more}.";
    }
}
