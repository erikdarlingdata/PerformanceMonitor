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

/// <summary>One finding the reply left out, by what a reader needs to recognize it: its category and headline, and (#8628) the story path and its hash, the same two keys the returned findings carry. Two findings can share a category and a headline (two expensive queries read the same), and the story path, which names the root fact's object, is what tells them apart. <c>RootFact</c> is a key <c>get_analysis_findings</c> filters on. <c>LastSeen</c> tells apart two incidents that share one hash.</summary>
public sealed record FindingLabel(
    string Category, string Headline, string? StoryPath = null, string? StoryPathHash = null, string? RootFact = null, string? LastSeen = null);

/// <summary>
/// What a packed reply carries: the findings it holds (severity order, trimmed ones flagged on the finding), the ones left
/// out, and how many were trimmed. <see cref="FindingsArray"/> hands out a fresh copy each call because a
/// <see cref="JsonNode"/> can sit under one parent only and the packer measures many candidate replies.
/// </summary>
public sealed class PackedFindings
{
    private readonly IReadOnlyList<JsonNode> _kept;
    private readonly int _leftOutNameBytes;

    internal PackedFindings(IReadOnlyList<JsonNode> kept, IReadOnlyList<FindingLabel> leftOut, int trimmedCount, int leftOutNameBytes)
    {
        _kept = kept;
        _leftOutNameBytes = leftOutNameBytes;
        LeftOut = leftOut;
        TrimmedCount = trimmedCount;
    }

    public int KeptCount => _kept.Count;

    public IReadOnlyList<FindingLabel> LeftOut { get; }

    public int TrimmedCount { get; }

    /// <summary>The <c>story_path_hash</c> of each finding that is not here whole: the trimmed ones, then the ones left out.</summary>
    public List<string> CutHashes() =>
        _kept.OfType<JsonObject>().Where(finding => finding["trimmed"] is not null).Select(finding => (string?)finding["story_path_hash"])
            .Concat(LeftOut.Select(label => label.StoryPathHash))
            .OfType<string>().Where(hash => hash.Length > 0).Distinct(StringComparer.Ordinal).ToList();

    /// <summary>The left-out findings <c>findings_left_out</c> has no room to name.</summary>
    public int UnnamedCount => LeftOut.Count - LeftOutNames().Count;

    public JsonArray FindingsArray()
    {
        var array = new JsonArray();
        foreach (var node in _kept)
        {
            array.Add(node.DeepClone());
        }

        return array;
    }

    /// <summary>Adds <c>findings_left_out</c> as the LAST property when anything was left out, so a reply with nothing left out keeps the bytes it always had.
    /// Names past the packer's <c>leftOutNameBytes</c> are counted in <c>findings_left_out_unnamed</c>.</summary>
    public JsonObject Annotate(JsonObject reply)
    {
        ArgumentNullException.ThrowIfNull(reply);
        if (LeftOut.Count > 0)
        {
            var entries = LeftOutNames();
            var unnamed = LeftOut.Count - entries.Count;
            reply["findings_left_out"] = entries;
            if (unnamed > 0)
            {
                reply["findings_left_out_unnamed"] = unnamed;
            }
        }

        return reply;
    }

    private JsonArray LeftOutNames()
    {
        var entries = new JsonArray();
        var nameBytes = 0;
        foreach (var label in LeftOut)
        {
            var entry = new JsonObject { ["category"] = label.Category, ["headline"] = label.Headline };
            if (!string.IsNullOrEmpty(label.RootFact))
            {
                entry["root_fact"] = label.RootFact;
            }

            if (!string.IsNullOrEmpty(label.StoryPath))
            {
                entry["story_path"] = label.StoryPath;
            }

            if (!string.IsNullOrEmpty(label.StoryPathHash))
            {
                entry["story_path_hash"] = label.StoryPathHash;
            }

            if (!string.IsNullOrEmpty(label.LastSeen))
            {
                entry["last_seen"] = label.LastSeen;
            }

            nameBytes += Encoding.UTF8.GetByteCount(entry.ToJsonString());
            if (nameBytes > _leftOutNameBytes)
            {
                break;
            }

            entries.Add(entry);
        }

        return entries;
    }
}

/// <summary>
/// #8081, #8569: the one packer both products' <c>analyze_server</c> and <c>get_analysis_findings</c> use when findings exceed
/// <see cref="McpResponseBudget.DefaultBytes"/>. Severity-first, and it keeps going past one that does not fit. A finding is trimmed
/// before it is dropped, because an as_of run persists nothing: its own drill-down rows, side cards and next-tool hints first, then those
/// of the findings already kept (never their remediation), then its remediation commands with their risk text. <c>trimmed</c> names the
/// cuts. One that no cut makes fit is listed in <c>findings_left_out</c>.
/// </summary>
public static class AnalysisFindingsBudget
{
    /// <summary>The bulky finding fields that can be cut one at a time, largest first, without losing what the finding is or
    /// leaving a command bare: the drill-down rows, the side-lever cards and the next-tool hints.</summary>
    private static readonly string[] IndependentTrimmableFields = ["drill_down", "side_leaves", "next_tools"];

    /// <summary>The remediation commands, their projection and the risk text that warns about them. They go together or not at
    /// all: a reply must never carry a command without the disclosure that says what it does, so these are cut as one unit,
    /// and only after every independent field has been tried.</summary>
    private static readonly string[] RemediationUnitFields =
    [
        "suggested_remediation_sql", "remediation_command", "structured_remediation", "destructive_risk_disclosure",
    ];

    /// <summary>The label a finding carries if the reply leaves it out (#8628): category, headline and the story path and hash the
    /// returned findings carry. One place for both products, so the two <c>analyze_server</c> tools cannot label differently.</summary>
    public static FindingLabel LabelFor(AnalysisFinding finding)
    {
        ArgumentNullException.ThrowIfNull(finding);
        return new FindingLabel(
            finding.Category, FactAdvice.GetForFinding(finding)?.Headline ?? finding.RootFactKey, finding.StoryPath, finding.StoryPathHash);
    }

    /// <summary>
    /// Packs <paramref name="findings"/> (serialized, severity-first, one label each) into the largest reply that fits
    /// <paramref name="budgetBytes"/>. <paramref name="build"/> writes the whole reply for a candidate set and the packer
    /// measures it. Every finding not in the candidate counts as left out, so the final reply is never larger than the last measured.
    /// <paramref name="leftOutNameBytes"/> bounds the names of the left-out ones, for a caller whose findings can be many.
    /// </summary>
    public static (PackedFindings Packed, string Json) Pack(
        IReadOnlyList<JsonNode> findings,
        IReadOnlyList<FindingLabel> labels,
        Func<PackedFindings, string> build,
        int budgetBytes = McpResponseBudget.DefaultBytes,
        int leftOutNameBytes = int.MaxValue)
    {
        ArgumentNullException.ThrowIfNull(findings);
        ArgumentNullException.ThrowIfNull(labels);
        ArgumentNullException.ThrowIfNull(build);

        bool Fits(PackedFindings candidate) => Encoding.UTF8.GetByteCount(build(candidate)) <= budgetBytes;

        PackedFindings Candidate(IReadOnlyList<JsonNode> nodes, HashSet<int> keptSet)
        {
            var left = new List<FindingLabel>();
            for (var j = 0; j < labels.Count; j++)
            {
                if (!keptSet.Contains(j))
                {
                    left.Add(labels[j]);
                }
            }

            return new PackedFindings(nodes, left, nodes.Count(n => n is JsonObject finding && finding["trimmed"] is not null), leftOutNameBytes);
        }

        var whole = new PackedFindings(findings, [], 0, leftOutNameBytes);
        var wholeJson = build(whole);
        if (Encoding.UTF8.GetByteCount(wholeJson) <= budgetBytes)
        {
            return (whole, wholeJson);
        }

        /* The findings in beside plus finding i, whole or else trimmed to the room left. Null when neither fits. */
        List<JsonNode>? WithFinding(IReadOnlyList<JsonNode> beside, int i, HashSet<int> indexes, bool cutRemediation)
        {
            List<JsonNode> withWhole = [.. beside, findings[i]];
            if (Fits(Candidate(withWhole, indexes)))
            {
                return withWhole;
            }

            var trimmed = TrimToFit(findings[i], node => Fits(Candidate([.. beside, node], indexes)), cutRemediation);
            return trimmed is null ? null : [.. beside, trimmed];
        }

        /* Cuts the kept findings' independent fields, largest first, until finding i fits. Works on copies, so null leaves kept as it is. */
        List<JsonNode>? WithRoomMade(List<JsonNode> kept, int i, HashSet<int> indexes, bool cutRemediation)
        {
            var steps = new List<List<JsonNode>>();
            List<JsonNode> nodes = kept;
            var cuts = kept
                .SelectMany((node, at) => node is JsonObject finding
                    ? Present(finding, IndependentTrimmableFields).Select(cut => (At: at, Cut: cut))
                    : [])
                .OrderByDescending(c => c.Cut.Bytes);
            foreach (var (at, cut) in cuts)
            {
                var copy = (JsonObject)nodes[at].DeepClone();
                Cut(copy, [cut]);

                /* Naming the cut costs bytes too, so cutting a very small field makes the finding larger. */
                if (JsonBytes(copy) < JsonBytes(nodes[at]))
                {
                    nodes = [.. nodes];
                    nodes[at] = copy;
                    steps.Add(nodes);
                }
            }

            /* Measured with every cut first: a finding that fits beside none of them costs one try, not one per cut. */
            return steps.Count == 0 || WithFinding(steps[^1], i, indexes, cutRemediation) is null
                ? null
                : steps.Select(step => WithFinding(step, i, indexes, cutRemediation)).First(fitting => fitting is not null);
        }

        var kept = new List<JsonNode>();
        var keptIndexes = new HashSet<int>();

        for (var i = 0; i < findings.Count; i++)
        {
            /* An as_of run persists nothing, so a finding left out cannot be read anywhere. What to do about a finding is worth more
               than another one's rows: every finding's details are cut before this one's remediation, and only then is it left out. */
            var withIndexes = new HashSet<int>(keptIndexes) { i };
            if ((WithFinding(kept, i, withIndexes, cutRemediation: false)
                    ?? WithRoomMade(kept, i, withIndexes, cutRemediation: false)
                    ?? WithFinding(kept, i, withIndexes, cutRemediation: true)
                    ?? WithRoomMade(kept, i, withIndexes, cutRemediation: true)) is { } next)
            {
                kept = next;
                keptIndexes = withIndexes;
            }
        }

        var packed = Candidate(kept, keptIndexes);
        return (packed, build(packed));
    }

    /// <summary>
    /// Packs <paramref name="findings"/> without trimming any: the first <paramref name="required"/> are kept whatever their size, and each
    /// later one is kept whole or left out. For a caller that asked for these findings by name, so nothing may be cut from a returned one.
    /// </summary>
    public static (PackedFindings Packed, string Json) PackWhole(
        IReadOnlyList<JsonNode> findings,
        IReadOnlyList<FindingLabel> labels,
        int required,
        Func<PackedFindings, string> build,
        int budgetBytes = McpResponseBudget.DefaultBytes,
        int leftOutNameBytes = int.MaxValue)
    {
        ArgumentNullException.ThrowIfNull(findings);
        ArgumentNullException.ThrowIfNull(labels);
        ArgumentNullException.ThrowIfNull(build);

        PackedFindings Candidate(HashSet<int> indexes) => new(
            findings.Where((_, i) => indexes.Contains(i)).ToList(), labels.Where((_, i) => !indexes.Contains(i)).ToList(), 0, leftOutNameBytes);

        var all = Candidate(Enumerable.Range(0, findings.Count).ToHashSet());
        var allJson = build(all);
        if (required >= findings.Count || Encoding.UTF8.GetByteCount(allJson) <= budgetBytes)
        {
            return (all, allJson);
        }

        var kept = Enumerable.Range(0, required).ToHashSet();
        for (var i = required; i < findings.Count; i++)
        {
            var with = new HashSet<int>(kept) { i };
            if (Encoding.UTF8.GetByteCount(build(Candidate(with))) <= budgetBytes)
            {
                kept = with;
            }
        }

        var packed = Candidate(kept);
        return (packed, build(packed));
    }

    /// <summary>Cuts the finding's bulky fields until <paramref name="fits"/> says the reply holds, and returns null when even
    /// every cut does not make it fit. The independent fields (drill-down rows, side cards, next-tool hints) go largest first.
    /// If that is not enough and <paramref name="cutRemediation"/> allows it, the remediation fields and the risk disclosure go
    /// together as one unit. Works on a copy and flags the copy with <c>trimmed</c>.</summary>
    private static JsonObject? TrimToFit(JsonNode finding, Func<JsonNode, bool> fits, bool cutRemediation)
    {
        if (finding is not JsonObject original)
        {
            return null;
        }

        var copy = (JsonObject)original.DeepClone();
        foreach (var candidate in Present(copy, IndependentTrimmableFields).OrderByDescending(c => c.Bytes))
        {
            Cut(copy, [candidate]);
            if (fits(copy))
            {
                return copy;
            }
        }

        var unit = Present(copy, RemediationUnitFields);
        if (!cutRemediation || unit.Count == 0)
        {
            return null;
        }

        Cut(copy, unit);
        return fits(copy) ? copy : null;
    }

    private static int JsonBytes(JsonNode node) => Encoding.UTF8.GetByteCount(node.ToJsonString());

    private static List<(string Field, int Bytes)> Present(JsonObject finding, string[] names) =>
        names.Where(n => finding[n] is not null).Select(n => (n, JsonBytes(finding[n]!))).ToList();

    /// <summary>Sets the fields to null and adds them to the finding's <c>trimmed</c> list, which keeps its earlier cuts.</summary>
    private static void Cut(JsonObject finding, List<(string Field, int Bytes)> cuts)
    {
        if (finding["trimmed"] is not JsonObject trimmed)
        {
            trimmed = new JsonObject
            {
                ["fields"] = new JsonArray(),
                ["note"] = "The findings did not all fit in full under the " + McpResponseBudget.DefaultBytes.ToString("#,0", CultureInfo.InvariantCulture)
                    + "-byte response budget, so the listed fields of this one (with the bytes each held) were set to null. Everything else on it is as analyzed.",
            };
            finding["trimmed"] = trimmed;
        }

        var fields = trimmed["fields"]!.AsArray();
        foreach (var (field, bytes) in cuts)
        {
            finding[field] = null;
            fields.Add(new JsonObject { ["field"] = field, ["bytes"] = bytes });
        }
    }

    /// <summary>Null when every finding rides whole (<paramref name="packed"/> left none out and trimmed none).
    /// <paramref name="persisted"/> is the reply's own <c>persisted</c> flag: true on an unanchored run that stored its
    /// findings. <paramref name="leftOutForTime"/> is true when an unanchored run stored none because it left something
    /// out for time (#9879), which only a Darling on-demand pass can.</summary>
    public static string? TruncationNote(int findingCount, PackedFindings packed, bool persisted, bool leftOutForTime = false, bool mostlyUnread = false)
    {
        ArgumentNullException.ThrowIfNull(packed);
        if (packed.LeftOut.Count == 0 && packed.TrimmedCount == 0)
        {
            return null;
        }

        var notPersisted = leftOutForTime ? " This run left something out for time" : mostlyUnread ? " This run could not read most fact families" : null;
        var note = new StringBuilder("TRUNCATED: ");
        note.Append(CultureInfo.InvariantCulture, $"{findingCount} findings fired and {packed.KeptCount} ride in this reply, in severity order");
        if (packed.LeftOut.Count > 0)
        {
            note.Append(CultureInfo.InvariantCulture, $"; {packed.LeftOut.Count} did not fit in the room left under the {McpResponseBudget.DefaultBytes:#,0}-byte response budget and {(packed.LeftOut.Count == 1 ? "is" : "are")} named in findings_left_out");
        }

        if (packed.TrimmedCount > 0)
        {
            note.Append(CultureInfo.InvariantCulture, $"; {packed.TrimmedCount} {(packed.TrimmedCount == 1 ? "was" : "were")} trimmed so that more findings fit (the finding's trimmed field names what was cut)");
        }

        note.Append(". A smaller finding behind a larger one is still returned. finding_count counts every finding.");
        if (packed.LeftOut.Count == 0)
        {
            /* Trimmed only: every finding is here, but its cut parts are not. Say where to read them. */
            return persisted
                ? note + " This run persisted them all: get_analysis_findings with summary=true lists them, then root_fact or story_path_hash reads one in full (include_drilldown true adds its drill-down rows), or narrow hours_back so fewer findings share the budget."
                : notPersisted is not null
                ? note + notPersisted + ", so its findings were not persisted and the cut parts are not in the store: narrow hours_back so fewer findings share the budget."
                : note + " This run was anchored with as_of, so its findings were not persisted and the cut parts are not in the store: narrow hours_back (as_of still ends the window) so fewer findings share the budget, or run without as_of to analyze and persist the present.";
        }

        return persisted
            ? note + " This run persisted them all: get_analysis_findings with summary=true lists them, then root_fact or story_path_hash reads one in full, or narrow hours_back."
            : notPersisted is not null
            ? note + notPersisted + ", so its findings were not persisted and the ones left off are not in the store: narrow hours_back to see them."
            : note + " This run was anchored with as_of, so its findings were not persisted and the ones left off are not in the store: narrow hours_back (as_of still ends the window) to see them, or run without as_of to analyze and persist the present.";
    }
}
