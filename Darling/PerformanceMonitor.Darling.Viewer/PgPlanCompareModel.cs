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
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One line of one side of the plan compare window (#12275 part 3): a node of plan A or plan B with its mark and its figures already worded
/// for a cell. A figure the plan did not carry is a dash and never a 0, so an estimate-only plan does not read as a plan that touched nothing.
/// </summary>
internal sealed class PgPlanCompareCell
{
    /// <summary>The <see cref="PgPlanCompareRow.Status"/> word: <c>same</c>, <c>changed</c>, <c>added</c> or <c>removed</c>. The grid colours its rows by it.</summary>
    public string Mark { get; init; } = "";
    public string Node { get; init; } = "";
    public string EstimatedRows { get; init; } = "";
    public string ActualRows { get; init; } = "";
    public string SelfMs { get; init; } = "";
    public string SharedHit { get; init; } = "";
    public string SharedRead { get; init; } = "";
    public string Temp { get; init; } = "";

    /// <summary>For a <c>changed</c> node, each figure that moved as "A -&gt; B (+difference)". Empty for every other mark.</summary>
    public string Change { get; init; } = "";
}

/// <summary>
/// The wording of the Viewer's plan compare, kept apart from the window so it is tested without WPF. The marks are the four status words
/// <see cref="PgPlanCompare"/> gives each node, the sentences say what the compare found, and every figure goes through <see cref="Figure"/> so
/// an absent one is a dash. The Viewer calls <see cref="PgPlanCompare"/> on the two plans it already holds from the store: it has no plan hash
/// prefix to resolve, so the web's <c>ambiguous_prefix</c> answer has no counterpart here, and a plan with no stored text is its
/// <c>plan_expired</c>.
/// </summary>
internal static class PgPlanCompareText
{
    /// <summary>The dash an absent figure shows.</summary>
    internal const string Absent = "-";

    internal static string Figure(double? value) =>
        value is { } v ? v.ToString("#,##0.###", CultureInfo.InvariantCulture) : Absent;

    private static string Signed(double value) => value.ToString("+#,##0.###;-#,##0.###;0", CultureInfo.InvariantCulture);

    /// <summary>The rows of plan A (<paramref name="sideA"/>) or plan B: every node that side has, in the merged tree's pre-order.</summary>
    internal static IReadOnlyList<PgPlanCompareCell> Side(PgPlanComparison comparison, bool sideA) =>
        comparison.Rows
            .Where(r => (sideA ? r.NodeIdA : r.NodeIdB) != null)
            .Select(r =>
            {
                static double? Pick(PgPlanCompareFigure f, bool a) => a ? f.A : f.B;
                return new PgPlanCompareCell
                {
                    Mark = r.Status,
                    /* Non-breaking spaces: a plain leading space is trimmed from a cell. */
                    Node = new string('\u00A0', r.Depth * 3) + r.Label,
                    EstimatedRows = Figure(Pick(r.EstimatedRows, sideA)),
                    ActualRows = Figure(Pick(r.ActualRows, sideA)),
                    SelfMs = Figure(Pick(r.ExclusiveMs, sideA)),
                    SharedHit = Figure(Pick(r.SharedHitBlocks, sideA)),
                    SharedRead = Figure(Pick(r.SharedReadBlocks, sideA)),
                    Temp = Figure(Pick(r.TempBlocks, sideA)),
                    Change = r.Status == "changed" ? Change(r) : "",
                };
            })
            .ToList();

    /// <summary>The figures of a changed node that differ, worded "name A -&gt; B (+difference)" and joined by semicolons.</summary>
    internal static string Change(PgPlanCompareRow row)
    {
        var parts = new List<string>();
        void Add(string name, PgPlanCompareFigure figure)
        {
            if (figure.Differs)
                parts.Add($"{name} {Figure(figure.A)} -> {Figure(figure.B)} ({Signed(figure.Difference!.Value)})");
        }

        Add("Est. rows", row.EstimatedRows);
        Add("Actual rows", row.ActualRows);
        Add("Self ms", row.ExclusiveMs);
        Add("Shared hit", row.SharedHitBlocks);
        Add("Shared read", row.SharedReadBlocks);
        Add("Temp blocks", row.TempBlocks);
        return string.Join("; ", parts);
    }

    /// <summary>What the compare found, in one sentence a reader can act on.</summary>
    internal static string Sentence(PgPlanComparison comparison) =>
        comparison.EstimateNote is { } note ? note + " " + CompareSentence(comparison) : CompareSentence(comparison);

    private static string CompareSentence(PgPlanComparison comparison)
    {
        if (comparison.SameShape)
        {
            return $"Same shape: all {comparison.Same} nodes of both plans pair and no estimate, row count, own time or buffer figure differs.";
        }

        var execution = comparison.ExecutionMs.Difference is { } d
            ? $"Execution time {Figure(comparison.ExecutionMs.A)} ms to {Figure(comparison.ExecutionMs.B)} ms ({Signed(d)} ms)."
            : "Execution time is not in both plans.";
        return $"{comparison.Changed} changed, {comparison.Added} added, {comparison.Removed} removed and {comparison.Same} unchanged nodes. {execution}";
    }

    /// <summary>
    /// The sentence for a pair that cannot be compared, or null when both plans have text to compare. A plan with no stored text is the
    /// Viewer's <c>plan_expired</c>: the capture row has nothing to draw. Text that is not JSON is the <c>precondition</c> answer.
    /// </summary>
    internal static string? Unavailable(string? planJsonA, string? planJsonB)
    {
        var missing = new List<string>();
        if (string.IsNullOrWhiteSpace(planJsonA))
            missing.Add("A");
        if (string.IsNullOrWhiteSpace(planJsonB))
            missing.Add("B");
        if (missing.Count > 0)
        {
            return $"No stored plan text for plan {string.Join(" and plan ", missing)}, so the two cannot be compared. It was never captured as text or has been purged.";
        }

        return null;
    }

    /// <summary>The sentence when both plans have text but one is not a plan (a truncated log line, for example).</summary>
    internal const string NotJsonSentence =
        "One of the two plans is not readable JSON (a truncated log line, for example), so they cannot be compared. "
        + "auto_explain.log_format must be json.";

    /// <summary>One sentence per finding of a side, worst first, and a closing note when rules could not run. Never empty.</summary>
    internal static IReadOnlyList<string> FindingLines(PgPlanAnalysis analysis)
    {
        var lines = analysis.Findings
            .Select((f, i) => (Finding: f, Index: i))
            .OrderByDescending(x => x.Finding.Severity)
            .ThenBy(x => x.Index)
            .Select(x =>
            {
                var f = x.Finding;
                var where = f.Relation is { Length: > 0 } relation ? $"{f.NodeType} on {relation}" : f.NodeType;
                return $"[{f.Severity.ToString().ToLowerInvariant()}] {f.RuleId}, {where}: {f.Message} {f.Fix}".TrimEnd();
            })
            .ToList();
        if (lines.Count == 0)
            lines.Add("No findings.");
        if (analysis.Skipped.Count > 0)
        {
            lines.Add($"{analysis.Skipped.Count} plan rule(s) did not run because the plan lacks what they read: "
                + string.Join(", ", analysis.Skipped.Select(s => s.RuleId)) + ".");
        }

        return lines;
    }
}

/// <summary>
/// Which plans the Captured Plans grid offers to compare a row with (#12275 part 3). The grid is single-select, so the menu lists the other plan
/// shapes of the row's own statement and the pick is the second plan. Query id 0 names no statement: two rows of 0 are two unrelated
/// statements, so a row with 0 has nothing to compare with.
/// </summary>
internal static class PgPlanCompareChoices
{
    /// <summary>The other rows of <paramref name="current"/>'s query id, most recently seen first. Empty for query id 0.</summary>
    internal static IReadOnlyList<PgDisplay.CapturedPlanRow> Others(
        IEnumerable<PgDisplay.CapturedPlanRow> rows, PgDisplay.CapturedPlanRow current)
    {
        if (current.QueryId == 0)
            return [];
        return rows
            .Where(r => !ReferenceEquals(r, current) && r.QueryId == current.QueryId && !string.Equals(r.PlanHash, current.PlanHash, StringComparison.Ordinal))
            .OrderByDescending(r => r.LastSeen)
            .ToList();
    }

    /// <summary>Plan A is the one first seen earlier, the plan before, as the tool reads its two hashes. A tie keeps the order given.</summary>
    internal static (PgDisplay.CapturedPlanRow A, PgDisplay.CapturedPlanRow B) Order(
        PgDisplay.CapturedPlanRow first, PgDisplay.CapturedPlanRow second) =>
        second.FirstSeen < first.FirstSeen ? (second, first) : (first, second);

    /// <summary>A menu line for one plan: its hash prefix, when it was first and last seen, its captures and its average time.</summary>
    internal static string Label(PgDisplay.CapturedPlanRow row)
    {
        var hash = string.IsNullOrEmpty(row.PlanHash) ? "(no hash)" : row.PlanHash.Length > 12 ? row.PlanHash[..12] : row.PlanHash;
        return string.Create(CultureInfo.InvariantCulture,
            $"{hash}{(row.IsEstimated ? " (Estimated)" : "")}: {row.TopNodeType}, seen {row.FirstSeen:yyyy-MM-dd HH:mm} to {row.LastSeen:yyyy-MM-dd HH:mm} UTC, {row.Captures} captures, avg {row.AvgDurationMs} ms");
    }
}
