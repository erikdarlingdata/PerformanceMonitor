/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>One figure on both sides of a compare. A side the plan did not carry is null, and so is the difference then: absent is never 0.</summary>
/// <param name="A">The figure in the first plan.</param>
/// <param name="B">The figure in the second plan.</param>
/// <param name="Difference">B minus A, only when both sides carry the figure.</param>
internal sealed record PgPlanCompareFigure(double? A, double? B, double? Difference)
{
    /// <summary>True when both sides carry the figure and they are not equal. A figure only one side carries cannot be compared.</summary>
    public bool Differs => Difference is { } d && d != 0;

    internal static PgPlanCompareFigure Of(double? a, double? b) => new(a, b, a is { } x && b is { } y ? y - x : null);
}

/// <summary>One row of a compare, in pre-order of the merged tree.</summary>
/// <param name="Status"><c>same</c> or <c>changed</c> for a node that pairs, <c>added</c> for one only in B, <c>removed</c> for one only in A.</param>
/// <param name="Depth">0 for a root.</param>
/// <param name="Label">The node's tree label (<see cref="PgPlanTreeRow.Label"/>), taken from the side that has it (B for a pair).</param>
/// <param name="NodeType">The alignment key's node type.</param>
/// <param name="Relation">The alignment key's relation (schema qualified), null when the node reads none.</param>
/// <param name="Index">The alignment key's index name, null when the node uses none.</param>
/// <param name="NodeIdA">The node's id in plan A, null for an added node.</param>
/// <param name="NodeIdB">The node's id in plan B, null for a removed node.</param>
internal sealed record PgPlanCompareRow(
    string Status,
    int Depth,
    string Label,
    string NodeType,
    string? Relation,
    string? Index,
    int? NodeIdA,
    int? NodeIdB,
    PgPlanCompareFigure EstimatedRows,
    PgPlanCompareFigure ActualRows,
    PgPlanCompareFigure ExclusiveMs,
    PgPlanCompareFigure SharedHitBlocks,
    PgPlanCompareFigure SharedReadBlocks,
    PgPlanCompareFigure TempBlocks);

/// <summary>The compare of two plans: the rows, the counts, the plan-level times and each side's findings.</summary>
/// <param name="SameShape">Every node of both plans pairs and no figure of any pair differs.</param>
internal sealed record PgPlanComparison(
    bool SameShape,
    IReadOnlyList<PgPlanCompareRow> Rows,
    int Same,
    int Changed,
    int Added,
    int Removed,
    PgPlanCompareFigure PlanningMs,
    PgPlanCompareFigure ExecutionMs,
    PgPlanAnalysis FindingsA,
    PgPlanAnalysis FindingsB,
    bool EstimatedA = false,
    bool EstimatedB = false)
{
    /// <summary>#12361: the sentence that opens a compare in which a side is an estimate, or null when both sides ran. Estimated against actual says so:
    /// the actual figures exist on one side only, so the compare cannot show them moving.</summary>
    public string? EstimateNote => (EstimatedA, EstimatedB) switch
    {
        (true, true) => "Both plans are estimated (EXPLAIN GENERIC_PLAN): neither has actual rows, timings or buffers.",
        (true, false) => "Plan A is an estimated plan (EXPLAIN GENERIC_PLAN) and plan B is an actual plan: only the estimates can be compared, and plan A has no actual rows, timings or buffers.",
        (false, true) => "Plan A is an actual plan and plan B is an estimated plan (EXPLAIN GENERIC_PLAN): only the estimates can be compared, and plan B has no actual rows, timings or buffers.",
        _ => null,
    };
}

/// <summary>
/// Compares two captured PostgreSQL plans node by node (#12275 part 3). Nodes align by node type, relation and index name: both trees are walked
/// in pre-order, and inside each pair of parents the first unmatched child of B with the same key pairs with each child of A in turn. A child
/// of A with no partner is <c>removed</c> with everything beneath it, and a child of B left over is <c>added</c> with everything beneath it. The
/// roots pair only when their keys match: a plan whose top node changed has every node removed or added, which is what a different plan is.
///
/// <para>The figures compared are the planner's row estimate, the rows per loop, the node's own time and its buffers, each as read by
/// <see cref="PgPlanTree"/>. A figure one side lacks (an estimate-only plan, a node without timing) is absent in the difference and never makes a
/// node <c>changed</c>: it cannot be compared, and it reads as 0 nowhere.</para>
/// </summary>
internal static class PgPlanCompare
{
    /// <summary>Parses both documents and compares them, or returns null when either is not a plan.</summary>
    public static PgPlanComparison? Compare(
        string? planJsonA, string? planJsonB, double? captureDurationMsA = null, double? captureDurationMsB = null,
        bool estimatedA = false, bool estimatedB = false)
    {
        var a = PgPlanParser.Parse(planJsonA);
        var b = PgPlanParser.Parse(planJsonB);
        return a is null || b is null ? null : Compare(a, b, captureDurationMsA, captureDurationMsB, estimatedA, estimatedB);
    }

    /// <param name="estimatedA">#12361: side A is an estimated (generic) plan. Its findings skip every rule that needs measured values, and the comparison says so.</param>
    /// <param name="estimatedB">#12361: the same for side B.</param>
    public static PgPlanComparison Compare(
        PgPlan a, PgPlan b, double? captureDurationMsA = null, double? captureDurationMsB = null,
        bool estimatedA = false, bool estimatedB = false)
    {
        ArgumentNullException.ThrowIfNull(a);
        ArgumentNullException.ThrowIfNull(b);

        var treeA = PgPlanTree.Build(a).ToDictionary(r => r.NodeId);
        var treeB = PgPlanTree.Build(b).ToDictionary(r => r.NodeId);

        var rows = new List<PgPlanCompareRow>();
        if (Key(a.Root) == Key(b.Root))
        {
            Pair(a.Root, b.Root, 0, treeA, treeB, rows);
        }
        else
        {
            Emit(a.Root, 0, "removed", treeA, rows);
            Emit(b.Root, 0, "added", treeB, rows);
        }

        var same = rows.Count(r => r.Status == "same");
        var changed = rows.Count(r => r.Status == "changed");
        var added = rows.Count(r => r.Status == "added");
        var removed = rows.Count(r => r.Status == "removed");

        return new PgPlanComparison(
            changed == 0 && added == 0 && removed == 0,
            rows, same, changed, added, removed,
            PgPlanCompareFigure.Of(a.PlanningTimeMs, b.PlanningTimeMs),
            PgPlanCompareFigure.Of(a.ExecutionTimeMs, b.ExecutionTimeMs),
            PgPlanRules.Analyze(a, captureDurationMsA, estimatedA),
            PgPlanRules.Analyze(b, captureDurationMsB, estimatedB),
            estimatedA, estimatedB);
    }

    private static void Pair(
        PgPlanNode a, PgPlanNode b, int depth,
        Dictionary<int, PgPlanTreeRow> treeA, Dictionary<int, PgPlanTreeRow> treeB, List<PgPlanCompareRow> rows)
    {
        var rowA = treeA[a.Id];
        var rowB = treeB[b.Id];
        var estimated = PgPlanCompareFigure.Of(rowA.PlanRows, rowB.PlanRows);
        var actual = PgPlanCompareFigure.Of(rowA.ActualRows, rowB.ActualRows);
        var exclusive = PgPlanCompareFigure.Of(rowA.ExclusiveMs, rowB.ExclusiveMs);
        var hit = PgPlanCompareFigure.Of(rowA.SharedHitBlocks, rowB.SharedHitBlocks);
        var read = PgPlanCompareFigure.Of(rowA.SharedReadBlocks, rowB.SharedReadBlocks);
        var temp = PgPlanCompareFigure.Of(rowA.TempBlocks, rowB.TempBlocks);
        var differs = estimated.Differs || actual.Differs || exclusive.Differs || hit.Differs || read.Differs || temp.Differs;

        rows.Add(new PgPlanCompareRow(
            differs ? "changed" : "same", depth, rowB.Label, b.NodeType, Relation(b), IndexOf(b), a.Id, b.Id,
            estimated, actual, exclusive, hit, read, temp));

        var taken = new bool[b.Children.Count];
        foreach (var childA in a.Children)
        {
            var key = Key(childA);
            var match = -1;
            for (var i = 0; i < b.Children.Count; i++)
            {
                if (!taken[i] && Key(b.Children[i]) == key)
                {
                    match = i;
                    break;
                }
            }

            if (match < 0)
            {
                Emit(childA, depth + 1, "removed", treeA, rows);
                continue;
            }

            taken[match] = true;
            Pair(childA, b.Children[match], depth + 1, treeA, treeB, rows);
        }

        for (var i = 0; i < b.Children.Count; i++)
        {
            if (!taken[i])
                Emit(b.Children[i], depth + 1, "added", treeB, rows);
        }
    }

    /// <summary>A node and everything beneath it, all <paramref name="status"/>, with the figures on the side that has them.</summary>
    private static void Emit(PgPlanNode node, int depth, string status, Dictionary<int, PgPlanTreeRow> tree, List<PgPlanCompareRow> rows)
    {
        var row = tree[node.Id];
        var removed = status == "removed";
        PgPlanCompareFigure Figure(double? value) => removed ? new(value, null, null) : new(null, value, null);

        rows.Add(new PgPlanCompareRow(
            status, depth, row.Label, node.NodeType, Relation(node), IndexOf(node),
            removed ? node.Id : null, removed ? null : node.Id,
            Figure(row.PlanRows), Figure(row.ActualRows), Figure(row.ExclusiveMs),
            Figure(row.SharedHitBlocks), Figure(row.SharedReadBlocks), Figure(row.TempBlocks)));

        foreach (var child in node.Children)
            Emit(child, depth + 1, status, tree, rows);
    }

    private static (string, string?, string?) Key(PgPlanNode node) => (node.NodeType, Relation(node), IndexOf(node));

    private static string? Relation(PgPlanNode node) =>
        string.IsNullOrEmpty(node.RelationName)
            ? null
            : string.IsNullOrEmpty(node.SchemaName) ? node.RelationName : node.SchemaName + "." + node.RelationName;

    private static string? IndexOf(PgPlanNode node) => string.IsNullOrEmpty(node.IndexName) ? null : node.IndexName;
}
