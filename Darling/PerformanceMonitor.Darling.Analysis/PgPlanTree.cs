/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>One row of the plan tree: a node, its depth and the figures the tree shows. A figure the plan did not carry is null, never 0.</summary>
/// <param name="NodeId">The node's pre-order position (<see cref="PgPlanNode.Id"/>).</param>
/// <param name="Depth">0 for the root.</param>
/// <param name="Label">Node type plus join type and strategy, index, schema-qualified relation or CTE, alias and subplan name, for example <c>Aggregate (Hashed) [InitPlan 1]</c>.</param>
/// <param name="TotalCost">The planner's cost for the node, children included.</param>
/// <param name="PlanRows">The estimate for one loop.</param>
/// <param name="ActualRows">Rows per loop, as PostgreSQL reports them.</param>
/// <param name="Loops">How many times the node ran.</param>
/// <param name="InclusiveMs">Time in the node and everything beneath it, over every loop, with a Gather's workers folded in.</param>
/// <param name="ExclusiveMs">Inclusive minus the children's inclusive, never below 0. Null without timing on this node or a child.</param>
/// <param name="SharePercent">Exclusive time as a percent of the sum of every node's exclusive time, so the shares add up to 100.</param>
/// <param name="SharedHitBlocks">As reported (already a total).</param>
/// <param name="SharedReadBlocks">As reported (already a total).</param>
/// <param name="TempBlocks">Temp blocks read plus temp blocks written.</param>
/// <param name="Misestimate">Misestimate factor, set only when actual figures exist and the factor is 10 or more.</param>
/// <param name="IsHottest">True for the one node with the largest exclusive time.</param>
internal sealed record PgPlanTreeRow(
    int NodeId,
    int Depth,
    string Label,
    double? TotalCost,
    double? PlanRows,
    double? ActualRows,
    double? Loops,
    double? InclusiveMs,
    double? ExclusiveMs,
    double? SharePercent,
    double? SharedHitBlocks,
    double? SharedReadBlocks,
    double? TempBlocks,
    double? Misestimate,
    bool IsHottest);

/// <summary>
/// The plan tree the web dashboard and the Viewer show for a captured PostgreSQL plan (#12275 part 2): one row per node, indented by depth,
/// with the rows the planner expected against the rows it got, the time each node spent itself, and the buffers it touched. The web page
/// carries the same rules in <c>pg-plan-tree.js</c>, and both are tested against the same fixtures.
///
/// <para><b>Time.</b> <c>Actual Total Time</c> is the average over one loop, so a node's inclusive time is that times <c>Actual Loops</c>.
/// Below a <c>Gather</c> or <c>Gather Merge</c> the per-loop time is already an average over the processes that ran the node, so the loops
/// are first divided by <c>Workers Launched</c> plus the leader: three loops of 200 ms under a Gather that launched two workers are 200 ms of
/// wall time, not 600. Exclusive time is the node's inclusive time less its children's inclusive time, floored at 0, because an InitPlan or a
/// CTE can sit under a node whose own time does not include it.</para>
/// </summary>
internal static class PgPlanTree
{
    /// <summary>A misestimate shows from this factor up.</summary>
    internal const double MisestimateThreshold = 10;

    public static IReadOnlyList<PgPlanTreeRow> Build(PgPlan plan)
    {
        var rows = new List<(PgPlanNode Node, int Depth, double? Inclusive, double? Exclusive)>();
        Walk(plan.Root, 0, 1, rows);

        /* Share is each node's exclusive time over the sum of every node's exclusive time (#12326), so the shares add up to 100 and none
           passes it. Over the root's inclusive time an InitPlan or CTE child that runs longer than the node it hangs from pushed it past 100. */
        double totalExclusive = 0;
        foreach (var row in rows)
            totalExclusive += row.Exclusive ?? 0;

        var hottest = -1;
        double best = -1;
        for (var i = 0; i < rows.Count; i++)
        {
            if (rows[i].Exclusive is { } exclusive && exclusive > best)
            {
                best = exclusive;
                hottest = i;
            }
        }

        var result = new List<PgPlanTreeRow>(rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            var (node, depth, inclusive, exclusive) = rows[i];
            double? share = exclusive is { } e && totalExclusive > 0 ? e / totalExclusive * 100 : null;
            result.Add(new PgPlanTreeRow(
                node.Id, depth, Label(node), node.TotalCost, node.PlanRows, node.ActualRows, node.ActualLoops,
                inclusive, exclusive, share,
                node.SharedHitBlocks, node.SharedReadBlocks, Sum(node.TempReadBlocks, node.TempWrittenBlocks),
                Misestimate(node), i == hottest));
        }

        return result;
    }

    /// <summary>
    /// The line above the tree: the node that spent the most time itself, or the reason there is no such node. An estimate-only plan, a plan
    /// without timing and a plan without buffer counters each say which <c>auto_explain</c> setting adds what they lack.
    /// </summary>
    public static string Summary(IReadOnlyList<PgPlanTreeRow> rows)
    {
        if (rows.Count == 0)
            return "";

        if (!rows.Any(r => r.ActualRows is not null))
        {
            return "This plan has no actual figures, so the tree shows the planner's estimates and costs only. "
                + "Actual rows and time need auto_explain.log_analyze, and buffers need auto_explain.log_buffers.";
        }

        var notes = new List<string>();
        var hottest = rows.FirstOrDefault(r => r.IsHottest);
        if (hottest != null)
        {
            notes.Add($"Most expensive node: {hottest.Label} (node {hottest.NodeId}), {Ms(hottest.ExclusiveMs)} ms on its own"
                + (hottest.SharePercent is { } share ? $", {share.ToString("0.#", CultureInfo.InvariantCulture)}% of the time spent in the plan's nodes." : "."));
        }
        else
        {
            notes.Add("This plan has no timing, so no node is marked. Time needs auto_explain.log_timing.");
        }

        if (!rows.Any(r => r.SharedHitBlocks is not null || r.SharedReadBlocks is not null))
            notes.Add("Buffers need auto_explain.log_buffers.");

        return string.Join(" ", notes);
    }

    private static void Walk(PgPlanNode node, int depth, double workerDivisor, List<(PgPlanNode, int, double?, double?)> rows)
    {
        /* A node is placed before its children are walked (pre-order, as Id is), and its exclusive time is filled in once the children's
           inclusive times are known. */
        var index = rows.Count;
        rows.Add((node, depth, null, null));

        var childDivisor = node.NodeType is "Gather" or "Gather Merge" ? (node.WorkersLaunched ?? 0) + 1 : workerDivisor;
        var inclusive = node.ActualTotalTimeMs is { } perLoop && node.ActualLoops is { } loops ? perLoop * (loops / workerDivisor) : (double?)null;

        var childrenInclusive = 0.0;
        var childrenTimed = true;
        foreach (var child in node.Children)
        {
            var childIndex = rows.Count;
            Walk(child, depth + 1, childDivisor, rows);
            if (rows[childIndex].Item3 is { } childInclusive)
                childrenInclusive += childInclusive;
            else
                childrenTimed = false;
        }

        double? exclusive = inclusive is { } own && childrenTimed ? Math.Max(0, own - childrenInclusive) : null;
        rows[index] = (node, depth, inclusive, exclusive);
    }

    private static string Label(PgPlanNode node)
    {
        var label = node.NodeType;
        var qualifiers = new[] { node.JoinType, node.Strategy }.Where(q => !string.IsNullOrEmpty(q)).ToArray();
        if (qualifiers.Length > 0)
            label += $" ({string.Join(", ", qualifiers)})";
        if (!string.IsNullOrEmpty(node.IndexName))
            label += $" using {node.IndexName}";

        /* A relation is shown schema-qualified, as the web page shows it (#12326). A CTE has no schema. */
        var target = !string.IsNullOrEmpty(node.RelationName) ? node.RelationName : node.CteName;
        if (!string.IsNullOrEmpty(target))
            label += !string.IsNullOrEmpty(node.RelationName) && !string.IsNullOrEmpty(node.SchemaName)
                ? $" on {node.SchemaName}.{target}"
                : $" on {target}";
        /* PostgreSQL's own text prints the alias only when it differs from the relation. */
        if (!string.IsNullOrEmpty(node.Alias) && node.Alias != target)
            label += $" {node.Alias}";
        if (!string.IsNullOrEmpty(node.SubplanName))
            label += $" [{node.SubplanName}]";
        return label;
    }

    private static double? Misestimate(PgPlanNode node)
    {
        if (node.ActualRows is not { } actual || node.PlanRows is not { } estimate)
            return null;
        var factor = Math.Max(actual, estimate) / Math.Max(Math.Min(actual, estimate), 1);
        return factor >= MisestimateThreshold ? factor : null;
    }

    private static double? Sum(double? a, double? b) => a is null ? b : b is null ? a : a + b;

    private static string Ms(double? value) => value is { } v ? v.ToString("0.#", CultureInfo.InvariantCulture) : "0";
}
