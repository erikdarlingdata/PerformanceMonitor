/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Compares an operator's actual rows with its estimate. The estimate is per execution and the actual
/// is a running total across executions, or across threads in a parallel zone. Shared by the viewer's
/// node label, edge colour and minimap and the analyzer's row-estimate rules (5, 16 and 26). Ported from
/// erikdarlingdata/PerformanceStudio's <c>RowEstimateHelper</c> (PerformanceStudio#594, #597) with the
/// same member names so the two stay diffable (#4627).
/// </summary>
public static class RowEstimateHelper
{
    /// <summary>
    /// True when <paramref name="node"/> is anywhere inside the inner (second) input of a Nested Loops join,
    /// walking up every Nested Loops ancestor as <c>PlanAnalyzer.CollectBareOuterReferences</c> does. SQL Server
    /// reports a real per-thread loop count there, so ActualExecutions summed across threads is a true total.
    /// </summary>
    public static bool IsInnerSideOfNestedLoops(PlanNode node)
    {
        var child = node;
        var ancestor = node.Parent;

        while (ancestor != null)
        {
            if (ancestor.PhysicalOp == "Nested Loops" &&
                ancestor.Children.Count > 1 &&
                ancestor.Children[1] == child)
            {
                return true;
            }

            child = ancestor;
            ancestor = ancestor.Parent;
        }

        return false;
    }

    /// <summary>
    /// EstimateRows is per execution, ActualRows a total across executions or threads. Multiplying by
    /// ActualExecutions is fair only where it is a real count (<see cref="IsInnerSideOfNestedLoops"/>).
    /// Elsewhere a parallel zone reports one thread record per DOP, so it counts threads and multiplying
    /// would inflate the expected total by DOP.
    /// </summary>
    public static double GetExpectedRows(PlanNode node)
    {
        return node.ActualExecutions > 0 && IsInnerSideOfNestedLoops(node)
            ? node.EstimateRows * node.ActualExecutions
            : node.EstimateRows;
    }

    /// <summary>
    /// ActualRows / <see cref="GetExpectedRows"/>. No expected rows and no actual rows is a match (1.0),
    /// no expected rows but some actual rows is an unbounded miss (double.MaxValue).
    /// </summary>
    public static double GetRowAccuracyRatio(PlanNode node)
        => GetRowAccuracyRatio(node.ActualRows, GetExpectedRows(node));

    /// <summary>
    /// The same ratio from two numbers, with the same zero-estimate handling. The node overload feeds this
    /// one, so a caller with numbers (the plan-edge colour tiers) cannot drift from it.
    /// </summary>
    public static double GetRowAccuracyRatio(double actualRows, double expectedRows)
        => expectedRows > 0
            ? actualRows / expectedRows
            : (actualRows > 0 ? double.MaxValue : 1.0);

    /// <summary>
    /// How often the optimizer expects <paramref name="node"/> to run: the RelOp EstimateExecutions attribute
    /// (2022 CU28 and 2025 CU11 omit it), else 1 plus rebinds plus rewinds, as SSMS shows. Fractional.
    /// </summary>
    public static double GetEstimatedExecutions(PlanNode node) =>
        node.EstimateExecutions > 0 ? node.EstimateExecutions : 1 + node.EstimateRebinds + node.EstimateRewinds;
}
