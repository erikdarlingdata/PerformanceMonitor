/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The wording for an operator whose own cost cannot be told. SQL Server never shows an
/// operator's subtree cost above the statement cost: it lowers a higher one to the statement
/// cost. The capped node's real cost is unknown and larger, and its parent, which subtracts
/// that subtree, cannot tell its own cost either (PerformanceStudio#741). One place holds the text
/// so the viewer, tooltips, properties, JSON and the MCP tools say the same thing. Ported from
/// erikdarlingdata/PerformanceStudio's <c>OperatorCostNote</c> (PerformanceStudio#742).
/// </summary>
public static class OperatorCostNote
{
    /// <summary>Shown beside the cost of a node whose subtree cost was capped.</summary>
    public const string Capped = "subtree cost capped at the statement cost: own cost unknown and larger";

    /// <summary>What the Cost label says in place of a percentage.</summary>
    public const string Unknown = "unknown";

    /// <summary>The note for a capped node or for the parent of one; null for any other node.</summary>
    public static string? For(PlanNode node)
    {
        if (node.CostCapped) return Capped;
        if (node.CappedChildNodeId is int child)
            return $"unknown, the subtree cost of child node {child} is capped at the statement cost";
        return null;
    }

    /// <summary>
    /// The text for the operator-cost row in place of a number and a percentage: "unknown" for a
    /// capped node, the parent's full note for its parent, and null when the cost is known.
    /// </summary>
    public static string? CostRowValue(PlanNode node)
    {
        if (node.CostCapped) return Unknown;
        return For(node);
    }

    /// <summary>The formatted subtree cost with the capped note appended on a capped node, unchanged otherwise.</summary>
    public static string WithSubtreeNote(string formattedCost, PlanNode node)
        => node.CostCapped ? $"{formattedCost} ({Capped})" : formattedCost;

    /// <summary>Why the node is listed apart from the ranking, or null when it is ranked.</summary>
    public static string? NotRankedReason(PlanNode node)
    {
        if (node.CostCapped) return Capped;
        if (node.CappedChildNodeId is int child)
            return $"child node {child} is capped, so subtracting it tells nothing";
        return null;
    }

    /// <summary>
    /// Equal at the precision showplan prints (six significant digits), so a cost that was
    /// lowered to the statement cost compares equal to it.
    /// </summary>
    public static bool CostsMatch(double a, double b)
        => Math.Abs(a - b) <= Math.Max(1e-9, 1e-5 * Math.Max(Math.Abs(a), Math.Abs(b)));
}
