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
using System.Reflection;
using System.Windows.Controls;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// PerformanceStudio#742 ported: the shared plan viewer says an operator's cost is unknown when its subtree cost is capped at the
/// statement cost (the operator) or when the child it subtracts is capped (its parent), in the Properties panel and in the node
/// tooltip, and keeps printing the cost of an operator whose cost is known. The control is built on the shared STA thread and its
/// private builders are reached by reflection, as <see cref="PlanViewerEstimatedExecutionsTests"/> does. Nothing reads source text (#5833).
/// </summary>
public sealed class PlanViewerCappedCostTests
{
    private const BindingFlags Instance = BindingFlags.Instance | BindingFlags.NonPublic;
    private const string CappedNote = "subtree cost capped at the statement cost: own cost unknown and larger";
    private const string ParentNote = "unknown, the subtree cost of child node 7 is capped at the statement cost";

    private static PlanNode CappedLookup() => new()
    {
        NodeId = 7,
        PhysicalOp = "Key Lookup",
        LogicalOp = "Key Lookup",
        EstimatedTotalSubtreeCost = 0.998834,
        CostCapped = true,
    };

    private static PlanNode ParentOfCapped() => new()
    {
        NodeId = 3,
        PhysicalOp = "Nested Loops",
        LogicalOp = "Inner Join",
        EstimatedTotalSubtreeCost = 0.994606,
        CappedChildNodeId = 7,
    };

    private static PlanNode KnownCost() => new()
    {
        NodeId = 5,
        PhysicalOp = "Index Seek",
        LogicalOp = "Index Seek",
        EstimatedTotalSubtreeCost = 0.5,
        EstimatedOperatorCost = 0.5,
        CostPercent = 50,
    };

    [Fact]
    public void ThePropertiesPanel_SaysUnknown_ForACappedOperatorAndItsParent_AndPrintsTheCostOfAKnownOne()
    {
        var (capped, parent, known) = StaTestThread.Run(() => (PanelRows(CappedLookup()), PanelRows(ParentOfCapped()), PanelRows(KnownCost())));

        Assert.Equal("unknown", capped["Operator Cost"]);
        Assert.EndsWith($"({CappedNote})", capped["Subtree Cost"], StringComparison.Ordinal);

        Assert.Equal(ParentNote, parent["Operator Cost"]);
        Assert.DoesNotContain("capped", parent["Subtree Cost"], StringComparison.Ordinal);

        Assert.EndsWith("(50%)", known["Operator Cost"], StringComparison.Ordinal);
        Assert.DoesNotContain("unknown", known["Operator Cost"], StringComparison.Ordinal);
        Assert.DoesNotContain("capped", known["Subtree Cost"], StringComparison.Ordinal);
    }

    [Fact]
    public void TheNodeTooltip_SaysUnknown_ForACappedOperatorAndItsParent_AndPrintsTheCostOfAKnownOne()
    {
        var (capped, parent, known) = StaTestThread.Run(() => (TooltipRows(CappedLookup()), TooltipRows(ParentOfCapped()), TooltipRows(KnownCost())));

        Assert.Equal("unknown", capped["Cost"]);
        Assert.EndsWith($"({CappedNote})", capped["Subtree Cost"], StringComparison.Ordinal);

        Assert.Equal(ParentNote, parent["Cost"]);
        Assert.DoesNotContain("capped", parent["Subtree Cost"], StringComparison.Ordinal);

        Assert.StartsWith("50% of statement", known["Cost"], StringComparison.Ordinal);
        Assert.DoesNotContain("capped", known["Subtree Cost"], StringComparison.Ordinal);
    }

    /// <summary>The Properties panel's rows for the node: each is a Grid of a label TextBlock and a value TextBox inside a section's Expander.</summary>
    private static Dictionary<string, string> PanelRows(PlanNode node)
    {
        var control = new PlanViewerControl();
        var show = typeof(PlanViewerControl).GetMethod("ShowPropertiesPanel", Instance);
        Assert.True(show is not null, "PlanViewerControl.ShowPropertiesPanel no longer exists under that name - this test's reflection anchor moved.");
        show!.Invoke(control, new object[] { node });

        var content = control.FindName("PropertiesContent") as Panel;
        Assert.True(content is not null, "the plan viewer has no PropertiesContent panel - the Properties panel's host moved");

        var rows = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var grid in content!.Children.OfType<Expander>().Select(e => e.Content).OfType<Panel>().SelectMany(p => p.Children.OfType<Grid>()))
        {
            var label = grid.Children.OfType<TextBlock>().FirstOrDefault()?.Text;
            var value = grid.Children.OfType<TextBox>().FirstOrDefault()?.Text;
            if (label is not null && value is not null)
            {
                rows[label] = value;
            }
        }

        return rows;
    }

    /// <summary>The node tooltip's rows for the node: a horizontal StackPanel of a "label: " TextBlock and a value TextBlock each.</summary>
    private static Dictionary<string, string> TooltipRows(PlanNode node)
    {
        var control = new PlanViewerControl();
        var build = typeof(PlanViewerControl).GetMethod("BuildNodeTooltip", Instance);
        Assert.True(build is not null, "PlanViewerControl.BuildNodeTooltip no longer exists under that name - this test's reflection anchor moved.");
        var tip = (ToolTip)build!.Invoke(control, new object?[] { node, null })!;

        var stack = Assert.IsType<StackPanel>(tip.Content);
        var rows = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var row in stack.Children.OfType<StackPanel>())
        {
            var cells = row.Children.OfType<TextBlock>().Select(t => t.Text).ToList();
            if (cells.Count == 2)
            {
                rows[cells[0].TrimEnd(' ', ':')] = cells[1];
            }
        }

        return rows;
    }
}
