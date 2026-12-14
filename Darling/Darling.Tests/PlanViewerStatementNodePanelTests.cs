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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11707: the statement node (SELECT, INSERT, ...) that wraps a plan's operators has no id in the plan XML, and the parser gives
/// it -1 as a placeholder. Its Properties panel reads "Statement" under the header and has no "Node ID" row in General, and an
/// operator's panel (id 0 or above) still reads "Node ID: N" with its row. The plan is loaded into the control on the shared STA
/// thread and each node is selected by a click on its canvas border, the path a user takes; the sub-header, the rows and the
/// copy-all text are read back from the rendered panel (#5833: nothing reads source text).
/// </summary>
public sealed class PlanViewerStatementNodePanelTests
{
    private const string Ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";
    private const BindingFlags Instance = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public void TheStatementNodesPanel_ReadsStatement_AndHasNoNodeIdRow()
    {
        var problems = new List<string>();
        StaTestThread.Run(async () =>
        {
            var control = NewControl();
            try
            {
                await control.LoadPlan(Plan(), "plan");

                ClickNode(control, -1);
                var rows = PanelRows(control);
                var subHeader = Named<TextBlock>(control, "PropertiesSubHeader").Text;
                if (subHeader != "Statement")
                    problems.Add($"the statement node's sub-header reads \"{subHeader}\"; it reads \"Statement\"");
                if (rows.ContainsKey("Node ID"))
                    problems.Add($"the statement node's General section has a \"Node ID\" row reading \"{rows["Node ID"]}\"");
                if (PanelTexts(control).Contains("-1", StringComparer.Ordinal))
                    problems.Add("the statement node's panel shows -1 somewhere");

                var copied = CopyAllText(control).Split(new[] { "\r\n", "\n" }, StringSplitOptions.None);
                if (copied.Length < 2 || copied[1] != "Statement")
                    problems.Add($"the statement node's copy-all text has \"{(copied.Length < 2 ? "" : copied[1])}\" on its second line; it has \"Statement\"");
                if (copied.Any(line => line.TrimStart().StartsWith("Node ID", StringComparison.Ordinal)))
                    problems.Add("the statement node's copy-all text has a Node ID line");
            }
            finally
            {
                control.Cleanup();
            }
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(3)]
    public void AnOperatorsPanel_StillReadsItsNodeId_AndHasTheRow(int nodeId)
    {
        var problems = new List<string>();
        StaTestThread.Run(async () =>
        {
            var control = NewControl();
            try
            {
                await control.LoadPlan(Plan(), "plan");

                ClickNode(control, nodeId);
                var rows = PanelRows(control);
                var expected = $"Node ID: {nodeId}";
                var subHeader = Named<TextBlock>(control, "PropertiesSubHeader").Text;
                if (subHeader != expected)
                    problems.Add($"the operator's sub-header reads \"{subHeader}\"; it reads \"{expected}\"");
                if (!rows.TryGetValue("Node ID", out var row))
                    problems.Add("the operator's General section has no \"Node ID\" row");
                else if (row != $"{nodeId}")
                    problems.Add($"the operator's \"Node ID\" row reads \"{row}\"; it reads \"{nodeId}\"");

                var copied = CopyAllText(control).Split(new[] { "\r\n", "\n" }, StringSplitOptions.None);
                if (copied.Length < 2 || copied[1] != expected)
                    problems.Add($"the operator's copy-all text has \"{(copied.Length < 2 ? "" : copied[1])}\" on its second line; it has \"{expected}\"");
            }
            finally
            {
                control.Cleanup();
            }
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>Selects a node as a click on its canvas border does: the border's own mouse-up handler runs.</summary>
    private static void ClickNode(PlanViewerControl control, int nodeId)
    {
        var borders = Named<Canvas>(control, "PlanCanvas").Children.OfType<Border>()
            .Where(b => b.Tag is PlanNode node && node.NodeId == nodeId).ToList();
        Assert.True(borders.Count == 1, $"expected one canvas node with NodeId {nodeId}, found {borders.Count}");
        var border = borders[0];
        border.RaiseEvent(new MouseButtonEventArgs(Mouse.PrimaryDevice, 0, MouseButton.Left) { RoutedEvent = UIElement.MouseLeftButtonUpEvent, Source = border });
    }

    /// <summary>The panel's rows by label: each is a Grid of a label TextBlock and a value TextBox inside a section's Expander.</summary>
    private static Dictionary<string, string> PanelRows(PlanViewerControl control)
    {
        var content = Named<Panel>(control, "PropertiesContent");
        var rows = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var grid in content.Children.OfType<Expander>().Select(e => e.Content).OfType<Panel>().SelectMany(p => p.Children.OfType<Grid>()))
        {
            var label = grid.Children.OfType<TextBlock>().FirstOrDefault()?.Text;
            var text = grid.Children.OfType<TextBox>().FirstOrDefault()?.Text;
            if (label is not null && text is not null)
                rows[label] = text;
        }

        Assert.True(rows.Count > 0, "the Properties panel rendered no rows");
        return rows;
    }

    /// <summary>Every text the panel shows: the sub-header, and each TextBlock and TextBox under the panel's content, section headers and rows alike.</summary>
    private static List<string> PanelTexts(PlanViewerControl control)
    {
        var texts = new List<string> { Named<TextBlock>(control, "PropertiesSubHeader").Text };
        foreach (var element in LogicalDescendants(Named<Panel>(control, "PropertiesContent")))
        {
            if (element is TextBlock block)
                texts.Add(block.Text);
            else if (element is TextBox box)
                texts.Add(box.Text);
        }

        return texts;
    }

    private static IEnumerable<DependencyObject> LogicalDescendants(DependencyObject root)
    {
        foreach (var child in LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>())
        {
            yield return child;
            foreach (var descendant in LogicalDescendants(child))
                yield return descendant;
        }
    }

    /// <summary>What the panel's "Copy all properties" item puts on the clipboard, read from the control's own builder.</summary>
    private static string CopyAllText(PlanViewerControl control)
    {
        var build = typeof(PlanViewerControl).GetMethod("BuildPropertiesText", Instance);
        Assert.True(build is not null, "PlanViewerControl.BuildPropertiesText no longer exists under that name - this test's reflection anchor moved.");
        return (string)build!.Invoke(control, null)!;
    }

    private static T Named<T>(PlanViewerControl control, string name) where T : class
    {
        var element = control.FindName(name) as T;
        Assert.True(element is not null, $"the plan viewer has no {name} - the element moved");
        return element!;
    }

    /// <summary>A plan viewer carrying the Viewer's Dark theme in its own resources, so its brushes resolve without
    /// touching the application-scope theme.</summary>
    private static PlanViewerControl NewControl()
    {
        var control = new PlanViewerControl();
        control.Resources.MergedDictionaries.Add(new ResourceDictionary
        {
            Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
        });
        return control;
    }

    /// <summary>One SELECT statement over a Compute Scalar (NodeId 0) and the Table Scan beneath it (NodeId 3).</summary>
    private static string Plan() =>
        $"<ShowPlanXML xmlns=\"{Ns}\" Version=\"1.564\" Build=\"16.0.4000.1\"><BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"SELECT 1 FROM dbo.t\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"0.02\" StatementEstRows=\"4\" QueryHash=\"0x0000000000000001\" QueryPlanHash=\"0x0000000000000001\">"
        + $"<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"100\">{ComputeScalar(0, Scan(3))}</QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    private static string ComputeScalar(int nodeId, string child) =>
        RelOp(nodeId, "Compute Scalar", "1", "0.0033", $"<ComputeScalar><DefinedValues/>{child}</ComputeScalar>");

    private static string Scan(int nodeId) =>
        RelOp(nodeId, "Table Scan", "1", "0.0032",
            $"<TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/><Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t{nodeId}]\" IndexKind=\"Heap\" Storage=\"RowStore\"/></TableScan>");

    private static string RelOp(int nodeId, string op, string rows, string cost, string operatorElement) =>
        $"<RelOp NodeId=\"{nodeId}\" PhysicalOp=\"{op}\" LogicalOp=\"{op}\" EstimateRows=\"{rows}\" EstimateIO=\"0\" EstimateCPU=\"0.0001\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"{cost}\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><OutputList/>{operatorElement}</RelOp>";
}
