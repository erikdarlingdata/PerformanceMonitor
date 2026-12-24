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
using System.Threading;
using System.Windows.Automation.Peers;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Release walk V10, D20, D21 and D22 in the server tab of Lite and of the Darling Viewer (a copy of Lite's): the four toolbar
/// combos had no name for a screen reader, the Compare box was greyed on most tabs with a tooltip that WPF never shows on a
/// disabled control, the Running Jobs tab with no running job was an empty grid with no words, the plan viewer's operator tooltips
/// could not be read by a screen reader, and two FinOps column headers had no tooltip while their cells did (that one is now checked on the rendered headers, in ThemeLeftoversRenderTests and ViewerThemeLeftoversRenderTests).
/// </summary>
public sealed class ServerTabToolbarAndTooltipsTests
{
    [Fact]
    public void Viewer_CompareToolTip_NamesTheTabsItWorksOn()
    {
        var tip = ViewerServerTab.CompareUnavailableToolTip;

        Assert.Contains("Top Queries", tip, StringComparison.Ordinal);
        Assert.Contains("Top Procedures", tip, StringComparison.Ordinal);
        Assert.Contains("Query Store", tip, StringComparison.Ordinal);
        Assert.DoesNotContain("not available", tip, StringComparison.Ordinal);
    }

    /// <summary>The Viewer's Compare box used to stay enabled on every other tab once the Queries sub-tab had been on a supported one.</summary>
    [Theory]
    [InlineData(ViewerServerTab.QueriesInnerTabIndex, 3, true)]
    [InlineData(ViewerServerTab.QueriesInnerTabIndex, 4, true)]
    [InlineData(ViewerServerTab.QueriesInnerTabIndex, 5, true)]
    [InlineData(ViewerServerTab.QueriesInnerTabIndex, 0, false)]
    [InlineData(ViewerServerTab.QueriesInnerTabIndex, 9, false)]
    [InlineData(0, 3, false)]
    [InlineData(1, 3, false)]
    [InlineData(ViewerServerTab.QueriesInnerTabIndex + 1, 4, false)]
    public void Viewer_CompareWorksOnlyOnTheThreeQueriesGrids(int innerTab, int queriesSubTab, bool expected)
    {
        Assert.Equal(expected, ViewerServerTab.IsComparisonSupported(innerTab, queriesSubTab));
    }

    private static PlanNode Scan() => new()
    {
        PhysicalOp = "Clustered Index Scan",
        LogicalOp = "Clustered Index Scan",
        CostPercent = 62,
        EstimatedOperatorCost = 1.5,
        EstimatedTotalSubtreeCost = 2.5,
        EstimateRows = 1200,
        ObjectName = "Orders",
        Warnings = { new PlanWarning { WarningType = "Missing Index", Message = "An index would help." } },
    };

    [Fact]
    public void PlanOperatorBox_ExposesItsTooltipSummaryToAScreenReader()
    {
        var node = Scan();

        var (name, help, isControl) = StaTestThread.Run(() =>
        {
            var box = new PlanNodeBorder();
            System.Windows.Automation.AutomationProperties.SetName(box, PlanNodeBorder.OperatorName(node));
            System.Windows.Automation.AutomationProperties.SetHelpText(box, PlanNodeBorder.Summary(node, null));
            var peer = UIElementAutomationPeer.CreatePeerForElement(box);
            Assert.NotNull(peer);
            return (peer.GetName(), peer.GetHelpText(), peer.IsControlElement());
        });

        Assert.Equal("Clustered Index Scan", name);
        Assert.True(isControl);
        Assert.Contains("62%", help, StringComparison.Ordinal);
        Assert.Contains("Estimated rows", help, StringComparison.Ordinal);
        Assert.Contains("Orders", help, StringComparison.Ordinal);
        Assert.Contains("1 warning: Missing Index", help, StringComparison.Ordinal);
    }

    [Fact]
    public void PlanOperatorSummary_PrefersActualRows_AndListsEachWarningTypeOnce()
    {
        var node = Scan();
        node.HasActualStats = true;
        node.ActualRows = 40;
        node.ActualExecutions = 3;
        var warnings = new List<PlanWarning>
        {
            new() { WarningType = "Spill" },
            new() { WarningType = "Spill" },
            new() { WarningType = "Implicit Conversion" },
        };

        var text = PlanNodeBorder.Summary(node, warnings);

        Assert.Contains("actual rows 40", text, StringComparison.Ordinal);
        Assert.Contains("actual executions 3", text, StringComparison.Ordinal);
        Assert.Contains("3 warnings: Spill, Implicit Conversion.", text, StringComparison.Ordinal);
    }
}
