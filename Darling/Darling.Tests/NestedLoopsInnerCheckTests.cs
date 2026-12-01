/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Rule 41, ported from PerformanceStudio's rule 40 (PerformanceStudio#742, where rule 40 is free and here it
/// is the skipped-checks note): the inner input of a Nested Loops should be estimated at about the outer
/// input's rows times the join's own executions. The fixture is the CROSS APPLY ... TOP (2) over 100 employees
/// repro. Node 3 hands node 7 two rows on each of 100 join executions (200), and node 7 is estimated at 399
/// executions, a ratio of 2.00. The cases mirror Studio's NestedLoopsInnerCheckTests.
/// </summary>
public sealed class NestedLoopsInnerCheckTests
{
    private const string WarningType = "Nested Loops Inner Executions";
    private const string Outer5 = "NodeId=\"5\" PhysicalOp=\"Index Seek\" LogicalOp=\"Index Seek\"";
    private const string Rebinds398 = "EstimateRebinds=\"398\"";

    private static readonly (string Old, string New) Outer5NoRebinds = (
        "EstimateRebinds=\"99\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><IndexScan Ordered=\"1\"",
        "EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><IndexScan Ordered=\"1\"");

    private static List<PlanWarning> Rule41(ParsedPlan plan) => CappedCostPlans.WarningsOfType(plan, WarningType);

    [Fact]
    public void WarningTypeConstant_IsTheOneTheRuleEmits()
    {
        Assert.Equal(WarningType, PlanAnalyzer.NestedLoopsInnerExecutionsWarningType);
    }

    [Fact]
    public void FlagsARatioOfTwoAtTheInnerLoop()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());

        var warning = Assert.Single(Rule41(plan));
        Assert.Equal(41, warning.RuleNumber);
        Assert.Equal(PlanWarningSeverity.Info, warning.Severity);
        Assert.Equal(3, Assert.Single(warning.OriginNodeIds));
        Assert.Contains("Inner node 7 (Key Lookup (Clustered))", warning.Message);
        Assert.Contains("outer node 5 (Index Seek)", warning.Message);
        Assert.Contains("399 executions", warning.Message);
        Assert.Contains("200.0 rows", warning.Message);
        Assert.Contains("(2.0 rows × 100 join executions)", warning.Message);
        Assert.Contains("ratio 2.00", warning.Message);
    }

    [Fact]
    public void DoesNotFlagTheOuterLoopAtARatioOfOne()
    {
        // Node 0: 100 outer rows, and the inner Top is estimated at 100 executions. Exactly one
        // warning in the fixture, and it is node 3's.
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());

        Assert.DoesNotContain(CappedCostPlans.Node(plan, 0).Warnings, w => w.WarningType == WarningType);
        Assert.Single(CappedCostPlans.Node(plan, 3).Warnings, w => w.WarningType == WarningType);
        Assert.Single(Rule41(plan));
    }

    [Fact]
    public void NeverCarriesABenefit()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());

        Assert.Null(Assert.Single(Rule41(plan)).MaxBenefitPercent);
    }

    [Fact]
    public void SkipsWhenLessThanOneRowIsExpected()
    {
        var plan = CappedCostPlans.Variant(
            (Outer5 + " EstimateRows=\"2\"", Outer5 + " EstimateRows=\"0.001\""),
            Outer5NoRebinds);

        Assert.Empty(Rule41(plan));
    }

    [Fact]
    public void OuterWithNoReboundsOfItsOwnUsesTheJoinsExecutions()
    {
        // A Compute Scalar under a repeated loop carries EstimateRebinds 0 though the join above it
        // runs 100 times. 2 rows x 100 join executions = 200, and the inner is estimated at 200, so
        // the ratio is 1. Multiplying by the outer's own executions (1) expected 2 rows and flagged
        // a ratio of 100.
        var plan = CappedCostPlans.Variant(
            (Outer5, "NodeId=\"5\" PhysicalOp=\"Compute Scalar\" LogicalOp=\"Compute Scalar\""),
            Outer5NoRebinds,
            (Rebinds398, "EstimateRebinds=\"199\""));

        Assert.Empty(Rule41(plan));
    }

    [Fact]
    public void ConstantScanOuterUnderARepeatedLoopIsNotFlagged()
    {
        var plan = CappedCostPlans.Variant(
            (Outer5, "NodeId=\"5\" PhysicalOp=\"Constant Scan\" LogicalOp=\"Constant Scan\""),
            Outer5NoRebinds);

        Assert.Empty(Rule41(plan));
    }

    [Fact]
    public void MergeIntervalOnEitherSideIsNotFlagged()
    {
        // The plain fixture flags node 3 at ratio 2.00. A Merge Interval on the outer side, or on the
        // inner side, takes the check away.
        Assert.Single(Rule41(CappedCostPlans.Variant()));

        var outer = CappedCostPlans.Variant((Outer5, "NodeId=\"5\" PhysicalOp=\"Merge Interval\" LogicalOp=\"Merge Interval\""));
        Assert.Empty(Rule41(outer));

        // Node 7 is a key lookup, which the parser relabels from its Lookup flag, so the variant
        // clears the flag as well as the operator name.
        var inner = CappedCostPlans.Variant(
            ("NodeId=\"7\" PhysicalOp=\"Clustered Index Seek\" LogicalOp=\"Clustered Index Seek\"",
             "NodeId=\"7\" PhysicalOp=\"Merge Interval\" LogicalOp=\"Merge Interval\""),
            ("<IndexScan Lookup=\"true\" Ordered=\"1\"", "<IndexScan Lookup=\"false\" Ordered=\"1\""));
        Assert.Empty(Rule41(inner));
    }

    [Fact]
    public void AdaptiveJoinIsNotChecked()
    {
        var plan = CappedCostPlans.Variant(("NodeId=\"3\" PhysicalOp=\"Nested Loops\"", "NodeId=\"3\" PhysicalOp=\"Adaptive Join\""));

        Assert.Empty(Rule41(plan));
    }

    [Fact]
    public void EstimateExecutionsOnTheInnerNodeWinsOverRebinds()
    {
        // 2022 CU28 and 2025 CU11 omit EstimateExecutions. When a plan carries it, 200 is the inner
        // node's count and it matches the 200 rows node 3 hands it.
        var plan = CappedCostPlans.Variant((Rebinds398, Rebinds398 + " EstimateExecutions=\"200\""));

        Assert.Empty(Rule41(plan));
    }

    [Fact]
    public void CanBeTurnedOffThroughTheConfig()
    {
        var config = new AnalyzerConfig { Rules = new RulesConfig { Disabled = { 41 } } };
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText(), config);

        Assert.Empty(Rule41(plan));
    }

    [Fact]
    public void DisablingRule40_DoesNotSwitchOffRule41()
    {
        var config = new AnalyzerConfig { Rules = new RulesConfig { Disabled = { 40 } } };
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText(), config);

        Assert.Single(Rule41(plan));
    }

    [Fact]
    public void DisablingBothRule40AndRule41_FlagsNothing()
    {
        var config = new AnalyzerConfig { Rules = new RulesConfig { Disabled = { 40, 41 } } };
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText(), config);

        Assert.Empty(Rule41(plan));
    }
}
