/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The plan fixture and edit helpers shared by <see cref="CappedCostTests"/> and
/// <see cref="NestedLoopsInnerCheckTests"/>. The fixture is PerformanceStudio's
/// <c>capped-key-lookup-cost.sqlplan</c>, copied byte for byte: the CROSS APPLY ... TOP (2) over 100
/// employees repro, an estimated plan.
/// </summary>
internal static class CappedCostPlans
{
    public const string Fixture = "capped-key-lookup-cost.sqlplan";

    public static string FixtureText() =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", Fixture))
            .Replace("encoding=\"utf-16\"", "encoding=\"utf-8\"", StringComparison.Ordinal);

    /// <summary>The fixture text with each (old, new) edit applied once, in order. An edit that matches nothing fails the test.</summary>
    public static string VariantXml(params (string Old, string New)[] edits)
    {
        var text = FixtureText();
        foreach (var (oldText, newText) in edits)
        {
            Assert.Contains(oldText, text, StringComparison.Ordinal);
            var index = text.IndexOf(oldText, StringComparison.Ordinal);
            text = text.Remove(index, oldText.Length).Insert(index, newText);
        }

        return text;
    }

    public static ParsedPlan Analyzed(string xml, AnalyzerConfig? config = null)
    {
        var plan = ShowPlanParser.Parse(xml);
        PlanAnalysisPipeline.Run(plan, config, null, default);
        return plan;
    }

    public static ParsedPlan Variant(params (string Old, string New)[] edits) => Analyzed(VariantXml(edits));

    public static PlanStatement FirstStatement(ParsedPlan plan) => plan.Batches.SelectMany(b => b.Statements).First();

    public static IEnumerable<PlanNode> AllNodes(PlanNode node)
    {
        yield return node;
        foreach (var child in node.Children)
            foreach (var descendant in AllNodes(child))
                yield return descendant;
    }

    public static PlanNode Node(ParsedPlan plan, int nodeId) =>
        AllNodes(FirstStatement(plan).RootNode!).Single(n => n.NodeId == nodeId);

    /// <summary>Every warning of the type on any operator of the first statement.</summary>
    public static List<PlanWarning> WarningsOfType(ParsedPlan plan, string warningType) =>
        AllNodes(FirstStatement(plan).RootNode!).SelectMany(n => n.Warnings).Where(w => w.WarningType == warningType).ToList();
}

/// <summary>
/// PerformanceStudio#741 ported (PerformanceStudio#742): SQL Server lowers any operator's subtree cost to
/// the statement cost, so the key lookup at node 7 shows 0.998834 (the statement) above its parent's
/// 0.994586. Its real cost is unknown and larger, and its parent, which subtracts that subtree, cannot tell
/// its own cost either. The cases mirror Studio's CappedCostTests, with the MCP ranking asserted through
/// <see cref="McpPlanAnalysisFormatter"/>'s <c>top_operators</c>, which is where Darling and Lite rank
/// operators.
/// </summary>
public sealed class CappedCostTests
{
    private const string CappedNote = "subtree cost capped at the statement cost: own cost unknown and larger";
    private const string ParentNote = "unknown, the subtree cost of child node 7 is capped at the statement cost";
    private const string Rebinds398 = "EstimateRebinds=\"398\"";
    private const string Node7Cost = "EstimatedTotalSubtreeCost=\"0.998834\" TableCardinality";

    private static JsonElement Statement(JsonDocument document) =>
        document.RootElement.GetProperty("statements")[0];

    private static JsonDocument Analyze(string xml) =>
        JsonDocument.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(xml, null, "test", null));

    private static List<int> RankedNodeIds(JsonElement statement) =>
        statement.GetProperty("top_operators").EnumerateArray().Select(o => o.GetProperty("node_id").GetInt32()).ToList();

    [Fact]
    public void CappedLookup_IsCapped_AndItsParentIsUnknownWithTheChildId()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());

        var lookup = CappedCostPlans.Node(plan, 7);
        Assert.True(lookup.CostCapped);
        Assert.Null(lookup.CappedChildNodeId);
        Assert.True(lookup.OperatorCostUnknown);
        Assert.Equal(0, lookup.CostPercent);
        Assert.Equal(0, lookup.EstimatedOperatorCost);
        Assert.False(lookup.IsExpensive);

        var parent = CappedCostPlans.Node(plan, 3);
        Assert.False(parent.CostCapped);
        Assert.Equal(7, parent.CappedChildNodeId);
        Assert.True(parent.OperatorCostUnknown);
        Assert.Equal(0, parent.CostPercent);
        Assert.Equal(0, parent.EstimatedOperatorCost);
    }

    [Fact]
    public void Root_AtTheStatementCost_IsNotCapped_AndNeitherIsTheSyntheticStatementNode()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());
        var synthetic = CappedCostPlans.FirstStatement(plan).RootNode!;

        Assert.Equal(-1, synthetic.NodeId);
        Assert.False(synthetic.CostCapped);
        Assert.Null(synthetic.CappedChildNodeId);

        var root = CappedCostPlans.Node(plan, 0);
        Assert.False(root.CostCapped);
        Assert.Null(root.CappedChildNodeId);
        Assert.False(root.OperatorCostUnknown);
        // Only the capped lookup and its parent are unknown. Every other operator keeps its cost.
        Assert.Equal(
            new[] { 3, 7 },
            CappedCostPlans.AllNodes(synthetic).Where(n => n.OperatorCostUnknown).Select(n => n.NodeId).OrderBy(i => i));
    }

    [Fact]
    public void NodeThatOnlyEqualsItsParent_IsNotCapped()
    {
        // Same cost as the statement, but the parent costs the same: nothing was lowered below it.
        var plan = CappedCostPlans.Variant(
            ("EstimatedTotalSubtreeCost=\"0.994586\"", "EstimatedTotalSubtreeCost=\"0.998834\""),
            ("EstimatedTotalSubtreeCost=\"0.994606\"", "EstimatedTotalSubtreeCost=\"0.998834\""));

        Assert.DoesNotContain(CappedCostPlans.AllNodes(CappedCostPlans.FirstStatement(plan).RootNode!), n => n.OperatorCostUnknown);
    }

    [Fact]
    public void RoundingInTheLastPrintedDigit_StillCounts_AsCapped()
    {
        var plan = CappedCostPlans.Variant((Node7Cost, "EstimatedTotalSubtreeCost=\"0.998835\" TableCardinality"));

        Assert.True(CappedCostPlans.Node(plan, 7).CostCapped);
        Assert.Equal(7, CappedCostPlans.Node(plan, 3).CappedChildNodeId);
    }

    [Fact]
    public void NodeCheaperThanTheStatement_IsNeverCapped()
    {
        var plan = CappedCostPlans.Variant((Node7Cost, "EstimatedTotalSubtreeCost=\"0.99\" TableCardinality"));

        Assert.DoesNotContain(CappedCostPlans.AllNodes(CappedCostPlans.FirstStatement(plan).RootNode!), n => n.OperatorCostUnknown);
        Assert.True(CappedCostPlans.Node(plan, 7).CostPercent > 0);
    }

    [Fact]
    public void CostNoteTexts_AreTheOnesEverySurfaceShares()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());
        var capped = CappedCostPlans.Node(plan, 7);
        var parent = CappedCostPlans.Node(plan, 3);
        var known = CappedCostPlans.Node(plan, 5);

        Assert.Equal(CappedNote, OperatorCostNote.Capped);
        Assert.Equal("unknown", OperatorCostNote.Unknown);

        Assert.Equal(CappedNote, OperatorCostNote.For(capped));
        Assert.Equal(ParentNote, OperatorCostNote.For(parent));
        Assert.Null(OperatorCostNote.For(known));

        Assert.Equal("unknown", OperatorCostNote.CostRowValue(capped));
        Assert.Equal(ParentNote, OperatorCostNote.CostRowValue(parent));
        Assert.Null(OperatorCostNote.CostRowValue(known));

        Assert.Equal($"0.9988 ({CappedNote})", OperatorCostNote.WithSubtreeNote("0.9988", capped));
        Assert.Equal("0.9946", OperatorCostNote.WithSubtreeNote("0.9946", parent));

        Assert.Equal(CappedNote, OperatorCostNote.NotRankedReason(capped));
        Assert.Equal("child node 7 is capped, so subtracting it tells nothing", OperatorCostNote.NotRankedReason(parent));
        Assert.Null(OperatorCostNote.NotRankedReason(known));
    }

    [Fact]
    public void TopOperators_DoNotRankTheCappedNodeOrItsParent_AndListThemApart()
    {
        using var document = Analyze(CappedCostPlans.FixtureText());
        var statement = Statement(document);

        Assert.Equal("cost_percent (optimizer estimate)", statement.GetProperty("operators_ranked_by").GetString());

        var ranked = RankedNodeIds(statement);
        Assert.DoesNotContain(7, ranked);
        Assert.DoesNotContain(3, ranked);
        Assert.Contains(5, ranked);
        Assert.Equal(5, ranked.Count);
        Assert.Equal(5, statement.GetProperty("operators_returned").GetInt32());
        Assert.Equal(7, statement.GetProperty("total_operators").GetInt32());
        Assert.False(statement.GetProperty("truncated").GetBoolean());

        var unranked = statement.GetProperty("not_ranked_cost_unknown").EnumerateArray().ToList();
        Assert.Equal(new[] { 3, 7 }, unranked.Select(o => o.GetProperty("node_id").GetInt32()).OrderBy(i => i));
        var lookup = unranked.Single(o => o.GetProperty("node_id").GetInt32() == 7);
        Assert.Equal(CappedNote, lookup.GetProperty("reason").GetString());
        Assert.Equal("Clustered Index Seek", lookup.GetProperty("logical_op").GetString());
        Assert.Equal(
            "child node 7 is capped, so subtracting it tells nothing",
            unranked.Single(o => o.GetProperty("node_id").GetInt32() == 3).GetProperty("reason").GetString());
    }

    [Fact]
    public void TopOperators_RowsCarryNoCostNote_WhenTheCostIsKnown()
    {
        using var document = Analyze(CappedCostPlans.FixtureText());

        foreach (var row in Statement(document).GetProperty("top_operators").EnumerateArray())
            Assert.False(row.TryGetProperty("cost_note", out _), $"node {row.GetProperty("node_id").GetInt32()} has a known cost");
    }

    [Fact]
    public void AnEstimatedPlanWithoutACap_OmitsBothKeys_AndRanksEveryOperator()
    {
        using var document = Analyze(CappedCostPlans.VariantXml((Node7Cost, "EstimatedTotalSubtreeCost=\"0.99\" TableCardinality")));
        var statement = Statement(document);

        Assert.False(statement.TryGetProperty("not_ranked_cost_unknown", out _));
        Assert.Equal(7, RankedNodeIds(statement).Count);
        Assert.Contains(7, RankedNodeIds(statement));
        foreach (var row in statement.GetProperty("top_operators").EnumerateArray())
            Assert.False(row.TryGetProperty("cost_note", out _));
    }

    [Fact]
    public void AnActualPlan_RanksByOwnTime_ListsNothingApart_AndKeepsTheCostNoteOnTheRows()
    {
        // A runtime counter on node 7 makes the plan an actual one: every operator has an own time, so the
        // ranking is by self_elapsed_ms and nothing is unranked. The capped cost is still no measurement.
        const string counters = "<RunTimeInformation><RunTimeCountersPerThread Thread=\"0\" ActualRows=\"200\" ActualExecutions=\"100\" ActualElapsedms=\"5\" ActualCPUms=\"5\" /></RunTimeInformation>";
        using var document = Analyze(CappedCostPlans.VariantXml(("<IndexScan Lookup=\"true\" Ordered=\"1\"", counters + "<IndexScan Lookup=\"true\" Ordered=\"1\"")));
        var statement = Statement(document);

        Assert.Equal("self_elapsed_ms", statement.GetProperty("operators_ranked_by").GetString());
        Assert.False(statement.TryGetProperty("not_ranked_cost_unknown", out _));
        Assert.Contains(7, RankedNodeIds(statement));

        var rows = statement.GetProperty("top_operators").EnumerateArray().ToList();
        Assert.Equal(CappedNote, rows.Single(o => o.GetProperty("node_id").GetInt32() == 7).GetProperty("cost_note").GetString());
        Assert.Equal(ParentNote, rows.Single(o => o.GetProperty("node_id").GetInt32() == 3).GetProperty("cost_note").GetString());
        Assert.False(rows.Single(o => o.GetProperty("node_id").GetInt32() == 5).TryGetProperty("cost_note", out _));
    }

    [Fact]
    public void KeyLookup_OfACappedNode_StaysWarning_AndClaimsNoBenefit()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());
        var lookup = Assert.Single(CappedCostPlans.WarningsOfType(plan, "Key Lookup"));

        Assert.Equal(PlanWarningSeverity.Warning, lookup.Severity);
        Assert.Null(lookup.MaxBenefitPercent);
    }

    [Fact]
    public void KeyLookup_BelowTheCap_KeepsItsCostGradeAndBenefit()
    {
        var plan = CappedCostPlans.Variant((Node7Cost, "EstimatedTotalSubtreeCost=\"0.99\" TableCardinality"));
        var lookup = Assert.Single(CappedCostPlans.WarningsOfType(plan, "Key Lookup"));

        Assert.Equal(PlanWarningSeverity.Warning, lookup.Severity);
        Assert.NotNull(lookup.MaxBenefitPercent);
    }

    [Fact]
    public void EstimateExecutions_WinsWhenTheAttributeIsPresent()
    {
        var plan = CappedCostPlans.Variant((Rebinds398, Rebinds398 + " EstimateExecutions=\"200\""));
        var lookup = CappedCostPlans.Node(plan, 7);

        Assert.Equal(200, lookup.EstimateExecutions);
        Assert.Equal(200, RowEstimateHelper.GetEstimatedExecutions(lookup));
    }

    [Fact]
    public void EstimatedExecutions_FallBackToRebindsPlusRewindsPlusOne()
    {
        var plan = CappedCostPlans.Analyzed(CappedCostPlans.FixtureText());

        Assert.Equal(0, CappedCostPlans.Node(plan, 7).EstimateExecutions);
        Assert.Equal(399, RowEstimateHelper.GetEstimatedExecutions(CappedCostPlans.Node(plan, 7)));
        Assert.Equal(100, RowEstimateHelper.GetEstimatedExecutions(CappedCostPlans.Node(plan, 5)));
    }
}
