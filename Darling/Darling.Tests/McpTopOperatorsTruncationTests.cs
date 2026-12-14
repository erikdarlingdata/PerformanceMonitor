/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The plan tools' <c>truncated</c> flag says whether the <c>top_operators</c> cut dropped a ranked operator. An estimated plan lists
/// its cost-unknown operators apart (PerformanceStudio#741), so they are never ranked and never cut: the flag compares the ranked
/// count, not the total, with <see cref="McpPlanAnalysisFormatter.TopOperatorCap"/>. The plan is generated here, a chain of Compute
/// Scalar operators in which node 2 is capped at the statement cost, so node 2 and its parent node 1 are cost-unknown. The synthetic
/// statement node counts toward <c>total_operators</c>. The test reads only the tool's JSON.
/// </summary>
public sealed class McpTopOperatorsTruncationTests
{
    private const int Cap = McpPlanAnalysisFormatter.TopOperatorCap;

    /// <summary>
    /// Node 0 costs the statement. Node 1 costs 0.9 and node 2 costs the statement again, so node 2 is capped and node 1, which
    /// subtracts it, cannot tell its own cost. Every later node costs a little less than the one above it.
    /// </summary>
    private static string ChainPlan(int realOperators)
    {
        static string Cost(int node) => (node switch { 0 => 1.0, 1 => 0.9, 2 => 1.0, _ => 0.8 - 0.01 * (node - 3) }).ToString("0.0000", CultureInfo.InvariantCulture);

        var xml = new StringBuilder();
        xml.Append("<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4250.1\"><BatchSequence><Batch><Statements>");
        xml.Append("<StmtSimple StatementText=\"SELECT 1\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1.0000\" StatementEstRows=\"1\" StatementOptmLevel=\"FULL\" CardinalityEstimationModelVersion=\"160\">");
        xml.Append("<QueryPlan DegreeOfParallelism=\"1\" CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"64\">");
        for (var node = 0; node < realOperators; node++)
        {
            xml.Append(CultureInfo.InvariantCulture, $"<RelOp NodeId=\"{node}\" PhysicalOp=\"Compute Scalar\" LogicalOp=\"Compute Scalar\" EstimateRows=\"1\" EstimateIO=\"0\" EstimateCPU=\"0\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"{Cost(node)}\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><ComputeScalar><DefinedValues />");
        }

        for (var node = 0; node < realOperators; node++)
        {
            xml.Append("</ComputeScalar></RelOp>");
        }

        xml.Append("</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>");
        return xml.ToString();
    }

    private static void AssertCut(int realOperators, int expectedRanked, bool expectedTruncated)
    {
        using var document = JsonDocument.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(ChainPlan(realOperators), null, "test", null));
        var statement = document.RootElement.GetProperty("statements")[0];

        Assert.Equal("cost_percent (optimizer estimate)", statement.GetProperty("operators_ranked_by").GetString());
        Assert.Equal(Cap, statement.GetProperty("operators_cap").GetInt32());

        // The synthetic statement node is in the total. Nodes 1 and 2 are cost-unknown and listed apart.
        Assert.Equal(realOperators + 1, statement.GetProperty("total_operators").GetInt32());
        Assert.Equal(new[] { 1, 2 }, statement.GetProperty("not_ranked_cost_unknown").EnumerateArray().Select(o => o.GetProperty("node_id").GetInt32()).OrderBy(i => i));

        var returned = statement.GetProperty("operators_returned").GetInt32();
        Assert.Equal(System.Math.Min(expectedRanked, Cap), returned);
        Assert.Equal(returned, statement.GetProperty("top_operators").GetArrayLength());
        Assert.Equal(expectedTruncated, statement.GetProperty("truncated").GetBoolean());
    }

    [Fact]
    public void MoreOperatorsThanTheCap_ButFewerRankedThanTheCap_IsNotTruncated()
    {
        // Cap + 1 operators in all, Cap - 1 of them ranked: nothing ranked was cut.
        AssertCut(realOperators: Cap, expectedRanked: Cap - 1, expectedTruncated: false);
    }

    [Fact]
    public void ExactlyTheCapRanked_AmongMoreOperators_IsNotTruncated()
    {
        // Cap + 2 operators in all, exactly Cap of them ranked, and every one of the Cap is returned.
        AssertCut(realOperators: Cap + 1, expectedRanked: Cap, expectedTruncated: false);
    }

    [Fact]
    public void OneMoreRankedThanTheCap_IsTruncated_AndReturnsTheCap()
    {
        AssertCut(realOperators: Cap + 2, expectedRanked: Cap + 1, expectedTruncated: true);
    }
}
