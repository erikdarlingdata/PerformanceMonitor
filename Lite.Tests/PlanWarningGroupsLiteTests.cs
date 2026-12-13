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
using System.Text;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11486 - the plan-analysis reply groups copies of one finding (same type, severity, message and origin nodes) into
/// one <c>warnings</c> entry with a <c>count</c>, counts groups in <c>warning_count</c> and copies in
/// <c>warning_occurrences</c>, and is held to the 32 KB response budget by leaving off the lowest-severity warning
/// groups first (then, last, trailing statements). The plans are built here: a Compute Scalar node whose defined
/// values each reference a scalar UDF is the shape that makes the analyzer emit one "Scalar UDF" warning per reference.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PlanWarningGroupsLiteTests
{
    private static string UdfValue(int column, string function) =>
        $"<DefinedValue><ColumnReference Column=\"Expr{column}\"/><ScalarOperator ScalarString=\"[dbo].[{function}]()\">" +
        $"<UserDefinedFunction FunctionName=\"[dbo].[{function}]\"/></ScalarOperator></DefinedValue>";

    private static string RelOpStart(int nodeId, string op) =>
        $"<RelOp NodeId=\"{nodeId}\" PhysicalOp=\"{op}\" LogicalOp=\"{op}\" EstimateRows=\"1\" EstimateIO=\"0\" EstimateCPU=\"0.0001\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"0.0032\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><OutputList/>";

    private static string ConstantScan(int nodeId) => RelOpStart(nodeId, "Constant Scan") + "<ConstantScan/></RelOp>";

    /// <summary>A Compute Scalar at <paramref name="nodeId"/> whose defined values reference <paramref name="functions"/> once each, over <paramref name="child"/>.</summary>
    private static string ComputeScalar(int nodeId, IEnumerable<string> functions, string child) =>
        RelOpStart(nodeId, "Compute Scalar") + "<ComputeScalar><DefinedValues>" +
        string.Concat(functions.Select((f, i) => UdfValue(i + 1, f))) + "</DefinedValues>" + child + "</ComputeScalar></RelOp>";

    private static string Statement(int id, string text, string relOps) =>
        $"<StmtSimple StatementText=\"{text}\" StatementId=\"{id}\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\" StatementEstRows=\"1\">" +
        $"<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"64\">{relOps}</QueryPlan></StmtSimple>";

    private static string Plan(params string[] statements) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" + string.Concat(statements) + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    private static string OneStatementPlan(string relOps) => Plan(Statement(1, "SELECT dbo.fn_price() FROM dbo.Orders", relOps));

    private static string Reply(string planXml) => McpPlanTools.AnalyzePlanXml(planXml);

    private static List<JsonElement> UdfGroups(JsonElement statement) =>
        statement.GetProperty("warnings").EnumerateArray().Where(w => w.GetProperty("type").GetString() == "Scalar UDF").ToList();

    [Fact]
    public void OneUdfReferencedFromAHundredExpressions_IsOneGroupWithCountOneHundred()
    {
        var plan = OneStatementPlan(ComputeScalar(0, Enumerable.Repeat("fn_price", 100), ConstantScan(1)));

        using var doc = JsonDocument.Parse(Reply(plan));
        var statement = Assert.Single(doc.RootElement.GetProperty("statements").EnumerateArray());

        var group = Assert.Single(UdfGroups(statement));
        Assert.Equal(100, group.GetProperty("count").GetInt32());
        Assert.Equal(new[] { 0 }, group.GetProperty("origin_node_ids").EnumerateArray().Select(n => n.GetInt32()).ToArray());
        Assert.Equal(1, statement.GetProperty("warning_count").GetInt32());
        Assert.Equal(100, statement.GetProperty("warning_occurrences").GetInt32());
        Assert.Equal(1, doc.RootElement.GetProperty("total_warnings").GetInt32());
        Assert.Equal(100, doc.RootElement.GetProperty("total_warning_occurrences").GetInt32());
        Assert.False(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("budget_note").ValueKind);
    }

    [Fact]
    public void TheSameWarningTextOnTwoOriginNodeSets_IsTwoGroups()
    {
        /* Node 0 and node 1 each reference fn_price twice: the type, severity and message match, the origin nodes do not. */
        var plan = OneStatementPlan(ComputeScalar(0, new[] { "fn_price", "fn_price" }, ComputeScalar(1, new[] { "fn_price", "fn_price" }, ConstantScan(2))));

        using var doc = JsonDocument.Parse(Reply(plan));
        var statement = Assert.Single(doc.RootElement.GetProperty("statements").EnumerateArray());

        var groups = UdfGroups(statement);
        Assert.Equal(2, groups.Count);
        Assert.Equal(groups[0].GetProperty("message").GetString(), groups[1].GetProperty("message").GetString());
        Assert.All(groups, g => Assert.Equal(2, g.GetProperty("count").GetInt32()));
        var origins = groups.Select(g => Assert.Single(g.GetProperty("origin_node_ids").EnumerateArray()).GetInt32()).OrderBy(n => n).ToArray();
        Assert.Equal(new[] { 0, 1 }, origins);
        Assert.Equal(2, statement.GetProperty("warning_count").GetInt32());
        Assert.Equal(4, statement.GetProperty("warning_occurrences").GetInt32());
    }

    [Fact]
    public void TwoDifferentWarningsOnTheSameNode_AreTwoGroups_InTheOrderOfEachFirstCopy()
    {
        var plan = OneStatementPlan(ComputeScalar(0, new[] { "fn_price", "fn_tax", "fn_price" }, ConstantScan(1)));

        using var doc = JsonDocument.Parse(Reply(plan));
        var statement = Assert.Single(doc.RootElement.GetProperty("statements").EnumerateArray());

        var groups = UdfGroups(statement);
        Assert.Equal(2, groups.Count);
        Assert.Contains("fn_price", groups[0].GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(2, groups[0].GetProperty("count").GetInt32());
        Assert.Contains("fn_tax", groups[1].GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, groups[1].GetProperty("count").GetInt32());
        Assert.Equal(2, statement.GetProperty("warning_count").GetInt32());
        Assert.Equal(3, statement.GetProperty("warning_occurrences").GetInt32());
    }

    [Fact]
    public void AnOverBudgetReply_LeavesOffWarningGroups_FlagsIt_AndKeepsTopOperators()
    {
        var functions = Enumerable.Range(0, 150).Select(i => $"fn_distinct_{i:000}").ToList();
        var plan = OneStatementPlan(ComputeScalar(0, functions, ConstantScan(1)));

        var reply = Reply(plan);
        using var doc = JsonDocument.Parse(reply);
        var statement = Assert.Single(doc.RootElement.GetProperty("statements").EnumerateArray());

        Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes, $"reply is {Encoding.UTF8.GetByteCount(reply):N0} bytes");
        Assert.True(doc.RootElement.GetProperty("budget_truncated").GetBoolean());

        var returned = statement.GetProperty("warnings").GetArrayLength();
        var leftOff = 150 - returned;
        Assert.InRange(returned, 1, 149);
        Assert.Equal(150, statement.GetProperty("warning_count").GetInt32());
        Assert.Equal(150, statement.GetProperty("warning_occurrences").GetInt32());
        Assert.Equal(150, doc.RootElement.GetProperty("total_warnings").GetInt32());
        Assert.Contains($"{leftOff:#,0} warning groups were left off", doc.RootElement.GetProperty("budget_note").GetString(), StringComparison.Ordinal);

        /* The cut takes the last groups of the benefit order: the first group survives. */
        Assert.Contains("fn_distinct_000", statement.GetProperty("warnings")[0].GetProperty("message").GetString(), StringComparison.Ordinal);
        /* The plan's operators (its two RelOps and the statement node) all fit the cap, and all stay. */
        Assert.Equal(statement.GetProperty("total_operators").GetInt32(), statement.GetProperty("top_operators").GetArrayLength());
        Assert.InRange(statement.GetProperty("top_operators").GetArrayLength(), 2, McpPlanAnalysisFormatter.TopOperatorCap);
        Assert.False(string.IsNullOrEmpty(statement.GetProperty("statement_text").GetString()));
    }

    [Fact]
    public void WithNoWarningsLeftToCut_AnOverBudgetReply_LeavesOffTrailingStatements_NotTheFirst()
    {
        var longText = new string('x', 2400);
        var statements = Enumerable.Range(1, 40).Select(i => Statement(i, $"SELECT {i} {longText}", ConstantScan(0))).ToArray();

        var reply = Reply(Plan(statements));
        using var doc = JsonDocument.Parse(reply);

        Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes, $"reply is {Encoding.UTF8.GetByteCount(reply):N0} bytes");
        Assert.True(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        var kept = doc.RootElement.GetProperty("statements").GetArrayLength();
        Assert.InRange(kept, 1, 39);
        Assert.Equal(40, doc.RootElement.GetProperty("statement_count").GetInt32());
        Assert.Contains($"{40 - kept:#,0} of 40 statements were left off", doc.RootElement.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
        Assert.StartsWith("SELECT 1 ", doc.RootElement.GetProperty("statements")[0].GetProperty("statement_text").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void ASmallPlansReply_CarriesTheAnalyzersWarningsInOrder_AndOnlyTheNewKeysAreAdded()
    {
        var plan = OneStatementPlan(ComputeScalar(0, new[] { "fn_price", "fn_tax", "fn_discount" }, ConstantScan(1)));

        /* The analyzer's own warnings for this plan, gathered the way the reply gathers them, in the reply's order. */
        var parsed = ShowPlanParser.Parse(plan, default);
        PlanAnalysisPipeline.Run(parsed, null, null, default);
        var statement = PlanStatements.EnumerateAll(parsed).Single(s => s.RootNode != null);
        var nodes = new List<PlanNode>();
        void Collect(PlanNode n) { nodes.Add(n); foreach (var c in n.Children) Collect(c); }
        Collect(statement.RootNode!);
        var expected = statement.PlanWarnings.Concat(nodes.SelectMany(n => n.Warnings)).OrderByDescending(w => w.MaxBenefitPercent ?? -1).ToList();
        Assert.True(expected.Count >= 3);

        var reply = Reply(plan);
        using var doc = JsonDocument.Parse(reply);
        var stmt = Assert.Single(doc.RootElement.GetProperty("statements").EnumerateArray());
        var actual = stmt.GetProperty("warnings").EnumerateArray().ToList();

        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i].Severity.ToString(), actual[i].GetProperty("severity").GetString());
            Assert.Equal(expected[i].WarningType, actual[i].GetProperty("type").GetString());
            Assert.Equal(expected[i].Message, actual[i].GetProperty("message").GetString());
            Assert.Equal(expected[i].Source.ToString(), actual[i].GetProperty("source").GetString());
            Assert.Equal(expected[i].OriginNodeIds.ToArray(), actual[i].GetProperty("origin_node_ids").EnumerateArray().Select(n => n.GetInt32()).ToArray());
            Assert.Equal(expected[i].IsLegacy, actual[i].GetProperty("is_legacy").GetBoolean());
            Assert.Equal(1, actual[i].GetProperty("count").GetInt32());
            Assert.Equal(
                new[] { "severity", "type", "message", "source", "origin_node_ids", "max_benefit_percent", "is_legacy", "count" },
                actual[i].EnumerateObject().Select(p => p.Name).ToArray());
        }

        Assert.Equal(expected.Count, stmt.GetProperty("warning_count").GetInt32());
        Assert.Equal(expected.Count, stmt.GetProperty("warning_occurrences").GetInt32());
        Assert.Equal(expected.Count(w => w.Severity == PlanWarningSeverity.Critical), stmt.GetProperty("critical_count").GetInt32());
        Assert.Equal(expected.Count, doc.RootElement.GetProperty("total_warning_occurrences").GetInt32());
        Assert.False(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("budget_note").ValueKind);
        Assert.Equal(
            new[] { "server", "source", "identifier", "parse_error", "statement_count", "total_warnings", "total_warning_occurrences", "total_critical", "total_missing_indexes", "budget_truncated", "budget_note", "statements" },
            doc.RootElement.EnumerateObject().Select(p => p.Name).ToArray());
    }
}
