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
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11486 - the plan-analysis reply groups copies of one finding (same type, severity, message and origin nodes) into
/// one <c>warnings</c> entry with a <c>count</c>, counts groups in <c>warning_count</c> and copies in
/// <c>warning_occurrences</c>, and is held to the 32 KB response budget by leaving off the lowest-severity warning
/// groups first. Statements that do not all fit are paged (#12847). The plans are built here: a Compute Scalar node whose defined
/// values each reference a scalar UDF is the shape that makes the analyzer emit one "Scalar UDF" warning per reference.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PlanWarningGroupsLiteTests
{
    private static string UdfValue(int column, string function) =>
        $"<DefinedValue><ColumnReference Column=\"Expr{column}\"/><ScalarOperator ScalarString=\"[dbo].[{function}]()\">" +
        $"<UserDefinedFunction FunctionName=\"[dbo].[{function}]\"/></ScalarOperator></DefinedValue>";

    internal static string RelOpStart(int nodeId, string op) =>
        $"<RelOp NodeId=\"{nodeId}\" PhysicalOp=\"{op}\" LogicalOp=\"{op}\" EstimateRows=\"1\" EstimateIO=\"0\" EstimateCPU=\"0.0001\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"0.0032\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><OutputList/>";

    internal static string ConstantScan(int nodeId) => RelOpStart(nodeId, "Constant Scan") + "<ConstantScan/></RelOp>";

    /// <summary>A Compute Scalar at <paramref name="nodeId"/> whose defined values reference <paramref name="functions"/> once each, over <paramref name="child"/>.</summary>
    internal static string ComputeScalar(int nodeId, IEnumerable<string> functions, string child) =>
        RelOpStart(nodeId, "Compute Scalar") + "<ComputeScalar><DefinedValues>" +
        string.Concat(functions.Select((f, i) => UdfValue(i + 1, f))) + "</DefinedValues>" + child + "</ComputeScalar></RelOp>";

    internal static string Statement(int id, string text, string relOps) =>
        $"<StmtSimple StatementText=\"{text}\" StatementId=\"{id}\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\" StatementEstRows=\"1\">" +
        $"<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"64\">{relOps}</QueryPlan></StmtSimple>";

    internal static string Plan(params string[] statements) =>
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
        Assert.Equal(0, statement.GetProperty("critical_count").GetInt32());

        // The same hundred copies as a Critical finding (rule 6 overridden): critical_count counts the group, like warning_count.
        var overridden = new AnalyzerConfig { Rules = new RulesConfig { SeverityOverrides = { [6] = "Critical" } } };
        using var criticalDoc = JsonDocument.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(plan, null, "test", null, overridden));
        var criticalStatement = Assert.Single(criticalDoc.RootElement.GetProperty("statements").EnumerateArray());
        var criticalGroup = Assert.Single(UdfGroups(criticalStatement));
        Assert.Equal("Critical", criticalGroup.GetProperty("severity").GetString());
        Assert.Equal(100, criticalGroup.GetProperty("count").GetInt32());
        Assert.Equal(1, criticalStatement.GetProperty("critical_count").GetInt32());
        Assert.Equal(1, criticalStatement.GetProperty("warning_count").GetInt32());
        Assert.Equal(100, criticalStatement.GetProperty("warning_occurrences").GetInt32());
        Assert.Equal(1, criticalDoc.RootElement.GetProperty("total_critical").GetInt32());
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

    /// <summary>The groups of the cut-order reply: statement, id, severity and max_benefit_percent (null for an unscored finding).</summary>
    private static readonly (int Statement, char Id, string Severity, double? Benefit)[] CutOrderGroups =
    {
        (0, 'A', "Critical", 10), (0, 'B', "Info", 5), (0, 'C', "Warning", 5),
        (1, 'D', "Warning", 40), (1, 'E', "Info", 70), (1, 'F', "Critical", null),
        (2, 'G', "Info", 20), (2, 'H', "Warning", 90), (2, 'I', "Critical", 90),
    };

    /// <summary>
    /// The ids of <see cref="CutOrderGroups"/> in the order a cut leaves them off: lowest severity first, within a severity the
    /// lowest max_benefit_percent first (an unscored finding is the lowest), then the latest statement, then the latest group.
    /// </summary>
    private const string CutOrder = "BGECDHFAI";

    /// <summary>A reply of three statements holding every <see cref="CutOrderGroups"/> entry except the ids in <paramref name="leftOff"/>, each message padded to about 800 bytes.</summary>
    private static JsonObject CutOrderReply(string leftOff)
    {
        var statements = new JsonArray();
        for (var s = 0; s < 3; s++)
        {
            var warnings = new JsonArray();
            foreach (var g in CutOrderGroups.Where(d => d.Statement == s && !leftOff.Contains(d.Id, StringComparison.Ordinal)))
            {
                warnings.Add(new JsonObject
                {
                    ["severity"] = g.Severity,
                    ["type"] = "Test Finding",
                    ["message"] = g.Id + new string('x', 800),
                    ["max_benefit_percent"] = g.Benefit,
                    ["count"] = 1
                });
            }

            statements.Add(new JsonObject { ["statement_text"] = "SELECT 1", ["warnings"] = warnings });
        }

        return new JsonObject { ["budget_truncated"] = false, ["budget_note"] = null, ["statements"] = statements };
    }

    [Fact]
    public void AnOverBudgetReply_LeavesOffLowestSeverityFirst_ThenLowestBenefit_ThenLatestStatement()
    {
        for (var leftOff = 1; leftOff < CutOrder.Length; leftOff++)
        {
            // A budget the reply holds when exactly the first leftOff groups of the cut order are gone, with room for the note and not for one more group.
            var budget = Encoding.UTF8.GetByteCount(McpPlanAnalysisFormatter.FitWarningsToBudget(CutOrderReply(CutOrder[..leftOff]), int.MaxValue)) + 600;

            var reply = McpPlanAnalysisFormatter.FitWarningsToBudget(CutOrderReply(string.Empty), budget);

            using var doc = JsonDocument.Parse(reply);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= budget);
            Assert.True(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
            var survivors = doc.RootElement.GetProperty("statements").EnumerateArray()
                .SelectMany(s => s.GetProperty("warnings").EnumerateArray())
                .Select(w => w.GetProperty("message").GetString()![0])
                .OrderBy(id => id)
                .ToArray();
            Assert.Equal(CutOrder[leftOff..].OrderBy(id => id).ToArray(), survivors);
        }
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
    public void WhenTheOnlyWarningIsOnTheLastOfTooManyStatements_TheFirstReplyCarriesIt()
    {
        var longText = new string('x', 2400);
        var statements = Enumerable.Range(1, 40)
            .Select(i => Statement(i, $"SELECT {i} {longText}", i == 40 ? ComputeScalar(0, new[] { "fn_price" }, ConstantScan(1)) : ConstantScan(0)))
            .ToArray();

        using var doc = JsonDocument.Parse(Reply(Plan(statements)));

        var returned = doc.RootElement.GetProperty("statements").EnumerateArray().ToList();
        Assert.InRange(returned.Count, 1, 39);
        Assert.Single(UdfGroups(returned[^1]));
        Assert.StartsWith("SELECT 40 ", returned[^1].GetProperty("statement_text").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void WhenStatementsAreCut_TheKeptStatementsGetTheirWarningGroupsBack_InTheOrderTheCutLeavesThemOff()
    {
        /* Forty statements, each with one Critical warning (rule 6 overridden) and 2,000 characters of statement text: over budget even with no warning in it. */
        var longText = new string('x', 2400);
        var statements = Enumerable.Range(1, 40).Select(i => Statement(i, $"SELECT {i} {longText}", ComputeScalar(0, new[] { "fn_price" }, ConstantScan(1)))).ToArray();
        var overridden = new AnalyzerConfig { Rules = new RulesConfig { SeverityOverrides = { [6] = "Critical" } } };

        var reply = McpPlanAnalysisFormatter.BuildAnalysisResult(Plan(statements), null, "test", null, overridden);
        using var doc = JsonDocument.Parse(reply);

        Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes, $"reply is {Encoding.UTF8.GetByteCount(reply):N0} bytes");
        Assert.True(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        var kept = doc.RootElement.GetProperty("statements").EnumerateArray().ToList();
        Assert.InRange(kept.Count, 1, 39);
        Assert.Equal(40, doc.RootElement.GetProperty("statement_count").GetInt32());
        Assert.Contains($"{40 - kept.Count:#,0} of 40 statements were left off", doc.RootElement.GetProperty("budget_note").GetString(), StringComparison.Ordinal);

        /* The first statement's Critical warning is back, and every statement that has one is ahead of every statement that does not. */
        var first = kept[0].GetProperty("warnings").EnumerateArray().ToList();
        Assert.Equal("Critical", Assert.Single(first).GetProperty("severity").GetString());
        var withWarnings = kept.Select(s => s.GetProperty("warnings").GetArrayLength() > 0).ToList();
        Assert.Equal(withWarnings.OrderByDescending(has => has).ToList(), withWarnings);
        /* The counts keep counting the whole plan. */
        Assert.All(kept, s => Assert.Equal(1, s.GetProperty("warning_count").GetInt32()));
        Assert.Equal(40, doc.RootElement.GetProperty("total_warnings").GetInt32());
        Assert.Equal(40, doc.RootElement.GetProperty("total_critical").GetInt32());
    }

    [Fact]
    public void WhenNoWarningGroupFitsBesideTheKeptStatements_TheNoteSaysEveryWarningGroupWasLeftOff()
    {
        JsonObject BuildReply(int statementCount, int messageBytes)
        {
            var statements = new JsonArray();
            for (var s = 0; s < statementCount; s++)
            {
                var warnings = new JsonArray();
                if (messageBytes > 0)
                {
                    warnings.Add(new JsonObject
                    {
                        ["severity"] = "Critical",
                        ["type"] = "Test Finding",
                        ["message"] = new string('w', messageBytes),
                        ["max_benefit_percent"] = 50.0,
                        ["count"] = 1
                    });
                }

                statements.Add(new JsonObject { ["statement_text"] = new string('x', 2000), ["warnings"] = warnings });
            }

            return new JsonObject { ["budget_truncated"] = false, ["budget_note"] = null, ["statements"] = statements };
        }

        /* Room for one statement and the note, with 900 bytes to spare: not for its 1,500-byte warning. */
        var budget = Encoding.UTF8.GetByteCount(McpPlanAnalysisFormatter.FitWarningsToBudget(BuildReply(1, 0), int.MaxValue)) + 900;

        var reply = McpPlanAnalysisFormatter.FitWarningsToBudget(BuildReply(40, 1500), budget);

        using var doc = JsonDocument.Parse(reply);
        Assert.True(Encoding.UTF8.GetByteCount(reply) <= budget);
        Assert.True(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        var kept = doc.RootElement.GetProperty("statements").EnumerateArray().ToList();
        Assert.Single(kept);
        Assert.All(kept, s => Assert.Equal(0, s.GetProperty("warnings").GetArrayLength()));
        var note = doc.RootElement.GetProperty("budget_note").GetString();
        Assert.Contains("every warning group was left off", note, StringComparison.Ordinal);
        Assert.Contains("39 of 40 statements were left off", note, StringComparison.Ordinal);
    }

    [Fact]
    public void ADrillDownWarningList_IsCut_AndNamesHowManyGroupsItLeftOff()
    {
        /* #11912: twelve distinct findings, the first repeated on different nodes of different statements. A group is a type and
           text, so the repeats are one entry. The list holds ten groups, most severe first, and says two were left off. */
        var warnings = new List<PlanWarning>();
        for (var i = 0; i < 12; i++)
            warnings.Add(new PlanWarning { WarningType = "Type " + i, Message = "Text " + i, Severity = i == 11 ? PlanWarningSeverity.Critical : PlanWarningSeverity.Warning, OriginNodeIds = { i } });
        for (var i = 0; i < 5; i++)
            warnings.Add(new PlanWarning { WarningType = "Type 0", Message = "Text 0", Severity = PlanWarningSeverity.Warning, OriginNodeIds = { 100 + i } });

        var fields = McpPlanAnalysisFormatter.DrillDownWarnings(warnings, 10, 300);

        var json = System.Text.Json.JsonSerializer.SerializeToElement(fields);
        var list = json.GetProperty("warnings").EnumerateArray().ToList();
        Assert.Equal(12, json.GetProperty("warning_count").GetInt32());
        Assert.Equal(17, json.GetProperty("total_warning_occurrences").GetInt32());
        Assert.Equal(1, json.GetProperty("critical_count").GetInt32());
        Assert.Equal(10, list.Count);
        Assert.Equal(2, json.GetProperty("warnings_left_off").GetInt32());
        Assert.Equal("Critical", list[0].GetProperty("severity").GetString());
        Assert.Equal(6, list.Single(w => w.GetProperty("type").GetString() == "Type 0").GetProperty("count").GetInt32());
    }

    [Fact]
    public void AnEngineWarningAndAnAnalyzerWarningWithTheSameTextAndNodes_AreTwoGroups_EachWithItsOwnSource()
    {
        PlanWarning Warning(PlanWarningSource source) => new()
        {
            WarningType = "Scalar UDF",
            Message = "Scalar UDF fn_price is called once per row.",
            Severity = PlanWarningSeverity.Warning,
            Source = source,
            OriginNodeIds = { 3 }
        };

        var groups = McpPlanAnalysisFormatter.GroupWarnings(new[] { Warning(PlanWarningSource.SqlServer), Warning(PlanWarningSource.Analyzer), Warning(PlanWarningSource.Analyzer) });

        Assert.Equal(2, groups.Count);
        Assert.Equal(PlanWarningSource.SqlServer, groups[0].First.Source);
        Assert.Equal(1, groups[0].Count);
        Assert.Equal(PlanWarningSource.Analyzer, groups[1].First.Source);
        Assert.Equal(2, groups[1].Count);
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
