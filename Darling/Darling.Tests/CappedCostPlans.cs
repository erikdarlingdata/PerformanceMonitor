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
/// The plan fixture, edit helpers and MCP result readers shared by <see cref="CappedCostTests"/>,
/// <see cref="CappedCostTopOperatorsTests"/> and <see cref="NestedLoopsInnerCheckTests"/>. The fixture is
/// PerformanceStudio's <c>capped-key-lookup-cost.sqlplan</c>, copied byte for byte: the CROSS APPLY ...
/// TOP (2) over 100 employees repro, an estimated plan.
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

    /// <summary>The plan tools' analysis result for the plan XML, as a JSON document.</summary>
    public static JsonDocument Analyze(string xml) =>
        JsonDocument.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(xml, null, "test", null));

    public static JsonElement Statement(JsonDocument document) =>
        document.RootElement.GetProperty("statements")[0];

    public static List<int> RankedNodeIds(JsonElement statement) =>
        statement.GetProperty("top_operators").EnumerateArray().Select(o => o.GetProperty("node_id").GetInt32()).ToList();
}
