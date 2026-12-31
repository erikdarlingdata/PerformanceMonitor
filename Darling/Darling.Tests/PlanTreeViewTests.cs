/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the JSON the web draws a SQL Server plan from.</summary>
public sealed class PlanTreeViewTests
{
    private static string Xml(string fixture) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", fixture));

    private static JsonNode Build(string fixture) => PlanTreeView.Build(Xml(fixture))!;

    [Fact]
    public void AnActualPlan_CarriesRowsAndOwnTime_AndMarksOneHottestOperator()
    {
        var statement = Build("key_lookup_plan.sqlplan")["statements"]![0]!;
        var operators = statement["operators"]!.AsArray();

        Assert.True((bool)statement["actual"]!);
        Assert.Equal(0, (int)operators[0]!["depth"]!);
        Assert.Contains(operators, o => (int)o!["depth"]! > 0);
        Assert.Contains(operators, o => o!["actualRows"] != null && o["executions"] != null && o["ownMs"] != null);
        Assert.True(operators.Count(o => (bool)o!["hottest"]!) <= 1);
    }

    [Fact]
    public void AnEstimatedPlan_HasNullRuntimeFigures_NotZero()
    {
        var statement = Build("capped-key-lookup-cost.sqlplan")["statements"]![0]!;
        var operators = statement["operators"]!.AsArray();

        Assert.False((bool)statement["actual"]!);
        Assert.All(operators, o =>
        {
            Assert.Null(o!["actualRows"]);
            Assert.Null(o["executions"]);
            Assert.Null(o["ownMs"]);
            Assert.Null(o["ownCpuMs"]);
            Assert.NotEmpty((string)o["label"]!);
        });
    }

    /// <summary>#13187: Query Store writes MaxUsedMemory="0" into a plan that never ran.</summary>
    private static string EstimatedPlanWithAZeroGrant() =>
        Regex.Replace(Xml("capped-key-lookup-cost.sqlplan"), "<QueryPlan [^>]*>",
            "$0<MemoryGrantInfo SerialRequiredMemory=\"512\" SerialDesiredMemory=\"1024\" RequiredMemory=\"512\" DesiredMemory=\"1024\" RequestedMemory=\"0\" GrantWaitTime=\"0\" GrantedMemory=\"0\" MaxUsedMemory=\"0\" />");

    [Fact]
    public void AZeroMaxUsedMemory_IsAFigureOnlyWhenTheStatementRan()
    {
        var estimated = PlanTreeView.Build(EstimatedPlanWithAZeroGrant())!["statements"]![0]!["memoryGrant"]!;
        Assert.Null(estimated["maxUsedKb"]);
        Assert.Equal(1024, (long)estimated["desiredKb"]!);

        var actual = Build("key_lookup_plan.sqlplan")["statements"]![0]!["memoryGrant"]!;
        Assert.Equal(0, (long)actual["maxUsedKb"]!);
    }

    [Fact]
    public void ThePlanTools_GiveNoRunTimeGrantFigures_ForAPlanThatNeverRan()
    {
        static JsonNode Grant(string xml) =>
            JsonNode.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(xml, "s", "xml", null))!["statements"]![0]!["memory_grant"]!;

        var estimated = Grant(EstimatedPlanWithAZeroGrant());
        Assert.All(new[] { "max_used_kb", "granted_kb", "requested_kb", "grant_wait_ms" }, key => Assert.Null(estimated[key]));
        Assert.Equal(1024, (long)estimated["desired_kb"]!);

        Assert.Equal(0, (long)Grant(Xml("key_lookup_plan.sqlplan"))["max_used_kb"]!);
    }

    /// <summary>#13740: a cached plan carries only the serial grant figures.</summary>
    [Fact]
    public void ThePlanTools_GiveTheSerialGrant_AndNoDesiredFigure_ForACachedPlan()
    {
        static JsonNode Statement(string grantAttributes, bool withModel)
        {
            var xml = Regex.Replace(Xml("capped-key-lookup-cost.sqlplan"), "<QueryPlan [^>]*>", "$0<MemoryGrantInfo " + grantAttributes + " />");
            if (!withModel) xml = Regex.Replace(xml, " CardinalityEstimationModelVersion=\"[^\"]*\"", "");
            return JsonNode.Parse(McpPlanAnalysisFormatter.BuildAnalysisResult(xml, "s", "xml", null))!["statements"]![0]!;
        }

        const string serial = "SerialRequiredMemory=\"1024\" SerialDesiredMemory=\"173008\"";
        var cached = Statement(serial, withModel: false);
        Assert.Null(cached["memory_grant"]!["desired_kb"]);
        Assert.Equal(173008, (long)cached["memory_grant"]!["serial_desired_kb"]!);
        Assert.Equal(1024, (long)cached["memory_grant"]!["serial_required_kb"]!);
        Assert.Null(cached["cardinality_model"]);

        var stated = Statement(serial + " DesiredMemory=\"0\"", withModel: true);
        Assert.Equal(0, (long)stated["memory_grant"]!["desired_kb"]!);
        Assert.True((int)stated["cardinality_model"]! > 0);
    }
}
