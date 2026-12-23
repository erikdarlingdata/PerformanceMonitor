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
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the JSON the web draws a SQL Server plan from.</summary>
public sealed class PlanTreeViewTests
{
    private static JsonNode Build(string fixture) =>
        PlanTreeView.Build(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", fixture)))!;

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
        var statement = Build("eager_index_spool_plan.sqlplan")["statements"]![0]!;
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
}
