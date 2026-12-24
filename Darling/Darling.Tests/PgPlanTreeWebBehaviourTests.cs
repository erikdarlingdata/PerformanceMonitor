/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.IO;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The pure functions behind the web PostgreSQL plan tree (#12275 part 2), from the shipped <c>pg-plan-tree.js</c> run under Node
/// over the shared fixtures in <c>Fixtures/pg-plan-tree</c> (the same files the Viewer's <c>PgPlanTree</c> is checked against, so
/// both show the same exclusive ms and the same hottest node). Node is skipped when it is not installed.
/// </summary>
public sealed class PgPlanTreeWebBehaviourTests
{
    private static JsonElement Run(string what)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-plan-tree-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "Fixtures", "pg-plan-tree"));
        psi.ArgumentList.Add(what);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the pg plan tree harness did not finish in 20 s for " + what);
            }

            Assert.True(proc.ExitCode == 0, "the pg plan tree harness failed for " + what + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static double?[] Column(JsonElement tree, string field) =>
        tree.GetProperty("rows").EnumerateArray()
            .Select(r => r.GetProperty(field).ValueKind == JsonValueKind.Null ? (double?)null : r.GetProperty(field).GetDouble())
            .ToArray();

    private static void AssertMs(double?[] expected, double?[] actual)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (var i = 0; i < expected.Length; i++)
        {
            if (expected[i] is null)
                Assert.Null(actual[i]);
            else
                Assert.Equal(expected[i]!.Value, actual[i]!.Value, 6);
        }
    }

    [Fact]
    public void ANestedLoopsInnerSide_IsTimedOverEveryLoop_NotPerLoop()
    {
        // The Index Scan reports 0.15 ms a loop and ran 5000 loops: 750 ms, the plan's biggest. Read per loop it would be the smallest.
        var t = Run("nested-loop-loops");
        AssertMs([1000, 200, 750], Column(t, "inclusiveMs"));
        AssertMs([50, 200, 750], Column(t, "exclusiveMs"));
        Assert.Equal(2, t.GetProperty("hottestId").GetInt32());
        Assert.Equal([false, false, true], t.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("isHottest").GetBoolean()).ToArray());
        AssertMs([0, 1, 1], Column(t, "depth"));
        // Rows stay per loop as PostgreSQL gives them. Factors 50 and 500 are over the line, the index scan's 1 against 1 is not.
        AssertMs([5000, 5000, 1], Column(t, "actualRows"));
        AssertMs([1, 1, 5000], Column(t, "loops"));
        AssertMs([50, 500, null], Column(t, "misestimate"));
        AssertMs([0.05, 0.2, 0.75], Column(t, "share"));
        AssertMs([15100, 100, 15000], Column(t, "sharedHit"));
        AssertMs([25, 25, 0], Column(t, "sharedRead"));
        AssertMs([0, 0, 0], Column(t, "tempBlocks"));
        Assert.True(t.GetProperty("hasActuals").GetBoolean());
        Assert.True(t.GetProperty("hasTiming").GetBoolean());
        Assert.True(t.GetProperty("hasBuffers").GetBoolean());
    }

    [Fact]
    public void BelowAGather_TheLoopsAreDividedByTheProcessesThatRanThem()
    {
        // 3 loops are the leader and 2 workers, so a node's per-loop time is an average over three processes: 350 x 3 / 3 = 350, not 1050.
        var t = Run("gather-two-workers");
        AssertMs([400, 350, 200, 120, 90], Column(t, "inclusiveMs"));
        AssertMs([50, 30, 200, 30, 90], Column(t, "exclusiveMs"));
        Assert.Equal(2, t.GetProperty("hottestId").GetInt32());
        AssertMs([0, 1, 2, 2, 3], Column(t, "depth"));
        AssertMs([1, 3, 3, 3, 3], Column(t, "loops"));
        Assert.True(t.GetProperty("rows").EnumerateArray().Skip(1).All(r => r.GetProperty("misestimate").ValueKind == JsonValueKind.Null));
    }

    [Fact]
    public void AChildThatRunsLongerThanItsParent_LeavesTheParentAtZero_NotNegative()
    {
        // The InitPlan subtrees (90 and 60 ms) and the Result (120 ms) are the plan's own numbers: children total 150, over the parent's 120.
        var t = Run("initplan-children-exceed-parent");
        AssertMs([120, 90, 85, 60, 55], Column(t, "inclusiveMs"));
        AssertMs([0, 5, 85, 5, 55], Column(t, "exclusiveMs"));
        Assert.Equal(2, t.GetProperty("hottestId").GetInt32());
        // Share is over the sum of the exclusive times (150 ms), not the root's 120 ms (#12326).
        Assert.Equal(85.0 / 150.0, Column(t, "share")[2]!.Value, 9);
        Assert.Equal(0.0, Column(t, "share")[0]!.Value, 9);
        var shares = Column(t, "share");
        Assert.All(shares, s => Assert.InRange(s!.Value, 0.0, 1.0));
        Assert.Equal(1.0, shares.Sum(s => s!.Value), 3);
        Assert.Equal("Aggregate (Plain) [InitPlan 1]", t.GetProperty("rows")[1].GetProperty("label").GetString());
        Assert.Equal("Aggregate (Plain) [CTE totals]", t.GetProperty("rows")[3].GetProperty("label").GetString());
    }

    [Fact]
    public void AnEstimateOnlyPlan_HasTheTreeAndCost_ButNoTimeAndNoHottestNode()
    {
        var t = Run("estimate-only");
        Assert.False(t.GetProperty("hasActuals").GetBoolean());
        Assert.False(t.GetProperty("hasTiming").GetBoolean());
        Assert.False(t.GetProperty("hasBuffers").GetBoolean());
        Assert.Equal(JsonValueKind.Null, t.GetProperty("hottestId").ValueKind);
        Assert.Equal(JsonValueKind.Null, t.GetProperty("rootInclusiveMs").ValueKind);
        AssertMs([500, 100, 50, 40], Column(t, "totalCost"));
        Assert.All(Column(t, "exclusiveMs"), Assert.Null);
        Assert.All(Column(t, "misestimate"), Assert.Null);
        Assert.Equal(["Hash Join (Inner)", "Seq Scan on orders o", "Hash", "Seq Scan on customers c"], t.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("label").GetString()).ToArray());
        Assert.DoesNotContain(true, t.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("isHottest").GetBoolean()));
    }

    [Fact]
    public void TheEdgeCases_FollowTheSharedRules()
    {
        var e = Run("edge");
        // Gather Merge divides like Gather: Sort ran 2 loops of 40 ms across 1 worker + the leader, so 40 ms inclusive, the Merge keeps 10.
        Assert.Equal([[50.0, 10.0], [40.0, 40.0]], e.GetProperty("gatherMerge").EnumerateArray().Select(p => p.EnumerateArray().Select(x => x.GetDouble()).ToArray()).ToArray());
        // A node that never ran (0 loops) costs 0.
        Assert.Equal([[10.0, 10.0], [0.0, 0.0]], e.GetProperty("neverRan").EnumerateArray().Select(p => p.EnumerateArray().Select(x => x.GetDouble()).ToArray()).ToArray());
        // The Append keeps 5 ms and its two Seq Scans 10 each: the tie goes to the first in plan order.
        Assert.Equal(1, e.GetProperty("tie").GetInt32());
        // Actual rows without a timing figure: rows and a factor, no ms, no hottest node.
        var noTiming = e.GetProperty("noTiming");
        Assert.True(noTiming.GetProperty("hasActuals").GetBoolean());
        Assert.False(noTiming.GetProperty("hasTiming").GetBoolean());
        Assert.Equal(JsonValueKind.Null, noTiming.GetProperty("hottest").ValueKind);
        Assert.Equal(JsonValueKind.Null, noTiming.GetProperty("ms").ValueKind);
        Assert.Equal(500.0, noTiming.GetProperty("mis").GetDouble());
        Assert.Equal("Index Scan using ix on sales.orders o [InitPlan 1]", e.GetProperty("label").GetString());
        // 9 against 1 is under the line, 10 is on it; an actual of 0 against 100 is a factor of 100 (the divisor floors at 1).
        Assert.Equal(JsonValueKind.Null, e.GetProperty("threshold")[0].ValueKind);
        Assert.Equal(10.0, e.GetProperty("threshold")[1].GetDouble());
        Assert.Equal(100.0, e.GetProperty("belowOne").GetDouble());
    }

    [Fact]
    public void WhatIsNotAPlan_HasNoTree()
    {
        var e = Run("edge");
        Assert.Equal(JsonValueKind.Null, e.GetProperty("notJson").ValueKind);
        Assert.Equal(JsonValueKind.Null, e.GetProperty("noNode").ValueKind);
        Assert.Equal(JsonValueKind.Null, e.GetProperty("nothing").ValueKind);
        // The stored text and the parser's array form (PgPlanParser) both read.
        Assert.Equal(1, e.GetProperty("array").GetInt32());
        Assert.Equal(3, e.GetProperty("text").GetInt32());
    }

    [Fact]
    public void EveryFixturesRows_MatchTheExpectedTable_TheViewerSuiteReadsToo()
    {
        // The same Fixtures/pg-plan-tree/expected-rows.json is read by PgPlanTreeTests, so the web page and the Viewer agree on every row's
        // label, exclusive time, misestimate and hottest flag (#12326).
        using var table = JsonDocument.Parse(File.ReadAllText(PathTo("Darling", "Darling.Tests", "Fixtures", "pg-plan-tree", "expected-rows.json")));
        foreach (var fixture in table.RootElement.EnumerateObject())
        {
            var tree = Run(fixture.Name[..^".json".Length]);
            var rows = tree.GetProperty("rows").EnumerateArray().ToArray();
            var expected = fixture.Value.EnumerateArray().ToArray();
            Assert.True(expected.Length == rows.Length, $"{fixture.Name}: expected {expected.Length} rows, got {rows.Length}");
            for (var i = 0; i < expected.Length; i++)
            {
                var where = $"{fixture.Name} row {i}";
                var label = rows[i].GetProperty("label").GetString();
                Assert.True(expected[i].GetProperty("label").GetString() == label, $"{where}: label expected '{expected[i].GetProperty("label").GetString()}', got '{label}'");
                AssertMs([Number(expected[i], "exclusiveMs")], [Number(rows[i], "exclusiveMs")]);
                AssertMs([Number(expected[i], "misestimate")], [Number(rows[i], "misestimate")]);
                Assert.True(expected[i].GetProperty("hottest").GetBoolean() == rows[i].GetProperty("isHottest").GetBoolean(), $"{where}: hottest differs");
            }
        }
    }

    private static double? Number(JsonElement row, string name) =>
        row.GetProperty(name).ValueKind == JsonValueKind.Null ? null : row.GetProperty(name).GetDouble();
}
