/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12275 part 2: the plan tree rows over the plan fixtures the web page's JavaScript is checked against too
/// (<c>Fixtures/pg-plan-tree</c>). The exclusive milliseconds and the hottest node of each fixture are the numbers both suites assert.
/// </summary>
public sealed class PgPlanTreeTests
{
    private static System.Collections.Generic.IReadOnlyList<PgPlanTreeRow> Rows(string fixture)
    {
        var json = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "pg-plan-tree", fixture));
        var plan = PgPlanParser.Parse(json);
        Assert.NotNull(plan);
        return PgPlanTree.Build(plan);
    }

    private static void AssertMs(double?[] expected, System.Collections.Generic.IEnumerable<double?> actual)
    {
        var got = actual.ToArray();
        Assert.Equal(expected.Length, got.Length);
        for (var i = 0; i < expected.Length; i++)
        {
            Assert.True(expected[i] is null == got[i] is null, $"row {i}: expected {expected[i]}, got {got[i]}");
            if (expected[i] is { } e)
                Assert.Equal(e, got[i]!.Value, 6);
        }
    }

    [Fact]
    public void NestedLoop_MultipliesTheInnerSideByItsLoops_AndBlamesTheInnerScan()
    {
        var rows = Rows("nested-loop-loops.json");

        /* 5,000 loops of 0.15 ms is 750 ms, which the per-loop figure alone would hide. */
        AssertMs([1000, 200, 750], rows.Select(r => r.InclusiveMs));
        AssertMs([50, 200, 750], rows.Select(r => r.ExclusiveMs));
        AssertMs([5, 20, 75], rows.Select(r => r.SharePercent));
        Assert.Equal([0, 1, 1], rows.Select(r => r.Depth).ToArray());
        Assert.Equal(2, Assert.Single(rows, r => r.IsHottest).NodeId);
    }

    [Fact]
    public void NestedLoop_ShowsTheMisestimateOnlyFromTenTimes_AndTheBuffersAsGiven()
    {
        var rows = Rows("nested-loop-loops.json");

        /* Planned 100, got 5,000 (50x). Planned 10, got 5,000 (500x). Planned 1, got 1 per loop: nothing to show. */
        AssertMs([50, 500, null], rows.Select(r => r.Misestimate));
        Assert.Equal(15000.0, rows[2].SharedHitBlocks);
        Assert.Equal(25.0, rows[1].SharedReadBlocks);
        Assert.Equal(0.0, rows[1].TempBlocks);
    }

    [Fact]
    public void NestedLoop_LabelsNameTheJoinTheIndexTheRelationAndTheAlias()
    {
        var rows = Rows("nested-loop-loops.json");

        Assert.Equal(
            ["Nested Loop (Inner)", "Seq Scan on orders o", "Index Scan using customers_pkey on customers c"],
            rows.Select(r => r.Label).ToArray());
    }

    [Fact]
    public void Gather_DividesTheLoopsOfEveryNodeBelowItByTheWorkersAndTheLeader()
    {
        var rows = Rows("gather-two-workers.json");

        /* Three loops of 200 ms under a Gather that launched two workers are 200 ms of wall time, not 600. */
        AssertMs([400, 350, 200, 120, 90], rows.Select(r => r.InclusiveMs));
        AssertMs([50, 30, 200, 30, 90], rows.Select(r => r.ExclusiveMs));
        AssertMs([12.5, 7.5, 50, 7.5, 22.5], rows.Select(r => r.SharePercent));
        Assert.Equal(2, Assert.Single(rows, r => r.IsHottest).NodeId);
    }

    [Fact]
    public void EstimateOnlyPlan_DrawsTheTreeWithCostsAndNoTimeOrHighlight_AndSaysWhatToTurnOn()
    {
        var rows = Rows("estimate-only.json");

        Assert.Equal(4, rows.Count);
        Assert.Equal([500, 100, 50, 40], rows.Select(r => r.TotalCost!.Value).ToArray());
        Assert.Equal([100, 1000, 200, 200], rows.Select(r => r.PlanRows!.Value).ToArray());
        Assert.All(rows, r =>
        {
            Assert.Null(r.ActualRows);
            Assert.Null(r.ExclusiveMs);
            Assert.Null(r.SharePercent);
            Assert.Null(r.Misestimate);
            Assert.False(r.IsHottest);
        });

        var summary = PgPlanTree.Summary(rows);
        Assert.Contains("auto_explain.log_analyze", summary);
        Assert.Contains("auto_explain.log_buffers", summary);
    }

    [Fact]
    public void InitPlanAndCte_ChildrenThatExceedTheParent_FloorTheParentAtZero()
    {
        var rows = Rows("initplan-children-exceed-parent.json");

        /* The two subplans total 150 ms under a Result node that took 120. */
        AssertMs([120, 90, 85, 60, 55], rows.Select(r => r.InclusiveMs));
        AssertMs([0, 5, 85, 5, 55], rows.Select(r => r.ExclusiveMs));
        Assert.Equal(2, Assert.Single(rows, r => r.IsHottest).NodeId);
        /* Share is over the sum of the exclusive times (150), not the root's 120 ms (#12326). */
        Assert.Equal(85.0 / 150 * 100, rows[2].SharePercent!.Value, 6);
        Assert.Equal("Aggregate (Plain) [InitPlan 1]", rows[1].Label);
        Assert.Equal("Aggregate (Plain) [CTE totals]", rows[3].Label);
    }

    [Fact]
    public void Share_WhenChildrenExceedTheParent_NeverPasses100_AndTheSharesSumTo100()
    {
        var rows = Rows("initplan-children-exceed-parent.json");

        Assert.All(rows, r => Assert.InRange(r.SharePercent!.Value, 0, 100));
        Assert.Equal(100.0, rows.Sum(r => r.SharePercent!.Value), 1);
        Assert.Equal(85.0 / 150 * 100, Assert.Single(rows, r => r.IsHottest).SharePercent!.Value, 6);
        Assert.Contains("56.7% of the time spent in the plan's nodes", PgPlanTree.Summary(rows));
    }

    [Fact]
    public void Summary_NamesTheMostExpensiveNodeItsTimeAndShare()
    {
        var summary = PgPlanTree.Summary(Rows("nested-loop-loops.json"));

        Assert.Contains("Index Scan using customers_pkey on customers c", summary);
        Assert.Contains("750 ms", summary);
        Assert.Contains("75%", summary);
        Assert.Contains("75% of the time spent in the plan's nodes", summary);
    }

    [Fact]
    public void EveryFixturesRows_MatchTheExpectedTable_TheWebSuiteReadsToo()
    {
        /* The same Fixtures/pg-plan-tree/expected-rows.json is read by PgPlanTreeWebBehaviourTests, so the Viewer and the web page agree on every
           row's label, exclusive time, misestimate and hottest flag (#12326). An untimed child leaves its parent's exclusive time unknown, a node
           with rows and no loops still shows its misestimate, and a relation carries its schema. */
        using var table = JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "pg-plan-tree", "expected-rows.json")));
        foreach (var fixture in table.RootElement.EnumerateObject())
        {
            var rows = Rows(fixture.Name);
            var expected = fixture.Value.EnumerateArray().ToArray();
            Assert.True(expected.Length == rows.Count, $"{fixture.Name}: expected {expected.Length} rows, got {rows.Count}");
            for (var i = 0; i < expected.Length; i++)
            {
                var where = $"{fixture.Name} row {i}";
                Assert.True(expected[i].GetProperty("label").GetString() == rows[i].Label, $"{where}: label expected '{expected[i].GetProperty("label").GetString()}', got '{rows[i].Label}'");
                AssertMs([Number(expected[i], "exclusiveMs")], [rows[i].ExclusiveMs]);
                AssertMs([Number(expected[i], "misestimate")], [rows[i].Misestimate]);
                Assert.True(expected[i].GetProperty("hottest").GetBoolean() == rows[i].IsHottest, $"{where}: hottest expected {expected[i].GetProperty("hottest").GetBoolean()}, got {rows[i].IsHottest}");
            }
        }
    }

    private static double? Number(JsonElement row, string name) =>
        row.GetProperty(name).ValueKind == JsonValueKind.Null ? null : row.GetProperty(name).GetDouble();
}
