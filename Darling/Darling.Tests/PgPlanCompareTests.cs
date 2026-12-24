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
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12275 part 3: the node-by-node compare of two plans, over the plan tree fixtures (<c>Fixtures/pg-plan-tree</c>) and a few small plans.
/// </summary>
public sealed class PgPlanCompareTests
{
    private static string Fixture(string name) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "pg-plan-tree", name));

    private static PgPlanComparison Compare(string a, string b)
    {
        var comparison = PgPlanCompare.Compare(a, b);
        Assert.NotNull(comparison);
        return comparison;
    }

    [Fact]
    public void ASeqScanThatBecomesAnIndexScan_IsOneRemovedAndOneAdded_AndTheRestIsTheSame()
    {
        var comparison = Compare(Fixture("nested-loop-loops.json"), Fixture("seq-scan-to-index-scan.json"));

        Assert.False(comparison.SameShape);
        Assert.Equal((2, 0, 1, 1), (comparison.Same, comparison.Changed, comparison.Added, comparison.Removed));
        Assert.Equal(
            ["same", "removed", "same", "added"],
            comparison.Rows.Select(r => r.Status).ToArray());

        var removed = Assert.Single(comparison.Rows, r => r.Status == "removed");
        Assert.Equal("Seq Scan", removed.NodeType);
        Assert.Equal("orders", removed.Relation);
        Assert.Null(removed.Index);
        Assert.NotNull(removed.NodeIdA);
        Assert.Null(removed.NodeIdB);
        Assert.Equal(200.0, removed.ExclusiveMs.A);
        Assert.Null(removed.ExclusiveMs.B);
        Assert.Null(removed.ExclusiveMs.Difference);

        var added = Assert.Single(comparison.Rows, r => r.Status == "added");
        Assert.Equal("Index Scan", added.NodeType);
        Assert.Equal("orders_created_idx", added.Index);
        Assert.Null(added.NodeIdA);
        Assert.NotNull(added.NodeIdB);
        Assert.Equal(5000.0, added.ActualRows.B);
        Assert.Null(added.ActualRows.A);
    }

    [Theory]
    [InlineData("nested-loop-loops.json")]
    [InlineData("gather-two-workers.json")]
    [InlineData("initplan-children-exceed-parent.json")]
    [InlineData("untimed-child-and-no-loops.json")]
    [InlineData("estimate-only.json")]
    public void APlanAgainstItself_IsTheSameShape_WithEveryNodePairedAndNoDifference(string fixture)
    {
        var comparison = Compare(Fixture(fixture), Fixture(fixture));

        Assert.True(comparison.SameShape);
        Assert.All(comparison.Rows, r =>
        {
            Assert.Equal("same", r.Status);
            Assert.Equal(r.NodeIdA, r.NodeIdB);
            Assert.True(r.ExclusiveMs.Difference is null or 0);
            Assert.True(r.ActualRows.Difference is null or 0);
        });
        Assert.Equal(PgPlanTree.Build(PgPlanParser.Parse(Fixture(fixture))!).Count, comparison.Rows.Count);
        Assert.Equal(0, comparison.Added + comparison.Removed + comparison.Changed);
    }

    [Fact]
    public void ANodeThatPairsButMoved_IsChanged_WithBOnSideBAndTheDifferenceBMinusA_AndEachSidesFindings()
    {
        const string accurate = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":5000,"Actual Rows":5000,"Actual Loops":1,"Plans":[
              {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5000,"Actual Rows":5000,"Actual Loops":1},
              {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000}]}}
            """;
        const string misestimated = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":5,"Actual Rows":5000,"Actual Loops":1,"Plans":[
              {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5,"Actual Rows":5000,"Actual Loops":1},
              {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000}]}}
            """;

        var comparison = Compare(accurate, misestimated);

        Assert.False(comparison.SameShape);
        Assert.Equal(["changed", "changed", "same"], comparison.Rows.Select(r => r.Status).ToArray());
        var orders = comparison.Rows[1];
        Assert.Equal(5000.0, orders.EstimatedRows.A);
        Assert.Equal(5.0, orders.EstimatedRows.B);
        Assert.Equal(-4995.0, orders.EstimatedRows.Difference);
        Assert.Equal(0.0, orders.ActualRows.Difference);

        Assert.Empty(comparison.FindingsA.Findings);
        Assert.Contains(comparison.FindingsB.Findings, f => f.RuleId == "PGP01");
    }

    [Fact]
    public void AFigureOnlyOneSideCarries_IsAbsentInTheDifference_AndDoesNotChangeTheNode()
    {
        const string estimateOnly = """
            {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10}}
            """;
        const string analyzed = """
            {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,"Actual Total Time":4.0,"Shared Hit Blocks":7}}
            """;

        var comparison = Compare(estimateOnly, analyzed);

        var row = Assert.Single(comparison.Rows);
        Assert.Equal("same", row.Status);
        Assert.True(comparison.SameShape);
        Assert.Null(row.ActualRows.A);
        Assert.Equal(10.0, row.ActualRows.B);
        Assert.Null(row.ActualRows.Difference);
        Assert.Null(row.ExclusiveMs.Difference);
        Assert.Null(row.SharedHitBlocks.Difference);
        Assert.Equal(0.0, row.EstimatedRows.Difference);
        Assert.Null(comparison.ExecutionMs.Difference);
    }

    [Fact]
    public void RootsOfADifferentKind_LeaveEveryNodeRemovedOrAdded()
    {
        var comparison = Compare(
            """{"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10}}""",
            """{"Plan":{"Node Type":"Limit","Plan Rows":1,"Plans":[{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10}]}}""");

        Assert.Equal(["removed", "added", "added"], comparison.Rows.Select(r => r.Status).ToArray());
        Assert.Equal([0, 0, 1], comparison.Rows.Select(r => r.Depth).ToArray());
    }

    [Fact]
    public void SiblingsWithTheSameKey_PairInOrder_AndASurplusOneIsAdded()
    {
        var comparison = Compare(
            """{"Plan":{"Node Type":"Append","Plans":[{"Node Type":"Seq Scan","Relation Name":"p","Plan Rows":1},{"Node Type":"Seq Scan","Relation Name":"p","Plan Rows":2}]}}""",
            """{"Plan":{"Node Type":"Append","Plans":[{"Node Type":"Seq Scan","Relation Name":"p","Plan Rows":1},{"Node Type":"Seq Scan","Relation Name":"p","Plan Rows":3},{"Node Type":"Seq Scan","Relation Name":"p","Plan Rows":4}]}}""");

        Assert.Equal(["same", "same", "changed", "added"], comparison.Rows.Select(r => r.Status).ToArray());
        Assert.Equal(1.0, comparison.Rows[2].EstimatedRows.Difference);
        Assert.Equal(4.0, comparison.Rows[3].EstimatedRows.B);
    }

    [Fact]
    public void ADocumentThatIsNotAPlan_GivesNoComparison()
    {
        Assert.Null(PgPlanCompare.Compare("not json", Fixture("estimate-only.json")));
        Assert.Null(PgPlanCompare.Compare(Fixture("estimate-only.json"), null));
    }
}
