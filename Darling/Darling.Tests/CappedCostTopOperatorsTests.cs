/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// PerformanceStudio#742 ported: the MCP plan tools' <c>top_operators</c> ranking of the capped key lookup
/// plan. SQL Server lowers the key lookup at node 7 to the statement cost, which reads as 100 percent of
/// the statement. The test reads only the tool's JSON, so it compiles and runs against a tree without the
/// capped-cost model, where it fails on the first assertion with the lookup ranked first at 100 percent.
/// </summary>
public sealed class CappedCostTopOperatorsTests
{
    private const string CappedNote = "subtree cost capped at the statement cost: own cost unknown and larger";

    [Fact]
    public void TopOperators_DoNotRankTheCappedNodeOrItsParent_AndListThemApart()
    {
        using var document = CappedCostPlans.Analyze(CappedCostPlans.FixtureText());
        var statement = CappedCostPlans.Statement(document);

        Assert.Equal("cost_percent (optimizer estimate)", statement.GetProperty("operators_ranked_by").GetString());

        var first = statement.GetProperty("top_operators")[0];
        Assert.True(
            first.GetProperty("node_id").GetInt32() != 7,
            $"top_operators ranks node 7 ({first.GetProperty("physical_op").GetString()}) first at cost_percent {first.GetProperty("cost_percent").GetDouble()}");

        var ranked = CappedCostPlans.RankedNodeIds(statement);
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
        Assert.Equal("Key Lookup", lookup.GetProperty("logical_op").GetString());
        Assert.Equal(
            "child node 7 is capped, so subtracting it tells nothing",
            unranked.Single(o => o.GetProperty("node_id").GetInt32() == 3).GetProperty("reason").GetString());
    }
}
