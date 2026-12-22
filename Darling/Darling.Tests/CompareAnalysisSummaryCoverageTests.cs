/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11923: <c>compare_analysis</c> left 29 of 31 families out for time and its summary still said <c>coverage_caveat</c> false with 0 worse and
/// 0 better, which reads as "compared in full and nothing changed". The summary now carries the cut: a partial comparison says
/// <c>coverage_caveat</c> true and counts the budgeted families compared and left out. Every other count stays a number, so the summary agrees
/// with the rows, in every case.
/// </summary>
public sealed class CompareAnalysisSummaryCoverageTests
{
    private static JsonElement Summary(ComparisonFamilyCuts? cuts)
    {
        var facts = new List<Fact> { new() { Source = PgTargetSources.DatabaseSource, Key = PgTargetFactKeys.Tps, Value = 10 } };
        var result = ComparisonBanding.Compare(facts, facts, new Dictionary<string, BaselineBucket>(), coverageCaveat: false);
        return JsonSerializer.SerializeToElement(result.SummaryPayload(cuts)).Clone();
    }

    private static ComparisonFamilyCuts Cuts(int underBudget, params string[] leftOut) =>
        new(leftOut, leftOut, [], System.TimeSpan.FromSeconds(3)) { FamiliesUnderBudget = underBudget };

    [Fact]
    public void FamiliesLeftOut_MakeTheSummaryPartial_AndCountBothSides()
    {
        var summary = Summary(Cuts(31, [.. Enumerable.Range(0, 29).Select(i => "family_" + i)]));

        Assert.True(summary.GetProperty("coverage_caveat").GetBoolean());
        Assert.Equal(2, summary.GetProperty("budgeted_families_compared").GetInt32());
        Assert.Equal(29, summary.GetProperty("budgeted_families_left_out").GetInt32());
        Assert.Equal(JsonValueKind.Number, summary.GetProperty("worse").ValueKind);
    }

    [Fact]
    public void EveryFamilyFinished_KeepsTheSummaryAsItWas()
    {
        foreach (var cuts in new[] { null, ComparisonFamilyCuts.None, Cuts(31) })
        {
            var summary = Summary(cuts);
            Assert.False(summary.GetProperty("coverage_caveat").GetBoolean());
            Assert.False(summary.TryGetProperty("budgeted_families_compared", out _));
            Assert.False(summary.TryGetProperty("budgeted_families_left_out", out _));
            Assert.Equal(JsonValueKind.Number, summary.GetProperty("worse").ValueKind);
        }
    }

    [Fact]
    public void NothingFinished_KeepsTheCountsAsNumbers_AndSaysTheComparisonIsPartial()
    {
        var summary = Summary(Cuts(2, "queries", "waits"));

        Assert.True(summary.GetProperty("coverage_caveat").GetBoolean());
        Assert.Equal(0, summary.GetProperty("budgeted_families_compared").GetInt32());
        Assert.Equal(2, summary.GetProperty("budgeted_families_left_out").GetInt32());
        foreach (var key in new[] { "worse", "better", "stable", "not_compared", "new_issues", "resolved_issues", "families_worse", "families_better", "families_stable", "plan_cache_churn_appeared", "plan_cache_churn_disappeared" })
        {
            Assert.Equal(JsonValueKind.Number, summary.GetProperty(key).ValueKind);
        }

        // The one TPS row the fixture compares is still counted, so the summary agrees with the rows beside it.
        var rowsCounted = new[] { "worse", "better", "stable", "not_compared", "new_issues", "resolved_issues" }.Sum(key => summary.GetProperty(key).GetInt32());
        Assert.True(rowsCounted > 0);
    }

    /// <summary>On PostgreSQL only queries and io run under the budget: the counts cover those two, and cutting io leaves one compared.</summary>
    [Fact]
    public void PostgresShape_CountsOnlyTheBudgetedFamilies()
    {
        var cuts = new ComparisonFamilyCuts(["io"], ["io"], [], System.TimeSpan.FromSeconds(3)) { FamiliesUnderBudget = 2, FamiliesRanOutsideBudget = true };
        var summary = Summary(cuts);

        Assert.True(summary.GetProperty("coverage_caveat").GetBoolean());
        Assert.Equal(1, summary.GetProperty("budgeted_families_compared").GetInt32());
        Assert.Equal(1, summary.GetProperty("budgeted_families_left_out").GetInt32());
        Assert.False(summary.TryGetProperty("analysis_families_compared", out _));
        Assert.Equal(JsonValueKind.Number, summary.GetProperty("worse").ValueKind);
    }
}
