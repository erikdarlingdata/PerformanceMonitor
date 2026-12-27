/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12275: the PostgreSQL plan rules, each fed an <c>auto_explain</c>-shaped JSON plan. A rule fires on its fixture, stays quiet
/// when the fixture is healthy, and lands in <c>rules_skipped</c> (never "clean") when the plan lacks the counters it reads.
/// </summary>
public sealed class PgPlanRulesTests
{
    private static PgPlanAnalysis Run(string json, double? captureDurationMs = null)
    {
        var plan = PgPlanParser.Parse(json);
        Assert.NotNull(plan);
        return PgPlanRules.Analyze(plan, captureDurationMs);
    }

    private static PgPlanFinding[] Fired(PgPlanAnalysis analysis, string rule) => analysis.Findings.Where(f => f.RuleId == rule).ToArray();

    private static bool Skipped(PgPlanAnalysis analysis, string rule) => analysis.Skipped.Any(s => s.RuleId == rule);

    /// <summary>An outer scan the planner expected 5 rows from and got 5,000, feeding a Nested Loop that ran its inner index scan 5,000 times.</summary>
    private const string MisestimateIntoLoop = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Total Cost":500.0,"Plan Rows":5,"Actual Rows":5000,"Actual Loops":1,"Actual Total Time":300.0,"Plans":[
          {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Alias":"o","Total Cost":120.0,"Plan Rows":5,"Actual Rows":5000,"Actual Loops":1,"Actual Total Time":20.0,"Filter":"(status = ?)"},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Index Name":"customers_pkey","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000,"Actual Total Time":0.02}]}}
        """;

    [Fact]
    public void Misestimate_FeedingANestedLoop_IsReportedOnTheMisestimatedNode()
    {
        var finding = Assert.Single(Fired(Run(MisestimateIntoLoop), PgPlanRules.RuleMisestimateIntoNestedLoop));

        Assert.Equal(PlanWarningSeverity.Critical, finding.Severity);
        Assert.Equal(1, finding.NodeId);
        Assert.Equal("Seq Scan", finding.NodeType);
        Assert.Equal("orders", finding.Relation);
        Assert.Contains("5,000", finding.Message);
    }

    [Fact]
    public void Misestimate_WithoutActualRows_IsSkippedNotClean()
    {
        const string explainOnly = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Total Cost":500.0,"Plan Rows":5,"Plans":[
              {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5},
              {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1}]}}
            """;
        var analysis = Run(explainOnly);

        Assert.Empty(Fired(analysis, PgPlanRules.RuleMisestimateIntoNestedLoop));
        Assert.True(Skipped(analysis, PgPlanRules.RuleMisestimateIntoNestedLoop));
    }

    [Fact]
    public void Misestimate_WhenThePlanHasNoNestedLoop_IsNeitherFiredNorSkipped()
    {
        const string hashJoin = """
            {"Plan":{"Node Type":"Hash Join","Plan Rows":5,"Actual Rows":5000,"Actual Loops":1,"Plans":[
              {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Plan Rows":5,"Actual Rows":5000,"Actual Loops":1}]}}
            """;
        var analysis = Run(hashJoin);

        Assert.Empty(Fired(analysis, PgPlanRules.RuleMisestimateIntoNestedLoop));
        Assert.False(Skipped(analysis, PgPlanRules.RuleMisestimateIntoNestedLoop));
    }

    [Fact]
    public void Spill_SortToDisk_AndHashInBatches_AreEachReported()
    {
        const string spill = """
            {"Plan":{"Node Type":"Hash Join","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":900.0,"Plans":[
              {"Node Type":"Sort","Parent Relationship":"Outer","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":700.0,"Sort Method":"external merge","Sort Space Used":52000,"Sort Space Type":"Disk","Plans":[
                {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":100.0}]},
              {"Node Type":"Hash","Parent Relationship":"Inner","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":50.0,"Hash Batches":4,"Original Hash Batches":1,"Peak Memory Usage":4096,"Plans":[
                {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"customers","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":40.0}]}]}}
            """;
        var fired = Fired(Run(spill), PgPlanRules.RuleSpill);

        Assert.Equal(new[] { "Sort", "Hash" }, fired.Select(f => f.NodeType).ToArray());
        Assert.Contains("52,000 kB", fired[0].Message);
        Assert.Contains("4 batches", fired[1].Message);
        /* Exclusive time: the sort's 700 ms minus its child's 100 ms. */
        Assert.Contains("600 ms in this node alone", fired[0].Message);
    }

    [Fact]
    public void Spill_SortInMemory_DoesNotFire_AndAPlanWithoutSortCountersIsSkipped()
    {
        const string inMemory = """
            {"Plan":{"Node Type":"Sort","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,"Sort Method":"quicksort","Sort Space Used":25,"Sort Space Type":"Memory"}}
            """;
        const string notAnalyzed = """
            {"Plan":{"Node Type":"Sort","Plan Rows":10}}
            """;

        Assert.Empty(Run(inMemory).Findings);
        Assert.False(Skipped(Run(inMemory), PgPlanRules.RuleSpill));
        Assert.True(Skipped(Run(notAnalyzed), PgPlanRules.RuleSpill));
    }

    /* #13473: the leader sorted in memory, or took no rows and has no sort figures, and two of three workers sorted on disk. */
    [Theory]
    [InlineData("\"Sort Method\":\"quicksort\",\"Sort Space Used\":25,\"Sort Space Type\":\"Memory\",")]
    [InlineData("")]
    public void Spill_OnlyInParallelWorkers_IsReportedWithWhatTheWorkersWrote(string leader)
    {
        var plan = """
            {"Plan":{"Node Type":"Sort","Plan Rows":100,"Actual Rows":100,"Actual Loops":4,"Actual Total Time":70.0,LEADER
              "Workers":[
                {"Worker Number":0,"Sort Method":"external merge","Sort Space Used":30000,"Sort Space Type":"Disk"},
                {"Worker Number":1,"Sort Method":"external merge","Sort Space Used":12000,"Sort Space Type":"Disk"},
                {"Worker Number":2,"Sort Method":"quicksort","Sort Space Used":900,"Sort Space Type":"Memory"}]}}
            """.Replace("LEADER", leader, System.StringComparison.Ordinal);
        var analysis = Run(plan);

        var fired = Assert.Single(Fired(analysis, PgPlanRules.RuleSpill));
        Assert.Contains("2 parallel workers", fired.Message);
        Assert.Contains("42,000 kB", fired.Message);
        Assert.False(Skipped(analysis, PgPlanRules.RuleSpill));
    }

    /* #12275: an Incremental Sort carries Full-sort Groups and Pre-sorted Groups objects, never a node-level Sort Space Type. */
    [Fact]
    public void Spill_IncrementalSortWithADiskGroup_FiresAndReportsTheDiskPeak()
    {
        const string spilled = """
            {"Plan":{"Node Type":"Incremental Sort","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":300.0,
              "Full-sort Groups":{"Group Count":2,"Sort Methods Used":["quicksort"],"Sort Space Memory":{"Average Sort Space Used":30,"Peak Sort Space Used":40}},
              "Pre-sorted Groups":{"Group Count":3,"Sort Methods Used":["external merge","quicksort"],"Sort Space Memory":{"Average Sort Space Used":20,"Peak Sort Space Used":25},"Sort Space Disk":{"Average Sort Space Used":9000,"Peak Sort Space Used":12000}},
              "Plans":[{"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Plan Rows":100,"Actual Rows":100,"Actual Loops":1,"Actual Total Time":100.0}]}}
            """;
        var analysis = Run(spilled);
        var fired = Fired(analysis, PgPlanRules.RuleSpill);

        Assert.Single(fired);
        Assert.Equal("Incremental Sort", fired[0].NodeType);
        Assert.Contains("12,000 kB", fired[0].Message);
        Assert.Contains("external merge", fired[0].Message);
        Assert.False(Skipped(analysis, PgPlanRules.RuleSpill));
    }

    [Fact]
    public void Spill_IncrementalSortThatStayedInMemory_DoesNotFire_AndIsNotSkipped()
    {
        const string inMemory = """
            {"Plan":{"Node Type":"Incremental Sort","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,
              "Full-sort Groups":{"Group Count":1,"Sort Methods Used":["quicksort"],"Sort Space Memory":{"Average Sort Space Used":25,"Peak Sort Space Used":25}}}}
            """;
        var analysis = Run(inMemory);

        Assert.Empty(Fired(analysis, PgPlanRules.RuleSpill));
        Assert.False(Skipped(analysis, PgPlanRules.RuleSpill));
    }

    [Fact]
    public void Spill_IncrementalSortWithoutGroupBlocks_IsSkipped()
    {
        const string estimateOnly = """
            {"Plan":{"Node Type":"Incremental Sort","Plan Rows":10}}
            """;

        Assert.True(Skipped(Run(estimateOnly), PgPlanRules.RuleSpill));
    }

    [Fact]
    public void LossyBitmap_IsReported_AndWithoutHeapBlockCountersIsSkipped()
    {
        const string lossy = """
            {"Plan":{"Node Type":"Bitmap Heap Scan","Relation Name":"orders","Plan Rows":90000,"Actual Rows":90000,"Actual Loops":1,"Actual Total Time":400.0,"Rows Removed by Index Recheck":80000,"Exact Heap Blocks":1000,"Lossy Heap Blocks":4500}}
            """;
        const string notAnalyzed = """
            {"Plan":{"Node Type":"Bitmap Heap Scan","Relation Name":"orders","Plan Rows":90000}}
            """;

        var finding = Assert.Single(Fired(Run(lossy), PgPlanRules.RuleLossyBitmap));
        Assert.Contains("4,500 lossy", finding.Message);
        Assert.Contains("80,000 rows", finding.Message);
        Assert.True(Skipped(Run(notAnalyzed), PgPlanRules.RuleLossyBitmap));
    }

    /// <summary>One Index Scan whose Filter removes 400 rows per loop to return 2, over 50 loops.</summary>
    private static string FilteredIndexScan(int loops) => $$$"""
        {"Plan":{"Node Type":"Index Scan","Relation Name":"orders","Index Name":"orders_customer_idx","Total Cost":40.0,"Plan Rows":2,"Actual Rows":2,"Actual Loops":{{{loops}}},"Actual Total Time":0.5,"Filter":"(status = ?)","Rows Removed by Filter":400}}
        """;

    [Fact]
    public void FilteredOutIndexScan_CountsRemovedRowsOverEveryLoop()
    {
        /* 400 removed per loop is 400 rows on one loop, under the floor, and 20,000 over fifty. The raw per-loop number would never fire. */
        Assert.Empty(Fired(Run(FilteredIndexScan(1)), PgPlanRules.RuleFilteredOutIndexScan));

        var finding = Assert.Single(Fired(Run(FilteredIndexScan(50)), PgPlanRules.RuleFilteredOutIndexScan));
        Assert.Equal("orders", finding.Relation);
        Assert.Contains("20,000", finding.Message);
        Assert.Contains("return 100", finding.Message);
        Assert.Contains("orders_customer_idx", finding.Message);
    }

    [Fact]
    public void FilteredOutIndexScan_WithoutRowsRemoved_IsSkipped_AndANodeThatNeverRanIsIgnored()
    {
        const string notAnalyzed = """
            {"Plan":{"Node Type":"Index Scan","Relation Name":"orders","Plan Rows":2,"Filter":"(status = ?)"}}
            """;
        const string neverRan = """
            {"Plan":{"Node Type":"Index Scan","Relation Name":"orders","Plan Rows":2,"Actual Rows":0,"Actual Loops":0,"Filter":"(status = ?)","Rows Removed by Filter":0}}
            """;

        Assert.True(Skipped(Run(notAnalyzed), PgPlanRules.RuleFilteredOutIndexScan));
        Assert.Empty(Run(neverRan).Findings);
    }

    [Fact]
    public void WorkersLaunchedShort_IsReported_AndAFullLaunchIsNot()
    {
        const string gather = """
            {"Plan":{"Node Type":"Gather","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,"Workers Planned":4,"Workers Launched":1,"Plans":[
              {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":2}]}}
            """;
        const string full = """
            {"Plan":{"Node Type":"Gather","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,"Workers Planned":4,"Workers Launched":4}}
            """;
        const string notAnalyzed = """
            {"Plan":{"Node Type":"Gather","Plan Rows":10,"Workers Planned":4}}
            """;

        var finding = Assert.Single(Fired(Run(gather), PgPlanRules.RuleWorkersShort));
        Assert.Contains("planned 4", finding.Message);
        Assert.Contains("launched 1", finding.Message);
        Assert.Empty(Run(full).Findings);
        Assert.False(Skipped(Run(full), PgPlanRules.RuleWorkersShort));
        Assert.True(Skipped(Run(notAnalyzed), PgPlanRules.RuleWorkersShort));
    }

    private const string JitPlan = """
        {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1},
         "JIT":{"Functions":40,"Options":{"Inlining":true,"Optimization":true,"Expressions":true,"Deforming":true},
                "Timing":{"Generation":5.0,"Inlining":40.0,"Optimization":300.0,"Emission":150.0,"Total":495.0}}}
        """;

    [Fact]
    public void JitShare_DividesByTheCapturesDuration_BecauseAutoExplainJsonHasNoExecutionTime()
    {
        var analysis = Run(JitPlan, captureDurationMs: 1000);
        var finding = Assert.Single(Fired(analysis, PgPlanRules.RuleJitShare));

        Assert.Equal(PlanWarningSeverity.Warning, finding.Severity);
        Assert.Contains("495 ms of a 1,000 ms statement", finding.Message);
        Assert.Equal(0.495, analysis.Evidence.JitShareOfDuration!.Value, 6);

        /* A statement long enough that JIT is a small share does not fire. */
        Assert.Empty(Run(JitPlan, captureDurationMs: 60_000).Findings);
    }

    [Fact]
    public void JitShare_WithoutADurationOrJitTiming_IsSkipped_AndAPlanWithoutJitIsNot()
    {
        const string noTiming = """
            {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10},"JIT":{"Functions":40}}
            """;
        const string noJit = """
            {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10}}
            """;

        Assert.True(Skipped(Run(JitPlan), PgPlanRules.RuleJitShare));
        Assert.True(Skipped(Run(noTiming, 1000), PgPlanRules.RuleJitShare));
        Assert.False(Skipped(Run(noJit, 1000), PgPlanRules.RuleJitShare));
    }

    [Fact]
    public void SeqScanOnTheInnerSideOfALoop_IsReported_FromEstimatesWhenThePlanWasNotAnalyzed()
    {
        const string explainOnly = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Total Cost":9000.0,"Plan Rows":500,"Plans":[
              {"Node Type":"Index Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":50.0,"Plan Rows":500},
              {"Node Type":"Seq Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":1500.0,"Plan Rows":1,"Filter":"(id = orders.customer_id)"}]}}
            """;
        var analysis = Run(explainOnly);

        var finding = Assert.Single(Fired(analysis, PgPlanRules.RuleInnerSeqScan));
        Assert.Equal("customers", finding.Relation);
        Assert.Contains("500 time(s) (estimated from the outer side)", finding.Message);
        /* The loop rule that needs actuals is skipped on the same plan, not reported clean. */
        Assert.True(Skipped(analysis, PgPlanRules.RuleMisestimateIntoNestedLoop));
    }

    [Fact]
    public void SeqScanOnTheInnerSide_UsesMeasuredLoops_AndIgnoresACheapOrSingleLoopScan()
    {
        const string measured = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":500,"Actual Rows":500,"Actual Loops":1,"Plans":[
              {"Node Type":"Index Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":50.0,"Plan Rows":500,"Actual Rows":500,"Actual Loops":1,"Actual Total Time":5.0},
              {"Node Type":"Seq Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":1500.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":500,"Actual Total Time":3.0,"Filter":"(id = orders.customer_id)"}]}}
            """;
        const string singleLoop = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":1,"Actual Rows":1,"Actual Loops":1,"Plans":[
              {"Node Type":"Index Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":1},
              {"Node Type":"Seq Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":1500.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":1}]}}
            """;
        const string cheap = """
            {"Plan":{"Node Type":"Nested Loop","Plan Rows":500,"Plans":[
              {"Node Type":"Index Scan","Parent Relationship":"Outer","Relation Name":"orders","Plan Rows":500},
              {"Node Type":"Seq Scan","Parent Relationship":"Inner","Relation Name":"tiny","Total Cost":1.2,"Plan Rows":1}]}}
            """;

        var finding = Assert.Single(Fired(Run(measured), PgPlanRules.RuleInnerSeqScan));
        Assert.Contains("500 time(s) (measured) for 1,500 ms over every loop", finding.Message);
        Assert.Equal(PlanWarningSeverity.Critical, finding.Severity);
        Assert.Empty(Fired(Run(singleLoop), PgPlanRules.RuleInnerSeqScan));
        Assert.Empty(Fired(Run(cheap), PgPlanRules.RuleInnerSeqScan));
    }

    [Fact]
    public void ExclusiveTime_MultipliesByLoops_AndSubtractsTheChildren()
    {
        var plan = PgPlanParser.Parse(MisestimateIntoLoop)!;
        var root = plan.Root;
        var inner = root.Children[1];

        /* 0.02 ms per loop over 5,000 loops is 100 ms, not 0.02. */
        Assert.Equal(100, inner.TotalTimeMs!.Value, 6);
        /* 300 total, less the outer's 20 ms and the inner's 100 ms. */
        Assert.Equal(180, root.ExclusiveTimeMs!.Value, 6);
    }

    [Fact]
    public void AnArrayRootFromExplain_ReadsItsPlanningAndExecutionTime()
    {
        const string explain = """
            [{"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,"Actual Total Time":1.0},"Planning Time":0.4,"Execution Time":1000.0,
              "JIT":{"Functions":2,"Timing":{"Total":600.0}}}]
            """;
        var analysis = Run(explain);

        Assert.Equal(0.4, analysis.Evidence.PlanningTimeMs!.Value, 6);
        Assert.Equal(1000, analysis.Evidence.ExecutionTimeMs!.Value, 6);
        Assert.Single(Fired(analysis, PgPlanRules.RuleJitShare));
    }

    [Fact]
    public void AnEstimatedPlan_SkipsEveryRuleThatNeedsMeasuredValues_AndKeepsTheRuleThatRunsOnEstimates()
    {
        /* #12361: the same plan trips PGP01 with its actual rows. As an estimated (generic) plan the rule is skipped, never run on values the plan does not have. */
        var plan = PgPlanParser.Parse(MisestimateIntoLoop)!;
        Assert.Single(Fired(PgPlanRules.Analyze(plan, null), PgPlanRules.RuleMisestimateIntoNestedLoop));

        var estimated = PgPlanRules.Analyze(plan, null, estimated: true);
        Assert.Empty(Fired(estimated, PgPlanRules.RuleMisestimateIntoNestedLoop));
        foreach (var rule in new[]
        {
            PgPlanRules.RuleMisestimateIntoNestedLoop, PgPlanRules.RuleSpill, PgPlanRules.RuleLossyBitmap,
            PgPlanRules.RuleFilteredOutIndexScan, PgPlanRules.RuleWorkersShort, PgPlanRules.RuleJitShare,
        })
            Assert.True(Skipped(estimated, rule), rule);

        /* PGP07 reads cost and estimated rows alone, so it still fires on an estimated plan, from the estimate and with no measured time. */
        const string innerSeqScan = """
            {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Total Cost":9000.0,"Plan Rows":500,"Actual Rows":500,"Actual Loops":1,"Plans":[
              {"Node Type":"Index Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":50.0,"Plan Rows":500},
              {"Node Type":"Seq Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":1500.0,"Plan Rows":1,"Actual Loops":2,"Actual Total Time":5000.0}]}}
            """;
        var inner = PgPlanRules.Analyze(PgPlanParser.Parse(innerSeqScan)!, null, estimated: true);
        var finding = Assert.Single(Fired(inner, PgPlanRules.RuleInnerSeqScan));
        Assert.Contains("500 time(s) (estimated from the outer side)", finding.Message);
        Assert.DoesNotContain("ms over every loop", finding.Message);
    }

    [Fact]
    public void ACompareWithAnEstimatedSide_SaysSo()
    {
        var comparison = PgPlanCompare.Compare(MisestimateIntoLoop, MisestimateIntoLoop, null, null, estimatedA: true, estimatedB: false);

        Assert.NotNull(comparison);
        Assert.Contains("Plan A is an estimated plan", comparison.EstimateNote);
        Assert.Empty(Fired(comparison.FindingsA, PgPlanRules.RuleMisestimateIntoNestedLoop));
        Assert.Single(Fired(comparison.FindingsB, PgPlanRules.RuleMisestimateIntoNestedLoop));
        Assert.Null(PgPlanCompare.Compare(MisestimateIntoLoop, MisestimateIntoLoop)!.EstimateNote);
    }

    [Fact]
    public void NotAPlan_ParsesToNull()
    {
        Assert.Null(PgPlanParser.Parse("Seq Scan on orders"));
        Assert.Null(PgPlanParser.Parse("{\"Plan\":{\"Plan Rows\":1}}"));
        Assert.Null(PgPlanParser.Parse(null));
    }

    [Fact]
    public void TheAnswer_CarriesStatusEvidenceFindingsAndSkippedRules()
    {
        var withFinding = Run(MisestimateIntoLoop);
        using var ok = JsonDocument.Parse(DarlingMcpPgPlanTools.BuildAnalysisJson("srv", -5, "abc", null, PgPlanParser.Parse(MisestimateIntoLoop)!, withFinding, "captured"));
        Assert.Equal("ok", ok.RootElement.GetProperty("status").GetString());
        /* A string: an int8 past 2^53 does not survive a JSON number. */
        Assert.Equal("-5", ok.RootElement.GetProperty("query_id").GetString());
        Assert.Equal("PGP01", ok.RootElement.GetProperty("findings")[0].GetProperty("rule_id").GetString());
        Assert.Equal("critical", ok.RootElement.GetProperty("findings")[0].GetProperty("severity").GetString());
        Assert.True(ok.RootElement.GetProperty("evidence").GetProperty("actuals").GetProperty("present").GetBoolean());

        const string healthyButUnanalyzed = """{"Plan":{"Node Type":"Sort","Plan Rows":10}}""";
        var quiet = PgPlanParser.Parse(healthyButUnanalyzed)!;
        using var empty = JsonDocument.Parse(DarlingMcpPgPlanTools.BuildAnalysisJson("srv", null, null, null, quiet, PgPlanRules.Analyze(quiet, null), "supplied"));
        Assert.Equal("empty", empty.RootElement.GetProperty("status").GetString());
        Assert.Equal("PGP02", empty.RootElement.GetProperty("rules_skipped")[0].GetProperty("rule_id").GetString());
        Assert.False(empty.RootElement.GetProperty("evidence").GetProperty("actuals").GetProperty("present").GetBoolean());
    }
}
