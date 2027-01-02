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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12275 part 3: the Viewer's plan compare. The mark, figure and sentence mapping and the choice of the second plan are pure, so they run
/// without WPF. One test builds the window on the shared STA thread, the way <see cref="PgPlanTreeWindowTests"/> does, because a window built
/// in code that forgets the theme merge throws on its first open (#12326).
/// </summary>
public sealed class PgPlanCompareViewerTests
{
    private static string Fixture(string name) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "pg-plan-tree", name));

    private const string Accurate = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":5000,"Actual Rows":5000,"Actual Loops":1,"Plans":[
          {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5000,"Actual Rows":5000,"Actual Loops":1},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000}]}}
        """;

    private const string Misestimated = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":5,"Actual Rows":5000,"Actual Loops":1,"Plans":[
          {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5,"Actual Rows":5000,"Actual Loops":1},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000}]}}
        """;

    private static PgPlanComparison Compare(string a, string b)
    {
        var comparison = PgPlanCompare.Compare(a, b);
        Assert.NotNull(comparison);
        return comparison;
    }

    [Fact]
    public void AnEstimatedShapeWithNoDurations_GivesNoZeroInTheGridRow_AndAMeasuredOneKeepsItsRoundedNumbers()
    {
        /* #12364: the reader gives null durations for a shape no execution measured, and the grid row carries null (an empty cell), not 0. */
        PgDisplay.CapturedPlanRow RowWith(double? total, double? max, double? avg, string source) => PgDisplay.CapturedPlan(
            new PerformanceMonitor.Darling.Storage.DarlingPgPlanCaptureReader.PgPlanCaptureRow(
                QueryId: 7, PlanHash: "abcdef0123456789", TopNodeType: "Seq Scan", NodeCount: 3, Captures: 1, TotalDurationMs: total, MaxDurationMs: max, AvgDurationMs: avg,
                PlanJson: Accurate, LastSeen: new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc), PlanSource: source));

        var estimated = RowWith(null, null, null, "generic");
        Assert.Null(estimated.TotalDurationMs);
        Assert.Null(estimated.MaxDurationMs);
        Assert.Null(estimated.AvgDurationMs);

        var measured = RowWith(12.34, 8.76, 6.17, "auto_explain");
        Assert.Equal(12.3, measured.TotalDurationMs);
        Assert.Equal(8.8, measured.MaxDurationMs);
        Assert.Equal(6.2, measured.AvgDurationMs);
    }

    [Fact]
    public void AGenericPlanIsMarkedEstimated_InTheGridRow_TheCompareMenu_TheTreeTitle_AndTheCompareHeader()
    {
        /* #12361: a row from EXPLAIN (GENERIC_PLAN) reads Estimated, an auto_explain row reads Actual, and the compare of one against the other says which side is which. */
        PgDisplay.CapturedPlanRow RowFrom(string source) => PgDisplay.CapturedPlan(new PerformanceMonitor.Darling.Storage.DarlingPgPlanCaptureReader.PgPlanCaptureRow(
            QueryId: 7, PlanHash: "abcdef0123456789", TopNodeType: "Seq Scan", NodeCount: 3, Captures: 1, TotalDurationMs: 0, MaxDurationMs: 0, AvgDurationMs: 0,
            PlanJson: Accurate, LastSeen: new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc), PlanSource: source));
        var generic = RowFrom("generic");
        var actual = RowFrom("auto_explain");

        Assert.True(generic.IsEstimated);
        Assert.Equal("Estimated", generic.PlanSourceText);
        Assert.False(actual.IsEstimated);
        Assert.Equal("Actual", actual.PlanSourceText);
        Assert.Contains("(Estimated)", PgPlanCompareChoices.Label(generic));
        Assert.DoesNotContain("Estimated", PgPlanCompareChoices.Label(actual));
        Assert.Contains("Estimated", PgPlanTreeWindow.PlanTitle(true));
        Assert.Equal("PostgreSQL plan", PgPlanTreeWindow.PlanTitle(false));

        var comparison = PgPlanCompareWindow.BuildComparison(Accurate, Accurate, null, null, estimatedA: true, estimatedB: false);
        Assert.NotNull(comparison);
        Assert.StartsWith("Plan A is an estimated plan", PgPlanCompareText.Sentence(comparison));
    }

    [Fact]
    public void ASeqScanThatBecomesAnIndexScan_IsRemovedOnSideA_AndAddedOnSideB_AndEachSideKeepsOnlyItsOwnNodes()
    {
        var comparison = Compare(Fixture("nested-loop-loops.json"), Fixture("seq-scan-to-index-scan.json"));

        var a = PgPlanCompareText.Side(comparison, true);
        var b = PgPlanCompareText.Side(comparison, false);

        Assert.Equal(["same", "removed", "same"], a.Select(c => c.Mark).ToArray());
        Assert.Equal(["same", "same", "added"], b.Select(c => c.Mark).ToArray());
        Assert.Contains("Seq Scan", a[1].Node);
        Assert.Contains("Index Scan", b[2].Node);
        /* The removed node's figures are plan A's own, and a node plan B lacks is not drawn on side B at all. */
        Assert.Equal("200", a[1].SelfMs);
        Assert.DoesNotContain(b, c => c.Node.Contains("Seq Scan", StringComparison.Ordinal));
    }

    [Fact]
    public void ANodeThatMoved_IsChanged_AndSaysWhatMovedWithTheSignedDifference_BMinusA()
    {
        var comparison = Compare(Accurate, Misestimated);

        var b = PgPlanCompareText.Side(comparison, false);

        Assert.Equal(["changed", "changed", "same"], b.Select(c => c.Mark).ToArray());
        Assert.Equal("Est. rows 5,000 -> 5 (-4,995)", b[1].Change);
        Assert.Equal("", b[2].Change);
        Assert.Equal("5,000", PgPlanCompareText.Side(comparison, true)[1].EstimatedRows);
        Assert.Equal("5", b[1].EstimatedRows);
    }

    [Fact]
    public void AFigureAPlanDoesNotCarry_IsADash_NeverZero_AndDoesNotMakeTheNodeChanged()
    {
        const string estimateOnly = """{"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10}}""";
        const string analyzed = """
            {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1,"Actual Total Time":4.0,"Shared Hit Blocks":7}}
            """;

        var comparison = Compare(estimateOnly, analyzed);
        var a = Assert.Single(PgPlanCompareText.Side(comparison, true));
        var b = Assert.Single(PgPlanCompareText.Side(comparison, false));

        Assert.Equal("same", a.Mark);
        Assert.Equal(new[] { "-", "-", "-", "-" }, new[] { a.ActualRows, a.SelfMs, a.SharedHit, a.Temp });
        Assert.Equal(new[] { "10", "4", "7" }, new[] { b.ActualRows, b.SelfMs, b.SharedHit });
        Assert.Equal("", a.Change);
        Assert.Equal("-", PgPlanCompareText.Figure(null));
        Assert.Equal("0", PgPlanCompareText.Figure(0));
    }

    [Fact]
    public void TheSentence_SaysSameShape_OrCountsTheMarks_AndNamesTheExecutionTimesOnlyWhenBothPlansHaveThem()
    {
        var same = Compare(Accurate, Accurate);
        Assert.Contains("Same shape", PgPlanCompareText.Sentence(same), StringComparison.Ordinal);
        Assert.Contains("all 3 nodes", PgPlanCompareText.Sentence(same), StringComparison.Ordinal);

        var moved = Compare(Accurate, Misestimated);
        var movedText = PgPlanCompareText.Sentence(moved);
        Assert.Contains("2 changed", movedText, StringComparison.Ordinal);
        Assert.Contains("0 added", movedText, StringComparison.Ordinal);
        Assert.Contains("0 removed", movedText, StringComparison.Ordinal);
        Assert.Contains("1 unchanged", movedText, StringComparison.Ordinal);
        Assert.Contains("not in both plans", movedText, StringComparison.Ordinal);

        const string fast = """{"Execution Time":10.5,"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1}}""";
        const string slow = """{"Execution Time":40,"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":99,"Actual Rows":10,"Actual Loops":1}}""";
        var timed = PgPlanCompareText.Sentence(Compare(fast, slow));
        Assert.Contains("1 changed", timed, StringComparison.Ordinal);
        Assert.Contains("0 unchanged", timed, StringComparison.Ordinal);
        Assert.Contains("10.5 ms to 40 ms", timed, StringComparison.Ordinal);
        Assert.Contains("+29.5 ms", timed, StringComparison.Ordinal);
    }

    [Fact]
    public void APlanWithNoStoredText_IsNamedByItsSide_AndTwoPlansWithTextAreNotUnavailable()
    {
        Assert.Contains("plan A", PgPlanCompareText.Unavailable("", Accurate)!, StringComparison.Ordinal);
        Assert.DoesNotContain("plan B", PgPlanCompareText.Unavailable("", Accurate)!, StringComparison.Ordinal);
        Assert.Contains("plan A and plan B", PgPlanCompareText.Unavailable(null, " ")!, StringComparison.Ordinal);
        Assert.Null(PgPlanCompareText.Unavailable(Accurate, Misestimated));
        Assert.Null(PgPlanCompare.Compare("{\"Plan\": {\"Node Ty", Accurate));
    }

    [Fact]
    public void TheFindingLines_ListTheWorstFirst_AndSayNoFindingsForACleanPlan()
    {
        var comparison = Compare(Accurate, Misestimated);

        var clean = PgPlanCompareText.FindingLines(comparison.FindingsA);
        var flagged = PgPlanCompareText.FindingLines(comparison.FindingsB);

        Assert.Equal("No findings.", clean[0]);
        Assert.Contains("PGP01", flagged[0], StringComparison.Ordinal);
    }

    private static PgDisplay.CapturedPlanRow Row(long queryId, string hash, int day, int seenDays = 1) => new()
    {
        QueryId = queryId,
        QueryIdText = queryId.ToString(System.Globalization.CultureInfo.InvariantCulture),
        PlanHash = hash,
        TopNodeType = "Seq Scan",
        PlanJson = Accurate,
        FirstSeen = new DateTime(2026, 12, day, 0, 0, 0, DateTimeKind.Utc),
        LastSeen = new DateTime(2026, 12, day + seenDays, 0, 0, 0, DateTimeKind.Utc),
    };

    [Fact]
    public void TheChoices_AreTheOtherPlanShapesOfTheSameQueryId_NewestFirst_AndNothingForQueryIdZero()
    {
        var current = Row(7, "aaaaaaaaaaaaaaaa", 1);
        var rows = new List<PgDisplay.CapturedPlanRow>
        {
            current,
            Row(7, "bbbbbbbbbbbbbbbb", 2),
            Row(8, "cccccccccccccccc", 3),
            Row(7, "dddddddddddddddd", 5),
            Row(7, "aaaaaaaaaaaaaaaa", 9),
            Row(0, "eeeeeeeeeeeeeeee", 4),
            Row(0, "ffffffffffffffff", 6),
        };

        Assert.Equal(["dddddddddddddddd", "bbbbbbbbbbbbbbbb"], PgPlanCompareChoices.Others(rows, current).Select(r => r.PlanHash).ToArray());
        Assert.Empty(PgPlanCompareChoices.Others(rows, rows[5]));
        Assert.Empty(PgPlanCompareChoices.Others([current], current));
    }

    [Fact]
    public void ThePlanSeenFirst_IsSideA_WhicheverRowWasRightClicked()
    {
        var older = Row(7, "aaaaaaaaaaaaaaaa", 1);
        var newer = Row(7, "bbbbbbbbbbbbbbbb", 5);

        Assert.Same(older, PgPlanCompareChoices.Order(newer, older).A);
        Assert.Same(newer, PgPlanCompareChoices.Order(newer, older).B);
        Assert.Same(older, PgPlanCompareChoices.Order(older, newer).A);
        Assert.StartsWith("aaaaaaaaaaaa: Seq Scan, seen 2026-12-01 00:00 to 2026-12-02 00:00 UTC", PgPlanCompareChoices.Label(older), StringComparison.Ordinal);
    }

    private static IEnumerable<T> Logical<T>(DependencyObject parent) where T : DependencyObject
    {
        foreach (var child in LogicalTreeHelper.GetChildren(parent).OfType<DependencyObject>())
        {
            if (child is T match)
                yield return match;
            foreach (var nested in Logical<T>(child))
                yield return nested;
        }
    }

    /// <summary>A plan whose JIT timing is half a one second statement. The JSON has no Execution Time, so the share needs the capture's duration.</summary>
    private const string JitPlan = """
        {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1},
         "JIT":{"Functions":40,"Timing":{"Generation":5.0,"Inlining":40.0,"Optimization":300.0,"Emission":150.0,"Total":495.0}}}
        """;

    [Fact]
    public void TheWindowsCompare_RunsTheJitShareRule_WhenEachCapturesDurationIsPassed_AndSkipsItWhenNoneIs()
    {
        /* #12352: the window used to call Compare without the durations, so PGP06 was skipped for a pair the MCP tool runs it on. */
        var withDurations = PgPlanCompareWindow.BuildComparison(JitPlan, JitPlan, 1000, 1000);
        Assert.NotNull(withDurations);
        Assert.DoesNotContain(withDurations.FindingsA.Skipped, s => s.RuleId == PgPlanRules.RuleJitShare);
        Assert.DoesNotContain(withDurations.FindingsB.Skipped, s => s.RuleId == PgPlanRules.RuleJitShare);
        Assert.Contains(withDurations.FindingsA.Findings, f => f.RuleId == PgPlanRules.RuleJitShare);

        var without = PgPlanCompareWindow.BuildComparison(JitPlan, JitPlan, null, null);
        Assert.NotNull(without);
        Assert.Contains(without.FindingsA.Skipped, s => s.RuleId == PgPlanRules.RuleJitShare);
    }

    [Fact]
    public void TheWindow_ShowsALongNodeNameWhole_OnBothSides()
    {
        const string plan = """
            {"Plan": {"Node Type": "Index Scan", "Index Name": "orders_customer_id_created_at_idx", "Relation Name": "orders", "Alias": "orders",
             "Startup Cost": 0.4, "Total Cost": 610.0, "Plan Rows": 110, "Plan Width": 16}}
            """;

        StaTestThread.Run(() =>
        {
            var window = new PgPlanCompareWindow("compare", plan, plan, "A", "B");
            try
            {
                StaTestThread.ShowOffScreen(window);
                var grids = Logical<DataGrid>(window).ToList();
                Assert.Equal(2, grids.Count);
                Assert.All(grids, PgPlanTreeWindowTests.AssertNodeNamesFit);
            }
            finally
            {
                window.Close();
            }
        });
    }

    [Fact]
    public void TheWindow_BuildsOneGridPerPlan_WhenBothPlansCompare_AndNoGridWhenOneHasNoText()
    {
        StaTestThread.Run(() =>
        {
            var window = new PgPlanCompareWindow("compare", Accurate, Misestimated, "A", "B");
            try
            {
                var grids = Logical<DataGrid>(window).ToList();
                Assert.Equal(2, grids.Count);
                Assert.All(grids, g => Assert.Equal(3, g.Items.Count));
                Assert.Equal(9, grids[0].Columns.Count);
            }
            finally
            {
                window.Close();
            }

            var missing = new PgPlanCompareWindow("compare", "", Misestimated, "A", "B");
            try
            {
                Assert.Empty(Logical<DataGrid>(missing));
            }
            finally
            {
                missing.Close();
            }
        });
    }
}
