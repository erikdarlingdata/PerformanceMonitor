/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10977: the PerfCast tab's plan risk area, rendered on an STA thread: one row per listed query (hash, crossing multiplier, state word,
/// grant and line), the count left off the list, and the section's sentence when it lists no risk.
/// </summary>
public sealed class PerfCastTabPlanRiskRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static CpuProjection Seed()
    {
        var hours = Enumerable.Range(0, 24)
            .Select(i => new CpuProjectionHour(AsOf.AddHours(i), 40, 30, 35, 45, 30, 50))
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            40,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "Headroom sentence."),
            new[] { new PerfCastAssumption("weekly_shape", "The workload keeps its weekly shape over the lookahead.") },
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 50, hours, Array.Empty<CpuCountChange>(), null, null, null, summary, true);
    }

    private static PlanRiskResult OneListed(int leftOff) => new(
        PlanRiskEngine.StatePlanRisk, "One query's grant would pass its line.", 3, 3, 0, 0,
        [new PlanRiskEntry("0xE01", "db", 50000, 1, PlanRiskEngine.SignalGrant, PlanRiskEngine.EntryCrossesWithGrowth, 1.3m,
            PlanRiskEngine.LinePerQueryGrantCap, 52428, PlanRiskEngine.LineSourcePlan, 40960, 52941, null, null, "estimated", ["Sort"],
            "At 1.3x data, this query's estimated memory grant would pass its line. " + PlanRiskEngine.NotAForecastClause)],
        leftOff, [PlanRiskEngine.SeekTippingPointLeftOut], [], 2048, null);

    private static PerfCastTab Shown(ViewerPerfCastPlanRisk planRisk)
    {
        var tab = new PerfCastTab();
        tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), PlanRisk: planRisk));
        return tab;
    }

    private static List<PerfCastPlanRiskRow> Rows(PerfCastTab tab) =>
        Assert.IsAssignableFrom<IEnumerable<PerfCastPlanRiskRow>>(((DataGrid)tab.FindName("PlanRiskDataGrid")).ItemsSource).ToList();

    private static TextBlock Line(PerfCastTab tab, string name) => (TextBlock)tab.FindName(name);

    [Fact]
    public void AProjectionWithOneListedQuery_ShowsItsRow_AndTheLeftOffCount_AndNoNote()
    {
        StaTestThread.Run(() =>
        {
            var result = OneListed(leftOff: 2);
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));

            var row = Assert.Single(Rows(tab));
            Assert.Equal("0xE01", row.QueryHash);
            Assert.Equal("1.3x", row.Multiplier);
            Assert.Equal(PlanRiskEngine.EntryCrossesWithGrowth, row.State);
            Assert.Equal("40,960 KB", row.Grant);
            Assert.Equal("per_query_grant_cap 52,428 KB (plan_estimated_available_memory_grant)", row.Line);

            Assert.Equal(Visibility.Visible, Line(tab, "PlanRiskLeftOffLine").Visibility);
            Assert.Equal("2 more flagged queries are left off the list.", Line(tab, "PlanRiskLeftOffLine").Text);
            Assert.Equal(Visibility.Collapsed, Line(tab, "PlanRiskNoteLine").Visibility);

            /* #11072: one query left off reads in the singular. */
            var one = OneListed(leftOff: 1);
            var oneTab = Shown(new ViewerPerfCastPlanRisk(one.State, one.Sentence, one));
            Assert.Equal("1 more flagged query is left off the list.", Line(oneTab, "PlanRiskLeftOffLine").Text);

            /* Clearing the view clears the rows. */
            tab.Show(null);
            Assert.Empty(Rows(tab));
        });
    }

    private static PlanRiskEntry Entry(string hash, int rank, string state, decimal multiplier, long todayKb) =>
        new(hash, "db", 50000 - rank, rank, PlanRiskEngine.SignalGrant, state, multiplier, PlanRiskEngine.LinePerQueryGrantCap, 52428,
            PlanRiskEngine.LineSourcePlan, todayKb, todayKb, null, null, "estimated", ["Sort"], "Sentence.");

    /// <summary>The order of the grid's rows after a sort on the column headed <paramref name="header"/>, the sort a header click asks of
    /// the grid's view through the column's own SortMemberPath.</summary>
    private static List<string> SortedOn(PerfCastTab tab, string header)
    {
        var grid = (DataGrid)tab.FindName("PlanRiskDataGrid");
        var column = Assert.Single(grid.Columns, c => string.Equals(c.Header as string, header, StringComparison.Ordinal));
        var view = System.Windows.Data.CollectionViewSource.GetDefaultView(grid.ItemsSource);
        view.SortDescriptions.Clear();
        view.SortDescriptions.Add(new System.ComponentModel.SortDescription(column.SortMemberPath, System.ComponentModel.ListSortDirection.Ascending));
        return view.Cast<PerfCastPlanRiskRow>().Select(r => r.QueryHash).ToList();
    }

    [Fact]
    public void TheMultiplierAndGrantColumns_SortOnTheirNumbers_NotTheirText()
    {
        StaTestThread.Run(() =>
        {
            /* As text, "10,000 KB" sorts before "9,000 KB", and "today" after "2.0x". */
            var result = new PlanRiskResult(
                PlanRiskEngine.StatePlanRisk, "Three queries.", 3, 3, 0, 0,
                [
                    Entry("0xA", 1, PlanRiskEngine.EntryCrossesWithGrowth, 2.0m, 10_000),
                    Entry("0xB", 2, PlanRiskEngine.EntryCappedToday, 1.0m, 100_000),
                    Entry("0xC", 3, PlanRiskEngine.EntryCrossesWithGrowth, 10.0m, 9_000),
                ],
                0, [PlanRiskEngine.SeekTippingPointLeftOut], [], 100_000, null);
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));

            Assert.Equal(["0xC", "0xA", "0xB"], SortedOn(tab, "Grant today"));
            Assert.Equal(["0xB", "0xA", "0xC"], SortedOn(tab, "Crosses at"));
        });
    }

    [Fact]
    public void AListedSectionWhoseSpillsWereNotRead_ShowsItsSentence_BesideItsRows()
    {
        StaTestThread.Run(() =>
        {
            /* #11039: the rows stay, and the note says the spills were not read. */
            const string sentence = "One query's grant would pass its line. The spill read did not finish within its 5 s, so no query's spills are shown and no query is judged on its spills.";
            var result = OneListed(leftOff: 0) with { Sentence = sentence, SpillsRead = false };
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));

            Assert.Equal("0xE01", Assert.Single(Rows(tab)).QueryHash);
            var note = Line(tab, "PlanRiskNoteLine");
            Assert.Equal(Visibility.Visible, note.Visibility);
            Assert.Equal("Plan risk (plan_risk): " + sentence, note.Text);
        });
    }

    [Fact]
    public void ASectionThatFailed_ShowsItsSentence_AndNoRows()
    {
        StaTestThread.Run(() =>
        {
            var tab = Shown(ViewerPerfCastPlanRisk.FailedFor(new InvalidOperationException("seam"), 30));

            Assert.Empty(Rows(tab));
            var note = Line(tab, "PlanRiskNoteLine");
            Assert.Equal(Visibility.Visible, note.Visibility);
            Assert.Equal("Plan risk (failed): The plan risk read failed (InvalidOperationException), so no plan risks are given. The CPU projection is unaffected.", note.Text);
            Assert.Equal(Visibility.Collapsed, Line(tab, "PlanRiskLeftOffLine").Visibility);
        });
    }
}
