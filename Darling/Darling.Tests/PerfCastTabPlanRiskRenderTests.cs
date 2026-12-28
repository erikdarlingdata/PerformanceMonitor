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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10977: the PerfCast tab's plan risk area, rendered on an STA thread: one row per listed query (hash, crossing multiplier, state,
/// grant, line, spills and sentence, the labels in words since #11074), the count left off the list, the section's sentence when it lists
/// no risk, and the line beside the queries multiplier picker when the projection applies less than the picker asks.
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
            Assert.Equal("crosses with growth", row.State);
            Assert.Equal("40,960 KB", row.Grant);
            Assert.Equal("per-query grant cap 52,428 KB (the plan's estimated available memory grant)", row.Line);
            Assert.Equal("", row.Spills);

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
            Assert.Equal("Plan risk: " + sentence, note.Text);
        });
    }

    /// <summary>A listed query that spills today: its own grant is the line, 12 spills in 4 executions, the last at 11-30 21:15 UTC.</summary>
    private static PlanRiskResult OneSpilling() => new(
        PlanRiskEngine.StatePlanRisk, "One query spills today.", 1, 1, 0, 0,
        [new PlanRiskEntry("0xF02", "db", 40000, 1, PlanRiskEngine.SignalSpills, PlanRiskEngine.EntrySpillsToday, 1.0m,
            PlanRiskEngine.LineItsOwnGrant, null, null, null, null, 4, new DateTime(2026, 11, 30, 21, 15, 0, DateTimeKind.Utc),
            "estimated", ["Hash Match"], "Today this query spills past its own grant in 4 executions. " + PlanRiskEngine.NotAForecastClause, 12)],
        0, [PlanRiskEngine.SeekTippingPointLeftOut], [], 2048, null);

    /// <summary>The text of every cell of the plan risk grid's first row as the grid draws it in an off-screen window, by column header.</summary>
    private static Dictionary<string, string> FirstRowCells(PerfCastTab tab)
    {
        var window = new Window { Content = tab, Width = 1400, Height = 900 };
        try
        {
            StaTestThread.ShowOffScreen(window);
            var grid = (DataGrid)tab.FindName("PlanRiskDataGrid");
            window.UpdateLayout();
            grid.ScrollIntoView(grid.Items[0]);
            grid.UpdateLayout();
            var row = grid.ItemContainerGenerator.ContainerFromIndex(0) as DataGridRow;
            Assert.True(row is not null, "the plan risk table drew no row");
            return grid.Columns.ToDictionary(
                c => (string)c.Header,
                c => (c.GetCellContent(row) as TextBlock)?.Text ?? "",
                StringComparer.Ordinal);
        }
        finally
        {
            window.Close();
        }
    }

    [Fact]
    public void ASpillingRow_ShowsItsSentence_ItsSpills_AndItsLabelsInWords()
    {
        StaTestThread.Run(() =>
        {
            /* #11074: the grid draws the entry's sentence, the spill count and last spill time, and the state and line in words. */
            var result = OneSpilling();
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));

            var cells = FirstRowCells(tab);
            Assert.Contains(cells.Values, v => v == result.Queries[0].Sentence);
            Assert.Equal("12 pages spilled, in intervals with 4 executions, last seen 2026-11-30 21:15 UTC", cells["Spills"]);
            Assert.Equal("spills today", cells["State"]);
            Assert.Equal("its own grant", cells["Line"]);
            Assert.DoesNotContain(cells.Values, v => v.Contains('_', StringComparison.Ordinal));
        });
    }

    /// <summary>A listed query whose spilling intervals spilled <paramref name="pages"/> pages (null when the store has no count) in
    /// <paramref name="executions"/> executions.</summary>
    private static PlanRiskEntry Spilling(string hash, int rank, long? pages, long executions) =>
        new(hash, "db", 40000 - rank, rank, PlanRiskEngine.SignalSpills, PlanRiskEngine.EntrySpillsToday, 1.0m,
            PlanRiskEngine.LineItsOwnGrant, null, null, null, null, executions, new DateTime(2026, 12, 8, 14, 0, 0, DateTimeKind.Utc),
            "estimated", ["Hash Match"], "Sentence.", pages);

    [Fact]
    public void TheSpillsColumn_SaysPagesSpilled_AndTheExecutionsOfTheSpillingIntervals_SingularAtOne()
    {
        StaTestThread.Run(() =>
        {
            /* #11074: delta_spills counts 8 KB pages, and the executions are every execution of the intervals that spilled. */
            var result = new PlanRiskResult(
                PlanRiskEngine.StatePlanRisk, "Three queries spill today.", 3, 3, 0, 0,
                [Spilling("0xA", 1, 1, 1), Spilling("0xB", 2, null, 4), Spilling("0xC", 3, 0, 1)],
                0, [PlanRiskEngine.SeekTippingPointLeftOut], [], 2048, null);
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));

            Assert.Collection(
                Rows(tab).Select(r => r.Spills),
                s => { Assert.Contains("1 page ", s, StringComparison.Ordinal); Assert.Contains("1 execution,", s, StringComparison.Ordinal); Assert.Contains("2026-12-08 14:00 UTC", s, StringComparison.Ordinal);  },
                s => { Assert.Contains("4 executions", s, StringComparison.Ordinal); Assert.Contains("2026-12-08 14:00 UTC", s, StringComparison.Ordinal); Assert.DoesNotContain("page", s, StringComparison.Ordinal); },
                s => { Assert.Contains("1 execution,", s, StringComparison.Ordinal); Assert.Contains("2026-12-08 14:00 UTC", s, StringComparison.Ordinal); Assert.DoesNotContain("page", s, StringComparison.Ordinal); });
        });
    }

    [Fact]
    public void TheSpillsColumn_SortsOnItsNumbers_NotItsText()
    {
        StaTestThread.Run(() =>
        {
            /* As text, "100 pages spilled, ..." sorts before "9 pages spilled, ...". A query with no spill sorts first. */
            var result = new PlanRiskResult(
                PlanRiskEngine.StatePlanRisk, "Three queries.", 3, 3, 0, 0,
                [Spilling("0xA", 1, 100, 2), Entry("0xB", 2, PlanRiskEngine.EntryCrossesWithGrowth, 2.0m, 10_000), Spilling("0xC", 3, 9, 2)],
                0, [PlanRiskEngine.SeekTippingPointLeftOut], [], 100_000, null);
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));

            Assert.Equal(["0xB", "0xC", "0xA"], SortedOn(tab, "Spills"));
        });
    }

    [Fact]
    public void TheNoteLine_GivesTheSectionStateInWords_NeverItsEngineLabel()
    {
        StaTestThread.Run(() =>
        {
            /* #11074: a state the tab has words for, a listed section with its spills not read, and a state it has no words for. */
            var nothing = new PlanRiskResult(PlanRiskEngine.StateNothingFlagged, "No checked query crosses its line.", 3, 3, 0, 0, [], 0,
                [PlanRiskEngine.SeekTippingPointLeftOut], [], 2048, null);
            var tab = Shown(new ViewerPerfCastPlanRisk(nothing.State, nothing.Sentence, nothing));
            var flagged = Line(tab, "PlanRiskNoteLine").Text;
            Assert.Contains("(nothing flagged)", flagged, StringComparison.Ordinal);
            Assert.Contains("No checked query crosses its line.", flagged, StringComparison.Ordinal);

            var notRead = OneListed(leftOff: 0) with { SpillsRead = false, Sentence = "The spills were not read." };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), PlanRisk: new ViewerPerfCastPlanRisk(notRead.State, notRead.Sentence, notRead)));
            var listed = Line(tab, "PlanRiskNoteLine").Text;
            Assert.Contains("The spills were not read.", listed, StringComparison.Ordinal);
            Assert.DoesNotContain("(", listed, StringComparison.Ordinal);

            var spillsNotRead = nothing with { State = "spills_not_read", Sentence = "The spill read did not finish." };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), PlanRisk: new ViewerPerfCastPlanRisk(spillsNotRead.State, spillsNotRead.Sentence, spillsNotRead)));
            var spills = Line(tab, "PlanRiskNoteLine").Text;
            Assert.Contains("(spills not read)", spills, StringComparison.Ordinal);
            Assert.Contains("The spill read did not finish.", spills, StringComparison.Ordinal);

            var unknown = nothing with { State = "a_new_engine_state", Sentence = "A new sentence." };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), PlanRisk: new ViewerPerfCastPlanRisk(unknown.State, unknown.Sentence, unknown)));
            var other = Line(tab, "PlanRiskNoteLine").Text;
            Assert.Contains("(a new engine state)", other, StringComparison.Ordinal);
            Assert.Contains("A new sentence.", other, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void SpillsReadForPartOfTheLookback_TheNoteLineNamesTheirFirstTime_WithRisksListedAndWithNone()
    {
        StaTestThread.Run(() =>
        {
            var from = new DateTime(2026, 12, 24, 9, 12, 0, DateTimeKind.Utc);
            var listed = OneListed(leftOff: 0) with { SpillsKnownFromUtc = from };
            var tab = Shown(new ViewerPerfCastPlanRisk(listed.State, listed.Sentence, listed));
            var note = Line(tab, "PlanRiskNoteLine");
            Assert.Equal(Visibility.Visible, note.Visibility);
            Assert.Contains("2026-12-24 09:12 UTC", note.Text, StringComparison.Ordinal);

            var none = listed with { State = PlanRiskEngine.StateNothingFlagged, Sentence = "Nothing is flagged.", Queries = [] };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), PlanRisk: new ViewerPerfCastPlanRisk(none.State, none.Sentence, none)));
            Assert.Contains("Nothing is flagged.", note.Text, StringComparison.Ordinal);
            Assert.Contains("2026-12-24 09:12 UTC", note.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void TheLeftOffLine_IsSingularAtOne()
    {
        StaTestThread.Run(() =>
        {
            var result = OneListed(leftOff: 1);
            var tab = Shown(new ViewerPerfCastPlanRisk(result.State, result.Sentence, result));
            Assert.Contains("1 more flagged query ", Line(tab, "PlanRiskLeftOffLine").Text, StringComparison.Ordinal);
        });
    }

    private static string Picked(PerfCastTab tab) =>
        ((PerfCastTab.PickerChoice<double>)((ComboBox)tab.FindName("MultiplierComboBox")).SelectedItem).Text;

    [Fact]
    public void AClamp_ShowsTheAppliedMultiplierBesideThePicker_AndThePickerKeepsTheAskedValue()
    {
        StaTestThread.Run(() =>
        {
            /* #11074: the choices read as the sentences give a multiplier. A projection that pulled 3.0x back to 1.0x shows "applied 1.0x"
               beside the picker, and the picker stays at 3.0x. */
            var tab = new PerfCastTab();
            var picker = (ComboBox)tab.FindName("MultiplierComboBox");
            Assert.Equal(["1.0x", "1.25x", "1.5x", "2.0x", "3.0x"],
                picker.Items.Cast<PerfCastTab.PickerChoice<double>>().Select(c => c.Text).ToList());

            picker.SelectedIndex = 4;
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed() with { QueriesMultiplierApplied = 1.0 }));

            Assert.Equal("3.0x", Picked(tab));
            Assert.Equal(Visibility.Visible, Line(tab, "MultiplierAppliedLine").Visibility);
            Assert.Equal("applied 1.0x", Line(tab, "MultiplierAppliedLine").Text);
        });
    }

    [Fact]
    public void AReadAfterAClamp_WithAWiderLookback_AsksForThePickedMultiplierAgain()
    {
        StaTestThread.Run(async () =>
        {
            /* #11074: a 7-day lookback pulls 3.0x back to 1.0x. The 28-day lookback picked next reads at 3.0x, applies it in full, and the
               line beside the picker goes away. */
            var queries = new List<ViewerPerfCastQuery>();
            var tab = new PerfCastTab();
            tab.InitializeWith(
                [new DarlingServer(5, "srv-a", "srv-a", true, null)],
                (query, _) =>
                {
                    queries.Add(query);
                    double applied = query.LookbackDays == 7 ? 1.0 : query.QueriesMultiplier;
                    return Task.FromResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed() with { QueriesMultiplierApplied = applied }));
                });
            var lookback = (ComboBox)tab.FindName("LookbackComboBox");
            var picker = (ComboBox)tab.FindName("MultiplierComboBox");

            lookback.SelectedIndex = 0;
            picker.SelectedIndex = 4;
            await tab.LoadProjectionAsync();
            Assert.Equal(7, queries[^1].LookbackDays);
            Assert.Equal("applied 1.0x", Line(tab, "MultiplierAppliedLine").Text);
            Assert.Equal("3.0x", Picked(tab));

            lookback.SelectedIndex = lookback.Items.Count - 1;
            await tab.LoadProjectionAsync();
            Assert.Equal(PerfCastTab.LookbackDays[^1], queries[^1].LookbackDays);
            Assert.Equal(3.0, queries[^1].QueriesMultiplier);
            Assert.Equal(Visibility.Collapsed, Line(tab, "MultiplierAppliedLine").Visibility);
        });
    }

    [Fact]
    public void APickerChange_HidesTheAppliedMultiplier_WhenTheNewReadFailsOrDoesNotReturn()
    {
        StaTestThread.Run(async () =>
        {
            /* #11074: the applied multiplier is the last read's. A lookback change whose read does not return, and a multiplier change
               whose read fails, both leave no "applied 1.0x" beside the picker. */
            string answer = "clamp";
            var never = new TaskCompletionSource<ViewerPerfCastRead>();
            var tab = new PerfCastTab();
            tab.InitializeWith(
                [new DarlingServer(5, "srv-a", "srv-a", true, null)],
                (_, _) => answer switch
                {
                    "clamp" => Task.FromResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed() with { QueriesMultiplierApplied = 1.0 })),
                    "fail" => Task.FromException<ViewerPerfCastRead>(new InvalidOperationException("seam")),
                    _ => never.Task,
                });
            var lookback = (ComboBox)tab.FindName("LookbackComboBox");
            var picker = (ComboBox)tab.FindName("MultiplierComboBox");
            var applied = Line(tab, "MultiplierAppliedLine");

            lookback.SelectedIndex = 0;
            picker.SelectedIndex = 4;
            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Visible, applied.Visibility);
            Assert.Equal("applied 1.0x", applied.Text);

            answer = "never";
            lookback.SelectedIndex = lookback.Items.Count - 1;
            Assert.Equal(Visibility.Collapsed, applied.Visibility);

            answer = "clamp";
            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Visible, applied.Visibility);

            answer = "fail";
            picker.SelectedIndex = 3;
            Assert.Equal(Visibility.Collapsed, applied.Visibility);
            Assert.Equal("2.0x", Picked(tab));
        });
    }

    [Fact]
    public void APickerChange_MarksTheAnswerOnScreenAsThePreviousReads_UntilTheNewReadShows()
    {
        StaTestThread.Run(async () =>
        {
            /* #11087: the chart and tables stay while a picker change's read runs and after it fails, so a line over them says they are the
               previous read's answer. A read that lands hides it, and a server change, which clears the view, has nothing to mark. */
            string answer = "data";
            var never = new TaskCompletionSource<ViewerPerfCastRead>();
            var tab = new PerfCastTab();
            tab.InitializeWith(
                [new DarlingServer(5, "srv-a", "srv-a", true, null), new DarlingServer(6, "srv-b", "srv-b", true, null)],
                (_, _) => answer switch
                {
                    "data" => Task.FromResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed())),
                    "fail" => Task.FromException<ViewerPerfCastRead>(new InvalidOperationException("seam")),
                    _ => never.Task,
                });
            var lookback = (ComboBox)tab.FindName("LookbackComboBox");
            var server = (ComboBox)tab.FindName("ServerComboBox");
            var previous = Line(tab, "PreviousAnswerLine");

            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Collapsed, previous.Visibility);

            answer = "never";
            lookback.SelectedIndex = 0;
            Assert.Equal(Visibility.Visible, previous.Visibility);
            Assert.Equal(PerfCastTab.PreviousAnswerRunningText, previous.Text);

            answer = "data";
            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Collapsed, previous.Visibility);

            answer = "fail";
            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Visible, previous.Visibility);
            Assert.Equal(PerfCastTab.PreviousAnswerFailedText, previous.Text);

            answer = "data";
            await tab.LoadProjectionAsync();
            Assert.Equal(Visibility.Collapsed, previous.Visibility);

            answer = "never";
            server.SelectedIndex = 1;
            Assert.Equal(Visibility.Collapsed, previous.Visibility);
        });
    }

    [Fact]
    public void NoClamp_AndNoProjection_ShowNoAppliedMultiplier()
    {
        StaTestThread.Run(() =>
        {
            /* #11074: the asked multiplier applied in full shows no line, and nor does a projection with no hours to project from, which
               reports 1.0 applied though it applied none. */
            var tab = new PerfCastTab();
            var picker = (ComboBox)tab.FindName("MultiplierComboBox");
            picker.SelectedIndex = 3;

            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed() with { QueriesMultiplierApplied = 2.0 }));
            Assert.Equal(Visibility.Collapsed, Line(tab, "MultiplierAppliedLine").Visibility);

            var noData = Seed() with { NoProjectionReason = "No hour of CPU history to project from.", QueriesMultiplierApplied = 1.0, Hours = [] };
            tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, noData));
            Assert.Equal(Visibility.Collapsed, Line(tab, "MultiplierAppliedLine").Visibility);
            Assert.Equal("2.0x", Picked(tab));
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
