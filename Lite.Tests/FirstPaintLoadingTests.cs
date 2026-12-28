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
using Darling.Tests;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8647: a sub-tab's surfaces say "Loading..." from the moment the tab is picked until their first read returns, and the empty-state
/// sentence appears only after a read that found no rows. A picker-driven chart whose list has nothing ticked says so ("No counters
/// picked"), and says "Loading..." while the list itself has not loaded.
/// </summary>
public sealed class FirstPaintLoadingTests
{
    private static List<string> Said(ScottPlot.WPF.WpfPlot chart) =>
        chart.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => t.LabelText)
            .Concat(chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>().Select(a => a.LabelText))
            .Select(t => t.Replace("\n", " ")).ToList();

    private static void DrawData(ScottPlot.WPF.WpfPlot chart)
    {
        chart.Plot.Clear();
        chart.Plot.Add.Scatter(new[] { 1.0, 2.0 }, new[] { 3.0, 4.0 });
    }

    [Fact]
    public void ALoadingChart_IsTheEmptyLookWithLoadingAndNothingElse() =>
        StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var helper = new ChartRenderHelper();
            helper.RefreshLoadingChart(chart, "Perfmon", "");

            Assert.Equal(new[] { "Loading..." }, Said(chart));
            Assert.False(chart.Plot.Axes.Left.IsVisible);
            Assert.False(chart.Plot.Grid.IsVisible);
            Assert.True(helper.IsShowingLoading(chart));
        });

    [Fact]
    public void TheEmptySentence_AppearsOnlyAfterAReadFoundNoRows_AndReplacesLoading() =>
        StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var helper = new ChartRenderHelper();
            helper.RefreshLoadingChart(chart, "Perfmon", "");
            Assert.DoesNotContain("No Perfmon data in this window", Said(chart));

            /* The read returned no rows: the loader draws the empty look, with no Clear in between. */
            helper.RefreshEmptyChart(chart, "Perfmon", "");

            Assert.Equal(new[] { "No Perfmon data in this window" }, Said(chart));
            Assert.False(helper.IsShowingLoading(chart));
        });

    [Fact]
    public void AChartAReadDrewOn_KeepsItsData_WhenTheTabIsResolved() =>
        StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var helper = new ChartRenderHelper();
            helper.RefreshLoadingChart(chart, "Perfmon", "");
            DrawData(chart);

            Assert.False(helper.IsShowingLoading(chart));
            Assert.False(helper.ResolveLoadingChart(chart));
            Assert.Single(chart.Plot.GetPlottables<ScottPlot.Plottables.Scatter>());
        });

    [Fact]
    public void ALoadingChartNoReadDrewOn_BecomesTheEmptyLook_WhenItsPassEnds() =>
        StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            var helper = new ChartRenderHelper();
            helper.RefreshLoadingChart(chart, "Latch Waits", "");

            Assert.True(helper.ResolveLoadingChart(chart));
            Assert.Equal(new[] { "No Latch Waits data in this window" }, Said(chart));
        });

    [Theory]
    [InlineData(false, 0, "Loading...")]
    [InlineData(false, 40, "Loading...")]
    [InlineData(true, 40, "No counters picked")]
    [InlineData(true, 0, "No Perfmon data in this window")]
    public void ANothingTickedChart_SaysWhichOfTheThreeFactsHolds(bool listLoaded, int listCount, string expected) =>
        StaTestThread.Run(() =>
        {
            var chart = new ScottPlot.WPF.WpfPlot();
            new ChartRenderHelper().RefreshNothingToPlotChart(chart, listLoaded, listCount, "Perfmon", "counters", "");
            Assert.Equal(new[] { expected }, Said(chart));
        });

    private static (Grid Root, ScottPlot.WPF.WpfPlot Chart, DataGrid Table, PerformanceCalendar Calendar) Tab()
    {
        var root = new Grid();
        var chart = new ScottPlot.WPF.WpfPlot();
        root.Children.Add(new ChartPanel { Title = "Perfmon", Content = chart });
        var table = new DataGrid();
        var cell = new Grid();
        cell.Children.Add(table);
        root.Children.Add(cell);
        var calendar = new PerformanceCalendar();
        root.Children.Add(calendar);
        return (root, chart, table, calendar);
    }

    [Fact]
    public void PickingATab_PutsLoadingOnItsChartGridAndCalendar_UntilTheirReadsReturn() =>
        StaTestThread.Run(() =>
        {
            var (root, chart, table, calendar) = Tab();
            var helper = new ChartRenderHelper();
            var first = new FirstPaintLoading(helper, _ => { });

            first.Show(root);

            Assert.Equal(new[] { "Loading..." }, Said(chart));
            Assert.True(EmptyState.IsShowingLoading(table));
            Assert.True(calendar.IsLoading);

            /* The grid's read returned no rows: the empty sentence takes the place of "Loading...". */
            table.ItemsSource = new List<string>();
            EmptyState.Show(table, isEmpty: true, "Nothing in this window.");
            Assert.False(EmptyState.IsShowingLoading(table));
            var cell = (Grid)table.Parent;
            var sentence = cell.Children.OfType<TextBlock>().Single(t => t.Name.StartsWith(EmptyState.ElementName));
            Assert.Equal("Nothing in this window.", sentence.Text);
            Assert.Equal(Visibility.Visible, sentence.Visibility);
        });

    [Fact]
    public void AGridWhoseRowsArriveWithNoEmptyStateCall_StillLosesLoading() =>
        StaTestThread.Run(() =>
        {
            var (root, _, table, _) = Tab();
            new FirstPaintLoading(new ChartRenderHelper(), _ => { }).Show(root);
            Assert.True(EmptyState.IsShowingLoading(table));

            table.ItemsSource = new List<string> { "a row" };

            Assert.False(EmptyState.IsShowingLoading(table));
        });

    [Fact]
    public void APickedAgain_TabKeepsTheRowsItHolds_NoLoadingOverThem() =>
        StaTestThread.Run(() =>
        {
            var (root, chart, table, calendar) = Tab();
            var helper = new ChartRenderHelper();
            var first = new FirstPaintLoading(helper, _ => { });
            first.Show(root);

            DrawData(chart);
            table.ItemsSource = new List<string> { "a row" };
            calendar.IsLoading = false;

            first.Show(root);

            Assert.Single(chart.Plot.GetPlottables<ScottPlot.Plottables.Scatter>());
            Assert.DoesNotContain("Loading...", Said(chart));
            Assert.False(EmptyState.IsShowingLoading(table));
            Assert.False(calendar.IsLoading);
        });

    private sealed record Item(string Name, int Reads);

    private static DataGrid ItemGrid(string name)
    {
        var grid = new DataGrid { Name = name, AutoGenerateColumns = false, CanUserAddRows = false };
        grid.Columns.Add(new DataGridTextColumn { Binding = new System.Windows.Data.Binding("Name"), SortMemberPath = "Name" });
        grid.Columns.Add(new DataGridTextColumn { Binding = new System.Windows.Data.Binding("Reads"), SortMemberPath = "Reads" });
        return grid;
    }

    private static string[] Names(DataGrid grid) => grid.Items.OfType<Item>().Select(i => i.Name).ToArray();

    /// <summary>#13885: rows of another range or filter give way to "Loading..." at once, with the texts about them. The same choice keeps
    /// the rows and the selection. The sort and the column filters stay, also a filter set while the read runs.</summary>
    [Fact]
    public void AnotherChoice_HidesTheRowsUntilItsRead_AndTheSameChoiceKeepsThem() =>
        StaTestThread.Run(() =>
        {
            var grid = ItemGrid("ItemsGrid");
            var message = new TextBlock { Name = "ItemsNoDataMessage", Text = "About the first range." };
            var cell = new Grid();
            cell.Children.Add(grid);
            cell.Children.Add(message);
            var choice = "day";
            var first = new FirstPaintLoading(new ChartRenderHelper(), _ => { }) { ChoiceOf = _ => choice };
            var rows = new DataGridFilterManager<Item>(grid);

            first.Show(cell);
            rows.UpdateData([new("a", 1), new("b", 2), new("c", 3)]);
            grid.Items.SortDescriptions.Add(new System.ComponentModel.SortDescription("Reads", System.ComponentModel.ListSortDirection.Descending));
            grid.SelectedIndex = 1;
            first.Show(cell);
            Assert.False(EmptyState.IsShowingLoading(grid));
            Assert.Equal(["c", "b", "a"], Names(grid));
            Assert.Equal("b", ((Item)grid.SelectedItem).Name);

            choice = "week";
            first.Show(cell);
            Assert.True(EmptyState.IsShowingLoading(grid));
            Assert.Empty(Names(grid));
            Assert.True(message.Clip?.IsEmpty());

            rows.SetFilter(new ColumnFilterState { ColumnName = "Name", Operator = FilterOperator.NotEquals, Value = "a" });
            Assert.True(EmptyState.IsShowingLoading(grid));
            Assert.Empty(Names(grid));

            rows.UpdateData([new("a", 9), new("d", 4), new("e", 5)]);
            Assert.False(EmptyState.IsShowingLoading(grid));
            Assert.Equal(["e", "d"], Names(grid));
            Assert.Null(message.Clip);

            choice = "month";
            first.Show(cell);
            rows.UpdateData([new("a", 9)]);
            Assert.Contains(cell.Children.OfType<TextBlock>(), t => t.Name.StartsWith(EmptyState.FilteredOutElementName, StringComparison.Ordinal) && t.Visibility == Visibility.Visible);
        });

    /// <summary>#13885: an answer read for the choice before changes nothing, nor does the end of its pass. A pass that ends without an answer shows no old rows, and the
    /// next good read shows its rows, also when it answers with the list the grid already holds.</summary>
    [Fact]
    public void AnOlderAnswerKeepsLoading_AndAReadThatNeverAnswers_ShowsNoOldRows() =>
        StaTestThread.Run(() =>
        {
            var grid = ItemGrid("ItemsGrid");
            var cell = new Grid();
            cell.Children.Add(grid);
            var choice = "day";
            var first = new FirstPaintLoading(new ChartRenderHelper(), _ => { }) { ChoiceOf = _ => choice };
            var rows = new DataGridFilterManager<Item>(grid);
            List<Item> day = [new("a", 1)];
            void Answer(string readFor, List<Item> answer)
            {
                ReadChoice.Enter(first, _ => readFor == choice);
                rows.UpdateData(answer);
            }

            void EndPass(string readFor)
            {
                ReadChoice.Enter(first, _ => readFor == choice);
                first.Resolve(cell);
            }

            first.Show(cell);
            Answer("day", day);
            choice = "week";
            first.Show(cell);
            Answer("day", [new("old", 1)]);
            Assert.True(EmptyState.IsShowingLoading(grid));
            Assert.Empty(Names(grid));

            var window = new Window { Content = cell, Width = 400, Height = 300 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                EndPass("day");
                Assert.True(EmptyState.IsShowingLoading(grid));
                EndPass("week");
                Assert.False(EmptyState.IsShowingLoading(grid));
                Assert.Empty(Names(grid));

                Answer("week", [new("w", 1)]);
                Assert.Equal(["w"], Names(grid));

                /* Back to the day before the week's next read: the kept answer is the same list. */
                Answer("week", day);
                choice = "day";
                first.Show(cell);
                Assert.Empty(Names(grid));
                Answer("day", day);
                Assert.Equal(["a"], Names(grid));
            }
            finally
            {
                window.Close();
            }
        });

    /// <summary>#13885: a grid in a StackPanel has a place for the texts too. The message beside a collapsed grid gives way to "Loading...". A pass that
    /// failed as a whole says so until the next answer, also on a grid without a filter manager.</summary>
    [Fact]
    public void AFailedPass_SaysSoOnAGridInAnyParent_UntilTheNextAnswer() =>
        StaTestThread.Run(() =>
        {
            var stacked = ItemGrid("StackedGrid");
            var collapsed = ItemGrid("CollapsedGrid");
            var message = new TextBlock { Name = "CollapsedNoDataMessage", Text = "About the first range." };
            var cell = new Grid();
            cell.Children.Add(collapsed);
            cell.Children.Add(message);
            var shown = ItemGrid("ShownGrid");
            var shownMessage = new TextBlock { Name = "ShownNoDataMessage", Text = "The first range was empty." };
            var shownCell = new Grid();
            shownCell.Children.Add(shown);
            shownCell.Children.Add(shownMessage);
            var root = new StackPanel();
            root.Children.Add(stacked);
            root.Children.Add(cell);
            root.Children.Add(shownCell);
            var choice = "day";
            var first = new FirstPaintLoading(new ChartRenderHelper(), _ => { }) { ChoiceOf = _ => choice };
            var window = new Window { Content = root, Width = 400, Height = 300 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                first.Show(root);
                stacked.ItemsSource = new List<Item> { new("day", 1) };
                shown.ItemsSource = new List<Item>();
                collapsed.ItemsSource = new List<Item>();
                collapsed.Visibility = Visibility.Collapsed;
                Assert.Equal(["day"], Names(stacked));

                choice = "week";
                first.Show(root);
                Assert.True(EmptyState.IsShowingLoading(stacked));
                Assert.Empty(Names(stacked));
                Assert.True(message.Clip?.IsEmpty());

                TextBlock? Said() => ((Grid)stacked.Parent).Children.OfType<TextBlock>().SingleOrDefault(t => t.Visibility == Visibility.Visible);
                first.Resolve(root, failed: true);
                Assert.False(EmptyState.IsShowingLoading(stacked));
                Assert.Equal(EmptyState.NotLoadedText, Said()?.Text);
                Assert.Equal([EmptyState.NotLoadedText], shownCell.Children.OfType<TextBlock>().Where(t => t.Visibility == Visibility.Visible).Select(t => t.Text));

                stacked.ItemsSource = new List<Item> { new("week", 1) };
                Assert.Equal(["week"], Names(stacked));
                Assert.Null(Said());
            }
            finally
            {
                window.Close();
            }
        });

    /// <summary>#13885: a grid no pick changes keeps its rows.</summary>
    [Fact]
    public void AGridThatDoesNotDependOnThePick_KeepsItsRows() =>
        StaTestThread.Run(() =>
        {
            var current = ItemGrid("CurrentGrid");
            var ranged = ItemGrid("RangedGrid");
            var root = new StackPanel();
            foreach (var grid in new[] { current, ranged })
            {
                var cell = new Grid();
                cell.Children.Add(grid);
                root.Children.Add(cell);
            }

            var choice = "day";
            var first = new FirstPaintLoading(new ChartRenderHelper(), _ => { }) { ChoiceOf = s => ReferenceEquals(s, current) ? null : choice };
            first.Show(root);
            current.ItemsSource = new List<Item> { new("now", 1) };
            ranged.ItemsSource = new List<Item> { new("day", 1) };
            choice = "week";
            first.Show(root);

            Assert.Equal((false, true), (EmptyState.IsShowingLoading(current), EmptyState.IsShowingLoading(ranged)));
            Assert.Equal(["now"], Names(current));
            Assert.Empty(Names(ranged));
        });

    /// <summary>#8728: the Queries sub-tabs keep a collapsed comparison grid in the main grid's cell. Its "Loading..." must not outlive the read.</summary>
    [Fact]
    public void ACollapsedComparisonGridInTheMainGridsCell_NeverLeavesLoadingOverTheMainGridsRows() =>
        StaTestThread.Run(() =>
        {
            var root = new Grid();
            var cell = new Grid();
            var main = new DataGrid { Name = "QueryStatsGrid" };
            var comparison = new DataGrid { Name = "QueryStatsComparisonGrid", Visibility = Visibility.Collapsed };
            cell.Children.Add(main);
            cell.Children.Add(comparison);
            root.Children.Add(cell);
            var first = new FirstPaintLoading(new ChartRenderHelper(), _ => { });
            first.Show(root);

            main.ItemsSource = new List<string> { "a row" };

            var window = new Window { Content = root, Width = 400, Height = 300 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                first.Resolve(root);
            }
            finally
            {
                window.Close();
            }

            Assert.False(EmptyState.IsShowingLoading(main));
            Assert.False(EmptyState.IsShowingLoading(comparison));
            Assert.DoesNotContain(cell.Children.OfType<TextBlock>(), t => t.Text == EmptyState.LoadingText && t.Visibility == Visibility.Visible);
        });

    /// <summary>A strip read whole has read its unpicked pages too, so nothing on them keeps "Loading...". A strip read per pick has not.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnUnpickedPage_StopsSayingLoading_OnlyWhenThePassReadIt(bool readPerPick) =>
        StaTestThread.Run(() =>
        {
            var (page, chart, table, calendar) = Tab();
            var strip = new TabControl();
            strip.Items.Add(new TabItem { Header = "Picked", Content = new Grid() });
            strip.Items.Add(new TabItem { Header = "Unpicked", Content = page });
            strip.SelectedIndex = 0;
            var root = new Grid();
            root.Children.Add(strip);

            var helper = new ChartRenderHelper();
            var first = new FirstPaintLoading(helper, _ => { }, readPerPick ? new[] { strip } : Array.Empty<TabControl>());
            first.Show(root);
            Assert.True(EmptyState.IsShowingLoading(table));

            var window = new Window { Content = root, Width = 400, Height = 300 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                first.Resolve(root);
            }
            finally
            {
                window.Close();
            }

            Assert.Equal(readPerPick, helper.IsShowingLoading(chart));
            Assert.Equal(readPerPick, EmptyState.IsShowingLoading(table));
            Assert.Equal(readPerPick, calendar.IsLoading);
        });

    [Fact]
    public void WhenAPassEndsWithoutFillingATab_WhatIsOnScreenStopsSayingLoading() =>
        StaTestThread.Run(() =>
        {
            var (root, chart, table, calendar) = Tab();
            var helper = new ChartRenderHelper();
            var first = new FirstPaintLoading(helper, _ => { });
            first.Show(root);

            /* Nothing is laid out yet, so nothing is on screen: the pass that ends does not touch what no pass read. */
            first.Resolve(root);
            Assert.True(helper.IsShowingLoading(chart));
            Assert.True(EmptyState.IsShowingLoading(table));
            Assert.True(calendar.IsLoading);

            var window = new Window { Content = root, Width = 400, Height = 300 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                first.Resolve(root);
            }
            finally
            {
                window.Close();
            }

            Assert.False(helper.IsShowingLoading(chart));
            Assert.Equal(new[] { "No Perfmon data in this window" }, Said(chart));
            Assert.False(EmptyState.IsShowingLoading(table));
            Assert.False(calendar.IsLoading);
        });
}
