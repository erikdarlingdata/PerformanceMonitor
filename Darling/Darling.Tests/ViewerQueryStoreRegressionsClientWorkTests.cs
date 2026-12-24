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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11683: the client work around the Viewer's Query Store Regressions read. The grid has 35 fixed-width columns, so a row that builds every
/// cell lays out 50 x 35 cells for a window that shows about a third of them: the grid virtualizes its columns. A first open builds the
/// grid's template and headers, which the load's line names as a step of its own and does while the store reads are in flight. The tests
/// read the rendered grid or the load's clock, not the XAML.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerQueryStoreRegressionsClientWorkTests
{
    private const string FailsAtOnceStore = "Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5";

    private static ViewerServerTab NewTab() => new(
        new ViewerDataService(FailsAtOnceStore),
        new DarlingServer(1, "regressions-client-work", "regressions-client-work", true, null));

    /// <summary>Runs the body on the STA thread with the Viewer's Dark theme merged at application level, as App.xaml supplies it.</summary>
    private static void Themed(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            await body();
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    private static void Detach(FrameworkElement element)
    {
        switch (element.Parent)
        {
            case Panel panel: panel.Children.Remove(element); break;
            case Decorator decorator: decorator.Child = null; break;
            case ContentControl content: content.Content = null; break;
            default: throw new Xunit.Sdk.XunitException($"{element.Name} sits in a {element.Parent?.GetType().Name ?? "null"}, which this test does not know how to take it out of");
        }
    }

    [Fact]
    public void FiftyRows_InAWindowNarrowerThanTheColumns_BuildOnlyTheCellsInView()
    {
        var columns = 0;
        var cellsInFirstRow = 0;
        var rowsRealized = 0;
        Themed(() =>
        {
            var grid = (DataGrid)NewTab().FindName("QueryStoreRegressionsGrid");
            Detach(grid);
            grid.ItemsSource = Enumerable.Range(1, 50)
                .Select(i => new ViewerQueryStoreRegressionRow { QueryId = i, DatabaseName = "SalesDemo", QueryTextSample = "SELECT " + i })
                .ToList();
            var window = new Window { Content = grid, Width = 1200, Height = 700, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ClippedTextProbe.Settle(window);
                columns = grid.Columns.Count;
                var rows = ClippedTextProbe.Descendants(grid).OfType<DataGridRow>().ToList();
                rowsRealized = rows.Count;
                cellsInFirstRow = ClippedTextProbe.Descendants(rows.First()).OfType<System.Windows.Controls.DataGridCell>().Count();
            }
            finally
            {
                window.Close();
            }

            return Task.CompletedTask;
        });

        Assert.True(columns >= 30, $"the grid has {columns} columns");
        Assert.True(rowsRealized > 0, "no row was realized");
        Assert.True(cellsInFirstRow > 0 && cellsInFirstRow < columns,
            $"a row built {cellsInFirstRow} cells of the grid's {columns} columns, so the columns outside the window are laid out as well");
    }

    /// <summary>#13010: a range whose read failed shows no rows, no banner and no empty-range claim from the range before it.</summary>
    [Theory]
    [InlineData(5, "QueryStoreGrid", "QueryStoreTruncationBanner")]
    [InlineData(6, "QueryStoreRegressionsGrid", "QueryStoreRegressionsTruncationBanner")]
    public void AFailedRead_LeavesNothingOfThePreviousRange(int subTab, string gridName, string bannerName)
    {
        var fail = false;
        var (rowsBefore, rowsAfter) = (0, -1);
        string? textBefore = null, textAfter = null, status = null;
        var bannerAfter = Visibility.Visible;
        Themed(async () =>
        {
            var tab = NewTab();
            tab.StatusChanged += text => status = text;
            tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                RegressionsDataStart = (start, _) => Task.FromResult<DateTime?>(start.AddDays(-1)),
                Regressions = (_, _) => fail
                    ? Task.FromException<ViewerQueryStoreRegressionsRead>(new TimeoutException())
                    : Task.FromResult(new ViewerQueryStoreRegressionsRead([new ViewerQueryStoreRegressionRow { QueryId = 1, DatabaseName = "SalesDemo" }], null)),
                QueryStoreGrid = (_, _) => fail
                    ? Task.FromException<(List<ViewerQueryStoreRow>, PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.WideReadPlan?)>(new TimeoutException())
                    : Task.FromResult((new List<ViewerQueryStoreRow> { new() { QueryId = 1, DatabaseName = "SalesDemo" } }, (PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.WideReadPlan?)null)),
            };
            var window = new Window { Content = tab, Width = 1600, Height = 900 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = subTab;
                var queries = ((TabControl)tab.FindName("InnerTabs")).Items.OfType<TabItem>().ToList().FindIndex(t => Equals(t.Header, "Queries"));
                var grid = (DataGrid)tab.FindName(gridName);
                var banner = (TextBlock)tab.FindName(bannerName);
                textBefore = PerformanceMonitor.Ui.EmptyState.GetText(grid);
                await tab.LoadInnerTabAsync(queries, new ViewerLoadTimer(int.MaxValue));
                rowsBefore = grid.Items.Count;
                banner.Visibility = Visibility.Visible;

                fail = true;
                await tab.LoadInnerTabAsync(queries, new ViewerLoadTimer(int.MaxValue));
                (rowsAfter, textAfter, bannerAfter) = (grid.Items.Count, PerformanceMonitor.Ui.EmptyState.GetText(grid), banner.Visibility);
            }
            finally
            {
                window.Close();
            }
        });

        Assert.Equal((1, 0), (rowsBefore, rowsAfter));
        Assert.NotNull(textAfter);
        Assert.NotEqual(textBefore, textAfter);
        Assert.Equal(Visibility.Collapsed, bannerAfter);
        Assert.False(string.IsNullOrEmpty(status));
    }

    private static object? Call(ViewerServerTab tab, string method, params object?[] args) =>
        typeof(ViewerServerTab).GetMethod(method, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(tab, args);

    /// <summary>The sentences drawn in the cell of the Query Store grid.</summary>
    private static List<string> Drawn(ViewerServerTab tab) =>
        new[] { "QueryStoreEmptyMessage", "QueryStoreComparisonEmptyText" }.Select(name => (TextBlock)tab.FindName(name))
            .Where(text => text.Visibility == Visibility.Visible && text.Opacity > 0).Select(text => text.Text).ToList();

    /// <summary>#13010: with Compare on, a failed grid, strip or comparison read leaves no comparison rows of the range before it.</summary>
    [Theory]
    [InlineData("grid")]
    [InlineData("strip")]
    [InlineData("comparison")]
    public void AFailedRead_LeavesNoEarlierComparison(string failed)
    {
        var rows = -1;
        var shown = Visibility.Visible;
        List<string> drawn = [];
        Themed(async () =>
        {
            var tab = NewTab();
            tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                /* The strip's read goes to the store, which fails at once. */
                QueryStoreGrid = (_, _) => failed == "grid"
                    ? Task.FromException<(List<ViewerQueryStoreRow>, PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.WideReadPlan?)>(new InvalidOperationException())
                    : Task.FromResult((new List<ViewerQueryStoreRow> { new() { QueryId = 1, DatabaseName = "SalesDemo" } }, (PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.WideReadPlan?)null)),
                QueryStoreComparison = (_, _, _, _) => Task.FromException<List<PerformanceMonitor.Ui.QueryStatsComparisonItem>>(new InvalidOperationException()),
            };
            var window = new Window { Content = tab, Width = 1600, Height = 900 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 5;
                tab.SetCompareSelectionWithoutReload(1);
                /* The comparison of the range before. */
                var comparison = (DataGrid)tab.FindName("QueryStoreComparisonGrid");
                comparison.ItemsSource = new List<PerformanceMonitor.Ui.QueryStatsComparisonItem> { new() { BaselineExecutionCount = 1 } };
                comparison.Visibility = Visibility.Visible;
                ((DataGrid)tab.FindName("QueryStoreGrid")).Visibility = Visibility.Collapsed;

                if (failed != "comparison")
                {
                    var queries = ((TabControl)tab.FindName("InnerTabs")).Items.OfType<TabItem>().ToList().FindIndex(t => Equals(t.Header, "Queries"));
                    await tab.LoadInnerTabAsync(queries, new ViewerLoadTimer(int.MaxValue));
                }
                else
                {
                    var end = new DateTime(2026, 9, 15, 6, 0, 0, DateTimeKind.Utc);
                    var read = Call(tab, "StartQueryStoreComparison", end.AddHours(-1), end, null);
                    /* The parameter that says which read is newest is absent where every read is taken as the newest. */
                    var newest = typeof(ViewerServerTab).GetMethod("ApplyQueryStoreComparisonAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetParameters().Length == 1
                        ? new object?[] { read }
                        : [read, (Func<bool>)(() => true)];
                    await Assert.ThrowsAsync<InvalidOperationException>(() => (Task)Call(tab, "ApplyQueryStoreComparisonAsync", newest)!);
                }

                (rows, shown, drawn) = (comparison.Items.Count, comparison.Visibility, Drawn(tab));
            }
            finally
            {
                window.Close();
            }
        });

        Assert.Equal((0, Visibility.Collapsed), (rows, shown));
        Assert.Equal(failed == "grid" ? [ViewerServerTab.GridNotLoadedText] : [], drawn);
    }

    /// <summary>#13010: a strip pick the user gave up on leaves the newer pick's rows and status alone, whether it fails or answers.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AnOlderStripPick_ThatEndsLate_LeavesTheNewerRange(bool fails)
    {
        long[] before = [], after = [];
        List<string> statuses = [], drawn = [];
        Themed(async () =>
        {
            static (List<ViewerQueryStoreRow>, PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.WideReadPlan?) Answer(long queryId) =>
                ([new ViewerQueryStoreRow { QueryId = queryId, DatabaseName = "SalesDemo" }], null);
            var tab = NewTab();
            tab.StatusChanged += statuses.Add;
            /* Half an hour each: a range this short asks the store for no data start. */
            var older = new DateTime(2026, 9, 15, 6, 0, 0, DateTimeKind.Utc);
            var newer = older.AddHours(3);
            var held = new TaskCompletionSource<(List<ViewerQueryStoreRow>, PerformanceMonitor.Darling.Storage.QueryStoreIntervalWide.WideReadPlan?)>();
            tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads { QueryStoreGrid = (start, _) => start == older ? held.Task : Task.FromResult(Answer(2)) };
            var window = new Window { Content = tab, Width = 1600, Height = 900 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                var grid = (DataGrid)tab.FindName("QueryStoreGrid");
                long[] Ids() => grid.Items.OfType<ViewerQueryStoreRow>().Select(r => r.QueryId).ToArray();
                async Task SettleAsync() => await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.ApplicationIdle);
                Call(tab, "OnQueryStoreSlicerChanged", null, new SlicerRangeEventArgs(older, older.AddMinutes(30)));
                Call(tab, "OnQueryStoreSlicerChanged", null, new SlicerRangeEventArgs(newer, newer.AddMinutes(30)));
                await SettleAsync();
                before = Ids();
                statuses.Clear();

                if (fails)
                {
                    held.SetException(new InvalidOperationException());
                }
                else
                {
                    held.SetResult(Answer(1));
                }

                await SettleAsync();
                (after, drawn) = (Ids(), Drawn(tab));
            }
            finally
            {
                window.Close();
            }
        });

        Assert.Equal([2L], before);
        Assert.Equal([2L], after);
        Assert.Empty(drawn);
        Assert.Empty(statuses);
    }

    /// <summary>#13005: the banner carries the read's after-end sentence, alone or after the "Showing since" text, and the next read without one takes it away.</summary>
    [Fact]
    public void TheBanner_SaysWhenFiguresCanIncludeRunsAfterTheRange()
    {
        /* The count is given as JSON, so the test names the read's field without its constructor. */
        var late = System.Text.Json.JsonSerializer.Deserialize<ViewerQueryStoreRegressionsRead>("""{"Rows":[],"AfterEndIntervals":2}""")!;
        var plain = new ViewerQueryStoreRegressionsRead(new List<ViewerQueryStoreRegressionRow>(), null);
        var shown = new List<string?>();
        DateTime? since = null;
        Themed(async () =>
        {
            var tab = NewTab();
            var window = new Window { Content = tab, Width = 1600, Height = 900 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 6;
                var queries = ((TabControl)tab.FindName("InnerTabs")).Items.OfType<TabItem>().ToList().FindIndex(t => Equals(t.Header, "Queries"));
                var banner = (TextBlock)tab.FindName("QueryStoreRegressionsTruncationBanner");
                foreach (var (read, cut) in new[] { (late, false), (plain, false), (plain, true), (late, true) })
                {
                    tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
                    {
                        RegressionsDataStart = (start, _) => Task.FromResult<DateTime?>(cut ? since ??= start.AddDays(-1) : null),
                        Regressions = (_, _) => Task.FromResult(read),
                    };
                    await tab.LoadInnerTabAsync(queries, new ViewerLoadTimer(int.MaxValue));
                    shown.Add(banner.Visibility == Visibility.Visible ? banner.Text : null);
                }
            }
            finally
            {
                window.Close();
            }
        });

        Assert.NotNull(shown[0]);
        Assert.Null(shown[1]);
        Assert.NotNull(shown[2]);
        Assert.StartsWith(shown[2]!, shown[3], StringComparison.Ordinal);
        Assert.EndsWith(shown[0]!, shown[3], StringComparison.Ordinal);
    }

    [Fact]
    public void AFirstOpen_NamesTheGridBuildAsAStepOfItsLoad_AndALaterLoadBuildsNothing()
    {
        var firstSteps = new List<string>();
        var laterSteps = new List<string>();
        Themed(async () =>
        {
            var tab = NewTab();
            var window = new Window { Content = tab, Width = 1600, Height = 900 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 6;
                tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
                {
                    RegressionsDataStart = (_, _) => Task.FromResult<DateTime?>(null),
                    Regressions = (_, _) => Task.FromResult(new ViewerQueryStoreRegressionsRead(new List<ViewerQueryStoreRegressionRow>(), null)),
                };
                var queries = ((TabControl)tab.FindName("InnerTabs")).Items.OfType<TabItem>().ToList().FindIndex(t => Equals(t.Header, "Queries"));
                Assert.True(queries >= 0);

                var first = new ViewerLoadTimer(int.MaxValue);
                await tab.LoadInnerTabAsync(queries, first);
                firstSteps.AddRange(first.StepNames);

                var later = new ViewerLoadTimer(int.MaxValue);
                await tab.LoadInnerTabAsync(queries, later);
                laterSteps.AddRange(later.StepNames);
            }
            finally
            {
                window.Close();
            }
        });

        Assert.Contains("build regressions grid", firstSteps);
        Assert.DoesNotContain("build regressions grid", laterSteps);
    }
}
