/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8197: the real Viewer server tab, built on the shared STA thread and themed as the app themes it. Every grid column is as wide as its
/// header (also with no rows), an empty window shows one muted sentence in the grid area with the slicer band gone, and the Memory
/// Broker panel does not repeat its tab's name as a title.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerGridPolishTests
{
    [Theory]
    [InlineData("DarkTheme", 1280, 800)]
    [InlineData("LightTheme", 1280, 800)]
    [InlineData("CoolBreezeTheme", 1280, 800)]
    [InlineData("DarkTheme", 900, 600)]
    [InlineData("CoolBreezeTheme", 900, 600)]
    public void EveryColumnOfTheQueryGrids_IsAsWideAsItsHeader_WithNoRows(string theme, int width, int height)
    {
        var clipped = Run(theme, width, height, (tab, window) =>
        {
            var found = new List<string>();
            foreach (var name in new[] { "QueryStatsGrid", "ProcedureStatsGrid", "QueryStoreGrid" })
            {
                var grid = (DataGrid)tab.FindName(name);
                StaTestThread.Reveal(grid);
                ClippedTextProbe.Settle(window);
                Assert.Empty(grid.Items);
                found.AddRange(ClippedTextProbe.ClippedHeadersAcrossScroll(grid, window).Select(c => $"[{name}] {c}"));
            }

            return found;
        });

        Assert.True(clipped.Count == 0, $"{theme} {width}x{height}:{Environment.NewLine}" + ClippedTextProbe.Describe(clipped));
    }

    [Theory]
    [InlineData("ActiveQueriesSlicer")]
    [InlineData("QueryStatsSlicer")]
    [InlineData("ProcStatsSlicer")]
    [InlineData("QueryStoreSlicer")]
    [InlineData("BlockingSlicer")]
    [InlineData("DeadlockSlicer")]
    public void AnEmptyWindow_ShowsOneMutedSentenceInTheGridArea_AndTheSlicerBandCollapses(string slicerName)
    {
        const string sentence = "Nothing was collected in this window.";
        var problems = Run("DarkTheme", 1280, 800, (tab, window) =>
        {
            var slicer = (TimeRangeSlicerControl)tab.FindName(slicerName);
            slicer.ShowEmpty(sentence);
            StaTestThread.Reveal(slicer);
            ClippedTextProbe.Settle(window);

            var found = new List<string>();
            var shown = ClippedTextProbe.Descendants(tab).OfType<TextBlock>().Where(b => b.IsVisible && b.Text == sentence).ToList();
            if (shown.Count != 1)
            {
                found.Add($"{shown.Count} visible copies of the sentence, expected 1");
            }

            if (slicer.IsVisible || slicer.ActualHeight > 0)
            {
                found.Add($"the slicer band still takes {slicer.ActualHeight:0} px");
            }

            if (shown.Count == 1)
            {
                var block = shown[0];
                var muted = (SolidColorBrush)Application.Current.FindResource("ForegroundMutedBrush");
                if (block.FontStyle == FontStyles.Italic || block.TextAlignment != TextAlignment.Center || block.Foreground is not SolidColorBrush b || b.Color != muted.Color)
                {
                    found.Add("the sentence is not the muted, centered, upright EmptyHint look");
                }

                var grid = ((Panel)LogicalTreeHelper.GetParent(slicer)).Children.OfType<DataGrid>().FirstOrDefault();
                if (grid is null || !new Rect(grid.TransformToAncestor(tab).Transform(new Point(0, 0)), grid.RenderSize)
                        .Contains(block.TransformToAncestor(tab).Transform(new Point(block.ActualWidth / 2, block.ActualHeight / 2))))
                {
                    found.Add("the sentence is not in the grid area");
                }
            }

            return found;
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// #8197: the tab is already named Memory Broker, so the panel never repeats that name as a title of its own; its card (#8226) says
    /// what the rows are in its title and what the tab cannot say ("target shrinks") in its subtitle.
    /// </summary>
    [Fact]
    public void TheMemoryBrokerPanel_DoesNotRepeatItsTabsName_AndKeepsTheTargetShrinksSubtitle()
    {
        var problems = Run("DarkTheme", 1280, 800, (tab, window) =>
        {
            var grid = (DataGrid)tab.FindName("MemoryBrokerGrid");
            StaTestThread.Reveal(grid);
            ClippedTextProbe.Settle(window);
            var panel = (FrameworkElement)LogicalTreeHelper.GetParent(LogicalTreeHelper.GetParent(grid));
            var inGrid = ClippedTextProbe.Descendants(grid).ToHashSet();
            var texts = ClippedTextProbe.Descendants(panel).OfType<TextBlock>()
                .Where(b => b.IsVisible && b.Text.Length > 0 && !inGrid.Contains(b)).ToList();
            var found = texts.Where(b => b.FontSize >= 14 && b.Text.Contains("memory broker", StringComparison.OrdinalIgnoreCase))
                .Select(b => $"title-level text '{b.Text}' ({b.FontSize} px) repeats the tab's name").ToList();
            if (!texts.Any(b => b.Text.Contains("target shrinks", StringComparison.OrdinalIgnoreCase) && b.FontSize < 14))
            {
                found.Add("no 'target shrinks' subtitle");
            }

            return found;
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// #13312: in each comparison grid a change inside the thresholds has the text color of its cell and a missing one the muted color.
    /// A change over its threshold is red or green. On a selected row each has the color of its cell, readable on the selection (#13319).
    /// </summary>
    [Theory]
    [InlineData("DarkTheme")]
    [InlineData("LightTheme")]
    [InlineData("CoolBreezeTheme")]
    public void AChangeInAComparisonGrid_IsReadable_WhateverItSays(string theme)
    {
        var problems = Run(theme, 1280, 800, (tab, window) =>
        {
            var found = new List<string>();
            var normal = ((SolidColorBrush)Application.Current.FindResource("ForegroundBrush")).Color;
            var muted = ((SolidColorBrush)Application.Current.FindResource("ForegroundMutedBrush")).Color;
            foreach (var (name, row) in ComparisonRows(() => new QueryStatsComparisonItem(), () => new ProcedureStatsComparisonItem(), item =>
                     {
                         item.ExecutionCount = 60571;
                         item.BaselineExecutionCount = 100567;
                         item.AvgDurationMs = 130;
                         item.BaselineAvgDurationMs = 100;
                         item.AvgCpuMs = 70;
                         item.BaselineAvgCpuMs = 100;
                     }))
            {
                var grid = ShowRow(tab, window, name, row);
                void Expect(string path, bool selected, Color? color)
                {
                    var (text, cell) = Cell(grid, row, path);
                    var expected = color ?? ((SolidColorBrush)cell.Foreground).Color;
                    var actual = (text.Foreground as SolidColorBrush)?.Color;
                    if (text.Text.Length == 0 || actual != expected)
                    {
                        found.Add($"{name}.{path} '{text.Text}' selected={selected}: {actual}, expected {expected}");
                    }

                    if (color is null && WcagContrast.Ratio(expected, ((SolidColorBrush)cell.Background).Color) < 4.5)
                    {
                        found.Add($"{name}.{path} is not readable on the selection");
                    }
                }

                Expect("ExecutionDeltaDisplay", false, normal);
                Expect("DurationDeltaDisplay", false, ((SolidColorBrush)Application.Current.FindResource("ComparisonWorseBrush")).Color);
                Expect("CpuDeltaDisplay", false, ((SolidColorBrush)Application.Current.FindResource("ComparisonBetterBrush")).Color);
                Expect("ReadsDeltaDisplay", false, muted);

                grid.SelectedItem = row;
                grid.UpdateLayout();
                Expect("ExecutionDeltaDisplay", true, null);
                Expect("DurationDeltaDisplay", true, null);
                Expect("CpuDeltaDisplay", true, null);
                Expect("ReadsDeltaDisplay", true, null);
            }

            return found;
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>
    /// #13312: an average of a fraction of a read shows its decimals in the comparison grids and in the plain ones, while the CSV
    /// export, the copies, Ctrl+C and the sort keep the exact number.
    /// </summary>
    [Fact]
    public void AFractionOfARead_ShowsItsDecimals_AndCopiesKeepTheExactNumber()
    {
        var problems = Run("DarkTheme", 1280, 800, (tab, window) =>
        {
            var found = new List<string>();
            var rows = ComparisonRows(() => new QueryStatsComparisonItem(), () => new ProcedureStatsComparisonItem(), item =>
            {
                item.AvgReads = 1.0 / 16;
                (item.ExecutionCount, item.BaselineExecutionCount) = (16, 8);
                item.BaselineAvgReads = 1.0 / 8;
            }).ToList();
            rows.Add(("QueryStatsGrid", new ViewerQueryStatsRow { TotalExecutions = 16, TotalLogicalReads = 1 }));
            rows.Add(("ProcedureStatsGrid", new ViewerProcedureStatsRow { TotalExecutions = 16, TotalLogicalReads = 1 }));
            rows.Add(("QueryStoreGrid", new ViewerQueryStoreRow { AvgLogicalReads = 1.0 / 16, AvgPhysicalReads = 1.0 / 16, AvgNumPhysicalIoReads = 1.0 / 16 }));
            foreach (var (name, row) in rows)
            {
                var grid = ShowRow(tab, window, name, row);
                string[] paths = name == "QueryStoreGrid" ? ["AvgLogicalReads", "AvgPhysicalReads", "AvgNumPhysicalIoReads"] : row is ComparisonItemBase ? ["KnownReads"] : ["AvgReads"];
                found.AddRange(paths.SelectMany(path => FractionProblems(grid, row, name, path, "0.063", 0.0625)));
                if (row is ComparisonItemBase)
                {
                    found.AddRange(FractionProblems(grid, row, name, "KnownBaselineReads", "0.13", 0.125));
                }
            }

            return found;
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>#13800: nothing was measured for a query that did not run in a period: a dash on screen and in the export. A measured 0 stays a number.</summary>
    [Fact]
    public void ABaselineThatWasNotMeasured_IsADash_OnScreenInTheExportAndTogetherInTheSort()
    {
        var problems = Run("DarkTheme", 1280, 800, (tab, window) =>
        {
            var found = new List<string>();
            var averages = new[] { ("Base Dur (ms)", "0.00"), ("Base CPU (ms)", "0.00"), ("Base Reads", "0") };
            foreach (var (name, make) in new (string, Func<ComparisonItemBase>)[]
                     { ("QueryStatsComparisonGrid", () => new QueryStatsComparisonItem()), ("ProcStatsComparisonGrid", () => new ProcedureStatsComparisonItem()), ("QueryStoreComparisonGrid", () => new QueryStatsComparisonItem()) })
            {
                ComparisonItemBase Row(long before, double average)
                {
                    var item = make();
                    (item.ExecutionCount, item.BaselineExecutionCount) = (5, before);
                    (item.BaselineAvgDurationMs, item.BaselineAvgCpuMs, item.BaselineAvgReads) = (average, average, average);
                    return item;
                }

                var (added, zero, other, alsoAdded) = (Row(0, 0), Row(5, 0), Row(5, 20), Row(0, 0));
                var grid = ShowRow(tab, window, name, added);
                grid.ItemsSource = new[] { added, zero, other, alsoAdded };
                grid.UpdateLayout();
                foreach (var header in new[] { "Avg Dur (ms)", "Avg CPU (ms)", "Avg Reads" })
                {
                    var gone = Row(5, 20);
                    gone.ExecutionCount = 0;
                    grid.ItemsSource = new[] { gone, other };
                    grid.UpdateLayout();
                    var column = grid.Columns.OfType<DataGridTextColumn>().Single(c => (c.Header as TextBlock)?.Text == header);
                    var said = $"{((TextBlock)column.GetCellContent(gone)).Text}|{DataGridExport.GetCellValue(column, gone)}";
                    if (said != "—|—")
                    {
                        found.Add($"{name}.{header}: {said}");
                    }
                }

                grid.ItemsSource = new[] { added, zero, other, alsoAdded };
                grid.UpdateLayout();
                foreach (var (header, measuredZero) in averages)
                {
                    var column = grid.Columns.OfType<DataGridTextColumn>().Single(c => (c.Header as TextBlock)?.Text == header);
                    string Shown(object row) => ((TextBlock)column.GetCellContent(row)).Text;
                    var said = $"{Shown(added)}|{DataGridExport.GetCellValue(column, added)}|{Shown(zero)}|{DataGridExport.GetCellValue(column, zero)}";
                    if (said != $"—|—|{measuredZero}|0")
                    {
                        found.Add($"{name}.{header}: {said}");
                    }

                    grid.Items.SortDescriptions.Clear();
                    grid.Items.SortDescriptions.Add(new System.ComponentModel.SortDescription(column.SortMemberPath, System.ComponentModel.ListSortDirection.Descending));
                    var order = grid.Items.Cast<object>().ToList();
                    if (order[0] != other || order[1] != zero)
                    {
                        found.Add($"{name}.{header}: the dashes are not together in the sort");
                    }

                    grid.Items.SortDescriptions.Clear();
                    grid.UpdateLayout();
                }
            }

            return found;
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /// <summary>#14224: a history window opened on figures of an earlier statement offers no re-run of the id's present one.</summary>
    [Fact]
    public void TheQueryStoreHistoryWindow_OffersAnActualPlan_OnlyForAKeptText()
    {
        var enabled = StaTestThread.Run(() => WithTheme("DarkTheme", () =>
        {
            var data = new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling");
            var end = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
            return new[] { "SELECT 1", QueryStoreTextStore.TextNotKept }.Select(text =>
            {
                var window = new QueryStoreHistoryWindow(data, 1, "S", "Db", 11, 22, text, end.AddHours(-24), end);
                var menu = ((DataGrid)window.FindName("HistoryDataGrid")).ContextMenu!;
                var item = menu.Items.OfType<MenuItem>().Single(i => ((string)i.Header).Contains("Actual Plan", StringComparison.Ordinal));
                window.Close();
                return item.IsEnabled;
            }).ToArray();
        }));

        Assert.Equal([true, false], enabled);
    }

    /// <summary>
    /// #13324: the history windows and the FinOps grids show an average of a fraction of a read as the server tab's grids do. The
    /// content is laid out in a host window, so no history load starts.
    /// </summary>
    [Fact]
    public void AFractionOfARead_ShowsItsDecimals_InTheHistoryWindowsAndOnFinOps()
    {
        var problems = StaTestThread.Run(() => WithTheme("DarkTheme", () =>
        {
            var data = new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling");
            var end = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
            var start = end.AddHours(-24);
            (Window Window, object Row, string[] Paths)[] histories =
            [
                (new QueryStatsHistoryWindow(data, 1, "S", "Db", "0x11", "SELECT 1", start, end),
                    new ViewerQueryStatsHistoryRow { DeltaExecutions = 16, DeltaLogicalReads = 1, DeltaPhysicalReads = 1 }, ["AvgReads", "AvgPhysicalReads"]),
                (new ProcedureHistoryWindow(data, 1, "Db", "dbo", "usp_Order", start, end),
                    new ViewerProcedureStatsHistoryRow { DeltaExecutions = 16, DeltaLogicalReads = 1, DeltaPhysicalReads = 1 }, ["AvgReads", "AvgPhysicalReads"]),
                (new QueryStoreHistoryWindow(data, 1, "S", "Db", 11, 22, "SELECT 1", start, end),
                    new ViewerQueryStoreHistoryRow { AvgLogicalReads = 1.0 / 16, AvgPhysicalReads = 1.0 / 16, AvgNumPhysicalReads = 1.0 / 16 }, ["AvgLogicalReads", "AvgPhysicalReads", "AvgNumPhysicalReads"]),
            ];
            var found = new List<string>();
            foreach (var (window, row, paths) in histories)
            {
                var grid = (DataGrid)window.FindName("HistoryDataGrid");
                var content = (UIElement)window.Content;
                window.Content = null;
                found.AddRange(InHost(content, _ => Fractions(grid, row, window.GetType().Name, paths)));
                window.Close();
            }

            var finOps = new FinOpsTab();
            found.AddRange(InHost(finOps, host =>
            {
                List<string> OnFinOps(string name, object row, params string[] paths)
                {
                    var grid = (DataGrid)finOps.FindName(name);
                    StaTestThread.Reveal(grid);
                    ClippedTextProbe.Settle(host);
                    return Fractions(grid, row, name, paths);
                }

                return
                [
                    .. OnFinOps("FinOpsExpensiveQueriesDataGrid", WithFraction(new ExpensiveQueryRow(), "AvgReadsPerExec"), "AvgReadsPerExec"),
                    .. OnFinOps("FinOpsApplicationConnectionsDataGrid", WithFraction(new ApplicationConnectionRow(), "AvgReads", "AvgLogicalReads"), "AvgReads", "AvgLogicalReads"),
                ];
            }));
            return found;
        }));

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    private static List<string> InHost(UIElement content, Func<Window, List<string>> body)
    {
        var host = new Window { Content = content, Width = 1280, Height = 800, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(host);
        try
        {
            ClippedTextProbe.Settle(host);
            return body(host);
        }
        finally
        {
            host.Close();
        }
    }

    /// <summary>Sets each property to a sixteenth in the property's own type, so one that holds whole numbers loses it here.</summary>
    private static object WithFraction(object row, params string[] properties)
    {
        foreach (var property in properties.Select(p => row.GetType().GetProperty(p)!))
        {
            property.SetValue(row, Convert.ChangeType(1.0 / 16, property.PropertyType, CultureInfo.InvariantCulture));
        }

        return row;
    }

    private static List<string> Fractions(DataGrid grid, object row, string name, string[] paths)
    {
        Fill(grid, row);
        return paths.SelectMany(path => FractionProblems(grid, row, name, path, "0.063", 0.0625)).ToList();
    }

    /// <summary>What is wrong with an average reads cell: its text, the exported and copied number, or the sort column.</summary>
    private static IEnumerable<string> FractionProblems(DataGrid grid, object row, string name, string path, string shown, double exact)
    {
        var column = Column(grid, path);
        var text = Cell(grid, row, path).Text.Text;
        var exported = DataGridExport.GetCellValue(column, row);
        var copied = column.OnCopyingCellClipboardContent(row);
        if (text != shown || exported != exact.ToString(CultureInfo.InvariantCulture) || !exact.Equals(copied) || column.SortMemberPath != path)
        {
            yield return $"{name}.{path}: shows '{text}', exports '{exported}', copies '{copied}', sorts by '{column.SortMemberPath}'";
        }
    }

    private static IEnumerable<(string Grid, object Row)> ComparisonRows(
        Func<ComparisonItemBase> query, Func<ComparisonItemBase> procedure, Action<ComparisonItemBase> fill)
    {
        foreach (var (grid, make) in new[] { ("QueryStatsComparisonGrid", query), ("ProcStatsComparisonGrid", procedure), ("QueryStoreComparisonGrid", query) })
        {
            var item = make();
            fill(item);
            yield return (grid, item);
        }
    }

    private static DataGrid ShowRow(ViewerServerTab tab, Window window, string name, object row)
    {
        var grid = (DataGrid)tab.FindName(name);
        StaTestThread.Reveal(grid);
        ClippedTextProbe.Settle(window);
        Fill(grid, row);
        return grid;
    }

    private static void Fill(DataGrid grid, object row)
    {
        grid.Visibility = Visibility.Visible;
        /* Every cell is built, whether or not its column is scrolled into view. */
        grid.EnableColumnVirtualization = false;
        grid.ItemsSource = new[] { row };
        grid.UpdateLayout();
    }

    private static DataGridTextColumn Column(DataGrid grid, string path) =>
        grid.Columns.OfType<DataGridTextColumn>().Single(c => (c.Binding as Binding)?.Path.Path == path);

    private static (TextBlock Text, DataGridCell Cell) Cell(DataGrid grid, object row, string path)
    {
        var text = (TextBlock)Column(grid, path).GetCellContent(row);
        DependencyObject node = text;
        while (node is not DataGridCell)
        {
            node = VisualTreeHelper.GetParent(node);
        }

        return (text, (DataGridCell)node);
    }

    private static List<string> Run(string theme, int width, int height, Func<ViewerServerTab, Window, List<string>> body) =>
        StaTestThread.Run(() => WithTheme(theme, () =>
        {
            var tab = new ViewerServerTab(
                new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
                new DarlingServer(1, "grid-polish", "grid-polish", true, null));
            var window = new Window { Content = tab, Width = width, Height = height, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                return body(tab, window);
            }
            finally
            {
                window.Close();
            }
        }));

    private static T WithTheme<T>(string theme, Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>();
        if (!app.Resources.Contains("NumericCell"))
        {
            added.Add(new ResourceDictionary { Source = new Uri($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{theme}.xaml") });
            added.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml") });
            foreach (var dictionary in added)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }
        }

        try
        {
            return body();
        }
        finally
        {
            foreach (var dictionary in added)
            {
                app.Resources.MergedDictionaries.Remove(dictionary);
            }
        }
    }
}
