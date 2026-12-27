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
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8197: the real server tab, built on the shared STA thread and themed as the app themes it. Every grid column is as wide as its
/// header (also with no rows), an empty window shows one muted sentence in the grid area with the slicer band gone, and the Memory
/// Broker panel does not repeat its tab's name as a title.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class GridPolishTests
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
                SelectTabOf(grid);
                ClippedTextProbe.Settle(window);
                Assert.Empty(grid.Items);
                found.AddRange(ClippedTextProbe.ClippedHeadersAcrossScroll(grid, window).Select(c => $"[{name}] {c}"));
            }

            return found;
        });

        Assert.True(clipped.Count == 0, $"{theme} {width}x{height}:{Environment.NewLine}" + ClippedTextProbe.Describe(clipped));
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
            rows.Add(("QueryStatsGrid", new QueryStatsRow { TotalExecutions = 16, TotalLogicalReads = 1 }));
            rows.Add(("ProcedureStatsGrid", new ProcedureStatsRow { TotalExecutions = 16, TotalLogicalReads = 1 }));
            rows.Add(("QueryStoreGrid", new QueryStoreRow { AvgLogicalReads = 1.0 / 16, AvgPhysicalReads = 1.0 / 16, AvgNumPhysicalIoReads = 1.0 / 16 }));
            foreach (var (name, row) in rows)
            {
                var grid = ShowRow(tab, window, name, row);
                string[] paths = name == "QueryStoreGrid" ? ["AvgLogicalReads", "AvgPhysicalReads", "AvgNumPhysicalIoReads"] : row is ComparisonItemBase ? ["MeasuredReads"] : ["AvgReads"];
                found.AddRange(paths.SelectMany(path => FractionProblems(grid, row, name, path, "0.063", 0.0625)));
                if (row is ComparisonItemBase)
                {
                    found.AddRange(FractionProblems(grid, row, name, "MeasuredBaselineReads", "0.13", 0.125));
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

    /// <summary>
    /// #13324: the history windows and the FinOps grids show an average of a fraction of a read as the server tab's grids do. The
    /// content is laid out in a host window, so no history load starts.
    /// </summary>
    [Fact]
    public void AFractionOfARead_ShowsItsDecimals_InTheHistoryWindowsAndOnFinOps()
    {
        var dir = Path.Combine(Path.GetTempPath(), "GridPolish_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
        var problems = StaTestThread.Run(() => WithTheme("DarkTheme", () =>
        {
            var data = new LocalDataService(duckDb);
            Func<TimeZoneInfo> zone = () => TimeZoneInfo.Utc;
            (Window Window, object Row, string[] Paths)[] histories =
            [
                (new QueryStatsHistoryWindow(data, 1, "S", "Db", "0x11", 24, null, null, zone, () => ServerClock.Utc),
                    new QueryStatsHistoryRow { DeltaExecutions = 16, DeltaLogicalReads = 1, DeltaPhysicalReads = 1 }, ["AvgReads", "AvgPhysicalReads"]),
                (new ProcedureHistoryWindow(data, 1, "S", "Db", "dbo", "usp_Order", 24, null, zone, () => ServerClock.Utc),
                    new ProcedureStatsHistoryRow { DeltaExecutions = 16, DeltaLogicalReads = 1, DeltaPhysicalReads = 1 }, ["AvgReads", "AvgPhysicalReads"]),
                (new QueryStoreHistoryWindow(data, 1, "S", "Db", 11, 22, "SELECT 1", 24, null, zone),
                    new QueryStoreHistoryRow { AvgLogicalReads = 1.0 / 16, AvgPhysicalReads = 1.0 / 16, AvgNumPhysicalReads = 1.0 / 16 }, ["AvgLogicalReads", "AvgPhysicalReads", "AvgNumPhysicalReads"]),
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
                    SelectTabOf(grid);
                    ClippedTextProbe.Settle(host);
                    return Fractions(grid, row, name, paths);
                }

                return
                [
                    .. OnFinOps("ExpensiveQueriesDataGrid", WithFraction(new ExpensiveQueryRow(), "AvgReadsPerExec"), "AvgReadsPerExec"),
                    .. OnFinOps("ApplicationConnectionsDataGrid", WithFraction(new ApplicationConnectionRow(), "AvgReads", "AvgLogicalReads"), "AvgReads", "AvgLogicalReads"),
                ];
            }));
            return found;
        }));
        try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }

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

    private static DataGrid ShowRow(ServerTab tab, Window window, string name, object row)
    {
        var grid = (DataGrid)tab.FindName(name);
        SelectTabOf(grid);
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

    /// <summary>Shows every tab on the way to <paramref name="element"/>, as a click on each would.</summary>
    private static void SelectTabOf(DependencyObject element)
    {
        for (var node = element; node is not null; node = LogicalTreeHelper.GetParent(node))
        {
            if (node is TabItem item && ItemsControl.ItemsControlFromItemContainer(item) is TabControl tabs)
            {
                tabs.SelectedItem = item;
            }
        }
    }

    private static List<string> Run(string theme, int width, int height, Func<ServerTab, Window, List<string>> body)
    {
        var dir = Path.Combine(Path.GetTempPath(), "GridPolish_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            return StaTestThread.Run(() => WithTheme(theme, () =>
            {
                var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "grid-polish", DisplayName = "grid-polish", IsEnabled = true };
                var tab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
                /* Switching to a tab would start that tab's load against a server that is not there. */
                typeof(ServerTab).GetField("_suppressActiveQueriesAutoRefresh", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(tab, true);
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
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    private static T WithTheme<T>(string theme, Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>();
        if (!app.Resources.Contains("NumericCell"))
        {
            added.Add(new ResourceDictionary { Source = new Uri($"pack://application:,,,/PerformanceMonitorLite;component/Themes/{theme}.xaml") });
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
