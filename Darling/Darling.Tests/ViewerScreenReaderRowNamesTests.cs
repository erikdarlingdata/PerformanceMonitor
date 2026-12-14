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
using System.Threading;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Automation.Peers;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Threading;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// What UI Automation reads for a grid ROW (it was the data item's type name, "...ViewerJobHistoryRow"), for a templated cell with
/// nothing in it, and what the per-event handlers cost. Lite's twin is ScreenReaderRowNamesTests in Lite.Tests.
/// </summary>
public sealed class ViewerScreenReaderRowNamesTests
{
    private static void Settle(Window window) => StaTestThread.Settle(window);

    private static void Walk(AutomationPeer peer, List<AutomationPeer> into)
    {
        into.Add(peer);
        foreach (var child in peer.GetChildren() ?? new List<AutomationPeer>())
        {
            Walk(child, into);
        }
    }

    private static IEnumerable<DependencyObject> Descendants(DependencyObject root)
    {
        for (var i = 0; i < System.Windows.Media.VisualTreeHelper.GetChildrenCount(root); i++)
        {
            var child = System.Windows.Media.VisualTreeHelper.GetChild(root, i);
            yield return child;
            foreach (var deeper in Descendants(child))
            {
                yield return deeper;
            }
        }
    }

    /// <summary>No ToString override: a screen reader reads the type name, as it did for the job history row.</summary>
    public sealed class JobRow
    {
        public string Time { get; set; } = "";
        public string Server { get; set; } = "";
        public string Retries { get; set; } = "";
    }

    private static DataTemplate TextTemplate(string path)
    {
        var template = new DataTemplate();
        var panel = new FrameworkElementFactory(typeof(StackPanel));
        var text = new FrameworkElementFactory(typeof(TextBlock));
        text.SetBinding(TextBlock.TextProperty, new Binding(path));
        panel.AppendChild(text);
        template.VisualTree = panel;
        return template;
    }

    private static DataGrid NewGrid(IEnumerable<DataGridColumn> columns, IEnumerable<JobRow> rows, bool recycling = false)
    {
        var grid = new DataGrid { AutoGenerateColumns = false, HeadersVisibility = DataGridHeadersVisibility.Column };
        foreach (var column in columns)
        {
            grid.Columns.Add(column);
        }

        if (recycling)
        {
            VirtualizingPanel.SetVirtualizationMode(grid, VirtualizationMode.Recycling);
        }

        grid.ItemsSource = rows.ToList();
        return grid;
    }

    private static DataGridTextColumn TextColumn(string header, string path) =>
        new() { Header = header, Binding = new Binding(path) };

    [Fact]
    public void AGridRow_IsNamedFromItsFirstTwoVisibleColumns_NotFromItsDataTypeName()
    {
        var names = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var grid = NewGrid(new DataGridColumn[] { TextColumn("Time", "Time"), TextColumn("Server", "Server"), TextColumn("Retries", "Retries") },
                new[] { new JobRow { Time = "06:01:12", Server = "example-sql-01" } });
            var window = new Window { Content = grid, Width = 500, Height = 300 };
            Settle(window);
            var peers = new List<AutomationPeer>();
            Walk(UIElementAutomationPeer.CreatePeerForElement(grid), peers);
            window.Close();
            return peers.Select(p => (Type: p.GetType().Name, Name: p.GetName())).ToList();
        });

        Assert.Contains(names, n => n.Type == "DataGridItemAutomationPeer" && n.Name == "Time 06:01:12, Server example-sql-01");
        Assert.DoesNotContain(names, n => n.Name.Contains("JobRow", StringComparison.Ordinal));
    }

    [Fact]
    public void AGridRow_SkipsHiddenColumnsAndReadsTemplatedColumns_AndFollowsTheDisplayOrder()
    {
        var name = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var grid = NewGrid(new DataGridColumn[]
                {
                    new DataGridTemplateColumn { Header = "Retries", CellTemplate = TextTemplate("Retries") },
                    new DataGridTextColumn { Header = "Hidden", Binding = new Binding("Time"), Visibility = Visibility.Collapsed },
                    new DataGridTemplateColumn { Header = "Server", CellTemplate = TextTemplate("Server") },
                    TextColumn("Time", "Time"),
                },
                new[] { new JobRow { Time = "06:01:12", Server = "example-sql-01", Retries = "" } });
            var window = new Window { Content = grid, Width = 500, Height = 300 };
            Settle(window);
            var row = Descendants(grid).OfType<DataGridRow>().First();
            var result = AutomationProperties.GetName(row);
            window.Close();
            return result;
        });

        /* Retries is empty, so the first two columns WITH text are Server and Time; the hidden column is never read. */
        Assert.Equal("Server example-sql-01, Time 06:01:12", name);
    }

    /// <summary>
    /// Scrolls a 3000-row recycling grid from top to bottom on the shared STA thread. The figures are this grid's own watchers: the count read
    /// before the grid exists is taken out, so a grid an earlier test left on the thread does not move them.
    /// </summary>
    private static (int Mismatches, int CheckedRows, int AtTop, int Peak, int Realized) ScrollARecycledGrid()
    {
        AccessibleNames.Register();

        /* WatcherCount is per thread and every WPF test of the process runs on the one shared thread, so the count holds the watchers
           an earlier test's grid left behind as well as this grid's own. The dispatcher is run to idle first, so the Unloaded handlers
           an earlier window queued have run, and the count read now is the baseline: every figure below is this grid's own watchers. */
        StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
        var baseline = AccessibleNames.WatcherCount;
        var rows = Enumerable.Range(0, 3000).Select(i => new JobRow { Time = "T" + i, Server = "S" + i, Retries = i % 2 == 0 ? "" : "1" }).ToList();
        var grid = NewGrid(new DataGridColumn[] { TextColumn("Time", "Time"), TextColumn("Server", "Server"), TextColumn("Retries", "Retries") }, rows, recycling: true);
        var window = new Window { Content = grid, Width = 500, Height = 300 };
        Settle(window);
        var scroll = Descendants(grid).OfType<ScrollViewer>().First();
        var top = AccessibleNames.WatcherCount - baseline;
        var max = top;
        var bad = 0;
        var seen = new HashSet<JobRow>();

        /* #6194: the step is one viewport less a row of overlap, read after layout, so every row is visited on any runner.
           A fixed step visited only as many rows as the runner's row height and window let fit (816 on one). */
        var step = Math.Max(1, (int)scroll.ViewportHeight - 1);

        for (var offset = 0; offset <= rows.Count; offset += step)
        {
            scroll.ScrollToVerticalOffset(offset);
            Settle(window);
            max = Math.Max(max, AccessibleNames.WatcherCount - baseline);

            foreach (var row in Descendants(grid).OfType<DataGridRow>())
            {
                if (row.Item is not JobRow item)
                {
                    continue;
                }

                seen.Add(item);

                if (AutomationProperties.GetName(row) != "Time " + item.Time + ", Server " + item.Server)
                {
                    bad++;
                }
            }
        }

        var realizedCells = Descendants(grid).OfType<DataGridCell>().Count();
        window.Close();
        return (bad, seen.Count, top, max, realizedCells);
    }

    private static void AssertWatchersFollowTheRealizedCells((int Mismatches, int CheckedRows, int AtTop, int Peak, int Realized) scrolled)
    {
        var (mismatches, checkedRows, atTop, peak, realized) = scrolled;
        Assert.True(checkedRows == 3000, "the scroll visited only " + checkedRows + " of 3000 rows");
        Assert.Equal(0, mismatches);
        /* A few watchers per realized cell and row, never one per data row. Both figures are this grid's own watchers (the baseline is taken out). */
        Assert.True(atTop > 0, "the grid at the top of its scroll holds no watchers, so the count measures nothing");
        Assert.True(peak <= atTop * 2, "watchers grew from " + atTop + " to " + peak + " while scrolling 3000 rows (" + realized + " cells realized at the end)");
        Assert.True(peak < 600, "watchers peaked at " + peak);
    }

    [Fact]
    public void ARowReusedForAnotherItem_IsRenamed_AndWatchersFollowTheRealizedCells_NotTheRowCount() =>
        AssertWatchersFollowTheRealizedCells(StaTestThread.Run(ScrollARecycledGrid));

    [Fact]
    public void WatchersAnEarlierGridLeftOnTheThread_AreNotCountedAsThisGridsOwn()
    {
        var (left, scrolled) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
            var before = AccessibleNames.WatcherCount;

            /* Grids in windows that stay open are loaded, so their watchers stay on the thread, as an earlier test's open grid leaves them
               (#10148: a grid laid out in no window never loads, so it attaches none). Eight of them hold more watchers than the bound on
               one grid's own. The windows close once the figures are read. */
            var windows = new List<Window>();
            int leftBehind;
            (int Mismatches, int CheckedRows, int AtTop, int Peak, int Realized) result;

            try
            {
                for (var i = 0; i < 8; i++)
                {
                    var rows = Enumerable.Range(0, 3000).Select(n => new JobRow { Time = "T" + n, Server = "S" + n, Retries = "1" }).ToList();
                    var grid = NewGrid(new DataGridColumn[] { TextColumn("Time", "Time"), TextColumn("Server", "Server"), TextColumn("Retries", "Retries") }, rows, recycling: true);
                    var open = new Window { Content = grid, Width = 500, Height = 300 };
                    windows.Add(open);
                    Settle(open);
                }

                StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
                leftBehind = AccessibleNames.WatcherCount - before;
                result = ScrollARecycledGrid();
            }
            finally
            {
                foreach (var open in windows)
                {
                    open.Close();
                }
            }

            StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
            return (leftBehind, result);
        });

        Assert.True(left >= 600, "the earlier grids left " + left + " watchers, fewer than the bound on one grid's own, so the test shows nothing");
        AssertWatchersFollowTheRealizedCells(scrolled);
    }

    /// <summary>#10111: a wide grid row. A tag shown only when there is one (a template that hides itself), a formatted count, ratio and date, a blank column.</summary>
    public sealed class WideRow
    {
        public string Tag { get; set; } = "";
        public bool HasTag => Tag.Length > 0;
        public string A { get; set; } = "";
        public int Count { get; set; }
        public double Ratio { get; set; }
        public DateTime When { get; set; }
        public string Note { get; set; } = "";
        public string G { get; set; } = "";
        public string H { get; set; } = "";
    }

    private static DataTemplate TagTemplate()
    {
        var border = new FrameworkElementFactory(typeof(Border));
        border.SetBinding(UIElement.VisibilityProperty, new Binding("HasTag") { Converter = new BooleanToVisibilityConverter() });
        var text = new FrameworkElementFactory(typeof(TextBlock));
        text.SetBinding(TextBlock.TextProperty, new Binding("Tag"));
        border.AppendChild(text);
        return new DataTemplate { VisualTree = border };
    }

    private static DataGrid NewWideGrid(IEnumerable<WideRow> rows, bool columnVirtualization)
    {
        var grid = new DataGrid
        {
            AutoGenerateColumns = false,
            HeadersVisibility = DataGridHeadersVisibility.Column,
            EnableColumnVirtualization = columnVirtualization,
            FontFamily = new System.Windows.Media.FontFamily("Segoe UI"),
            FontSize = 12,
        };

        foreach (var styled in new[] { typeof(DataGrid), typeof(DataGridRow), typeof(DataGridCell), typeof(System.Windows.Controls.Primitives.DataGridColumnHeader) })
        {
            grid.Resources[styled] = new Style(styled);
        }

        grid.Columns.Add(new DataGridTemplateColumn { Header = "Tag", CellTemplate = TagTemplate(), Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "A", Binding = new Binding("A"), Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "Count", Binding = new Binding("Count") { StringFormat = "N0" }, Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "Ratio", Binding = new Binding("Ratio") { StringFormat = "N2" }, Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "When", Binding = new Binding("When") { StringFormat = "d" }, Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "Note", Binding = new Binding("Note"), Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "G", Binding = new Binding("G"), Width = 150 });
        grid.Columns.Add(new DataGridTextColumn { Header = "H", Binding = new Binding("H"), Width = 150 });
        VirtualizingPanel.SetVirtualizationMode(grid, VirtualizationMode.Recycling);
        grid.ItemsSource = rows.ToList();
        return grid;
    }

    private static WideRow WideRowAt(int i) => new()
    {
        Tag = i % 2 == 1 ? "t" + i : "",
        A = "a" + i,
        Count = i * 1000,
        Ratio = i + 0.5,
        When = new DateTime(2026, 11, 10).AddDays(i),
        G = "g" + i,
        H = "h" + i,
    };

    /// <summary>The name a row must carry whatever the grid is scrolled to: the first two columns with text, read from the item.</summary>
    private static string WideName(WideRow r) =>
        r.HasTag ? "Tag " + r.Tag + ", A " + r.A : "A " + r.A + ", Count " + r.Count.ToString("N0", System.Globalization.CultureInfo.GetCultureInfo("en-US"));

    [Fact]
    public void TheTextReadFromTheItem_IsTheTextTheRealizedCellShows_ForNumbersDatesBlanksAndTemplates()
    {
        var pairs = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var grid = NewWideGrid(new[] { WideRowAt(1), WideRowAt(2) }, columnVirtualization: false);
            var window = new Window { Content = grid, Width = 1800, Height = 300 };
            Settle(window);
            var found = new List<(string Row, string Column, string? Realized, string Bound)>();

            foreach (var item in grid.Items.OfType<WideRow>())
            {
                var row = (DataGridRow)grid.ItemContainerGenerator.ContainerFromItem(item);

                foreach (var column in grid.Columns)
                {
                    var content = column.GetCellContent(row);
                    var realized = content is null
                        ? null
                        : Descendants(content).Prepend(content).OfType<TextBlock>().Where(t => t.IsVisible).Select(t => t.Text.Trim()).FirstOrDefault(t => t.Length > 0) ?? "";
                    found.Add((item.A, (string)column.Header, realized, AccessibleNames.UnrealizedCellText(column, row) ?? ""));
                }
            }

            window.Close();
            return found;
        });

        Assert.All(pairs, p => Assert.True(p.Realized is not null, p.Row + " " + p.Column + " was not realized, so there is nothing to compare"));
        Assert.All(pairs, p => Assert.True(p.Realized == p.Bound, p.Row + " " + p.Column + ": the cell shows '" + p.Realized + "', the item gives '" + p.Bound + "'"));
        /* The comparison reaches formatted, blank and hidden cells, not only plain text. */
        Assert.Contains(pairs, p => p.Row == "a2" && p.Column == "Count" && p.Bound == "2,000");
        Assert.Contains(pairs, p => p.Row == "a2" && p.Column == "Ratio" && p.Bound == "2.50");
        Assert.Contains(pairs, p => p.Row == "a2" && p.Column == "Note" && p.Bound == "" && p.Realized == "");
        Assert.Contains(pairs, p => p.Row == "a2" && p.Column == "Tag" && p.Bound == "" && p.Realized == "");
        Assert.Contains(pairs, p => p.Row == "a1" && p.Column == "Tag" && p.Bound == "t1");
        Assert.Contains(pairs, p => p.Row == "a1" && p.Column == "When" && p.Bound.Length > 0);
    }

    [Fact]
    public void ARowName_StaysTheSame_WhenColumnVirtualizationHasLeftItsFirstColumnsUnrealized()
    {
        var (unrealized, checkedRows, wrong) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var grid = NewWideGrid(Enumerable.Range(0, 60).Select(WideRowAt), columnVirtualization: true);
            var window = new Window { Content = grid, Width = 400, Height = 300 };
            Settle(window);
            var scroll = Descendants(grid).OfType<ScrollViewer>().First();
            scroll.ScrollToRightEnd();
            Settle(window);
            var first = Descendants(grid).OfType<DataGridRow>().First(r => r.Item is WideRow);
            var notRealized = grid.Columns[1].GetCellContent(first) is null;

            /* Rows scrolled in now are built with their first columns out of the viewport. */
            scroll.ScrollToVerticalOffset(30);
            Settle(window);
            var bad = new List<string>();
            var seen = 0;

            foreach (var row in Descendants(grid).OfType<DataGridRow>().Where(r => r.Item is WideRow))
            {
                seen++;
                var item = (WideRow)row.Item;

                if (AutomationProperties.GetName(row) != WideName(item))
                {
                    bad.Add(item.A + ": '" + AutomationProperties.GetName(row) + "'");
                }
            }

            window.Close();
            return (notRealized, seen, bad);
        });

        Assert.True(unrealized, "the grid realized its first columns while scrolled right, so the test shows nothing");
        Assert.True(checkedRows >= 3, "only " + checkedRows + " rows were checked");
        Assert.True(wrong.Count == 0, "rows named from the wrong columns: " + string.Join(", ", wrong.Take(5)));
    }

    [Fact]
    public void ATemplatedCellWithNothingVisible_IsNamedBlank_AndKeepsItsRealContent()
    {
        var (blank, filled, withBox, withText) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var box = new DataTemplate { VisualTree = new FrameworkElementFactory(typeof(CheckBox)) };
            var grid = NewGrid(new DataGridColumn[]
                {
                    TextColumn("Time", "Time"),
                    new DataGridTemplateColumn { Header = "Retries", CellTemplate = TextTemplate("Retries") },
                    new DataGridTemplateColumn { Header = "Done", CellTemplate = box },
                },
                new[] { new JobRow { Time = "06:01:12" } });
            var window = new Window { Content = grid, Width = 500, Height = 300 };
            Settle(window);
            var cells = Descendants(grid).OfType<DataGridCell>().ToList();
            var retries = cells.First(c => c.Column.Header as string == "Retries");
            var done = cells.First(c => c.Column.Header as string == "Done");
            var time = cells.First(c => c.Column.Header as string == "Time");
            var first = AutomationProperties.GetName(retries);
            var boxName = AutomationProperties.GetName(done);
            var timeName = AutomationProperties.GetName(time);
            var text = Descendants(retries).OfType<TextBlock>().First();
            text.Text = "3";
            var second = AutomationProperties.GetName(retries);
            window.Close();
            return (first, second, boxName, timeName);
        });

        Assert.Equal("Retries: blank", blank);
        Assert.Equal("", filled);
        Assert.Equal("", withBox);
        Assert.Equal("", withText);
    }

    [Fact]
    public void AfterTheFirstLook_TheSizeChangedHandlers_DoNoAllocationAndAddNoWatchers()
    {
        var (bytes, before, after) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            var tabs = new TabControl();
            tabs.Items.Add(new TabItem { Header = new StackPanel { Children = { new TextBlock { Text = "example-sql-01" } } }, Content = new TextBlock() });
            tabs.Items.Add(new TabItem { Header = new StackPanel(), Content = new TextBlock() });
            var panelHeader = new StackPanel { Orientation = Orientation.Horizontal };
            panelHeader.Children.Add(new TextBlock { Text = "Time" });
            var grid = NewGrid(new DataGridColumn[]
                {
                    new DataGridTextColumn { Header = panelHeader, Binding = new Binding("Time") },
                    new DataGridTextColumn { Header = new StackPanel(), Binding = new Binding("Retries") },
                    TextColumn("Server", "Server"),
                },
                new[] { new JobRow { Time = "06:01:12", Server = "example-sql-01", Retries = "" } });
            var host = new StackPanel();
            host.Children.Add(tabs);
            host.Children.Add(grid);
            var window = new Window { Content = host, Width = 500, Height = 400 };
            Settle(window);

            var elements = Descendants(host).Where(d => d is TabItem or System.Windows.Controls.Primitives.DataGridColumnHeader or DataGridRow or DataGridCell).Cast<FrameworkElement>().ToList();
            Assert.True(elements.Count >= 9, "found " + elements.Count + " elements");
            var args = new RoutedEventArgs(FrameworkElement.SizeChangedEvent);
            RoutedEventHandler[] handlers =
            {
                AccessibleNames.OnCellSized, AccessibleNames.OnRowSized, AccessibleNames.OnColumnHeaderSized, AccessibleNames.OnTabItemSized,
            };

            foreach (var element in elements)
            {
                foreach (var handler in handlers)
                {
                    handler(element, args);
                }
            }

            var watchersBefore = AccessibleNames.WatcherCount;

            /* A handler that allocates per call allocates in EVERY window below; a one-off cost the runtime pays on this thread
               (the JIT moving a handler to its optimised code, a type or static first reached on the CI machine) lands in one
               window at most. CI saw 23704 bytes once over 640,000 calls, which is the second kind, so the proof is the
               smallest window: a real per-call allocation can never make it zero. */
            long Window(int passes)
            {
                var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();

                for (var i = 0; i < passes; i++)
                {
                    foreach (var element in elements)
                    {
                        foreach (var handler in handlers)
                        {
                            handler(element, args);
                        }
                    }
                }

                return GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
            }

            Window(500);
            var allocated = long.MaxValue;

            for (var w = 0; w < 5; w++)
            {
                allocated = Math.Min(allocated, Window(400));
            }

            var watchersAfter = AccessibleNames.WatcherCount;
            window.Close();
            return (allocated, watchersBefore, watchersAfter);
        });

        Assert.Equal(0, bytes);
        Assert.Equal(before, after);
    }
}
