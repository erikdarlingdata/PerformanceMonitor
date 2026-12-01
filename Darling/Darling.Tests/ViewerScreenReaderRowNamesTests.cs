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

            /* Grids laid out in no window are never loaded, so never unloaded: the watchers they attach stay on the thread, as an
               earlier test's grid leaves them. Eight of them hold more watchers than the bound on one grid's own. */
            var held = new List<Border>();

            for (var i = 0; i < 8; i++)
            {
                var rows = Enumerable.Range(0, 3000).Select(n => new JobRow { Time = "T" + n, Server = "S" + n, Retries = "1" }).ToList();
                var grid = NewGrid(new DataGridColumn[] { TextColumn("Time", "Time"), TextColumn("Server", "Server"), TextColumn("Retries", "Retries") }, rows, recycling: true);
                var host = new Border { Width = 500, Height = 300, Child = grid };
                host.Measure(new Size(500, 300));
                host.Arrange(new Rect(0, 0, 500, 300));
                host.UpdateLayout();
                held.Add(host);
            }

            StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
            var leftBehind = AccessibleNames.WatcherCount - before;
            var result = ScrollARecycledGrid();

            /* #10145: the check is made, so unload what the grids sized, as a closed window would. The host fails a body that leaves watchers. */
            foreach (var host in held)
            {
                foreach (var element in Descendants(host).Where(e => e is DataGridCell or DataGridRow))
                {
                    ((FrameworkElement)element).RaiseEvent(new RoutedEventArgs(FrameworkElement.UnloadedEvent));
                }
            }

            GC.KeepAlive(held);
            return (leftBehind, result);
        });

        Assert.True(left >= 600, "the earlier grids left " + left + " watchers, fewer than the bound on one grid's own, so the test shows nothing");
        AssertWatchersFollowTheRealizedCells(scrolled);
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
