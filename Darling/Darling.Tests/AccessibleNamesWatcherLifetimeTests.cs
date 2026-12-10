/* Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license text.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Data;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10148: AccessibleNames attaches text watchers to a grid cell, row or column header when it is first sized, and took them off in
/// Unloaded. WPF raises Unloaded only for an element that loaded, so an element sized and dropped first kept its watchers, and the
/// watchers kept the element (and the row's data item) alive. Watchers now attach when the element loads.
/// </summary>
public sealed class AccessibleNamesWatcherLifetimeTests
{
    public sealed class Item
    {
        public string Time { get; set; } = "";
        public string Server { get; set; } = "";
    }

    private static DataGrid NewGrid(int rows, string prefix)
    {
        var grid = new DataGrid { AutoGenerateColumns = false, HeadersVisibility = DataGridHeadersVisibility.Column };
        grid.Columns.Add(new DataGridTextColumn { Header = "Time", Binding = new Binding("Time") });
        grid.Columns.Add(new DataGridTextColumn { Header = "Server", Binding = new Binding("Server") });
        grid.ItemsSource = Enumerable.Range(0, rows).Select(n => new Item { Time = prefix + "T" + n, Server = prefix + "S" + n }).ToList();
        return grid;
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

    private static void Drain() => StaTestThread.WaitForIdle(System.Windows.Threading.Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);

    [Fact]
    public void AGridMeasuredAndArrangedButNeverLoaded_LeavesNoWatchers()
    {
        var (left, cellsSized) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            Drain();
            var before = AccessibleNames.WatcherCount;
            var grid = NewGrid(5, "");
            var host = new Border { Width = 500, Height = 300, Child = grid };
            host.Measure(new Size(500, 300));
            host.Arrange(new Rect(0, 0, 500, 300));
            host.UpdateLayout();
            Drain();

            var cells = Descendants(grid).OfType<DataGridCell>().Count();
            return (AccessibleNames.WatcherCount - before, cells);
        });

        Assert.True(cellsSized > 0, "no cell was laid out, so the test measures nothing");
        Assert.Equal(0, left);
    }

    /* StaTestThread.UnloadTree raises Unloaded on every element under a root, loaded or not. An Unloaded on a cell, row or header that never took a watcher
       must not take one off an element that did, or a real leak elsewhere on the thread would be hidden from the guard behind a count that fell below its start. */
    [Fact]
    public void UnloadedOnAGridThatNeverLoaded_DoesNotLowerTheCountBelowWhatALoadedGridHolds()
    {
        var (held, afterUnload) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            Drain();
            var open = new Window { Width = 500, Height = 300, Content = NewGrid(3, "open") };

            try
            {
                StaTestThread.Settle(open);
                var holding = AccessibleNames.WatcherCount;

                var grid = NewGrid(5, "never");
                var host = new Border { Width = 500, Height = 300, Child = grid };
                host.Measure(new Size(500, 300));
                host.Arrange(new Rect(0, 0, 500, 300));
                host.UpdateLayout();
                Drain();
                StaTestThread.UnloadTree(host);
                StaTestThread.UnloadTree(host);
                return (holding, AccessibleNames.WatcherCount);
            }
            finally
            {
                open.Close();
                Drain();
            }
        });

        Assert.True(held > 0, "the open grid holds no watchers, so the test shows nothing");
        Assert.Equal(held, afterUnload);
    }

    [Fact]
    public void AGridInAWindow_WatchesWhileLoaded_AndAGridWhoseTextChanges_IsRenamed()
    {
        var (whileOpen, afterClose, before, after) = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            Drain();
            var baseline = AccessibleNames.WatcherCount;
            var rows = new List<Item> { new() { Time = "06:01:12", Server = "example-sql-01" } };
            var grid = NewGrid(0, "");
            grid.ItemsSource = rows;
            var window = new Window { Width = 500, Height = 300, Content = grid };
            string nameBefore;
            string nameAfter;
            int open;

            try
            {
                StaTestThread.Settle(window);
                open = AccessibleNames.WatcherCount - baseline;
                var row = Descendants(grid).OfType<DataGridRow>().First();
                nameBefore = AutomationProperties.GetName(row);
                var cell = Descendants(row).OfType<DataGridCell>().First();
                var text = Descendants(cell).OfType<TextBlock>().First();
                text.Text = "06:09:00";
                nameAfter = AutomationProperties.GetName(row);
            }
            finally
            {
                window.Close();
            }

            Drain();
            return (open, AccessibleNames.WatcherCount - baseline, nameBefore, nameAfter);
        });

        Assert.True(whileOpen > 0, "a loaded grid holds no watchers, so its names would go stale");
        Assert.Equal(0, afterClose);
        Assert.Equal("Time 06:01:12, Server example-sql-01", before);
        Assert.Equal("Time 06:09:00, Server example-sql-01", after);
    }
}
