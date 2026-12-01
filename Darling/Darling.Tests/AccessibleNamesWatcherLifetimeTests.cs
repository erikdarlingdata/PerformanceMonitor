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
    public void AGridMeasuredAndArrangedButNeverLoaded_LeavesNoWatchers_AndItsRowsAreStillNamed()
    {
        var (left, rowName, cellsSized) = StaTestThread.Run(() =>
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

            var row = Descendants(grid).OfType<DataGridRow>().First();
            var cells = Descendants(grid).OfType<DataGridCell>().Count();
            return (AccessibleNames.WatcherCount - before, AutomationProperties.GetName(row), cells);
        });

        Assert.True(cellsSized > 0, "no cell was laid out, so the test measures nothing");
        Assert.Equal(0, left);
        Assert.Equal("Time T0, Server S0", rowName);
    }

    [Fact]
    public void ARowsReplacedAfterALayoutPassAndBeforeTheLoadedBroadcast_LeaveNoWatchersOnceTheWindowCloses()
    {
        var left = StaTestThread.Run(() =>
        {
            AccessibleNames.Register();
            Drain();
            var before = AccessibleNames.WatcherCount;
            var grid = NewGrid(5, "saved ");
            var window = new Window { Width = 500, Height = 300, Content = grid };

            try
            {
                StaTestThread.ShowOffScreen(window);
                window.UpdateLayout();

                /* The first rows were sized by the layout pass above. Loaded is queued behind it and has not run, as when the live read
                   replaces a saved measurement's rows on the first open. */
                Assert.Contains(Descendants(grid), e => e is DataGridRow);
                grid.ItemsSource = Enumerable.Range(0, 5).Select(n => new Item { Time = "live T" + n, Server = "live S" + n }).ToList();
                window.UpdateLayout();
            }
            finally
            {
                window.Close();
            }

            Drain();
            return AccessibleNames.WatcherCount - before;
        });

        Assert.Equal(0, left);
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
