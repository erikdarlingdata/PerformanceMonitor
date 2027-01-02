/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12326: the Viewer's plan tree window is built in code, so it never merged <c>ViewerDarkTheme.xaml</c>, and the
/// <c>FindResource("DarkGrid")</c> call in its constructor threw and took the Viewer down on the first open. Built on the shared STA
/// thread and not shown, so no size is stored.
/// </summary>
public sealed class PgPlanTreeWindowTests
{
    private static IEnumerable<T> Logical<T>(DependencyObject parent) where T : DependencyObject
    {
        foreach (var child in LogicalTreeHelper.GetChildren(parent).OfType<DependencyObject>())
        {
            if (child is T match)
                yield return match;
            foreach (var nested in Logical<T>(child))
                yield return nested;
        }
    }

    [Fact]
    public void ACapturedPlan_BuildsTheTreeGrid_WithOneRowPerNode_AndTheHottestNodeMarked()
    {
        var json = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "pg-plan-tree", "nested-loop-loops.json"));

        StaTestThread.Run(() =>
        {
            var window = new PgPlanTreeWindow(json);
            try
            {
                var grid = Assert.Single(Logical<DataGrid>(window));
                var cells = grid.ItemsSource.Cast<PgPlanTreeCell>().ToList();

                Assert.Equal(3, cells.Count);
                Assert.Equal([false, false, true], cells.Select(c => c.IsHottest).ToArray());
                Assert.EndsWith("Index Scan using customers_pkey on customers c", cells[2].Node);
                Assert.Equal("750", cells[2].SelfMs);
                Assert.Equal(12, grid.Columns.Count);
            }
            finally
            {
                window.Close();
            }
        });
    }

    [Fact]
    public void ALongNodeName_IsShownWhole()
    {
        var json = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "pg-plan-tree", "nested-loop-loops.json"));

        StaTestThread.Run(() =>
        {
            var window = new PgPlanTreeWindow(json);
            try
            {
                StaTestThread.ShowOffScreen(window);
                AssertNodeNamesFit(Assert.Single(Logical<DataGrid>(window)));
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>Each cell of the Node column is at least as wide as its text needs.</summary>
    internal static void AssertNodeNamesFit(DataGrid grid)
    {
        grid.UpdateLayout();
        var column = grid.Columns.Single(c => Equals(c.Header, "Node"));
        Assert.NotEmpty(grid.Items);
        foreach (var item in grid.Items)
        {
            var cell = Assert.IsType<TextBlock>(column.GetCellContent(item));
            var whole = new TextBlock
            {
                Text = cell.Text, FontFamily = cell.FontFamily, FontSize = cell.FontSize,
                FontWeight = cell.FontWeight, FontStyle = cell.FontStyle, FontStretch = cell.FontStretch,
            };
            whole.Measure(new Size(double.PositiveInfinity, double.PositiveInfinity));
            /* DesiredSize is limited to the room the cell gives. ActualWidth is the whole text even when it is cut. */
            var room = cell.DesiredSize.Width - cell.Margin.Left - cell.Margin.Right;
            Assert.True(room >= whole.DesiredSize.Width - 1, $"'{cell.Text}' needs {whole.DesiredSize.Width} and has {room}");
        }
    }

    [Fact]
    public void APlanThatIsNotJson_OpensOnTheTextAlone_WithoutAGrid()
    {
        StaTestThread.Run(() =>
        {
            var window = new PgPlanTreeWindow("{\"Plan\": {\"Node Ty");
            try
            {
                Assert.Empty(Logical<DataGrid>(window));
            }
            finally
            {
                window.Close();
            }
        });
    }
}
