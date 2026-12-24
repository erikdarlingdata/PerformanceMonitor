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
/// #11847 part D: the Viewer's wide Queries grids (47, 31 and 25 columns) build only the cells in view, instead of every cell of every row.
/// The test reads the rendered grid, not the XAML. Lite's twin is
/// WideGridVirtualizationTests in Lite.Tests.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerWideGridVirtualizationTests
{
    private const string FailsAtOnceStore = "Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5";

    private static ViewerServerTab NewTab() => new(
        new ViewerDataService(FailsAtOnceStore),
        new DarlingServer(1, "wide-grid-virtualization", "wide-grid-virtualization", true, null));

    private static List<object> Rows(string gridName, int count) => Enumerable.Range(1, count).Select(i => gridName switch
    {
        "QueryStatsGrid" => (object)new ViewerQueryStatsRow { DatabaseName = "SalesDemo", QueryText = "SELECT " + i },
        "ProcedureStatsGrid" => new ViewerProcedureStatsRow { DatabaseName = "SalesDemo", ObjectName = "usp_" + i },
        "QuerySnapshotsGrid" => new ViewerQuerySnapshotRow { DatabaseName = "SalesDemo", QueryText = "SELECT " + i },
        _ => throw new ArgumentOutOfRangeException(nameof(gridName), gridName, "no row type for this grid"),
    }).ToList();

    /// <summary>Hosts the named grid alone in an off-screen window with the Viewer's Dark theme at application level, as App.xaml supplies it, and runs the body on it.</summary>
    private static void OnGrid(string gridName, int rowCount, int width, int height, Action<DataGrid, Window> body) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            var grid = (DataGrid)NewTab().FindName(gridName);
            switch (grid.Parent)
            {
                case Panel panel: panel.Children.Remove(grid); break;
                case Decorator decorator: decorator.Child = null; break;
                case ContentControl content: content.Content = null; break;
                default: throw new Xunit.Sdk.XunitException($"{gridName} sits in a {grid.Parent?.GetType().Name ?? "null"}, which this test does not know how to take it out of");
            }

            grid.ItemsSource = Rows(gridName, rowCount);
            var window = new Window { Content = grid, Width = width, Height = height, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ClippedTextProbe.Settle(window);
                body(grid, window);
            }
            finally
            {
                window.Close();
            }
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    [Theory]
    [InlineData("QueryStatsGrid")]
    [InlineData("ProcedureStatsGrid")]
    [InlineData("QuerySnapshotsGrid")]
    public void AWideGrid_InAWindowNarrowerThanItsColumns_BuildsOnlyTheCellsInView(string gridName)
    {
        var columns = 0;
        var rowsRealized = 0;
        var cellsInFirstRow = 0;
        OnGrid(gridName, 50, 1200, 700, (grid, _) =>
        {
            columns = grid.Columns.Count;
            var rows = ClippedTextProbe.Descendants(grid).OfType<DataGridRow>().ToList();
            rowsRealized = rows.Count;
            cellsInFirstRow = ClippedTextProbe.Descendants(rows.First()).OfType<DataGridCell>().Count();
        });

        Assert.True(columns >= 20, $"{gridName} has {columns} columns");
        Assert.True(rowsRealized > 0, "no row was realized");
        Assert.True(cellsInFirstRow > 0 && cellsInFirstRow < columns,
            $"a row of {gridName} built {cellsInFirstRow} cells of its {columns} columns, so the columns outside the window are laid out as well");
    }
}
