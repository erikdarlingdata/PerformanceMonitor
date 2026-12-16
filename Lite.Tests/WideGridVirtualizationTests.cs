/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11847 part D: Lite's wide Queries grids (47, 31 and 25 columns) build only the cells in view, instead of every cell of every row.
/// The test reads the rendered grid, not the XAML. The Darling Viewer's twin is
/// ViewerWideGridVirtualizationTests in Darling.Tests.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class WideGridVirtualizationTests
{
    private static List<object> Rows(string gridName, int count) => Enumerable.Range(1, count).Select(i => gridName switch
    {
        "QueryStatsGrid" => (object)new QueryStatsRow { DatabaseName = "SalesDemo", QueryText = "SELECT " + i },
        "ProcedureStatsGrid" => new ProcedureStatsRow { DatabaseName = "SalesDemo", ObjectName = "usp_" + i },
        "QuerySnapshotsGrid" => new QuerySnapshotRow { DatabaseName = "SalesDemo", QueryText = "SELECT " + i },
        _ => throw new ArgumentOutOfRangeException(nameof(gridName), gridName, "no row type for this grid"),
    }).ToList();

    /// <summary>Hosts the named grid alone in an off-screen window under Lite's Dark theme at application level, and runs the body on it.</summary>
    private static void OnGrid(string gridName, int rowCount, int width, int height, Action<DataGrid, Window> body)
    {
        var dir = Path.Combine(Path.GetTempPath(), "WideGrid_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            StaTestThread.Run(() =>
            {
                var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
                ResourceDictionary? added = null;
                if (!app.Resources.Contains("DataGridCellText"))
                {
                    added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                    app.Resources.MergedDictionaries.Add(added);
                }

                try
                {
                    var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "wide-grid", DisplayName = "wide-grid", IsEnabled = true };
                    var tab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
                    typeof(ServerTab).GetField("_suppressActiveQueriesAutoRefresh", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(tab, true);
                    var grid = (DataGrid)tab.FindName(gridName);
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
                    if (added is not null)
                    {
                        app.Resources.MergedDictionaries.Remove(added);
                    }
                }
            });
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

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
