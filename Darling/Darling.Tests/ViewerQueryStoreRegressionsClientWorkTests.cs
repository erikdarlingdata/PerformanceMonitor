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
/// grid's template and headers, which the load's line names as a step of its own and does while the store reads are in flight. Both tests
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
