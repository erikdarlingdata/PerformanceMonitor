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
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12939: the PostgreSQL Activity tab's Blocking sub-tab with every grid filled, at the height of a 1080p window. The chains grid keeps
/// room for rows and the grids under it are reached by scrolling the page.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerPostgresBlockingLayoutTests
{
    private const string ViewerPack = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/";

    private static readonly string[] Grids =
    {
        "PgBlockingChainsGrid", "PgBlockingCyclesGrid", "PgDeadlocksGrid", "PgLogEventsGrid",
        "PgInstanceEventsGrid", "PgInstanceSignalsGrid", "PgInstanceClusterGrid",
    };

    [Fact]
    public void TheChainsGrid_KeepsRoomForRows_WhenEveryGridIsFilled()
    {
        var (height, rows) = OnFilledBlocking((tab, _) =>
        {
            var chains = (DataGrid)tab.FindName("PgBlockingChainsGrid")!;
            return (chains.ActualHeight, ClippedTextProbe.Descendants(chains).OfType<DataGridRow>().Count());
        });

        /* A header is about 30 px and a row about 25, so 200 px is a header and six rows. */
        Assert.True(height >= 200, $"the chains grid is {height:0} px tall");
        Assert.True(rows > 0, "the chains grid shows no rows");
        Assert.True(rows < 40, "the chains grid draws every row, so its height has no limit");
    }

    [Fact]
    public void TheLastGrid_CanBeScrolledTo_WhenEveryGridIsFilled()
    {
        var problem = OnFilledBlocking((tab, window) =>
        {
            var last = (DataGrid)tab.FindName("PgInstanceClusterGrid")!;
            DependencyObject? at = VisualTreeHelper.GetParent(last);
            while (at is not null and not ScrollViewer)
            {
                at = VisualTreeHelper.GetParent(at);
            }

            if (at is not ScrollViewer page)
            {
                return "the Blocking sub-tab has no page to scroll";
            }

            page.ScrollToEnd();
            ClippedTextProbe.Settle(window);
            var shown = last.TransformToAncestor(page).TransformBounds(new Rect(last.RenderSize));
            return shown.Height > 0 && shown.Top >= -1 && shown.Bottom <= page.ViewportHeight + 1
                ? ""
                : $"scrolled to the end, the last grid is at {shown.Top:0}..{shown.Bottom:0} in a {page.ViewportHeight:0} px page";
        });

        Assert.Equal("", problem);
    }

    /// <summary>
    /// Builds the PostgreSQL server tab at a 1080p client height, opens Activity then Blocking, fills every grid and note, and lays it out.
    /// The tab is held in a fixed-size box, so the screen the test runs on does not decide its height.
    /// </summary>
    private static T OnFilledBlocking<T>(Func<ViewerServerTab, Window, T> read) => StaTestThread.Run(() => WithTheme("DarkTheme", () =>
    {
        var tab = new ViewerServerTab(
            new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
            new DarlingServer(1, "pg-blocking-test", "pg-blocking-test", true, null, engineKind: "postgres"));
        var window = new Window { Content = new Border { Width = 1800, Height = 1000, Child = tab }, SizeToContent = SizeToContent.WidthAndHeight };
        StaTestThread.ShowOffScreen(window);
        try
        {
            /* Switching tabs starts the tab's own database read on a thread-pool continuation; the viewer's own drill-down skips it the same way. */
            var suppress = typeof(ViewerServerTab).GetField("_suppressDrillDownAutoRefresh", BindingFlags.Instance | BindingFlags.NonPublic)!;
            suppress.SetValue(tab, true);
            ((TabControl)tab.FindName("InnerTabs")).SelectedItem = tab.FindName("PgActivityTab");
            ((TabControl)tab.FindName("PgActivitySubTabs")).SelectedIndex = 0;

            var expander = (Expander)tab.FindName("PgBlockingCyclesExpander")!;
            expander.Visibility = Visibility.Visible;
            expander.IsExpanded = true;
            foreach (var name in Grids)
            {
                ((DataGrid)tab.FindName(name)!).ItemsSource = Enumerable.Range(0, 40).Select(_ => new object()).ToList();
            }

            foreach (var name in new[] { "PgBlockingNote", "PgDeadlocksNote", "PgLogEventsNote", "PgInstanceEventsNote", "PgInstanceSignalsNote", "PgInstanceClusterNote" })
            {
                ((TextBlock)tab.FindName(name)!).Text = "A note above the grid.";
            }

            ClippedTextProbe.Settle(window);
            return read(tab, window);
        }
        finally
        {
            window.Close();
        }
    }));

    private static T WithTheme<T>(string theme, Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri(ViewerPack + theme + ".xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        };
        foreach (var dictionary in added)
        {
            app.Resources.MergedDictionaries.Add(dictionary);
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
