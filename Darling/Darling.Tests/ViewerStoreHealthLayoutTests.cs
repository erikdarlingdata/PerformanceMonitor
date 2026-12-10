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
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static PerformanceMonitor.Darling.Storage.DarlingStoreMaintenanceReadinessReader;
using static PerformanceMonitor.Darling.Storage.DarlingStoreTableHealthReader;

namespace Darling.Tests;

/// <summary>
/// #10499: the Store Health tab stacked its rows with no page scroll, so at the 1280x800 window the last section, the partition index coverage
/// grid, was cut off behind the status bar. The tab is laid out at the size a tab gets in that window and at a maximized one, loaded with
/// hundreds of tables and indexes, and the coverage grid must be fully visible or reachable by scrolling the page, while the tables and
/// indexes grids keep a usable height and stay bounded (a bounded grid virtualizes, an unbounded one renders every row).
/// <para>
/// The 1280x800 size: the window is 1280x800 outside and about 1264x761 inside after the frame. The shell's 10 px margins and its status bar
/// row leave about 714 px for the main row, and the sidebar (280 px) and the margins leave about 960 px of width. The tab strip, the tab's
/// 8 px top margin and its border take the rest of the height. That sum is only good to a few tens of px, so the height is set from the
/// walk screenshot in the issue: the old layout there loses about 11 px of the coverage grid, and 650 px with the settings line and the verdict
/// wrapped to two lines, as the live reads leave them, loses about that on the old XAML.
/// The maximized size is a 1920x1080 window worked the same way.
/// </para>
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerStoreHealthLayoutTests
{
    private const int TableCount = 400;

    private static StoreTableHealthRow TableRow(string name) =>
        new(
            "collect", name, KindTable, 2_000_000_000, 1_999_999_900, 60, 40, 1234, 0, 0, 1_500_000_000, 0.8, 1, 1, null,
            500, 100, null, null, null, null, false, null, false, 10, 5, null, 50.0, 1000.0, 0, null, 0, 0, 100, 10, 0, 0, null, 0, 0, 0,
            null, StatsSourceReset, 24, false, 0, 0, 0, null);

    private static StoreIndexHealthRow IndexRow(string index) =>
        new("collect", "store_things", KindTable, index, false, 1, 0, 1000, 1000, 0, 0.5, false, false, true, false, 0, false,
            null, StatsSourceReset, null, null, 0, "below_size_floor");

    private static StoreMaintenanceReadiness Readiness() =>
        new(true, "Safe", [], [], [], [], [], new DarlingStoreJobCrashReader.StoreJobCrashRead(true, null, []), true, 0, DateTime.UtcNow);

    /// <summary>Lays a Store Health tab out at <paramref name="width"/> x <paramref name="height"/> in an off-screen window with the theme merged and
    /// <see cref="TableCount"/> tables and indexes loaded, then runs <paramref name="body"/> on the shared STA thread.</summary>
    private static void RunLoadedTab(int width, int height, Action<StoreHealthTab, Window> body)
    {
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary
                {
                    Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
                };
                app.Resources.MergedDictionaries.Add(added);
            }

            var tab = new StoreHealthTab();
            var readAt = new DateTime(2026, 11, 15, 15, 0, 0, DateTimeKind.Utc);
            tab.TablesRead = _ => Task.FromResult(new StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>(
                [.. Enumerable.Range(0, TableCount).Select(i => TableRow("store_t" + i))], readAt));
            tab.IndexesRead = _ => Task.FromResult(new StoreIndexHealth(
                [.. Enumerable.Range(0, TableCount).Select(i => IndexRow("ix_" + i))],
                [new StoreIndexCoverageRow("collect", "parts", "ix_parts", true, 20, 15, 5, [], 0, []),
                 new StoreIndexCoverageRow("collect", "parts2", "ix_parts2", true, 20, 20, 0, [], 0, []),
                 new StoreIndexCoverageRow("collect", "parts3", "ix_parts3", true, 20, 20, 0, [], 0, [])],
                ReadAtUtc: readAt));
            tab.ReadinessRead = () => Task.FromResult(Readiness());

            var host = new Grid { Width = width, Height = height, VerticalAlignment = VerticalAlignment.Top, HorizontalAlignment = HorizontalAlignment.Left };
            host.Children.Add(tab);
            var window = new Window { Content = host, Width = width + 100, Height = height + 100 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                await tab.RefreshAsync();
                body(tab, window);
            }
            finally
            {
                window.Close();
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
        });
    }

    [Theory]
    [InlineData(960, 650)] // the tab's content size in the 1280x800 window
    [InlineData(1640, 940)] // the tab's content size in a maximized 1920x1080 window
    public void TheCoverageGrid_IsVisibleOrReachableByScrolling_AndTheTwoBigGridsStayBoundedAndUsable(int width, int height)
    {
        RunLoadedTab(width, height, (tab, window) =>
        {
            /* The live reads fill the settings line and the maintenance verdict with sentences that wrap to two lines at this width. */
            var sentence = string.Join(' ', Enumerable.Repeat("Autovacuum is on, with the workers, the naptime, the cost limit and the cost delay at their settings.", 3));
            tab.AutovacuumSettingsTextBlock.Text = sentence;
            tab.AutovacuumSettingsTextBlock.Visibility = Visibility.Visible;
            tab.ReadinessTextBlock.Text = sentence;
            StaTestThread.Settle(window);
            tab.UpdateLayout();

            Assert.Equal(TableCount, tab.TablesDataGrid.Items.Count);
            Assert.Equal(Visibility.Visible, tab.CoverageDataGrid.Visibility);
            Assert.Equal(height, tab.ActualHeight, precision: 0);

            /* Bounded: a grid given infinite height renders every row, so each stays far shorter than its rows would stand. */
            Assert.True(tab.TablesDataGrid.ActualHeight < 1200, $"tables grid is {tab.TablesDataGrid.ActualHeight:0} px tall: it is not bounded");
            Assert.True(tab.IndexesDataGrid.ActualHeight < 1200, $"indexes grid is {tab.IndexesDataGrid.ActualHeight:0} px tall: it is not bounded");

            /* Usable: the two big grids keep at least the minimums the XAML asks for, so more than a header and a row or two. */
            Assert.True(tab.TablesDataGrid.ActualHeight >= 140, $"tables grid is {tab.TablesDataGrid.ActualHeight:0} px tall");
            Assert.True(tab.IndexesDataGrid.ActualHeight >= 120, $"indexes grid is {tab.IndexesDataGrid.ActualHeight:0} px tall");

            /* The coverage grid sits inside the tab as it stands, or inside a page scroller that can bring it in. */
            ScrollViewer? page = null;
            for (DependencyObject? up = VisualTreeHelper.GetParent(tab.CoverageDataGrid); up is not null; up = VisualTreeHelper.GetParent(up))
            {
                if (up is ScrollViewer sv)
                {
                    page = sv;
                    break;
                }
            }

            Rect Bounds() => tab.CoverageDataGrid.TransformToAncestor(tab).TransformBounds(new Rect(0, 0, tab.CoverageDataGrid.ActualWidth, tab.CoverageDataGrid.ActualHeight));
            if (Bounds().Bottom > tab.ActualHeight + 0.5)
            {
                Assert.True(page is not null, $"coverage grid ends at {Bounds().Bottom:0} of a {tab.ActualHeight:0} px tab and nothing scrolls the page");
                Assert.True(page!.ScrollableHeight > 0, $"coverage grid ends at {Bounds().Bottom:0} of a {tab.ActualHeight:0} px tab and the page cannot scroll");
                page.ScrollToVerticalOffset(page.ScrollableHeight);
                tab.UpdateLayout();
            }

            var bounds = Bounds();
            Assert.True(bounds.Top >= -0.5 && bounds.Bottom <= tab.ActualHeight + 0.5,
                $"coverage grid spans {bounds.Top:0}..{bounds.Bottom:0} of a {tab.ActualHeight:0} px tab, scrolled to the end");
            Assert.True(tab.CoverageDataGrid.ActualHeight >= 3 * 20, $"coverage grid is {tab.CoverageDataGrid.ActualHeight:0} px tall: its rows are cut");
        });
    }

    /// <summary>
    /// #10499: the tables grid fills most of the page at the 1280x800 size, and a grid's own scroll viewer marks the wheel handled even at its
    /// end, so the page moved only over the header text. A wheel down over the tables grid scrolled to its end must move the page, and one over
    /// a grid that can still scroll must leave the page where it is. The wheel is raised the way the input system raises it.
    /// </summary>
    [Fact]
    public void TheWheelOverTheTablesGridAtItsEnd_ScrollsThePage_AndOverAGridThatCanStillScroll_DoesNot()
    {
        RunLoadedTab(960, 650, (tab, window) =>
        {
            StaTestThread.Settle(window);
            tab.UpdateLayout();

            var page = (ScrollViewer)tab.FindName("StoreHealthPageScroll");
            Assert.True(page.ScrollableHeight > 0, "the page cannot scroll at this size, so a wheel has nothing to move");

            ScrollViewer? inner = null;
            var pending = new Queue<DependencyObject>();
            pending.Enqueue(tab.TablesDataGrid);
            while (pending.Count > 0)
            {
                var node = pending.Dequeue();
                if (node is ScrollViewer sv)
                {
                    inner = sv;
                    break;
                }

                for (var i = 0; i < VisualTreeHelper.GetChildrenCount(node); i++)
                {
                    pending.Enqueue(VisualTreeHelper.GetChild(node, i));
                }
            }

            Assert.True(inner is not null, "the tables grid drew no scroll viewer of its own");
            Assert.True(inner!.ScrollableHeight > 0, $"{TableCount} rows do not scroll inside the tables grid");

            /* The grid at its top can still scroll down, so the wheel belongs to the grid and the page stays. */
            page.ScrollToTop();
            inner.ScrollToTop();
            StaTestThread.Settle(window);
            Wheel(inner, -120);
            StaTestThread.Settle(window);
            Assert.Equal(0, page.VerticalOffset);
            Assert.True(inner.VerticalOffset > 0, "the tables grid did not scroll for a wheel over it while it could");

            /* The grid at its end cannot take a wheel down, so the page does. */
            page.ScrollToTop();
            inner.ScrollToEnd();
            StaTestThread.Settle(window);
            Wheel(inner, -120);
            StaTestThread.Settle(window);
            Assert.True(page.VerticalOffset > 0, "the page did not move for a wheel down over the tables grid at its end");
        });
    }

    /// <summary>Raises the wheel over <paramref name="target"/> as the input system does: the preview tunnels first, and the bubbling event follows only when the preview was not handled.</summary>
    private static void Wheel(UIElement target, int delta)
    {
        var preview = new MouseWheelEventArgs(Mouse.PrimaryDevice, 0, delta) { RoutedEvent = UIElement.PreviewMouseWheelEvent, Source = target };
        target.RaiseEvent(preview);
        if (!preview.Handled)
        {
            target.RaiseEvent(new MouseWheelEventArgs(Mouse.PrimaryDevice, 0, delta) { RoutedEvent = UIElement.MouseWheelEvent, Source = target });
        }
    }
}
