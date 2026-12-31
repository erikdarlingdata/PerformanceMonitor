/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Markup;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #4678: a selected tab whose header is custom content (a panel holding a TextBlock) drew ForegroundBrush on the
/// accent fill (Dark 1.99:1, Cool Breeze 2.71:1) instead of AccentForegroundBrush. #3577 shadowed the theme's app-level
/// implicit TextBlock style inside the TabItem TEMPLATE, which only reaches the TextBlock WPF generates for a STRING
/// header; a custom header's TextBlock is logically parented to the TabItem and never sees the template. The fix is
/// an empty implicit TextBlock style in each custom header's own Resources (not on the TabItem style, because the tab
/// BODY is also logically parented to the TabItem).
///
/// <para>#4679: the status bar's collector-health text copied a brush once, so it kept the old theme's colour after a
/// live theme switch. It is now a <c>SetResourceReference</c>.</para>
///
/// <para>The live tests load the REAL theme files and build headers through the production code
/// (<see cref="StandalonePlanViewerController"/>, <see cref="MainWindow.PaintCollectorHealth"/>).</para>
/// </summary>
public sealed class CustomTabHeaderInkTests
{
    private static ResourceDictionary Theme(string name) =>
        (ResourceDictionary)XamlReader.Parse(ParitySource.ReadFile($"Lite/Themes/{name}Theme.xaml"));

    private static Color Ink(ResourceDictionary dict, string brushKey) => ((SolidColorBrush)dict[brushKey]).Color;

    private static Color HeaderInk(TabItem tab) =>
        ((SolidColorBrush)((TextBlock)((StackPanel)tab.Header).Children[0]).Foreground).Color;

    private static Color CloseMarkInk(TabItem tab) =>
        ((SolidColorBrush)((StackPanel)tab.Header).Children.OfType<Button>().Single().Foreground).Color;

    /* #10145: these hosts are laid out and never shown, so nothing in them unloads. Each test unloads its host after its checks (StaTestThread.UnloadTree). */
    private static void Layout(FrameworkElement e)
    {
        e.Measure(new Size(1200, 800));
        e.Arrange(new Rect(0, 0, 1200, 800));
        e.UpdateLayout();
    }

    [Theory]
    [InlineData("Dark")]
    [InlineData("CoolBreeze")]
    [InlineData("Light")]
    public void PlanSubTabHeader_InkFollowsTheTab_SelectedFullInk_UnselectedDimInk(string theme)
    {
        StaTestThread.Run(() =>
        {
            var dict = Theme(theme);
            var tabs = new TabControl();
            var host = new Border { Child = tabs };
            host.Resources.MergedDictionaries.Add(dict);
            var controller = new StandalonePlanViewerController(tabs);
            controller.EnsureInitialized();
            var first = controller.AddNewEmptyPlanSubTab();
            var second = controller.AddNewEmptyPlanSubTab();
            tabs.SelectedItem = second;
            Layout(host);

            Assert.True(second.IsSelected);
            Assert.False(first.IsSelected);
            /* #8169: the flat tab has no accent fill, so the selected ink is ForegroundBrush and the rest are dim. The dim ink
               only reaches a custom header through the shadow style, so the unselected header proves the shadow works. */
            Assert.Equal(Ink(dict, "ForegroundBrush"), HeaderInk(second));
            Assert.Equal(Ink(dict, "ForegroundDimBrush"), HeaderInk(first));
            Assert.Equal(HeaderInk(second), CloseMarkInk(second));
            Assert.Equal(HeaderInk(first), CloseMarkInk(first));
            StaTestThread.UnloadTree(host);
        });
    }

    [Theory]
    [InlineData("Dark")]
    [InlineData("CoolBreeze")]
    public void AddTabHeader_TextBlockAsHeader_FollowsTheTabInk_DimWhenUnselected(string theme)
    {
        StaTestThread.Run(() =>
        {
            var dict = Theme(theme);
            var tabs = new TabControl();
            var host = new Border { Child = tabs };
            host.Resources.MergedDictionaries.Add(dict);
            var controller = new StandalonePlanViewerController(tabs);
            controller.EnsureInitialized();
            var sub = controller.AddNewEmptyPlanSubTab();
            tabs.SelectedItem = sub;
            Layout(host);

            var plus = tabs.Items.OfType<TabItem>().Single(t => t.Header is TextBlock);
            Assert.False(plus.IsSelected, "premise: the '+' tab is not the selected one.");
            Assert.Equal(Ink(dict, "ForegroundDimBrush"), ((SolidColorBrush)((TextBlock)plus.Header).Foreground).Color);
            StaTestThread.UnloadTree(host);
        });
    }

    /// <summary>Premise: without the shadow style the same header keeps the app style's ForegroundBrush, so the
    /// tests above are not vacuous.</summary>
    [Theory]
    [InlineData("Dark")]
    [InlineData("CoolBreeze")]
    public void Premise_BarePanelHeader_KeepsTheAppForegroundInkWhenUnselected(string theme)
    {
        StaTestThread.Run(() =>
        {
            var dict = Theme(theme);
            var header = new StackPanel();
            header.Children.Add(new TextBlock { Text = "Server" });
            var tab = new TabItem { Header = header, Content = new Grid() };
            var tabs = new TabControl();
            tabs.Items.Add(new TabItem { Header = "Selected", Content = new Grid() });
            tabs.Items.Add(tab);
            tabs.SelectedIndex = 0;
            var host = new Border { Child = tabs };
            host.Resources.MergedDictionaries.Add(dict);
            Layout(host);

            Assert.False(tab.IsSelected);
            Assert.Equal(Ink(dict, "ForegroundBrush"), HeaderInk(tab));
            StaTestThread.UnloadTree(host);
        });
    }

    private static CollectorHealthSummary Health(string kind) => kind switch
    {
        "ok" => new CollectorHealthSummary { TotalCollectors = 4 },
        "erroring" => new CollectorHealthSummary { TotalCollectors = 4, ErroringCollectors = 1, Errors = { new CollectorHealthEntry { CollectorName = "wait_stats" } } },
        "capture" => new CollectorHealthSummary { TotalCollectors = 4, XeSessionFailures = { new CollectorHealthEntry { CollectorName = "blocked_process" } } },
        _ => new CollectorHealthSummary { TotalCollectors = 4, LoggingFailures = 3 },
    };

    [Theory]
    [InlineData("ok", "ForegroundBrush")]
    [InlineData("erroring", "CriticalTextBrush")]
    [InlineData("capture", "CriticalTextBrush")]
    [InlineData("broken", "CriticalTextBrush")]
    public void CollectorHealthInk_FollowsALiveThemeSwitch_WithoutAnotherPaint(string kind, string key)
    {
        StaTestThread.Run(() =>
        {
            var text = new TextBlock();
            var host = new Border { Child = text };
            var dark = Theme("Dark");
            host.Resources.MergedDictionaries.Add(dark);
            MainWindow.PaintCollectorHealth(text, Health(kind));
            Assert.Equal(Ink(dark, key), ((SolidColorBrush)text.Foreground).Color);

            var light = Theme("Light");
            host.Resources.MergedDictionaries.Clear();
            host.Resources.MergedDictionaries.Add(light);
            Assert.Equal(Ink(light, key), ((SolidColorBrush)text.Foreground).Color);
        });
    }
}
