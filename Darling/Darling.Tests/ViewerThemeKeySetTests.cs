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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Shapes;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10487: the Viewer's three themes define the same keys, and each defines the keys the Viewer and the shared library look up, the
/// keyboard focus cue (#8222) among them. A key only some themes define is a lookup that fails, or falls back to the stock look, once the
/// operator switches to a theme without it. Each theme is loaded the way ThemeManager loads it, as the compiled dictionary from the
/// Viewer assembly, and its keys are read from the loaded dictionary.
/// </summary>
public sealed class ViewerThemeKeySetTests
{
    private static readonly string[] Themes = { "Dark", "Light", "CoolBreeze" };

    /// <summary>The keys every theme defines: the focus cue, the tab styles that name it, and the base brushes every page reads.</summary>
    private static readonly string[] RequiredKeys =
    {
        KeyboardFocusCue.ResourceKey,
        "SubTabItemStyle",
        "AccentBrush",
        "ForegroundBrush",
        "BackgroundBrush",
        "BorderBrush",
        ThemeDictionaryKeys.Name(typeof(TabItem)),
        ThemeDictionaryKeys.Name(typeof(TabControl)),
    };

    private static ResourceDictionary Load(string theme) =>
        new() { Source = new Uri($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{theme}Theme.xaml") };

    private static Dictionary<string, SortedSet<string>> LoadKeySets() => StaTestThread.Run(() =>
    {
        _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        return Themes.ToDictionary(t => t, t => ThemeDictionaryKeys.Of(Load(t)), StringComparer.Ordinal);
    });

    [Fact]
    public void TheThreeThemes_DefineTheSameKeys()
    {
        var keys = LoadKeySets();

        /* A dictionary that loaded empty would compare equal to another empty one, so each theme holds the base brushes first. */
        foreach (var theme in Themes)
        {
            Assert.True(keys[theme].Contains("AccentBrush"), $"[{theme}] the loaded theme has no AccentBrush, so it did not load");
        }

        foreach (var theme in Themes.Skip(1))
        {
            var difference = ThemeDictionaryKeys.Difference("Dark", keys["Dark"], theme, keys[theme]);
            Assert.True(difference.Length == 0, $"The Viewer's Dark and {theme} themes define different keys:{Environment.NewLine}{difference}");
        }
    }

    [Theory]
    [InlineData("Dark")]
    [InlineData("Light")]
    [InlineData("CoolBreeze")]
    public void EachTheme_DefinesTheRequiredKeys(string theme)
    {
        var keys = LoadKeySets()[theme];
        var missing = RequiredKeys.Where(k => !keys.Contains(k)).ToList();
        Assert.True(missing.Count == 0, $"[{theme}] the Viewer theme does not define: {string.Join(", ", missing)}");
    }

    [Theory]
    [InlineData("Dark")]
    [InlineData("Light")]
    [InlineData("CoolBreeze")]
    public void TabItems_UseTheThemedKeyboardFocusCue_NotTheStockDottedBox(string theme)
    {
        StaTestThread.Run(() =>
        {
            _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var dict = Load(theme);
            Assert.True(dict.Contains(KeyboardFocusCue.ResourceKey), $"[{theme}] the theme defines no {KeyboardFocusCue.ResourceKey}");
            var cue = Assert.IsType<Style>(dict[KeyboardFocusCue.ResourceKey]);
            var stock = FrameworkElement.FocusVisualStyleProperty.DefaultMetadata.DefaultValue;

            /* The implicit TabItem style (the main and window tab strips) and SubTabItemStyle (every sub-tab strip the Viewer sets it on). */
            foreach (var styleKey in new string?[] { null, "SubTabItemStyle" })
            {
                var tab = new TabItem { Header = "Overview", Content = new Grid() };
                if (styleKey is not null)
                {
                    tab.Style = (Style)dict[styleKey];
                }

                var tabs = new TabControl();
                tabs.Items.Add(tab);
                var window = new Window { Content = tabs, Width = 300, Height = 120 };
                window.Resources.MergedDictionaries.Add(dict);
                StaTestThread.ShowOffScreen(window);
                try
                {
                    Assert.True(ReferenceEquals(tab.FocusVisualStyle, cue), $"[{theme} {styleKey ?? "TabItem"}] the tab's FocusVisualStyle is not the themed cue");
                    Assert.False(ReferenceEquals(tab.FocusVisualStyle, stock), $"[{theme} {styleKey ?? "TabItem"}] the tab draws the stock focus box");
                }
                finally
                {
                    window.Close();
                }
            }

            /* The cue is a thin solid outline, not a dashed one. */
            var template = (ControlTemplate)cue.Setters.OfType<Setter>().Single(s => s.Property == Control.TemplateProperty).Value;
            var rectangle = Assert.IsType<Rectangle>(template.LoadContent());
            Assert.Equal(1, rectangle.StrokeThickness);
            Assert.True(rectangle.StrokeDashArray is null || rectangle.StrokeDashArray.Count == 0, $"[{theme}] the cue is dashed");
        });
    }
}
