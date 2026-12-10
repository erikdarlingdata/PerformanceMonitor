/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10487: Lite's three themes define the same keys, and each defines the keys Lite and the shared library look up, the keyboard focus
/// cue (#8222) and the #8169 / #8221 tab and picker styles among them. A key only some themes define is a lookup that fails, or falls back
/// to the stock look, once the operator switches to a theme without it. Each theme is loaded the way ThemeManager loads it, as the
/// compiled dictionary from the Lite assembly, and its keys are read from the loaded dictionary.
/// </summary>
public sealed class LiteThemeKeySetTests
{
    private static readonly string[] Themes = { "Dark", "Light", "CoolBreeze" };

    /// <summary>The keys every theme defines: the focus cue, the tab and picker styles Lite's controls name, and the base brushes.</summary>
    private static readonly string[] RequiredKeys =
    {
        KeyboardFocusCue.ResourceKey,
        "SubTabItemStyle",
        "SubSubTabItemStyle",
        "ServerTabStripStyle",
        "ServerSelectorItemStyle",
        "AccentBrush",
        "ForegroundBrush",
        "BackgroundBrush",
        "BorderBrush",
        KeyName(typeof(TabItem)),
        KeyName(typeof(TabControl)),
    };

    private static ResourceDictionary Load(string theme) =>
        new() { Source = new Uri($"pack://application:,,,/PerformanceMonitorLite;component/Themes/{theme}Theme.xaml") };

    private static Dictionary<string, SortedSet<string>> LoadKeySets() => StaTestThread.Run(() =>
    {
        _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        return Themes.ToDictionary(t => t, t => KeysOf(Load(t)), StringComparer.Ordinal);
    });

    /// <summary>A key reads as its string, an implicit style's key as <c>{x:Type Full.Name}</c>, and any other key object as its type
    /// name and text, so two themes compare key for key. The Viewer's twin is Darling.Tests' ThemeDictionaryKeys.</summary>
    private static string KeyName(object key) => key switch
    {
        string text => text,
        Type type => "{x:Type " + type.FullName + "}",
        _ => "{" + key.GetType().Name + " " + key + "}",
    };

    private static SortedSet<string> KeysOf(ResourceDictionary dictionary)
    {
        var keys = new SortedSet<string>(dictionary.Keys.Cast<object>().Select(KeyName), StringComparer.Ordinal);
        foreach (var merged in dictionary.MergedDictionaries)
        {
            keys.UnionWith(KeysOf(merged));
        }

        return keys;
    }

    private static string Difference(SortedSet<string> dark, string theme, SortedSet<string> other) => string.Join(
        Environment.NewLine,
        dark.Except(other, StringComparer.Ordinal).Select(k => $"  only in Dark: {k}")
            .Concat(other.Except(dark, StringComparer.Ordinal).Select(k => $"  only in {theme}: {k}")));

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
            var difference = Difference(keys["Dark"], theme, keys[theme]);
            Assert.True(difference.Length == 0, $"Lite's Dark and {theme} themes define different keys:{Environment.NewLine}{difference}");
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
        Assert.True(missing.Count == 0, $"[{theme}] the Lite theme does not define: {string.Join(", ", missing)}");
    }
}
