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
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14536: the control styles are one set for the three themes, so a control on screen takes a new theme's colors only through a
/// DynamicResource. A StaticResource in a shared style keeps the color of the theme that was active when the style loaded.
/// </summary>
[Collection("application-theme")]
public sealed class ViewerThemeSwitchControlColorsTests
{
    private static Uri ThemeUri(string name) => new($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{name}Theme.xaml");

    /// <summary>Every switch between two themes changes the controls on screen, and back again.</summary>
    [Theory]
    [InlineData("Dark")]
    [InlineData("Light")]
    [InlineData("CoolBreeze")]
    public void ControlsOnScreen_TakeTheNewThemesColors_AfterARunTimeSwitch(string start)
    {
        var wrong = Themed(start, () =>
        {
            var found = new List<string>();
            var window = Show(out var controls);
            try
            {
                foreach (var theme in new[] { "Dark", "Light", "CoolBreeze", start })
                {
                    ThemeManager.Apply(theme);
                    StaTestThread.Settle(window);
                    Compare($"{start} to {theme}", new ResourceDictionary { Source = ThemeUri(theme) }, controls, found);
                }
            }
            finally
            {
                window.Close();
            }

            return found;
        });

        Assert.True(wrong.Count == 0, string.Join(Environment.NewLine, wrong));
    }

    /// <summary>A color the user picked reaches the shared control styles, through the theme text the app embeds.</summary>
    [Fact]
    public void AColorOverride_ReachesTheControlStyles()
    {
        var picked = Color.FromRgb(0x12, 0x34, 0x56);
        var actual = Themed("Light", () =>
        {
            using var stream = typeof(PerformanceMonitor.Darling.Viewer.App).Assembly.GetManifestResourceStream(ThemeManager.ThemeTextResourceName("Dark"))!;
            using var reader = new StreamReader(stream);
            var dictionary = ThemeManager.TryParseRegenerated("Dark", reader.ReadToEnd(), new Dictionary<string, Color> { ["BackgroundLightColor"] = picked })!;
            var merged = Application.Current.Resources.MergedDictionaries;
            merged.Clear();
            merged.Add(dictionary);
            var window = Show(out var controls);
            try
            {
                return ColorOf(controls.Button.Background);
            }
            finally
            {
                window.Close();
            }
        });

        Assert.Equal(picked, actual);
    }

    private sealed record Controls(Button Button, TextBox Box, CheckBox Check, ToggleButton Toggle, TabItem Tab, TextBlock Text);

    private static Window Show(out Controls controls)
    {
        controls = new Controls(new Button { Content = "Save" }, new TextBox { Text = "text" }, new CheckBox { Content = "On", IsChecked = true },
            new ToggleButton { Content = "Toggle" }, new TabItem { Header = "First" }, new TextBlock { Text = "plain" });
        var tabs = new TabControl();
        tabs.Items.Add(new TabItem { Header = "Selected", IsSelected = true });
        tabs.Items.Add(controls.Tab);
        var panel = new StackPanel();
        foreach (var child in new UIElement[] { controls.Button, controls.Box, controls.Check, controls.Toggle, tabs, controls.Text })
        {
            panel.Children.Add(child);
        }

        var window = new Window { Content = panel, Width = 500, Height = 400 };
        StaTestThread.ShowOffScreen(window);
        StaTestThread.Settle(window);
        return window;
    }

    private static void Compare(string step, ResourceDictionary theme, Controls on, List<string> wrong)
    {
        void Same(string what, Brush? actual, string key)
        {
            var want = ((SolidColorBrush)theme[key]).Color;
            if (ColorOf(actual) != want)
            {
                wrong.Add($"{step}: {what} is {ColorOf(actual)}, and {key} is {want}");
            }
        }

        Same("button background", on.Button.Background, "BackgroundLightBrush");
        Same("button text", on.Button.Foreground, "ControlTextBrush");
        Same("button hover layer", ((Border)on.Button.Template.FindName("hover", on.Button)).Background, "BackgroundLighterBrush");
        Same("text box outline", on.Box.BorderBrush, "InputBorderBrush");
        Same("text box text", on.Box.Foreground, "ForegroundBrush");
        Same("check mark", ((System.Windows.Shapes.Path)on.Check.Template.FindName("CheckMark", on.Check)).Stroke, "CheckMarkBrush");
        Same("toggle background", on.Toggle.Background, "ToggleButtonBackgroundBrush");
        Same("unselected tab text", on.Tab.Foreground, "ForegroundDimBrush");
        Same("plain text", on.Text.Foreground, "ForegroundBrush");
        if (on.Button.BorderThickness != (Thickness)theme["ButtonBorderThickness"])
        {
            wrong.Add($"{step}: button border is {on.Button.BorderThickness} thick");
        }
    }

    private static Color ColorOf(Brush? brush) => brush is SolidColorBrush solid ? solid.Color : Colors.Magenta;

    private static T Themed<T>(string theme, Func<T> body) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var before = app.Resources.MergedDictionaries.ToList();
        var previous = ThemeManager.CurrentTheme;
        ThemeManager.ThemeUriProvider = ThemeUri;
        try
        {
            ThemeManager.Apply(theme);
            return body();
        }
        finally
        {
            ThemeManager.Apply(previous);
            app.Resources.MergedDictionaries.Clear();
            foreach (var dictionary in before)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }

            ThemeManager.ThemeUriProvider = ThemeManager.ThemeUri;
        }
    });
}
