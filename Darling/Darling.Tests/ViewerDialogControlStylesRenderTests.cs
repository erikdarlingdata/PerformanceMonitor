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
using System.Windows.Media;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14585: a dialog that merges the Viewer's dialog dictionary draws its controls with the app-wide styles: text boxes and combo
/// boxes have the theme's input border, Save has the accent fill, and Cancel stands out from the window behind it.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerDialogControlStylesRenderTests
{
    [Theory]
    [InlineData("Dark")]
    [InlineData("Light")]
    [InlineData("CoolBreeze")]
    public void MuteRuleDialog_DrawsTheAppsOwnControlStyles(string themeName) =>
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var theme = new ResourceDictionary { Source = new Uri($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{themeName}Theme.xaml") };
            app.Resources.MergedDictionaries.Add(theme);
            var dialog = new MuteRuleEditDialog { Left = 0, Top = 0 };
            try
            {
                StaTestThread.ShowOffScreen(dialog);
                dialog.UpdateLayout();

                var textBox = Descendants<TextBox>(dialog).First(b => b.TemplatedParent is null && b.IsVisible && !b.IsFocused);
                var comboBox = Descendants<ComboBox>(dialog).First(b => b.IsVisible);
                var inputBorder = ColorOf(theme["InputBorderBrush"]);
                Assert.Equal(inputBorder, ColorOf(Outline(textBox).BorderBrush));
                Assert.Equal(inputBorder, ColorOf(Outline(comboBox).BorderBrush));

                var buttons = Descendants<Button>(dialog).Where(b => b.IsVisible).ToList();
                var accent = ColorOf(theme["AccentBrush"]);
                var accented = Assert.Single(buttons, b => ColorOf(Descendants<Border>(b).First().Background) == accent);
                Assert.Equal("SaveButton", accented.Name);

                var cancel = Descendants<Border>(buttons.Single(b => b.IsCancel)).First();
                var surface = ColorOf(dialog.Background);
                Assert.True(
                    ColorOf(cancel.Background) != surface || (cancel.BorderThickness.Left > 0 && ColorOf(cancel.BorderBrush) != surface),
                    $"Cancel has the window's own color {surface} and no outline");
            }
            finally
            {
                dialog.Close();
                app.Resources.MergedDictionaries.Remove(theme);
            }
        });

    /// <summary>The first border a control draws with an outline.</summary>
    private static Border Outline(DependencyObject control) => Descendants<Border>(control).First(b => b.BorderThickness.Left > 0);

    private static Color ColorOf(object brush) => Assert.IsType<SolidColorBrush>(brush).Color;

    private static IEnumerable<T> Descendants<T>(DependencyObject root) where T : DependencyObject
    {
        for (var i = 0; i < VisualTreeHelper.GetChildrenCount(root); i++)
        {
            var child = VisualTreeHelper.GetChild(root, i);
            if (child is T match)
                yield return match;

            foreach (var nested in Descendants<T>(child))
                yield return nested;
        }
    }
}
