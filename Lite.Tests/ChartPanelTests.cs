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
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8144: the card every chart sits in. The control is built on the shared STA thread, themed as Lite themes it, shown in a window,
/// and read back from what it drew: the title is on screen, the plot gets the card's remaining room, an empty card keeps its title
/// and shows one sentence in place of the plot and its axes, and an empty subtitle takes no room.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class ChartPanelTests
{
    private static readonly Uri LiteTheme = new("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml");
    private static readonly Uri Shared = new("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml");

    private static T Shown<T>(Func<ChartPanel> make, Func<ChartPanel, T> body) =>
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var added = new List<ResourceDictionary>
            {
                new() { Source = LiteTheme },
                new() { Source = Shared },
            };
            foreach (var dictionary in added)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }

            try
            {
                var panel = make();
                var window = new Window { Content = panel, Width = 600, Height = 340, Left = 0, Top = 0 };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    ClippedTextProbe.Settle(window);
                    return body(panel);
                }
                finally
                {
                    window.Close();
                }
            }
            finally
            {
                foreach (var dictionary in added)
                {
                    app.Resources.MergedDictionaries.Remove(dictionary);
                }
            }
        });

    private static TextBlock Part(ChartPanel panel, string name) => (TextBlock)panel.Template.FindName(name, panel);

    [Fact]
    public void ATitledPanel_ShowsItsTitle_AndGivesThePlotTheRestOfTheCard()
    {
        var (titleShown, titleSize, plotHeight, plotWidth, panelHeight, panelWidth) = Shown(
            () => new ChartPanel { Title = "tempdb", Content = new WpfPlot() },
            panel =>
            {
                var title = Part(panel, "PART_Title");
                var plot = (WpfPlot)panel.Content;
                return (title.IsVisible && title.Text == "tempdb" && title.ActualWidth > 0, title.FontSize, plot.ActualHeight, plot.ActualWidth, panel.ActualHeight, panel.ActualWidth);
            });

        Assert.True(titleShown, "the title is not on screen");
        Assert.Equal(14, titleSize);
        /* 12 px padding and a 1 px border on each side. */
        Assert.Equal(panelWidth - 26, plotWidth, 1);
        /* The same on top and bottom, and one title line above the plot: the plot keeps the rest. */
        Assert.True(plotHeight >= panelHeight * 0.75, $"the plot is {plotHeight:0.#} px tall in a {panelHeight:0.#} px card");
    }

    [Fact]
    public void AnEmptyPanel_KeepsItsTitle_AndShowsOneSentenceInPlaceOfThePlot()
    {
        var (titleShown, sentence, sentenceShown, plotShown, sentenceCentered) = Shown(
            () => new ChartPanel { Title = "tempdb", Content = new WpfPlot(), IsEmpty = true, EmptyText = "Nothing collected in this window." },
            panel =>
            {
                var title = Part(panel, "PART_Title");
                var empty = Part(panel, "PART_Empty");
                var plot = (WpfPlot)panel.Content;
                var at = empty.TransformToAncestor(panel).TransformBounds(new Rect(empty.RenderSize));
                return (title.IsVisible, empty.Text, empty.IsVisible, plot.IsVisible, Math.Abs(at.Left + at.Width / 2 - panel.ActualWidth / 2) < 2);
            });

        Assert.True(titleShown, "an empty card lost its title");
        Assert.Equal("Nothing collected in this window.", sentence);
        Assert.True(sentenceShown, "the sentence is not shown");
        Assert.False(plotShown, "the plot, and with it the axes, is still drawn on an empty card");
        Assert.True(sentenceCentered, "the sentence is not centered");
    }

    [Fact]
    public void ACardThatIsNotEmpty_HidesTheSentence()
    {
        var (sentenceShown, plotShown) = Shown(
            () => new ChartPanel { Title = "tempdb", Content = new WpfPlot(), EmptyText = "Nothing collected in this window." },
            panel => (Part(panel, "PART_Empty").IsVisible, ((WpfPlot)panel.Content).IsVisible));

        Assert.False(sentenceShown);
        Assert.True(plotShown);
    }

    /// <summary>#12948: an empty chart in a card shows its all-clear text over the plot, and a range nothing watched replaces both.</summary>
    [Fact]
    public void AnEmptyChartInACard_ShowsItsText_UntilTheRangeProvesUnwatched()
    {
        var (allClear, unwatched, back) = Shown(
            () => new ChartPanel { Title = "Deadlocks", Content = new WpfPlot() },
            panel =>
            {
                var plot = (WpfPlot)panel.Content;
                var banner = new TextBlock { Visibility = Visibility.Visible };
                (string Text, bool TextShown, bool PlotShown, bool Banner) Look()
                {
                    panel.UpdateLayout();
                    var texts = Descendants(panel).OfType<TextBlock>().Where(t => t.IsVisible && t.Name != "PART_Title" && t.Text.Length > 0).ToArray();
                    return (string.Join("|", texts.Select(t => t.Text)), texts.All(t => t.ActualHeight > 0), plot.IsVisible, banner.Visibility == Visibility.Visible);
                }

                EmptyState.Show(plot, true, "No deadlocks in the selected time window.", clearOfBaseline: true);
                PerformanceMonitorLite.Controls.ServerTab.ShowEmptyChartWatched(plot, banner, empty: true, watched: null);
                var first = Look();
                PerformanceMonitorLite.Controls.ServerTab.ShowEmptyChartWatched(plot, banner, empty: true, PerformanceMonitor.Common.WatchVerdict.Unknown);
                var second = Look();
                EmptyState.Show(plot, false);
                PerformanceMonitorLite.Controls.ServerTab.ShowEmptyChartWatched(plot, banner, empty: false, PerformanceMonitor.Common.WatchVerdict.Unknown);
                return (first, second, Look());
            });

        Assert.Equal(("No deadlocks in the selected time window.", true, true, true), allClear);
        Assert.Equal((PerformanceMonitor.Common.WatchVerdict.Unknown.Sentence!, true, false, false), unwatched);
        Assert.Equal(("", true, true, false), back);
    }

    private static IEnumerable<DependencyObject> Descendants(DependencyObject root)
    {
        for (var i = 0; i < VisualTreeHelper.GetChildrenCount(root); i++)
        {
            var child = VisualTreeHelper.GetChild(root, i);
            yield return child;
            foreach (var below in Descendants(child))
            {
                yield return below;
            }
        }
    }

    /// <summary>#12805: an unwatched card shows one sentence with the collector's name in words. The whole text is its tooltip.</summary>
    [Fact]
    public void AnUnwatchedCard_ShowsOneSentenceInWords_AndKeepsTheRestInTheTooltip()
    {
        const string full = "The wait_stats collector did not run in this range. Check its schedule in Collection Health, then look at the collection log for the reason.";
        Shown(() => new ChartPanel { Title = "Waits", Content = new WpfPlot() }, panel =>
        {
            var chart = (WpfPlot)panel.Content;
            var text = (TextBlock)panel.Template.FindName("PART_Empty", panel);

            ChartPanel.ShowUnwatched(chart, full);
            Assert.Equal("The Wait Stats collector did not run in this range.", text.Text);
            Assert.Equal(full, ((TextBlock)text.ToolTip).Text);
            Assert.Equal(full, System.Windows.Automation.AutomationProperties.GetHelpText(text));

            ChartPanel.ShowUnwatched(chart, null);
            Assert.Null(text.ToolTip);
            Assert.Equal("", System.Windows.Automation.AutomationProperties.GetHelpText(text));
            return true;
        });
    }

    [Fact]
    public void ALongSubtitle_WrapsInsteadOfEndingInAnEllipsis()
    {
        /* #8645: the 7-Day Provisioning Trend description ended "...the six whole days before t..." at 900 px. */
        var longText = string.Join(" ", Enumerable.Repeat("each row is one calendar day judged on its CPU, memory grants and stolen memory", 4));
        var (lines, fits) = Shown(
            () => new ChartPanel { Title = "7-Day Provisioning Trend", Subtitle = longText, Content = new Border { MinHeight = 40 } },
            panel =>
            {
                var subtitle = Part(panel, "PART_Subtitle");
                var oneLine = Math.Ceiling(subtitle.FontSize * subtitle.FontFamily.LineSpacing);
                return (Math.Round(subtitle.ActualHeight / oneLine), subtitle.ActualWidth <= panel.ActualWidth);
            });

        Assert.True(lines > 1, $"the subtitle is one line tall ({lines}), so it is trimmed rather than wrapped");
        Assert.True(fits);
    }

    [Theory]
    [InlineData("Dark")]
    [InlineData("Light")]
    [InlineData("CoolBreeze")]
    public void EveryTextStyle_ResolvesAfterThemeManagerAppliesTheTheme_AndKeepsItsBrushInTheTheme(string theme)
    {
        var failures = StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var before = app.Resources.MergedDictionaries.ToList();
            var previous = ThemeManager.CurrentTheme;
            ThemeManager.ThemeUriProvider = name => new Uri($"pack://application:,,,/PerformanceMonitorLite;component/Themes/{name}Theme.xaml");
            try
            {
                /* A switch from another theme first: the shared styles must survive it, not just the first apply. */
                ThemeManager.Apply(theme == "Dark" ? "Light" : "Dark");
                ThemeManager.Apply(theme);
                return Unresolved(app);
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

        Assert.True(failures.Count == 0, $"{theme}:{Environment.NewLine}" + string.Join(Environment.NewLine, failures));
    }

    private static List<string> Unresolved(Application app)
    {
        var failures = new List<string>();
        foreach (var (key, size, brush) in new[]
        {
            ("PageTitleText", 18.0, "ForegroundBrush"),
            ("PanelTitleText", 14.0, "ForegroundBrush"),
            ("PanelSubtitleText", 11.0, "ForegroundMutedBrush"),
            ("KpiValueText", 22.0, "ForegroundBrush"),
            ("EmptyHint", 0.0, "ForegroundMutedBrush"),
        })
        {
            if (app.TryFindResource(key) is not Style style)
            {
                failures.Add($"{key} does not resolve");
                continue;
            }

            var text = new TextBlock { Style = style };
            if (size > 0 && text.FontSize != size)
            {
                failures.Add($"{key} is {text.FontSize} px, expected {size}");
            }

            if (text.Foreground is not SolidColorBrush actual || app.TryFindResource(brush) is not SolidColorBrush expected || actual.Color != expected.Color)
            {
                failures.Add($"{key} does not carry {brush} from the theme");
            }
        }

        return failures;
    }
}
