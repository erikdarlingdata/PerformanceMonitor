/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12275 part 3: two captured PostgreSQL plans of one statement side by side, opened from the Captured Plans grid. Each side is the plan's nodes
/// in an indented grid with a mark (same, changed, added or removed), the figures that side carries and, for a changed node, what moved. Under
/// each grid sit that plan's findings. The compare is <see cref="PgPlanCompare"/> run on the two plan texts the grid already holds from the store,
/// the same node alignment the <c>compare_pg_plans</c> tool uses. A pair that cannot be compared opens on the sentence that says why.
/// </summary>
internal sealed class PgPlanCompareWindow : Window
{
    internal PgPlanCompareWindow(
        string title, string planJsonA, string planJsonB, string labelA, string labelB, double? durationMsA = null, double? durationMsB = null,
        bool estimatedA = false, bool estimatedB = false)
    {
        /* Built in code, so the theme is merged here: DarkGrid and DarkGridRow live in ViewerDarkTheme.xaml (#12326). */
        Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/ViewerDarkTheme.xaml") });
        Resources.Add("NumericCell", new Style(typeof(TextBlock)) { Setters = { new Setter(TextBlock.TextAlignmentProperty, TextAlignment.Right) } });

        Title = title;
        Width = 1500;
        Height = 700;
        WindowStartupLocation = WindowStartupLocation.CenterOwner;
        SetResourceReference(BackgroundProperty, "BackgroundBrush");

        var unavailable = PgPlanCompareText.Unavailable(planJsonA, planJsonB);
        var comparison = unavailable is null ? BuildComparison(planJsonA, planJsonB, durationMsA, durationMsB, estimatedA, estimatedB) : null;
        var sentence = unavailable ?? (comparison is null ? PgPlanCompareText.NotJsonSentence : PgPlanCompareText.Sentence(comparison));

        var status = new TextBlock { Text = sentence, TextWrapping = TextWrapping.Wrap, Margin = new Thickness(8, 8, 8, 4), FontWeight = FontWeights.SemiBold };
        status.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");

        var root = new DockPanel();
        DockPanel.SetDock(status, Dock.Top);
        root.Children.Add(status);

        if (comparison != null)
        {
            var sides = new Grid { Margin = new Thickness(8) };
            sides.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(1, GridUnitType.Star) });
            sides.ColumnDefinitions.Add(new ColumnDefinition { Width = GridLength.Auto });
            sides.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(1, GridUnitType.Star) });

            var left = Side("Plan A (before): " + labelA, comparison, true);
            var right = Side("Plan B (after): " + labelB, comparison, false);
            Grid.SetColumn(left, 0);
            Grid.SetColumn(right, 2);
            var splitter = new GridSplitter { Width = 6, HorizontalAlignment = HorizontalAlignment.Center, VerticalAlignment = VerticalAlignment.Stretch };
            Grid.SetColumn(splitter, 1);
            sides.Children.Add(left);
            sides.Children.Add(splitter);
            sides.Children.Add(right);
            root.Children.Add(sides);
        }

        Content = root;
    }

    /// <summary>
    /// #12352: the compare with each capture's duration, as the <c>compare_pg_plans</c> tool passes it. auto_explain JSON has no Execution Time,
    /// so without the durations the JIT share rule (PGP06) is skipped for a pair the tool and the web page run it on. A null duration stays
    /// null and the rule skips, as before.
    /// </summary>
    internal static PgPlanComparison? BuildComparison(
        string planJsonA, string planJsonB, double? durationMsA, double? durationMsB, bool estimatedA = false, bool estimatedB = false) =>
        PgPlanCompare.Compare(planJsonA, planJsonB, durationMsA, durationMsB, estimatedA, estimatedB);

    /// <summary>One plan: its caption, its node grid and its findings.</summary>
    private DockPanel Side(string caption, PgPlanComparison comparison, bool sideA)
    {
        var captionBlock = new TextBlock { Text = caption, TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 0, 0, 4) };
        captionBlock.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");

        var findings = new TextBox
        {
            Text = string.Join(Environment.NewLine, PgPlanCompareText.FindingLines(sideA ? comparison.FindingsA : comparison.FindingsB)),
            IsReadOnly = true,
            TextWrapping = TextWrapping.Wrap,
            VerticalScrollBarVisibility = ScrollBarVisibility.Auto,
            Height = 130,
            Margin = new Thickness(0, 6, 0, 0),
        };

        var rowStyle = new Style(typeof(DataGridRow), (Style)FindResource("DarkGridRow"));
        foreach (var (mark, color) in new[]
        {
            ("changed", Color.FromArgb(0x44, 0xFF, 0xAA, 0x00)),
            ("added", Color.FromArgb(0x44, 0x2E, 0xA0, 0x43)),
            ("removed", Color.FromArgb(0x44, 0xE0, 0x40, 0x40)),
        })
        {
            var trigger = new DataTrigger { Binding = new Binding(nameof(PgPlanCompareCell.Mark)), Value = mark };
            trigger.Setters.Add(new Setter(BackgroundProperty, new SolidColorBrush(color)));
            rowStyle.Triggers.Add(trigger);
        }

        var grid = new DataGrid
        {
            Style = (Style)FindResource("DarkGrid"),
            RowStyle = rowStyle,
            AutoGenerateColumns = false,
            IsReadOnly = true,
            CanUserSortColumns = false,
            HeadersVisibility = DataGridHeadersVisibility.Column,
            ItemsSource = PgPlanCompareText.Side(comparison, sideA).ToList(),
        };
        var numeric = (Style)FindResource("NumericCell");
        grid.Columns.Add(Column("Mark", nameof(PgPlanCompareCell.Mark), new DataGridLength(70), null));
        /* The text columns are as wide as their longest text: the grid scrolls sideways when the other columns no longer fit. */
        grid.Columns.Add(Column("Node", nameof(PgPlanCompareCell.Node), DataGridLength.Auto, null));
        grid.Columns.Add(Column("Est. rows", nameof(PgPlanCompareCell.EstimatedRows), new DataGridLength(80), numeric));
        grid.Columns.Add(Column("Actual rows", nameof(PgPlanCompareCell.ActualRows), new DataGridLength(90), numeric));
        grid.Columns.Add(Column("Self (ms)", nameof(PgPlanCompareCell.SelfMs), new DataGridLength(80), numeric));
        grid.Columns.Add(Column("Shared hit", nameof(PgPlanCompareCell.SharedHit), new DataGridLength(85), numeric));
        grid.Columns.Add(Column("Shared read", nameof(PgPlanCompareCell.SharedRead), new DataGridLength(90), numeric));
        grid.Columns.Add(Column("Temp blocks", nameof(PgPlanCompareCell.Temp), new DataGridLength(90), numeric));
        grid.Columns.Add(Column("What moved", nameof(PgPlanCompareCell.Change), DataGridLength.Auto, null));

        var side = new DockPanel();
        DockPanel.SetDock(captionBlock, Dock.Top);
        DockPanel.SetDock(findings, Dock.Bottom);
        side.Children.Add(captionBlock);
        side.Children.Add(findings);
        side.Children.Add(grid);
        return side;
    }

    private static DataGridTextColumn Column(string header, string path, DataGridLength width, Style? style) =>
        new() { Header = header, Binding = new Binding(path), Width = width, MinWidth = 60, ElementStyle = style };

    /// <summary>The window for two captured plan rows, plan A the one first seen earlier, owned by the window that holds the grid.</summary>
    internal static void Open(Window? owner, PgDisplay.CapturedPlanRow first, PgDisplay.CapturedPlanRow second)
    {
        var (a, b) = PgPlanCompareChoices.Order(first, second);
        var window = new PgPlanCompareWindow(
            "PostgreSQL plan compare, query " + a.QueryIdText, a.PlanJson, b.PlanJson, PgPlanCompareChoices.Label(a), PgPlanCompareChoices.Label(b),
            a.LatestDurationMs, b.LatestDurationMs, a.IsEstimated, b.IsEstimated);
        if (owner != null)
            window.Owner = owner;
        window.Show();
    }
}
