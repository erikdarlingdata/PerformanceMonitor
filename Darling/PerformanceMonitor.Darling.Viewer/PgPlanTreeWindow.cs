/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One line of the plan tree grid: <see cref="PgPlanTreeRow"/> with every figure already worded for a cell.</summary>
internal sealed class PgPlanTreeCell
{
    public string Node { get; init; } = "";
    public string EstimatedRows { get; init; } = "";
    public string ActualRows { get; init; } = "";
    public string Loops { get; init; } = "";
    public string Misestimate { get; init; } = "";
    public string Cost { get; init; } = "";
    public string TotalMs { get; init; } = "";
    public string SelfMs { get; init; } = "";
    public string SelfPercent { get; init; } = "";
    public string SharedHit { get; init; } = "";
    public string SharedRead { get; init; } = "";
    public string Temp { get; init; } = "";
    public bool IsHottest { get; init; }

    /// <summary>A figure the plan did not carry is an empty cell, never a 0 that reads as a measurement.</summary>
    internal static PgPlanTreeCell From(PgPlanTreeRow row) => new()
    {
        /* Non-breaking spaces: a plain leading space is trimmed from a cell. */
        Node = new string('\u00A0', row.Depth * 3) + row.Label,
        EstimatedRows = Number(row.PlanRows),
        ActualRows = Number(row.ActualRows),
        Loops = Number(row.Loops),
        Misestimate = row.Misestimate is { } factor ? $"{factor.ToString("#,##0.#", CultureInfo.InvariantCulture)}x" : "",
        Cost = Number(row.TotalCost),
        TotalMs = Number(row.InclusiveMs),
        SelfMs = Number(row.ExclusiveMs),
        SelfPercent = row.SharePercent is { } share ? $"{share.ToString("0.#", CultureInfo.InvariantCulture)}%" : "",
        SharedHit = Number(row.SharedHitBlocks),
        SharedRead = Number(row.SharedReadBlocks),
        Temp = Number(row.TempBlocks),
        IsHottest = row.IsHottest,
    };

    private static string Number(double? value) => value is { } v ? v.ToString("#,##0.###", CultureInfo.InvariantCulture) : "";
}

/// <summary>
/// #12275 part 2: one captured PostgreSQL plan as a tree, opened from a row of the Captured Plans grid. The Plan tree tab is an indented grid of
/// <see cref="PgPlanTree"/> rows with the most expensive node marked, and the Plan JSON tab is the stored plan as it was captured. A plan that is
/// not valid JSON has no tree, so the window opens on the text with a note saying so.
/// </summary>
internal sealed class PgPlanTreeWindow : Window
{
    internal PgPlanTreeWindow(string planJson, bool estimated = false)
    {
        /* DarkGrid and DarkGridRow live in ViewerDarkTheme.xaml, which a code-built window never merges on its own: without this, FindResource
           throws when the window builds its grid, and the Viewer goes down with it (#12326). PgQueryDetailWindow does the same in XAML. */
        Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/ViewerDarkTheme.xaml") });
        Resources.Add("NumericCell", new Style(typeof(TextBlock)) { Setters = { new Setter(TextBlock.TextAlignmentProperty, TextAlignment.Right) } });

        /* #12361: an estimated plan says so in the title, where the tree's missing actual figures would otherwise read as a plan that never ran. */
        Title = PlanTitle(estimated);
        Width = 1250;
        Height = 650;
        WindowStartupLocation = WindowStartupLocation.CenterOwner;
        SetResourceReference(BackgroundProperty, "BackgroundBrush");

        var tabs = new TabControl { Margin = new Thickness(8) };
        var plan = PgPlanParser.Parse(planJson);
        if (plan != null)
            tabs.Items.Add(new TabItem { Header = "Plan tree", Content = TreeTab(plan) });
        tabs.Items.Add(new TabItem { Header = "Plan JSON", Content = JsonTab(planJson, plan == null) });
        Content = tabs;
    }

    private DockPanel TreeTab(PgPlan plan)
    {
        var rows = PgPlanTree.Build(plan);

        var summary = new TextBlock { Text = PgPlanTree.Summary(rows), TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 6, 0, 6) };
        summary.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");

        var rowStyle = new Style(typeof(DataGridRow), (Style)FindResource("DarkGridRow"));
        var hottest = new DataTrigger { Binding = new Binding(nameof(PgPlanTreeCell.IsHottest)), Value = true };
        hottest.Setters.Add(new Setter(BackgroundProperty, new SolidColorBrush(Color.FromArgb(0x44, 0xFF, 0xAA, 0x00))));
        rowStyle.Triggers.Add(hottest);

        var grid = new DataGrid
        {
            Style = (Style)FindResource("DarkGrid"),
            RowStyle = rowStyle,
            AutoGenerateColumns = false,
            IsReadOnly = true,
            CanUserSortColumns = false,
            HeadersVisibility = DataGridHeadersVisibility.Column,
            ItemsSource = rows.Select(PgPlanTreeCell.From).ToList(),
        };
        var numeric = (Style)FindResource("NumericCell");
        /* As wide as the longest name: the grid scrolls sideways when the other columns no longer fit. */
        grid.Columns.Add(Column("Node", nameof(PgPlanTreeCell.Node), DataGridLength.Auto, null));
        grid.Columns[0].MinWidth = 225;
        grid.Columns.Add(Column("Est. rows", nameof(PgPlanTreeCell.EstimatedRows), new DataGridLength(90), numeric));
        grid.Columns.Add(Column("Actual rows", nameof(PgPlanTreeCell.ActualRows), new DataGridLength(100), numeric));
        grid.Columns.Add(Column("Loops", nameof(PgPlanTreeCell.Loops), new DataGridLength(80), numeric));
        grid.Columns.Add(Column("Off by", nameof(PgPlanTreeCell.Misestimate), new DataGridLength(80), numeric));
        grid.Columns.Add(Column("Cost", nameof(PgPlanTreeCell.Cost), new DataGridLength(90), numeric));
        grid.Columns.Add(Column("Total (ms)", nameof(PgPlanTreeCell.TotalMs), new DataGridLength(95), numeric));
        grid.Columns.Add(Column("Self (ms)", nameof(PgPlanTreeCell.SelfMs), new DataGridLength(90), numeric));
        grid.Columns.Add(Column("Self %", nameof(PgPlanTreeCell.SelfPercent), new DataGridLength(70), numeric));
        grid.Columns.Add(Column("Shared hit", nameof(PgPlanTreeCell.SharedHit), new DataGridLength(95), numeric));
        grid.Columns.Add(Column("Shared read", nameof(PgPlanTreeCell.SharedRead), new DataGridLength(100), numeric));
        grid.Columns.Add(Column("Temp blocks", nameof(PgPlanTreeCell.Temp), new DataGridLength(100), numeric));

        var root = new DockPanel();
        DockPanel.SetDock(summary, Dock.Top);
        root.Children.Add(summary);
        root.Children.Add(grid);
        return root;
    }

    private UIElement JsonTab(string planJson, bool notJson)
    {
        var text = new TextBox
        {
            Text = Pretty(planJson),
            IsReadOnly = true,
            TextWrapping = TextWrapping.NoWrap,
            FontFamily = new FontFamily("Consolas"),
            VerticalScrollBarVisibility = ScrollBarVisibility.Auto,
            HorizontalScrollBarVisibility = ScrollBarVisibility.Auto,
            Margin = new Thickness(0, 4, 0, 0),
        };
        if (!notJson)
            return text;

        var note = new TextBlock
        {
            Text = "This plan is not valid JSON (a truncated log line, for example), so there is no tree. The stored text is shown as it was captured.",
            TextWrapping = TextWrapping.Wrap,
            Margin = new Thickness(0, 6, 0, 2),
        };
        note.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");
        var root = new DockPanel();
        DockPanel.SetDock(note, Dock.Top);
        root.Children.Add(note);
        root.Children.Add(text);
        return root;
    }

    private static readonly JsonSerializerOptions Indented = new() { WriteIndented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>The stored JSON indented for reading, or the text as stored when it is not JSON.</summary>
    internal static string Pretty(string planJson)
    {
        try
        {
            using var document = JsonDocument.Parse(planJson, new JsonDocumentOptions { MaxDepth = PgPlanParser.MaxJsonDepth });
            return JsonSerializer.Serialize(document.RootElement, Indented);
        }
        catch (JsonException)
        {
            return planJson;
        }
    }

    private static DataGridTextColumn Column(string header, string path, DataGridLength width, Style? style) =>
        new() { Header = header, Binding = new Binding(path), Width = width, MinWidth = 60, ElementStyle = style };

    /// <summary>#12361: the window title, with "Estimated" beside a plan from EXPLAIN (GENERIC_PLAN).</summary>
    internal static string PlanTitle(bool estimated) =>
        estimated ? "PostgreSQL plan - Estimated (EXPLAIN GENERIC_PLAN: no actual rows, timings or buffers)" : "PostgreSQL plan";

    /// <summary>The window for a captured plan row, owned by the window that holds the grid.</summary>
    internal static void Open(Window? owner, string planJson, bool estimated = false)
    {
        var window = new PgPlanTreeWindow(planJson, estimated);
        if (owner != null)
            window.Owner = owner;
        window.Show();
    }
}
