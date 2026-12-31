/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Dynamic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Ui;

/// <summary>
/// #13319: draws the columns of every grid of a page with one row and reads the color of each cell's text, before and after the row is
/// selected. Compiled into Lite.Tests by a link, so both apps are read the same way.
/// </summary>
internal static class SelectedRowProbe
{
    internal sealed record Text(string Where, string Column, Color? Color, bool HasHeat);

    internal sealed record Reading(List<Text> Unselected, List<string> UnreadableOnSelection);

    /// <summary>One row with a value for every member a grid takes a status color from. A member it lacks draws an empty cell.</summary>
    private static ExpandoObject StatusRow()
    {
        IDictionary<string, object?> row = new ExpandoObject();
        row["Status"] = "OVER_PROVISIONED";
        row["ProvisioningStatus"] = "UNDER_PROVISIONED";
        row["ImpactScoreColor"] = "#27AE60";
        row["HealthScoreColor"] = "#E74C3C";
        row["Severity"] = "Medium";
        row["IsNew"] = true;
        row["RowLockHeat"] = 1.0;
        row["PageLockHeat"] = 1.0;
        row["PageLatchHeat"] = 1.0;
        row["PageIoLatchHeat"] = 1.0;
        row["ExecutionDeltaState"] = ComparisonDeltaState.Within;
        row["DurationDeltaState"] = ComparisonDeltaState.Worse;
        row["CpuDeltaState"] = ComparisonDeltaState.Better;
        row["ReadsDeltaState"] = ComparisonDeltaState.None;
        return (ExpandoObject)row;
    }

    /// <summary>The pages are never shown: their columns move to a grid with the same styles.</summary>
    internal static Reading Read(params DependencyObject[] pages) => Read(StatusRow(), pages);

    /// <summary>The FinOps cells whose text takes its color from a verdict, a score or a severity.</summary>
    internal static readonly string[] FinOpsStatusColumns = ["StatusDisplay", "ProvisioningDisplay", "ImpactScore", "HealthDisplay", "Severity"];

    /// <summary>The texts of an unselected row in each state of those cells: good, warning, bad, and no score.</summary>
    internal static List<(string State, Text Text)> ReadFinOpsStates(Func<DependencyObject> page)
    {
        var texts = new List<(string, Text)>();
        foreach (var (state, verdict, score, severity) in new[]
                 {
                     ("good", "RIGHT_SIZED", "#27AE60", "Low"), ("warning", "OVER_PROVISIONED", "#F39C12", "Medium"),
                     ("bad", "UNDER_PROVISIONED", "#E74C3C", "High"), ("no score", "", "#7F8C8D", ""),
                 })
        {
            var row = StatusRow();
            IDictionary<string, object?> cells = row;
            cells["Status"] = cells["ProvisioningStatus"] = verdict;
            cells["ImpactScoreColor"] = cells["HealthScoreColor"] = score;
            cells["Severity"] = severity;
            texts.AddRange(Read(row, page()).Unselected.Select(t => (state, t)));
        }

        return texts;
    }

    private static Reading Read(ExpandoObject row, params DependencyObject[] pages)
    {
        var reading = new Reading([], []);
        var window = new Window { Width = 1600, Height = 200, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            foreach (var page in pages)
            {
                foreach (var source in Grids(page).ToList())
                {
                    Read(page.GetType().Name + "." + (source.Name.Length > 0 ? source.Name : "(no name)"), source, row, window, reading);
                }
            }
        }
        finally
        {
            window.Close();
        }

        return reading;
    }

    private static void Read(string where, DataGrid source, ExpandoObject row, Window window, Reading reading)
    {
        var columns = source.Columns.ToList();
        source.Columns.Clear();
        var grid = new DataGrid { AutoGenerateColumns = false, IsReadOnly = true, EnableColumnVirtualization = false, EnableRowVirtualization = false };
        /* A page can paint its rows and cells with styles of its own, and the selection with them. */
        if (source.Style is { } gridStyle)
        {
            grid.Style = gridStyle;
        }

        if (source.CellStyle is { } cellStyle)
        {
            grid.CellStyle = cellStyle;
        }

        if (source.RowStyle is { } rowStyle)
        {
            grid.RowStyle = rowStyle;
        }

        foreach (var column in columns)
        {
            column.Visibility = Visibility.Visible;
            grid.Columns.Add(column);
        }

        window.Content = grid;
        grid.ItemsSource = new[] { row };
        grid.UpdateLayout();
        reading.Unselected.AddRange(Texts(grid).Select(t => new Text(where, Label(t.Cell.Column), (t.Block.Foreground as SolidColorBrush)?.Color,
            (t.Block.Parent as Border)?.Background is SolidColorBrush { Color.A: > 0 })));

        grid.SelectedItem = row;
        grid.UpdateLayout();
        foreach (var (cell, block) in Texts(grid))
        {
            var color = (block.Foreground as SolidColorBrush)?.Color;
            var background = Over((block.Parent as Border)?.Background, ((SolidColorBrush)cell.Background).Color);
            if (color is null || WcagContrast.Ratio(color.Value, background) < WcagContrast.TextMinimum)
            {
                reading.UnreadableOnSelection.Add($"{where} '{Label(cell.Column)}': {color} on {background}, "
                    + (color is null ? "no color" : WcagContrast.Format(WcagContrast.Ratio(color.Value, background))));
            }
        }
    }

    /// <summary>The color a cell shows behind its text where the text sits in a border with a color of its own.</summary>
    private static Color Over(Brush? border, Color cell)
    {
        var top = (border as SolidColorBrush)?.Color ?? Colors.Transparent;
        byte Mix(byte over, byte under) => (byte)Math.Round((over * top.A + under * (255 - top.A)) / 255.0);
        return Color.FromRgb(Mix(top.R, cell.R), Mix(top.G, cell.G), Mix(top.B, cell.B));
    }

    private static string Label(DataGridColumn column) =>
        ((column as DataGridBoundColumn)?.Binding as Binding)?.Path.Path ?? column.SortMemberPath ?? column.Header?.ToString() ?? "";

    /// <summary>The texts a cell draws. A button's text and a query tag's have a background and a color of their own.</summary>
    private static IEnumerable<(DataGridCell Cell, TextBlock Block)> Texts(DataGrid grid) =>
        from cell in ClippedTextProbe.Descendants(grid).OfType<DataGridCell>()
        let buttons = ClippedTextProbe.Descendants(cell).OfType<ButtonBase>().SelectMany(ClippedTextProbe.Descendants).ToHashSet()
        from block in ClippedTextProbe.Descendants(cell).OfType<TextBlock>()
        where !buttons.Contains(block) && BindingOperations.GetBinding(block, TextBlock.TextProperty)?.Path.Path != "QueryTag"
        select (cell, block);

    /// <summary>Every grid of a page, whichever tab holds it, and those inside a list's or a row's template.</summary>
    private static IEnumerable<DataGrid> Grids(DependencyObject root)
    {
        if (root is DataGrid grid)
        {
            yield return grid;
        }

        var template = (root as DataGrid)?.RowDetailsTemplate ?? (root as ItemsControl)?.ItemTemplate;
        var children = LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>();
        foreach (var child in template is null ? children : children.Append(template.LoadContent()))
        {
            foreach (var inner in Grids(child))
            {
                yield return inner;
            }
        }
    }
}
