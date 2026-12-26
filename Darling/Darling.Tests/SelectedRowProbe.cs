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
    internal sealed record Text(string Where, string Column, Color? Color);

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
        row["ExecutionDeltaState"] = ComparisonDeltaState.Within;
        row["DurationDeltaState"] = ComparisonDeltaState.Worse;
        row["CpuDeltaState"] = ComparisonDeltaState.Better;
        row["ReadsDeltaState"] = ComparisonDeltaState.None;
        return (ExpandoObject)row;
    }

    /// <summary>The pages are never shown: their columns move to a grid of their own, which the theme styles as it styles theirs.</summary>
    internal static Reading Read(params DependencyObject[] pages)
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
                    Read(page.GetType().Name + "." + (source.Name.Length > 0 ? source.Name : "(no name)"), source, window, reading);
                }
            }
        }
        finally
        {
            window.Close();
        }

        return reading;
    }

    private static void Read(string where, DataGrid source, Window window, Reading reading)
    {
        var columns = source.Columns.ToList();
        source.Columns.Clear();
        var row = StatusRow();
        var grid = new DataGrid { AutoGenerateColumns = false, IsReadOnly = true, EnableColumnVirtualization = false, EnableRowVirtualization = false };
        foreach (var column in columns)
        {
            column.Visibility = Visibility.Visible;
            grid.Columns.Add(column);
        }

        window.Content = grid;
        grid.ItemsSource = new[] { row };
        grid.UpdateLayout();
        reading.Unselected.AddRange(Texts(grid).Select(t => new Text(where, Label(t.Cell.Column), (t.Block.Foreground as SolidColorBrush)?.Color)));

        grid.SelectedItem = row;
        grid.UpdateLayout();
        foreach (var (cell, block) in Texts(grid))
        {
            var color = (block.Foreground as SolidColorBrush)?.Color;
            var background = ((SolidColorBrush)cell.Background).Color;
            if (color is null || WcagContrast.Ratio(color.Value, background) < WcagContrast.TextMinimum)
            {
                reading.UnreadableOnSelection.Add($"{where} '{Label(cell.Column)}': {color} on {background}, "
                    + (color is null ? "no color" : WcagContrast.Format(WcagContrast.Ratio(color.Value, background))));
            }
        }
    }

    private static string Label(DataGridColumn column) =>
        ((column as DataGridBoundColumn)?.Binding as Binding)?.Path.Path ?? column.SortMemberPath ?? column.Header?.ToString() ?? "";

    /// <summary>The texts a cell draws on its own background. A button's text and a query tag's, in its colored border, have another.</summary>
    private static IEnumerable<(DataGridCell Cell, TextBlock Block)> Texts(DataGrid grid) =>
        from cell in ClippedTextProbe.Descendants(grid).OfType<DataGridCell>()
        let buttons = ClippedTextProbe.Descendants(cell).OfType<ButtonBase>().SelectMany(ClippedTextProbe.Descendants).ToHashSet()
        from block in ClippedTextProbe.Descendants(cell).OfType<TextBlock>()
        where !buttons.Contains(block) && block.Parent is not Border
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
