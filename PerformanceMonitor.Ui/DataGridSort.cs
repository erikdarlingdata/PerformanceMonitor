/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Windows.Controls;
using System.Windows.Data;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #10091: keeps the user's column sort across a grid's refresh. Assigning a new list as a grid's ItemsSource drops its sort descriptions and
/// leaves the header arrows where they were. <see cref="DataGridFilterManager{T}"/> keeps the sort for the grids it manages with these two
/// steps, and a grid with no manager (Store Health) calls <see cref="ReplaceItems"/>.
/// </summary>
public static class DataGridSort
{
    /// <summary>The grid's current sort, in the order the user applied it.</summary>
    public static List<SortDescription> Save(DataGrid grid) => grid.Items.SortDescriptions.ToList();

    /// <summary>Puts <paramref name="saved"/> back on the grid and sets each column's arrow to match. Does nothing for an empty sort.</summary>
    public static void Restore(DataGrid grid, IReadOnlyList<SortDescription> saved)
    {
        if (saved.Count == 0)
        {
            return;
        }

        foreach (var sort in saved)
            grid.Items.SortDescriptions.Add(sort);

        foreach (var column in grid.Columns)
        {
            if (column is DataGridBoundColumn bc &&
                bc.Binding is Binding b)
            {
                /* A column that sorts by another member than the one it shows (a time column bound to its text and
                   sorted by its DateTime, #4766) carries that member in SortMemberPath, which is also what a header click
                   put in the saved sort. The binding path is only the column's sort member when none is set. */
                var sortPath = string.IsNullOrEmpty(column.SortMemberPath) ? b.Path.Path : column.SortMemberPath;
                var match = saved.FirstOrDefault(s => s.PropertyName == sortPath);
                column.SortDirection = match.PropertyName != null ? match.Direction : null;
            }
        }
    }

    /// <summary>Assigns <paramref name="rows"/> as the grid's ItemsSource and keeps the sort the user had.</summary>
    public static void ReplaceItems(DataGrid grid, IEnumerable? rows)
    {
        var saved = Save(grid);
        grid.ItemsSource = rows;
        Restore(grid, saved);
    }
}
