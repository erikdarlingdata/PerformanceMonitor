/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows.Controls;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Which history snapshot a plan action means (#7175). The query-stats and procedure history grids list one row per
/// snapshot, and a recompiled query has a different plan on its older rows, so a plan action must use the row's own snapshot.
/// </summary>
internal static class HistoryRowPlanTarget
{
    /// <summary>
    /// The row a plan action was raised for. The per-row Download button's DataContext is its row, and a click on it does
    /// not always move the grid's CurrentItem, so the button's own row wins. The context menu uses the grid's CurrentItem
    /// (the right-clicked row, as "View Cached Plan" reads), then the selection. Null when no row can be named.
    /// </summary>
    internal static T? Resolve<T>(object? sender, DataGrid grid) where T : class
    {
        if (sender is Button { DataContext: T own })
        {
            return own;
        }

        return (grid.CurrentItem ?? grid.SelectedItem) as T;
    }
}
