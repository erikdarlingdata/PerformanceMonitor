/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>#14126: the texts over <paramref name="Grids"/> that describe the range of their rows. A row with no grid belongs to a chart,
/// which keeps its lines and so its texts until its read draws.</summary>
/// <param name="Grids">The grids that show one answer. A panel that fills only one of two lists both.</param>
/// <param name="Banner">Says where the data starts, or what the rows leave out.</param>
/// <param name="Note">A note that a read writes. Standing advice does not belong here.</param>
public sealed record GridTexts(IReadOnlyList<DataGrid> Grids, TextBlock? Banner = null, TextBlock? Note = null)
{
    /// <summary>Takes the texts away when a grid says "Loading..." and none of the others holds the answer. The note of hidden grids says
    /// "Loading..." for them.</summary>
    public void HideWhileLoading()
    {
        if (!Grids.Any(EmptyState.IsShowingLoading) || Grids.Any(grid => grid.ItemsSource is not null && !EmptyState.IsShowingLoading(grid)))
        {
            return;
        }

        if (Banner is not null)
        {
            Banner.Visibility = Visibility.Collapsed;
        }

        if (Note is not null)
        {
            EmptyState.SetMessage(Note, Grids.All(IsHidden) ? EmptyState.LoadingText : "");
        }
    }

    /// <summary>An answer with no rows can hide its grid and leave only the note. The page itself does not count as hidden.</summary>
    private static bool IsHidden(DataGrid grid)
    {
        for (DependencyObject? node = grid; node is not null and not TabItem; node = LogicalTreeHelper.GetParent(node))
        {
            if (node is UIElement { Visibility: Visibility.Collapsed })
            {
                return true;
            }
        }

        return false;
    }
}
