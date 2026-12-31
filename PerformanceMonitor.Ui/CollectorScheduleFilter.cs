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

namespace PerformanceMonitor.Ui;

/// <summary>
/// The rule behind the Collector Schedules windows' search box and "Disabled only" box (#6768, #12805). It narrows the grid's view
/// only, never the list that Save writes.
/// </summary>
public static class CollectorScheduleFilter
{
    public static bool Matches(string name, bool enabled, string? text, bool disabledOnly)
    {
        if (disabledOnly && enabled)
        {
            return false;
        }

        var needle = text?.Trim();
        return string.IsNullOrEmpty(needle) || name.Contains(needle, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Filters the grid's view to the matching rows. The matches are worked out once, so a row ticked under "Disabled only" stays
    /// in place until the filter changes. A cell being edited is committed first, which keeps what was typed (#12805): a view
    /// cannot be filtered during an edit. An edit that will not commit leaves the view as it is.
    /// </summary>
    public static void Apply<T>(DataGrid grid, IReadOnlyCollection<T> rows, Func<T, string> name, Func<T, bool> enabled,
        string? text, bool disabledOnly, UIElement noMatch)
        where T : class
    {
        if (!grid.CommitEdit(DataGridEditingUnit.Row, true))
        {
            return;
        }

        if (string.IsNullOrWhiteSpace(text) && !disabledOnly)
        {
            grid.Items.Filter = null;
            noMatch.Visibility = Visibility.Collapsed;
            return;
        }

        var shown = new HashSet<T>(rows.Where(r => Matches(name(r), enabled(r), text, disabledOnly)));
        grid.Items.Filter = row => row is T item && shown.Contains(item);
        noMatch.Visibility = shown.Count == 0 && rows.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }
}
