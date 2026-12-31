/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The CPU Scheduler tab under its chart: the snapshot grid, or one sentence. A grid with no rows is hidden, so no header line
/// sits under the sentence, and an empty chart already says there is no data, so nothing repeats it (#12805).
/// </summary>
public static class CpuSchedulerPageState
{
    /// <param name="gap">Why this server has no scheduler data at all, or null.</param>
    public static void Show(DataGrid grid, TextBlock note, FrameworkElement page, string? gap, bool chartHasData, string emptyText)
    {
        var noRows = grid.Items.Count == 0;
        grid.Visibility = noRows ? Visibility.Collapsed : Visibility.Visible;

        var message = gap ?? (noRows && chartHasData ? emptyText : null);
        EmptyState.SetMessage(note, message ?? "");
        note.Visibility = message is null ? Visibility.Collapsed : Visibility.Visible;

        /* A collapsed grid raises no SizeChanged, and one shown again at its old height raises none either. */
        if (noRows || grid.ActualHeight > 0)
        {
            page.MinHeight = PageScroll.ChartOverGridMinHeight(noRows ? 0 : grid.ActualHeight);
        }
    }
}
