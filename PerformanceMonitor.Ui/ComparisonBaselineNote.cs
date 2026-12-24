/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Ui;

/// <summary>
/// What the Compare grids (Top Queries, Top Procedures, Query Store) say when the baseline period held nothing. A store newer
/// than the offset ("Yesterday" on a store a few hours old) has no baseline rows, so every row reads NEW with no delta.
/// </summary>
public static class ComparisonBaselineNote
{
    /// <summary>Appended to the "Comparing against baseline" banner when the baseline period has no rows.</summary>
    public const string NoBaselineData = " - no data was collected in that period, so there is nothing to compare against";

    /// <summary>#13021: what a comparison grid says with no row in either period, when the current window was watched.</summary>
    public const string NoRowsInEither = "No rows in this window or in the baseline period.";

    /// <summary>
    /// #13021: shows <paramref name="text"/> over an empty comparison grid, or hides it when null. The strip above writes its own
    /// sentence into <paramref name="stripMessage"/>, in the same cell and at any time, so that one is not drawn while this one stands
    /// or while the grid has rows (<paramref name="hasRows"/>). Over rows, <paramref name="stripNote"/> above the grid carries it instead.
    /// </summary>
    public static void ShowEmpty(System.Windows.Controls.TextBlock message, System.Windows.Controls.TextBlock stripMessage,
        System.Windows.Controls.Border stripNote, string? text, bool hasRows)
    {
        message.Text = text ?? "";
        message.Visibility = text is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
        stripMessage.Opacity = text is null && !hasRows ? 1 : 0;
        stripNote.Visibility = hasRows ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
    }

    /// <summary>True when no item has any baseline executions (an empty list included).</summary>
    public static bool HasNoBaselineData(IEnumerable<ComparisonItemBase> items) =>
        !items.Any(i => i.BaselineExecutionCount > 0);

    /// <summary>The banner text with the no-data note added when the baseline period held nothing.</summary>
    public static string Banner(string bannerText, IEnumerable<ComparisonItemBase> items) =>
        HasNoBaselineData(items) ? bannerText + NoBaselineData : bannerText;
}
