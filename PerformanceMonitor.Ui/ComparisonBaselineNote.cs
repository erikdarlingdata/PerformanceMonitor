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

    /// <summary>
    /// #13201: where the held part of the baseline starts, or null when the baseline is held in full or has no rows (<see cref="Banner"/>
    /// says that, so <paramref name="hasBaselineRows"/> is false). <paramref name="dataStart"/> is the start of the source the comparison read, <paramref name="isTruncated"/> the app's
    /// own rule for a start that is late enough to report.
    /// </summary>
    public static DateTime? HeldFrom(bool hasBaselineRows, (DateTime From, DateTime To) baseline, DateTime? dataStart,
        Func<DateTime?, DateTime, bool> isTruncated) =>
        hasBaselineRows && dataStart is { } start && start < baseline.To && isTruncated(start, baseline.From) ? start : null;

    /// <summary>#13201: the text for a baseline held from <paramref name="heldFrom"/> on, added to the banner.</summary>
    public static string PartlyHeld(string heldFrom) =>
        $" - baseline data starts at {heldFrom}, so the baseline figures and NEW cover only the part after it, and Exec Delta compares executions per hour";

    /// <summary>
    /// #13201: for a baseline held in part (<see cref="HeldFrom"/>), stamps the held length on the rows, so Exec Delta divides by the
    /// hours that have data, and answers the text for the banner. Null, with the rows as they are, for any other baseline.
    /// </summary>
    public static string? StampHeldPart(IReadOnlyCollection<ComparisonItemBase> items, (DateTime From, DateTime To) current,
        (DateTime From, DateTime To) baseline, DateTime? dataStart, Func<DateTime?, DateTime, bool> isTruncated, Func<DateTime, string> format)
    {
        if (HeldFrom(!HasNoBaselineData(items), baseline, dataStart, isTruncated) is not { } heldFrom)
        {
            return null;
        }

        ComparisonItemBase.StampWindows(items, current.From, current.To, heldFrom, baseline.To);
        return PartlyHeld(format(heldFrom));
    }
}
