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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// What the Compare grids (Top Queries, Top Procedures, Query Store) say about a baseline that is empty or held only in part. When no
/// row has a baseline, the rows are NEW only when the baseline was watched and is still stored (#13253).
/// </summary>
public static class ComparisonBaselineNote
{
    /// <summary>Added to the "Comparing against baseline" banner when no run collected anything in the baseline period.</summary>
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

    /// <summary>#13253: added when an hourly rollup without reads answered a window, so the blank columns have a reason.</summary>
    public const string NoReads = " - reads are blank, because part or all of the hourly history read here has none";

    /// <summary>
    /// #13253: the banner text as the rows are bound. With no baseline row at all, no row is NEW until <see cref="NoteEmpty"/> has the
    /// verdict on the baseline.
    /// </summary>
    public static string Bind(string bannerText, IReadOnlyCollection<ComparisonItemBase> items)
    {
        SetBaselineUnknown(items, HasNoBaselineData(items));
        return items.Any(i => i.AvgReads is null || i.BaselineAvgReads is null) ? bannerText + NoReads : bannerText;
    }

    /// <summary>#13253: the banner note for a baseline with no rows. Marks the rows NEW when <see cref="NewStands"/>.</summary>
    public static string NoteEmpty(IReadOnlyCollection<ComparisonItemBase> items, WatchVerdict verdict, string? heldFrom = null)
    {
        SetBaselineUnknown(items, !NewStands(verdict, heldFrom));
        return EmptyBaseline(verdict, heldFrom);
    }

    /// <summary>#13253: for a baseline with no rows, whether the whole of it was watched and is still stored.</summary>
    public static bool NewStands(WatchVerdict verdict, string? heldFrom) => verdict.IsAllClear && heldFrom is null;

    /// <summary>
    /// #13253: why the baseline has no rows. <paramref name="heldFrom"/> is where the stored rows start inside the baseline, when only a
    /// part of it is held and <paramref name="verdict"/> comes from the runs alone.
    /// </summary>
    public static string EmptyBaseline(WatchVerdict verdict, string? heldFrom) => verdict.Kind switch
    {
        WatchKind.AllClear when heldFrom is not null =>
            $" - baseline data starts at {heldFrom} and has no rows for this comparison, so there is nothing to compare against",
        WatchKind.AllClear => " - that period was watched and has no rows for this comparison, so there is nothing to compare against",
        WatchKind.NotWatched or WatchKind.EveryRunFailed => $"{NoBaselineData}. Baseline period: {verdict.Sentence}",
        _ => $" - this comparison has no baseline rows, so there is nothing to compare against. Baseline period: {verdict.Sentence}",
    };

    private static void SetBaselineUnknown(IEnumerable<ComparisonItemBase> items, bool unknown)
    {
        foreach (var item in items)
        {
            item.BaselineUnknown = unknown;
        }
    }

    /// <summary>
    /// #13201: where the held part of the baseline starts, or null when the baseline is held in full or has no rows (<see cref="NoteEmpty"/>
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
