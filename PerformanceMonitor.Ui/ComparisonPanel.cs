/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>What a person chose for a comparison: the Compare entry, the tab's range as it was picked, the databases and the tag. A range that slides with now
/// stays the same choice while its window moves on.</summary>
public readonly record struct ComparisonChoice(int Compare, TimeRangeSpec Range, string Databases, string? Tag)
{
    public static ComparisonChoice Of(int compare, TimeRangeSpec range, IEnumerable<string>? databases, string? tag) =>
        new(compare, range, string.Join('\n', (databases ?? []).Order(StringComparer.Ordinal)), tag);
}

/// <summary>A choice and the range a comparison is read for.</summary>
public readonly record struct ComparisonPeriod(ComparisonChoice Choice, DateTime Start, DateTime End);

/// <summary>What started a read of a comparison.</summary>
public enum ComparisonStart
{
    /// <summary>A load of the tab's whole range. The strip can carry its selection over it.</summary>
    Load,

    /// <summary>The strip raised its selection again by itself.</summary>
    CarriedPick,

    /// <summary>A person picked a range on the strip.</summary>
    Pick,
}

/// <summary>
/// #13800: one Compare grid with the plain grid it stands in for. Without an answer for its period the grid says
/// <see cref="EmptyState.LoadingText"/>, until its rows, the sentence for no rows or a failure takes the place.
/// </summary>
public sealed class ComparisonPanel
{
    private readonly DataGrid _plain;
    private readonly DataGrid _comparison;
    private readonly TextBlock _banner;
    private readonly TextBlock _message;
    private readonly TextBlock _stripMessage;
    private readonly Border _stripNote;
    private ComparisonPeriod? _rows;
    private ComparisonPeriod? _next;
    private string _nextBanner = "";

    public ComparisonPanel(DataGrid plain, DataGrid comparison, TextBlock banner, TextBlock message, TextBlock stripMessage, Border stripNote)
    {
        (_plain, _comparison, _banner, _message, _stripMessage, _stripNote) = (plain, comparison, banner, message, stripMessage, stripNote);
        /* This panel writes the comparison grid's texts itself. */
        EmptyState.SetTextsHidden(comparison, true);
    }

    /// <summary>True while the comparison is on and no answer has come for it.</summary>
    public bool IsWaiting => _comparison.Visibility == Visibility.Visible && _comparison.ItemsSource is null;

    /// <summary>True while the comparison grid is in the place of the plain one.</summary>
    public bool IsShown => _comparison.Visibility == Visibility.Visible;

    /// <summary>
    /// Whether the rows of <paramref name="shown"/> stay while <paramref name="next"/> is read. Another choice keeps none and a picked range only its own.
    /// A load keeps them, and a carried selection keeps those of about its own range.
    /// </summary>
    internal static bool KeepsRows(ComparisonPeriod? shown, ComparisonPeriod next, ComparisonStart start)
    {
        if (shown is not { } old || old.Choice != next.Choice)
        {
            return false;
        }

        var slack = (old.End - old.Start) / 4;
        return start switch
        {
            ComparisonStart.Load => true,
            ComparisonStart.CarriedPick => (next.Start - old.Start).Duration() <= slack && (next.End - old.End).Duration() <= slack,
            _ => old == next,
        };
    }

    /// <summary>
    /// Call it when a load starts, before its first read. A null <paramref name="next"/> is no comparison: the plain grid comes back at once.
    /// Returns true when the grid now says that it is loading, and then a failed load has to call <see cref="Fail"/>.
    /// </summary>
    public bool Begin(ComparisonPeriod? next, string? bannerText, ComparisonStart start)
    {
        if (next is not { } period)
        {
            if (IsShown)
            {
                Hide();
            }

            return false;
        }

        if (IsShown && _comparison.ItemsSource is not null && KeepsRows(_rows, period, start))
        {
            return false;
        }

        _comparison.ItemsSource = null;
        Show(period, bannerText ?? "");
        return true;
    }

    /// <summary>
    /// Turns the comparison on for the read of <paramref name="period"/>. Rows of the same choice stay, under their own banner, until <see cref="UpdateData"/>.
    /// </summary>
    public void Show(ComparisonPeriod period, string bannerText)
    {
        if (_rows?.Choice != period.Choice)
        {
            _comparison.ItemsSource = null;
        }

        (_next, _nextBanner) = (period, bannerText);
        SetActive(true);
        if (_comparison.ItemsSource is null)
        {
            _banner.Text = bannerText;
            ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, EmptyState.LoadingText, hasRows: false);
        }
        else if (_comparison.HasItems)
        {
            /* Rows that ran only in the baseline leave the strip's sentence about the range true. */
            ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, null, hasRows: true,
                ComparisonBaselineNote.RangeHasRows(_comparison.ItemsSource.OfType<ComparisonItemBase>()));
        }
    }

    /// <summary>Draws the answer for the period of the last <see cref="Show"/>, with its banner.</summary>
    public void UpdateData(IEnumerable rows, string bannerText)
    {
        _rows = _next;
        _banner.Text = bannerText;
        _comparison.ItemsSource = rows;
    }

    /// <summary>Gives the plain grid back, with its own text.</summary>
    public void Hide()
    {
        _comparison.ItemsSource = null;
        _rows = null;
        SetActive(false);
        ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, null, hasRows: false);
    }

    /// <summary>Says <paramref name="text"/> in place of the rows that could not be read.</summary>
    public void Fail(string text)
    {
        _comparison.ItemsSource = null;
        _rows = null;
        _banner.Text = _nextBanner;
        ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, text, hasRows: false);
    }

    private void SetActive(bool active)
    {
        _plain.Visibility = active ? Visibility.Collapsed : Visibility.Visible;
        _comparison.Visibility = active ? Visibility.Visible : Visibility.Collapsed;
        _banner.Visibility = active ? Visibility.Visible : Visibility.Collapsed;
        EmptyState.SetTextsHidden(_plain, active);
    }
}
