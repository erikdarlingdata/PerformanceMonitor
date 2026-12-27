/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>The Compare choice and the range a comparison is read for.</summary>
public readonly record struct ComparisonPeriod(int Pick, DateTime Start, DateTime End);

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
    private ComparisonPeriod? _period;

    public ComparisonPanel(DataGrid plain, DataGrid comparison, TextBlock banner, TextBlock message, TextBlock stripMessage, Border stripNote)
    {
        (_plain, _comparison, _banner, _message, _stripMessage, _stripNote) = (plain, comparison, banner, message, stripMessage, stripNote);
        /* This panel writes the comparison grid's texts itself. */
        EmptyState.SetTextsHidden(comparison, true);
    }

    /// <summary>True while the comparison is on and no answer has come for it.</summary>
    public bool IsWaiting => _comparison.Visibility == Visibility.Visible && _comparison.ItemsSource is null;

    /// <summary>
    /// Whether an answer for <paramref name="shown"/> may stand while <paramref name="next"/> is read: the same choice over a window of the same
    /// length that moved on by a quarter of it at most, as a refresh does.
    /// </summary>
    internal static bool KeepsAnswer(ComparisonPeriod? shown, ComparisonPeriod next)
    {
        if (shown is not { } old || old.Pick != next.Pick)
        {
            return false;
        }

        var length = next.End - next.Start;
        var moved = next.End - old.End;
        return (length - (old.End - old.Start)).Duration() <= TimeSpan.FromMinutes(1) && moved >= TimeSpan.Zero && moved <= length / 4;
    }

    /// <summary>
    /// Call it when a load starts, before its first read. A null <paramref name="next"/> is no comparison: one that still waits gives the plain grid
    /// back at once. Returns true when the grid now says that it is loading, and then a failed load has to call <see cref="Fail"/>.
    /// </summary>
    public bool Begin(ComparisonPeriod? next, string? bannerText)
    {
        if (next is not { } period)
        {
            if (IsWaiting)
            {
                Hide();
            }

            return false;
        }

        if (_comparison.Visibility == Visibility.Visible && _comparison.ItemsSource is not null && KeepsAnswer(_period, period))
        {
            return false;
        }

        Show(period, bannerText ?? "");
        return true;
    }

    /// <summary>Turns the comparison on for <paramref name="period"/>. An answer that <see cref="KeepsAnswer"/> stays until the new one.</summary>
    public void Show(ComparisonPeriod period, string bannerText)
    {
        if (!KeepsAnswer(_period, period))
        {
            _comparison.ItemsSource = null;
        }

        _period = period;
        SetActive(true);
        _banner.Text = bannerText;
        if (_comparison.ItemsSource is null)
        {
            ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, EmptyState.LoadingText, hasRows: false);
        }
        else if (_comparison.HasItems)
        {
            ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, null, hasRows: true, rangeHasRows: true);
        }
    }

    /// <summary>Gives the plain grid back, with its own text.</summary>
    public void Hide()
    {
        _comparison.ItemsSource = null;
        _period = null;
        SetActive(false);
        ComparisonBaselineNote.ShowEmpty(_message, _stripMessage, _stripNote, null, hasRows: false);
    }

    /// <summary>Says <paramref name="text"/> in place of the rows that could not be read.</summary>
    public void Fail(string text)
    {
        _comparison.ItemsSource = null;
        _period = null;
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
