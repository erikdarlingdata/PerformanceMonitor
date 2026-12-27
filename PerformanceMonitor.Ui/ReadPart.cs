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

/// <summary>
/// One panel that is bound from a read of its own, and how it is emptied when a read for another server fails (#13501).
/// A null message or count means it has none.
/// </summary>
public sealed class ReadPart(int subTab, TextBlock? message, TextBlock? count, Action empty)
{
    private readonly ShownServer _shown = new();
    private string? _ownMessage;
    private int _boundAt;
    private object? _readingPick;
    private object? _shownPick;

    /// <summary>A panel of a tab that loads each panel by itself, so no sub-tab is needed to find it.</summary>
    public ReadPart(TextBlock? message, TextBlock? count, Action empty) : this(-1, message, count, empty)
    {
    }

    /// <summary>The sub-tab that holds the panel.</summary>
    public int SubTab { get; } = subTab;

    /// <summary>A read of <paramref name="pick"/> begins: the range, database or object chosen inside the server. A failed read keeps only rows of the same pick.</summary>
    public void Reading(object pick) => _readingPick = pick;

    /// <summary>The panel holds a read of <paramref name="serverId"/>. <paramref name="at"/> grows with every bind.</summary>
    public void Bound(int serverId, int at)
    {
        _shown.Read(serverId);
        _boundAt = at;
        _shownPick = _readingPick;
        if (_ownMessage is not null && message!.Text == ShownServer.EmptiedText)
        {
            message.Text = _ownMessage;
        }

        _ownMessage = null;
    }

    /// <summary>The caller emptied the panel itself, so no server's figures are on it.</summary>
    public void Forget() => _shown.Forget();

    /// <summary>Another server was picked: its figures, its count and its empty message go, until the new read ends (#13689).</summary>
    public void Clear()
    {
        _shown.Forget();
        empty();
        if (count is not null)
        {
            count.Text = "";
        }

        if (message is not null)
        {
            if (_ownMessage is not null && message.Text == ShownServer.EmptiedText)
            {
                message.Text = _ownMessage;
            }

            _ownMessage = null;
            message.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>
    /// A read of <paramref name="serverId"/> failed. Figures of another server or pick are emptied, the same one's stay with a note.
    /// A bind after <paramref name="boundBefore"/> belongs to the load that failed.
    /// </summary>
    public void Failed(int serverId, int boundBefore)
    {
        if (_shownPick is not null && !_shownPick.Equals(_readingPick))
        {
            _shown.Forget();
        }

        if (!_shown.MustEmpty(serverId))
        {
            /* A panel this load did bind is current: another panel's read is the one that failed. */
            if (count is not null && _boundAt <= boundBefore)
            {
                count.Text = ShownServer.WithKeptNote(count.Text);
            }

            return;
        }

        empty();
        if (count is not null)
        {
            count.Text = "";
        }

        if (message is not null)
        {
            _ownMessage ??= message.Text;
            message.Text = ShownServer.EmptiedText;
            message.Visibility = Visibility.Visible;
        }
    }
}
