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
    /// <summary>What a panel says from a switch of the server until its read ends.</summary>
    public const string LoadingText = "Loading…";

    /// <summary>What a panel says while no server is picked, because the last one was removed.</summary>
    public const string NoServerText = "No server is picked.";

    private readonly ShownServer _shown = new();
    private string? _ownMessage;
    private int _boundAt;
    private object? _readingPick;
    private object? _shownPick;
    private object? _readingDrill;
    private object? _shownDrill;

    /// <summary>A panel of a tab that loads each panel by itself, so no sub-tab is needed to find it.</summary>
    public ReadPart(TextBlock? message, TextBlock? count, Action empty) : this(-1, message, count, empty)
    {
    }

    /// <summary>The sub-tab that holds the panel.</summary>
    public int SubTab { get; } = subTab;

    /// <summary>A read of <paramref name="pick"/> begins: the range, database or object chosen inside the server. A failed read keeps only rows of the same pick.</summary>
    public void Reading(object pick) => _readingPick = pick;

    /// <summary>
    /// A read of <paramref name="pick"/> begins on a panel that is named after <paramref name="drill"/>, the database or table drilled into, or read under
    /// the database filter in it (#13934).
    /// The panel says that it is loading unless it holds that drill already (#13830): a refresh or another range keeps its rows.
    /// </summary>
    public void Reading(object pick, object drill)
    {
        Reading(pick);
        _readingDrill = drill;
        if (!_shown.Any || (_shownDrill is not null && !_shownDrill.Equals(drill)))
        {
            Left(anotherIsPicked: true);
        }
    }

    /// <summary>The panel holds a read of <paramref name="serverId"/>. <paramref name="at"/> grows with every bind.</summary>
    public void Bound(int serverId, int at)
    {
        _shown.Read(serverId);
        _boundAt = at;
        _shownPick = _readingPick;
        _shownDrill = _readingDrill;
        if (_ownMessage is not null && message!.Text is (ShownServer.EmptiedText or LoadingText or NoServerText))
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
            if (_ownMessage is not null && message.Text is (ShownServer.EmptiedText or LoadingText or NoServerText))
            {
                message.Text = _ownMessage;
            }

            _ownMessage = null;
            message.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>The server or the drill was left: the panel holds nothing and says that it is loading, or that no server is picked, until a read binds or fails (#13676).</summary>
    public void Left(bool anotherIsPicked)
    {
        _shown.Forget();
        Empty(anotherIsPicked ? LoadingText : NoServerText);
    }

    /// <summary>The first read of <paramref name="serverId"/> begins: a panel without that server's figures says that it is loading (#13834). True when it does.</summary>
    public bool Loading(int serverId)
    {
        if (!_shown.MustEmpty(serverId))
        {
            return false;
        }

        Empty(LoadingText);
        return true;
    }

    /// <summary>#13891: the page was left and its reads stopped: the loading text gives way to the panel's own message, hidden.</summary>
    public void Stopped()
    {
        if (message is null || _ownMessage is null || message.Text != LoadingText)
        {
            return;
        }

        message.Text = _ownMessage;
        _ownMessage = null;
        message.Visibility = Visibility.Collapsed;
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

        Empty(ShownServer.EmptiedText);
    }

    private void Empty(string text)
    {
        empty();
        if (count is not null)
        {
            count.Text = "";
        }

        if (message is not null)
        {
            _ownMessage ??= message.Text;
            EmptyState.SetMessage(message, text);
            message.Visibility = Visibility.Visible;
        }
    }
}
