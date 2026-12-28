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
using System.Windows.Input;
using System.Windows.Media;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The keyboard rules both apps' server lists share (#5763): which key opens the selected server's tab, how a server is
/// found again after the list's items were replaced, and how a list is rebound without losing the keyboard. Each window
/// supplies only its own rows.
/// </summary>
public static class ServerListKeyboard
{
    /// <summary>True for a plain Enter (the main key and the keypad one both arrive as <see cref="Key.Return"/>).
    /// Enter with Ctrl, Alt, Shift or Windows held is some other gesture and does not open a tab.</summary>
    public static bool IsOpenGesture(Key key, ModifierKeys modifiers) =>
        key == Key.Return && modifiers == ModifierKeys.None;

    /// <summary>The key-down handler body both lists run: on the open gesture, marks the key handled (so the list does
    /// not also beep or move the selection) and runs <paramref name="openSelected"/>, the same method the list's
    /// double-click handler runs.</summary>
    public static void HandleKeyDown(KeyEventArgs e, Action openSelected)
    {
        if (e.Handled || !IsOpenGesture(e.Key, Keyboard.Modifiers))
        {
            return;
        }

        e.Handled = true;
        openSelected();
    }

    /// <summary>
    /// The Invoke (default action) body both lists run (#6138): selects the invoked row, then runs
    /// <paramref name="openSelected"/>, the same method the double-click and Enter run. A group header's selection toggles
    /// the group and moves the selection to a server row, so the open runs only when the invoked row is still selected.
    /// </summary>
    public static void HandleInvoke(ListBox list, object item, Action openSelected)
    {
        list.SelectedItem = item;
        if (ReferenceEquals(list.SelectedItem, item))
        {
            openSelected();
        }
    }

    /// <summary>
    /// The row for the server <paramref name="previousId"/> names, or null when there is none (no previous server, or it is
    /// absent from <paramref name="rows"/>). The match is by identity, never index: the same server sits at a different
    /// position after the items are replaced, and a group header may be row 0. The caller decides what null means.
    /// </summary>
    public static TRow? FindByIdentity<TRow, TId>(IEnumerable<TRow> rows, TId? previousId, Func<TRow, TId> idOf)
        where TRow : class
        where TId : struct, IEquatable<TId>
    {
        if (previousId is not TId wanted)
        {
            return null;
        }

        return rows.FirstOrDefault(r => idOf(r).Equals(wanted));
    }

    /// <summary>
    /// Replaces <paramref name="list"/>'s items and keeps the keyboard on the list if it had it. Replacing
    /// <see cref="System.Windows.Controls.ItemsControl.ItemsSource"/> discards every row container including the focused one,
    /// so Enter would go nowhere after a refresh. The list itself takes the focus (it handles Enter for its rows).
    /// </summary>
    public static void Rebind(ListBox list, IEnumerable items)
    {
        var hadKeyboard = list.IsKeyboardFocusWithin;
        list.ItemsSource = items;
        if (hadKeyboard)
        {
            list.Focus();
        }
    }

    /// <summary>The id of the row that has the window's focus, itself or through a control in it. Null when the focus is outside <paramref name="list"/>'s rows.</summary>
    public static TId? FocusedRowId<TRow, TId>(ListBox list, Func<TRow, TId> idOf)
        where TRow : class
        where TId : struct, IEquatable<TId> =>
        Window.GetWindow(list) is { } window
            && FocusManager.GetFocusedElement(window) is FrameworkElement { DataContext: TRow row } focused
            && list.IsAncestorOf(focused)
                ? idOf(row)
                : null;

    /// <summary>
    /// Puts the focus back on the control in the row <paramref name="id"/> names, after the rows were rebuilt or the list was disabled.
    /// The list itself takes it when that row is gone. Focus that is on another control of the window stays there.
    /// </summary>
    public static void RestoreRowFocus<TRow, TId>(ListBox list, TId? id, Func<TRow, TId> idOf)
        where TRow : class
        where TId : struct, IEquatable<TId>
    {
        if (id is null || !list.IsLoaded || Window.GetWindow(list) is not { } window)
        {
            return;
        }

        /* The rows' containers exist only after layout, and layout can rebuild the rows once more (a rebuilt tag tree reports its selection then). */
        list.UpdateLayout();
        if (FocusManager.GetFocusedElement(window) is Visual focused && IsOnAControlOf(window, focused) && !list.IsAncestorOf(focused))
        {
            return;
        }

        if (FindByIdentity(list.Items.OfType<TRow>(), id, idOf) is { } row)
        {
            list.ScrollIntoView(row);
            list.UpdateLayout();
            if (list.ItemContainerGenerator.ContainerFromItem(row) is ListBoxItem container)
            {
                (FirstFocusableIn(container) ?? container).Focus();
                return;
            }
        }

        list.Focus();
    }

    /// <summary>Puts the focus back on <paramref name="before"/> after it was disabled. Focus that is on another control of the window stays there.</summary>
    public static void RestoreFocus(Window window, UIElement? before)
    {
        if (before is not { IsVisible: true, IsEnabled: true }
            || (FocusManager.GetFocusedElement(window) is Visual focused && focused != before && IsOnAControlOf(window, focused)))
        {
            return;
        }

        before.Focus();
    }

    private static bool IsOnAControlOf(Window window, Visual focused) => focused != window && window.IsAncestorOf(focused);

    private static UIElement? FirstFocusableIn(DependencyObject parent)
    {
        for (var i = 0; i < VisualTreeHelper.GetChildrenCount(parent); i++)
        {
            var child = VisualTreeHelper.GetChild(parent, i);
            if (child is UIElement { Focusable: true } element)
            {
                return element;
            }

            if (FirstFocusableIn(child) is { } nested)
            {
                return nested;
            }
        }

        return null;
    }
}
