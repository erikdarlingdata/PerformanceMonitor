/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Windows.Controls;
using System.Windows.Media;

namespace PerformanceMonitor.Ui;

/// <summary>
/// What a marked row means. The words are the operator's, not ours (#2645): "it is done", "to do",
/// "do not do".
/// </summary>
public enum DataGridRowMark
{
    None = 0,
    Done,
    ToDo,
    DoNot,
}

/// <summary>
/// Session-scoped row marking for every grid at once (#2645), requested for the Index Analysis grid so a user can remember which
/// indexes they dealt with. Every grid is wrapped by <see cref="DataGridFilterManager{T}"/>, so the marks live in one place.
/// </summary>
/// <remarks>
/// Marks are held against the row OBJECT, on purpose. <c>UpdateData</c> replaces row objects on every refresh, so on the
/// 60-second live tabs a mark lasts until the next refresh, and on run-on-demand grids it lasts until the analysis is run again.
/// Keying on row CONTENT needs a key function per grid, and a wrong key silently moves a "do not do" onto a different index.
/// A <see cref="ConditionalWeakTable{TKey,TValue}"/> holds them, so a mark never keeps a discarded result set alive.
/// </remarks>
public static class DataGridRowMarks
{
    /// <summary>
    /// The theme resource keys the three marks paint with (#3577). One fixed tint cannot suit both a light well and a near-black
    /// one: the 20% tints composite to 1.2 to 1.4:1 against the Dark theme's rows. Each theme dictionary carries its own values
    /// under these keys, measured against its own row backgrounds.
    /// </summary>
    public const string DoneBrushKey = "RowMarkDoneBrush";

    /// <inheritdoc cref="DoneBrushKey"/>
    public const string ToDoBrushKey = "RowMarkToDoBrush";

    /// <inheritdoc cref="DoneBrushKey"/>
    public const string DoNotBrushKey = "RowMarkDoNotBrush";

    /* Deliberately translucent. These sit UNDER the selection highlight and the alert-severity row
       triggers, both of which the operator still needs to read on a marked row — an opaque fill would
       win the argument with every one of them.

       Since #3577 these literals are the FALLBACK only — the #2645 originals, used when the host's resources
       do not carry the theme keys above — so a mark can never silently paint nothing. Every shipped theme
       defines the keys; a test pins that. */
    private static readonly Brush s_done = Frozen(Color.FromArgb(0x33, 0x22, 0xC5, 0x5E));
    private static readonly Brush s_toDo = Frozen(Color.FromArgb(0x33, 0xD9, 0x77, 0x06));
    private static readonly Brush s_doNot = Frozen(Color.FromArgb(0x33, 0xDC, 0x26, 0x26));

    private static readonly ConditionalWeakTable<object, object> s_marks = new();

    /// <summary>Marks (or with <see cref="DataGridRowMark.None"/>, unmarks) one row object.</summary>
    public static void Set(object? row, DataGridRowMark mark)
    {
        if (row is null)
        {
            return;
        }

        s_marks.Remove(row);

        if (mark != DataGridRowMark.None)
        {
            /* Boxed: ConditionalWeakTable's value must be a reference type, and the enum is not. */
            s_marks.Add(row, mark);
        }
    }

    /// <summary>The mark on a row, or <see cref="DataGridRowMark.None"/>.</summary>
    public static DataGridRowMark Get(object? row)
        => row is not null && s_marks.TryGetValue(row, out var mark) && mark is DataGridRowMark value
            ? value
            : DataGridRowMark.None;

    /// <summary>
    /// Applies the mark to a realised row. Call from <c>DataGrid.LoadingRow</c>. WPF RECYCLES row containers as you scroll, so a
    /// container that carried a mark arrives holding that brush for a different row. The UNMARKED case must clear it, or a mark
    /// smears down the grid.
    /// </summary>
    public static void Apply(DataGridRow? row)
    {
        if (row is null)
        {
            return;
        }

        (string? key, Brush? fallback) = Get(row.Item) switch
        {
            DataGridRowMark.Done => (DoneBrushKey, s_done),
            DataGridRowMark.ToDo => (ToDoBrushKey, s_toDo),
            DataGridRowMark.DoNot => (DoNotBrushKey, s_doNot),
            _ => (null, null),
        };

        if (key is null)
        {
            /* ClearValue also drops a resource reference set below, so the recycling note above still holds. */
            row.ClearValue(DataGridRow.BackgroundProperty);
        }
        else if (row.TryFindResource(key) is Brush)
        {
            /* A resource REFERENCE rather than the brush it currently resolves to, so a marked row follows a
               theme switch instead of holding the palette it happened to be painted under (#3577). It sets a
               local value, exactly as the direct assignment did, so its precedence over the row style's
               selection/hover triggers is unchanged. */
            row.SetResourceReference(DataGridRow.BackgroundProperty, key);
        }
        else
        {
            row.Background = fallback;
        }
    }

    /// <summary>
    /// Marks every selected row of a grid and repaints, so a multi-row selection is one action rather
    /// than one per row — which is how the request describes using it ("mark some of indexes rows").
    /// </summary>
    public static void SetSelection(DataGrid? grid, DataGridRowMark mark)
    {
        if (grid is null)
        {
            return;
        }

        foreach (var item in Selected(grid))
        {
            Set(item, mark);
        }

        Repaint(grid);
    }

    /// <summary>Re-applies marks to the rows currently realised. Cheap: only what is on screen exists.</summary>
    public static void Repaint(DataGrid? grid)
    {
        if (grid is null)
        {
            return;
        }

        foreach (var item in grid.Items)
        {
            if (grid.ItemContainerGenerator.ContainerFromItem(item) is DataGridRow row)
            {
                Apply(row);
            }
        }
    }

    /// <summary>
    /// The ONE context-menu handler every grid shares. The mark comes from the menu item's <c>Tag</c>. The grid is resolved
    /// through <see cref="DataGridHelpers.FindParentDataGrid"/>, as the copy and export items do.
    /// </summary>
    public static void OnMarkMenuItemClicked(object sender)
    {
        if (sender is not MenuItem item)
        {
            return;
        }

        var mark = (item.Tag as string) switch
        {
            nameof(DataGridRowMark.Done) => DataGridRowMark.Done,
            nameof(DataGridRowMark.ToDo) => DataGridRowMark.ToDo,
            nameof(DataGridRowMark.DoNot) => DataGridRowMark.DoNot,
            _ => DataGridRowMark.None,
        };

        SetSelection(DataGridHelpers.FindParentDataGrid(sender), mark);
    }

    private static IEnumerable<object> Selected(DataGrid grid)
    {
        /* SelectedItems is empty for a single-select grid, where SelectedItem carries it instead. Both
           are checked so this works on every grid rather than on the ones that happen to be Extended. */
        if (grid.SelectedItems.Count > 0)
        {
            foreach (var item in grid.SelectedItems)
            {
                if (item is not null)
                {
                    yield return item;
                }
            }
        }
        else if (grid.SelectedItem is { } single)
        {
            yield return single;
        }
    }

    private static SolidColorBrush Frozen(Color color)
    {
        var brush = new SolidColorBrush(color);
        brush.Freeze();
        return brush;
    }
}
