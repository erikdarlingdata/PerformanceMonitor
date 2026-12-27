/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #8223: right-aligns a number column's header like its cells (element style <c>TextAlignment</c> or <c>HorizontalAlignment</c>
/// Right). A tab calls it once after its markup loads. Columns with their own header style or other alignment are left alone.
/// Template columns have no element style, so they set <see cref="IsNumberColumnProperty"/>. The style builds on the grid's text
/// header style, changes only alignment, and is rebuilt after a live theme switch.
/// </summary>
public static class DataGridNumberHeaders
{
    public static readonly DependencyProperty IsNumberColumnProperty =
        DependencyProperty.RegisterAttached("IsNumberColumn", typeof(bool), typeof(DataGridNumberHeaders), new PropertyMetadata(false));

    public static bool GetIsNumberColumn(DependencyObject obj) => (bool)obj.GetValue(IsNumberColumnProperty);
    public static void SetIsNumberColumn(DependencyObject obj, bool value) => obj.SetValue(IsNumberColumnProperty, value);

    /// <summary>A number column's header tooltip. A column that sets its own <c>HeaderStyle</c> for one keeps the left alignment and the old theme's colors.</summary>
    public static readonly DependencyProperty HeaderToolTipProperty =
        DependencyProperty.RegisterAttached("HeaderToolTip", typeof(string), typeof(DataGridNumberHeaders), new PropertyMetadata(null));

    public static string? GetHeaderToolTip(DependencyObject obj) => (string?)obj.GetValue(HeaderToolTipProperty);
    public static void SetHeaderToolTip(DependencyObject obj, string? value) => obj.SetValue(HeaderToolTipProperty, value);

    /// <summary>Right-aligns the header of each number column of every grid under <paramref name="root"/>.</summary>
    public static void Apply(DependencyObject root)
    {
        if (root is DataGrid grid)
        {
            Align(grid);
            if (grid.GetValue(ThemeFollowerProperty) is null)
            {
                grid.SetValue(ThemeFollowerProperty, new ThemeFollower(grid));
            }
        }

        foreach (var child in LogicalTreeHelper.GetChildren(root))
        {
            if (child is DependencyObject next)
            {
                Apply(next);
            }
        }
    }

    /// <summary>On a column: the header style this class gave it, so a later pass can tell it from a style the column set itself.</summary>
    private static readonly DependencyProperty OwnHeaderStyleProperty =
        DependencyProperty.RegisterAttached("OwnHeaderStyle", typeof(Style), typeof(DataGridNumberHeaders), new PropertyMetadata(null));

    /// <summary>On a grid: the object that keeps its number headers on the current theme, so a second <see cref="Apply"/> does not add another.</summary>
    private static readonly DependencyProperty ThemeFollowerProperty =
        DependencyProperty.RegisterAttached("ThemeFollower", typeof(ThemeFollower), typeof(DataGridNumberHeaders), new PropertyMetadata(null));

    private static void Align(DataGrid grid)
    {
        Style? right = null;
        foreach (var column in grid.Columns)
        {
            /* HeaderStyle reads the grid's ColumnHeaderStyle when the column sets none (the Viewer's DarkGrid sets one), so only a value set on the column itself counts as its own style. */
            var own = column.GetValue(OwnHeaderStyleProperty) as Style;
            var local = column.ReadLocalValue(DataGridColumn.HeaderStyleProperty);
            if ((local != DependencyProperty.UnsetValue && !ReferenceEquals(local, own)) || !IsNumber(column))
            {
                continue;
            }

            /* The header style the grid's text headers use: a style built on it before a theme switch still points at the old theme's brushes, so it is built again when the base is another object. */
            var basedOn = TextHeaderStyle(grid) ?? grid.ColumnHeaderStyle ?? grid.TryFindResource(typeof(System.Windows.Controls.Primitives.DataGridColumnHeader)) as Style;
            if (own is not null && ReferenceEquals(own.BasedOn, basedOn))
            {
                continue;
            }

            var tip = GetHeaderToolTip(column);
            var style = tip is null ? right ??= RightHeaderStyle(basedOn, null) : RightHeaderStyle(basedOn, tip);
            column.SetValue(OwnHeaderStyleProperty, style);
            column.HeaderStyle = style;
        }
    }

    /// <summary>
    /// The style a realized text header of the grid uses now, so a number header matches its neighbours whichever of
    /// <c>ColumnHeaderStyle</c> and the theme's header style they resolved to (WPF picks one as headers are first built and after
    /// a theme switch). Null while no text header has been built.
    /// </summary>
    private static Style? TextHeaderStyle(DependencyObject parent)
    {
        for (var i = 0; i < System.Windows.Media.VisualTreeHelper.GetChildrenCount(parent); i++)
        {
            var child = System.Windows.Media.VisualTreeHelper.GetChild(parent, i);
            if (child is System.Windows.Controls.Primitives.DataGridColumnHeader { Column: { } column } header)
            {
                if (column.ReadLocalValue(DataGridColumn.HeaderStyleProperty) == DependencyProperty.UnsetValue && !IsNumber(column))
                {
                    return header.Style;
                }

                continue;
            }

            if (TextHeaderStyle(child) is { } found)
            {
                return found;
            }
        }

        return null;
    }

    private static Style RightHeaderStyle(Style? basedOn, string? toolTip)
    {
        var style = new Style(typeof(System.Windows.Controls.Primitives.DataGridColumnHeader), basedOn);
        style.Setters.Add(new Setter(Control.HorizontalContentAlignmentProperty, HorizontalAlignment.Right));
        if (toolTip is not null)
        {
            style.Setters.Add(new Setter(FrameworkElement.ToolTipProperty, toolTip));
        }

        return style;
    }

    /// <summary>
    /// Rebuilds a grid's number headers when a theme switch swaps the header style they are based on. Subscribes to
    /// <see cref="ThemeManager.ThemeChanged"/> only while the grid is loaded (an unloaded grid on a hidden tab is aligned again
    /// when shown), so the static event does not keep a closed tab alive.
    /// </summary>
    private sealed class ThemeFollower
    {
        private readonly DataGrid _grid;
        private bool _subscribed;

        internal ThemeFollower(DataGrid grid)
        {
            _grid = grid;
            grid.Loaded += (_, _) => { Align(_grid); Subscribe(); };
            grid.Unloaded += (_, _) => Unsubscribe();
            /* A grid loaded inside a collapsed panel has no text header to match until the panel is shown and laid out. */
            grid.IsVisibleChanged += (_, e) =>
            {
                if (e.NewValue is true)
                {
                    _grid.Dispatcher.BeginInvoke(System.Windows.Threading.DispatcherPriority.Loaded, () => Align(_grid));
                }
            };
            if (grid.IsLoaded)
            {
                Subscribe();
            }
        }

        private void Subscribe()
        {
            if (!_subscribed)
            {
                _subscribed = true;
                ThemeManager.ThemeChanged += OnThemeChanged;
            }
        }

        private void Unsubscribe()
        {
            _subscribed = false;
            ThemeManager.ThemeChanged -= OnThemeChanged;
        }

        private void OnThemeChanged(string _) => Align(_grid);
    }

    private static bool IsNumber(DataGridColumn column)
    {
        if (GetIsNumberColumn(column))
        {
            return true;
        }

        for (var style = (column as DataGridBoundColumn)?.ElementStyle; style is not null; style = style.BasedOn)
        {
            foreach (var setter in style.Setters.OfType<Setter>())
            {
                if ((setter.Property == TextBlock.TextAlignmentProperty && setter.Value is TextAlignment.Right)
                    || (setter.Property == FrameworkElement.HorizontalAlignmentProperty && setter.Value is HorizontalAlignment.Right))
                {
                    return true;
                }
            }
        }

        return false;
    }
}
