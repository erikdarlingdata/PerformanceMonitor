/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Collections.Specialized;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Ends a narrow text cell's text with an ellipsis instead of cutting it at the cell's edge. A text column with no element style
/// draws with <see cref="DataGridTextColumn.DefaultElementStyle"/>, which the themes cannot reach because it is set on the text
/// block explicitly. Set by the DataGrid style in each theme, this gives such a column a style based on that default with the
/// trimming of the themes' <c>DataGridCellText</c>. A column with its own element style keeps it. When that style sets a text color,
/// the text of a selected row takes the color of its cell instead: a status color cannot be read on the selection (#13319).
/// </summary>
public static class DataGridCellTrimming
{
    public static readonly DependencyProperty EnabledProperty =
        DependencyProperty.RegisterAttached(
            "Enabled",
            typeof(bool),
            typeof(DataGridCellTrimming),
            new PropertyMetadata(false, OnEnabledChanged));

    public static bool GetEnabled(DependencyObject obj) => (bool)obj.GetValue(EnabledProperty);
    public static void SetEnabled(DependencyObject obj, bool value) => obj.SetValue(EnabledProperty, value);

    private static Style? _trimmedDefault;

    /// <summary>The default text column style plus trimming; sealed once, shared by every column it is set on.</summary>
    internal static Style TrimmedDefaultElementStyle
    {
        get
        {
            if (_trimmedDefault is null)
            {
                var style = new Style(typeof(TextBlock), DataGridTextColumn.DefaultElementStyle);
                style.Setters.Add(new Setter(TextBlock.TextTrimmingProperty, TextTrimming.CharacterEllipsis));
                style.Seal();
                _trimmedDefault = style;
            }

            return _trimmedDefault;
        }
    }

    /// <summary>Styles are shared by many columns, so each is looked at once. Its value is the style itself when it needs no rule.</summary>
    private static readonly ConditionalWeakTable<Style, Style> s_readableOnSelection = new();

    /// <summary><paramref name="style"/> with one more trigger, the last, which gives a selected row's text the color of its cell.</summary>
    internal static Style ReadableOnSelection(Style style) => s_readableOnSelection.GetValue(style, static original =>
    {
        var chain = new List<Style>();
        for (var part = original; part is not null; part = part.BasedOn)
        {
            chain.Insert(0, part);
        }

        var lastColorTrigger = chain.SelectMany(part => part.Triggers).LastOrDefault(trigger => SetsForeground(SettersOf(trigger)));
        if (lastColorTrigger is DataTrigger { Binding: Binding { Path.Path: nameof(DataGridRow.IsSelected) } }
            || (lastColorTrigger is null && !chain.Any(part => SetsForeground(part.Setters))))
        {
            return original;
        }

        var cell = new RelativeSource(RelativeSourceMode.FindAncestor, typeof(DataGridCell), 1);
        var selected = new DataTrigger
        {
            Binding = new Binding(nameof(DataGridCell.IsSelected)) { RelativeSource = cell, FallbackValue = false },
            Value = true,
        };
        selected.Setters.Add(new Setter(TextBlock.ForegroundProperty, new Binding(nameof(Control.Foreground)) { RelativeSource = cell }));
        var readable = new Style(original.TargetType, original);
        readable.Triggers.Add(selected);
        readable.Seal();
        return readable;
    });

    private static bool SetsForeground(SetterBaseCollection? setters) =>
        setters is not null && setters.OfType<Setter>().Any(setter => setter.Property == TextBlock.ForegroundProperty);

    private static SetterBaseCollection? SettersOf(TriggerBase trigger) => trigger switch
    {
        Trigger t => t.Setters,
        DataTrigger t => t.Setters,
        MultiTrigger t => t.Setters,
        MultiDataTrigger t => t.Setters,
        _ => null,
    };

    private static void OnEnabledChanged(DependencyObject d, DependencyPropertyChangedEventArgs e)
    {
        if (d is not DataGrid grid)
        {
            return;
        }

        /* Idempotent: detach first so re-applying the style does not double-subscribe. */
        ((INotifyCollectionChanged)grid.Columns).CollectionChanged -= OnColumnsChanged;
        if ((bool)e.NewValue)
        {
            ((INotifyCollectionChanged)grid.Columns).CollectionChanged += OnColumnsChanged;
            Apply(grid);
        }
    }

    /// <summary>A column added after the grid was styled (a grid whose columns are built in code) gets the same treatment.</summary>
    private static void OnColumnsChanged(object? sender, NotifyCollectionChangedEventArgs e)
    {
        if (e.NewItems is null)
        {
            return;
        }

        foreach (var item in e.NewItems)
        {
            if (item is DataGridTextColumn column)
            {
                Apply(column);
            }
        }
    }

    /// <summary>Gives every text column of <paramref name="grid"/> with no element style of its own the trimmed default, and one with a
    /// style that sets a color the rule for a selected row.</summary>
    internal static void Apply(DataGrid grid)
    {
        foreach (var column in grid.Columns)
        {
            if (column is DataGridTextColumn text)
            {
                Apply(text);
            }
        }
    }

    private static void Apply(DataGridTextColumn column)
    {
        if (column.ReadLocalValue(DataGridBoundColumn.ElementStyleProperty) == DependencyProperty.UnsetValue)
        {
            column.ElementStyle = TrimmedDefaultElementStyle;
        }
        else if (column.ElementStyle is { } own && ReadableOnSelection(own) is var readable && !ReferenceEquals(readable, own))
        {
            column.ElementStyle = readable;
        }
    }
}
