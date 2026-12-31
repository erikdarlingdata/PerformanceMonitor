/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Documents;
using System.Windows.Media;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The "nothing here" text for a grid or chart that came back empty (Lite click-through F15), so a user can tell
/// "nothing happened in this window" from "not collected". It is a <see cref="TextBlock"/> in the SAME grid cell as the
/// surface, in the shared <c>EmptyHint</c> look, made the first time a surface is empty and only toggled afterwards.
/// A <c>*NoDataMessage</c> or other <c>*Message</c> element in the cell, or in the cell of the card the surface sits in, wins
/// while it is visible with text, so one sentence shows at a time.
/// </summary>
public static class EmptyState
{
    /// <summary>What a grid says when its caller gave no wording of its own.</summary>
    public const string DefaultGridText = "No data in this window.";

    /// <summary>The name given to the element this class makes, so it is found again and never doubled.</summary>
    public const string ElementName = "EmptyStateText";

    public static readonly DependencyProperty TextProperty = DependencyProperty.RegisterAttached(
        "Text", typeof(string), typeof(EmptyState), new PropertyMetadata(null));

    /// <summary>The wording a surface shows when empty, set in XAML or code; null means the default.</summary>
    public static string? GetText(DependencyObject element) => (string?)element.GetValue(TextProperty);

    public static void SetText(DependencyObject element, string? value) => element.SetValue(TextProperty, value);

    /// <summary>#13800: the clip of the texts this class draws for a surface, on the surface. A clip hides a text from the mouse too.</summary>
    private static readonly DependencyProperty TextClipProperty = DependencyProperty.RegisterAttached(
        "TextClip", typeof(Geometry), typeof(EmptyState), new PropertyMetadata(null));

    /// <summary>#13800: hides or gives back every text of <paramref name="surface"/>, also one made later: another grid stands in its cell.</summary>
    public static void SetTextsHidden(DependencyObject surface, bool hidden) => surface.SetValue(TextClipProperty, hidden ? Geometry.Empty : null);

    private static void FollowTextClip(TextBlock text, FrameworkElement surface) =>
        text.SetBinding(UIElement.ClipProperty, new Binding { Source = surface, Path = new PropertyPath(TextClipProperty) });

    /// <summary>
    /// Shows the empty-state text over <paramref name="surface"/> when <paramref name="isEmpty"/>, hides it otherwise.
    /// <paramref name="text"/> wins over the surface's attached <see cref="TextProperty"/>, which wins over the default.
    /// <paramref name="clearOfBaseline"/> puts the text near the top for a trend chart that draws a flat zero line when empty.
    /// </summary>
    public static void Show(FrameworkElement surface, bool isEmpty, string? text = null, bool clearOfBaseline = false)
    {
        /* #13885: an answer for a choice that another pick replaced says nothing about the one picked now. */
        if (IsWaiting(surface) && ReadChoice.IsOutdated)
        {
            return;
        }

        /* #8647: a read came back, so the sentence that held the place until it did is done, whichever answer the read gave. */
        ShowLoading(surface, false);

        var anchor = Anchor(surface);
        if (anchor.Parent is not Grid parent)
        {
            return;
        }

        var row = Grid.GetRow(anchor);
        var column = Grid.GetColumn(anchor);

        var existing = parent.Children.OfType<TextBlock>().FirstOrDefault(t => t.Name == ElementName + "_" + SurfaceKey(surface));

        if (existing is null)
        {
            if (!isEmpty)
            {
                return;
            }

            existing = new TextBlock
            {
                Name = ElementName + "_" + SurfaceKey(surface),
                HorizontalAlignment = HorizontalAlignment.Center,
                VerticalAlignment = clearOfBaseline ? VerticalAlignment.Top : VerticalAlignment.Center,
                Margin = clearOfBaseline ? new Thickness(0, 36, 0, 0) : TextMargin(parent),
                TextAlignment = TextAlignment.Center,
                TextWrapping = TextWrapping.Wrap,
                IsHitTestVisible = false,
            };
            existing.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
            Grid.SetRow(existing, row);
            Grid.SetColumn(existing, column);
            Grid.SetRowSpan(existing, Grid.GetRowSpan(anchor));
            Grid.SetColumnSpan(existing, Grid.GetColumnSpan(anchor));
            var messages = MessagesBeside(surface, parent).ToList();
            FollowTextClip(existing, surface);
            parent.Children.Add(existing);
            if (messages.Count > 0)
            {
                YieldTo(existing, messages);
            }
        }

        SetMessage(existing, text ?? GetText(surface) ?? DefaultGridText);
        existing.IsHitTestVisible = existing.ToolTip is not null; // a tooltip needs the mouse
        existing.SetValue(SurfaceEmptyProperty, isEmpty);
        surface.ClearValue(SaysNotLoadedProperty);
        if (!BindingOperations.IsDataBound(existing, UIElement.VisibilityProperty))
        {
            existing.Visibility = isEmpty ? Visibility.Visible : Visibility.Collapsed;
        }
    }

    private static readonly DependencyProperty SurfaceEmptyProperty = DependencyProperty.RegisterAttached(
        "SurfaceEmpty", typeof(bool), typeof(EmptyState), new PropertyMetadata(false));

    /* The cell's own *Message elements appear and go after this call, so the visibility is bound to them (#12805).
       Bindings, not DependencyPropertyDescriptor: see the #8535 note below. */
    private static void YieldTo(TextBlock own, System.Collections.Generic.IReadOnlyList<TextBlock> messages)
    {
        var binding = new MultiBinding { Converter = new SilentCellConverter(), Mode = BindingMode.OneWay };
        binding.Bindings.Add(new Binding { Source = own, Path = new PropertyPath(SurfaceEmptyProperty) });
        foreach (var message in messages)
        {
            binding.Bindings.Add(new Binding { Source = message, Path = new PropertyPath(UIElement.VisibilityProperty) });
            binding.Bindings.Add(new Binding { Source = message, Path = new PropertyPath(TextBlock.TextProperty) });
        }

        BindingOperations.SetBinding(own, UIElement.VisibilityProperty, binding);
    }

    /// <summary>Visible when the surface is empty and no message in the cell is visible with text.</summary>
    private sealed class SilentCellConverter : IMultiValueConverter
    {
        public object Convert(object[] values, Type targetType, object parameter, System.Globalization.CultureInfo culture)
        {
            var show = values[0] is true;
            for (var i = 1; show && i + 1 < values.Length; i += 2)
            {
                show = !(values[i] is Visibility.Visible && !string.IsNullOrWhiteSpace(values[i + 1] as string));
            }

            return show ? Visibility.Visible : Visibility.Collapsed;
        }

        public object[] ConvertBack(object value, Type[] targetTypes, object parameter, System.Globalization.CultureInfo culture)
            => throw new NotSupportedException();
    }

    /// <summary>
    /// #12805: sets a panel message. A long one shows its first sentence, with the whole text as the tooltip and as the
    /// screen reader's help text.
    /// </summary>
    public static void SetMessage(TextBlock block, string? text) => SetShortened(block, text ?? "", null);

    /// <summary>What a block shows for <paramref name="text"/> set through <see cref="SetMessage(TextBlock, string?)"/>.</summary>
    public static string ShownText(string text) => CollectorWords.InWords(ShortText.FirstSentence(text));

    /// <summary><see cref="SetMessage(TextBlock, string?)"/> for a message with a further explanation for the tooltip.</summary>
    public static void SetShortened(TextBlock block, string text, string? detail)
    {
        var shown = ShortText.FirstSentence(text);
        var shortened = shown.Length < text.Length;
        var full = shortened && detail is not null ? text + "\n\n" + detail : shortened ? text : detail;

        /* #12805: the screen says a collector's name as words. The tooltip and help text keep the original. */
        var worded = ShownText(text);
        if (full is null && worded != shown)
        {
            full = text;
        }

        block.Text = worded;

        if (full is null)
        {
            /* Only what an earlier call here put on the block is taken off, so a XAML tooltip stays. */
            if (AutomationProperties.GetHelpText(block).Length > 0)
            {
                block.ClearValue(FrameworkElement.ToolTipProperty);
                block.ClearValue(FrameworkElement.CursorProperty);
                block.ClearValue(AutomationProperties.HelpTextProperty);
                block.ClearValue(UIElement.IsHitTestVisibleProperty);
            }

            return;
        }

        SetDetail(block, full);
    }

    private static void SetDetail(TextBlock block, string full)
    {
        block.ToolTip = new TextBlock { Text = full, TextWrapping = TextWrapping.Wrap, MaxWidth = 520 };
        ToolTipService.SetShowDuration(block, 120000);
        AutomationProperties.SetHelpText(block, full);
        block.Cursor = System.Windows.Input.Cursors.Help;
        block.IsHitTestVisible = true;
    }

    /// <summary>
    /// #12805: adds the first sentence of <paramref name="text"/> to a message set through <see cref="SetMessage(TextBlock, string?)"/>.
    /// The whole of both texts is the tooltip and the help text.
    /// </summary>
    public static void AddMessage(TextBlock block, string text)
    {
        var shown = block.Text;
        var earlier = AutomationProperties.GetHelpText(block) is { Length: > 0 } help ? help : shown;
        var first = CollectorWords.InWords(ShortText.FirstSentence(text, max: 0));
        block.Text = shown.Length == 0 ? first : shown + " " + first;

        var full = earlier.Length == 0 ? text : earlier + "\n\n" + text;
        if (first != text || earlier != shown)
        {
            SetDetail(block, full);
        }
    }

    /// <summary>True while <see cref="Show"/>'s sentence is on screen over <paramref name="surface"/>.</summary>
    public static bool IsShown(FrameworkElement surface)
        => Anchor(surface).Parent is Grid parent
            && parent.Children.OfType<TextBlock>().Any(t => t.Name == ElementName + "_" + SurfaceKey(surface) && t.Visibility == Visibility.Visible);

    /// <summary>What a surface says between the moment its tab is picked and the moment its first read returns (#8647).</summary>
    public const string LoadingText = "Loading...";

    /// <summary>The name given to the loading element this class makes, so it is found again and never doubled.</summary>
    public const string LoadingElementName = "LoadingText";

    /// <summary>
    /// #8647: shows <see cref="LoadingText"/> over <paramref name="surface"/> when <paramref name="loading"/>, hides it
    /// otherwise, in the place and look of <see cref="Show"/>'s sentence. No-op when the surface has no Grid cell.
    /// </summary>
    public static void ShowLoading(FrameworkElement surface, bool loading)
    {
        var anchor = Anchor(surface);
        if (anchor.Parent is not Grid parent)
        {
            return;
        }

        var name = LoadingElementName + "_" + SurfaceKey(surface);
        var existing = parent.Children.OfType<TextBlock>().FirstOrDefault(t => t.Name == name);

        if (existing is null)
        {
            if (!loading)
            {
                return;
            }

            existing = new TextBlock
            {
                Name = name,
                Text = LoadingText,
                HorizontalAlignment = HorizontalAlignment.Center,
                VerticalAlignment = VerticalAlignment.Center,
                Margin = TextMargin(parent),
                TextAlignment = TextAlignment.Center,
                TextWrapping = TextWrapping.Wrap,
                IsHitTestVisible = false,
            };
            existing.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
            Grid.SetRow(existing, Grid.GetRow(anchor));
            Grid.SetColumn(existing, Grid.GetColumn(anchor));
            Grid.SetRowSpan(existing, Grid.GetRowSpan(anchor));
            Grid.SetColumnSpan(existing, Grid.GetColumnSpan(anchor));
            Panel.SetZIndex(existing, 5);
            FollowTextClip(existing, surface);
            parent.Children.Add(existing);
        }

        existing.Visibility = loading ? Visibility.Visible : Visibility.Collapsed;
        surface.SetValue(LoadingShownProperty, loading);
        if (!loading && surface is DataGrid)
        {
            foreach (var message in MessagesBeside(surface, parent).Where(m => m.Clip == Geometry.Empty))
            {
                message.ClearValue(UIElement.ClipProperty);
            }
        }
    }

    /// <summary>True when <see cref="ShowLoading"/> has ever put its text on <paramref name="surface"/>, shown or since hidden.</summary>
    public static bool HasLoadingText(FrameworkElement surface)
        => Anchor(surface).Parent is Grid parent
            && parent.Children.OfType<TextBlock>().Any(t => t.Name == LoadingElementName + "_" + SurfaceKey(surface));

    /// <summary>True while <see cref="LoadingText"/> is on screen over <paramref name="surface"/>.</summary>
    public static bool IsShowingLoading(FrameworkElement surface)
        => Anchor(surface).Parent is Grid parent
            && parent.Children.OfType<TextBlock>().Any(t => t.Name == LoadingElementName + "_" + SurfaceKey(surface) && t.Visibility == Visibility.Visible);

    /// <summary>
    /// #8647, #13885: puts <see cref="LoadingText"/> over a grid that has no rows for <paramref name="choice"/>, and removes it when
    /// a read of that choice assigns some. Rows read for another choice are hidden until then, with their sort and column filters kept.
    /// Asked again for the same choice it does nothing. Returns true when it put the text up.
    /// </summary>
    public static bool ShowLoadingUntilRead(DataGrid grid, object? choice = null)
    {
        var asked = (AskedChoice?)grid.GetValue(AskedChoiceProperty);
        if (asked is not null && Equals(asked.Choice, choice))
        {
            return false;
        }

        grid.SetValue(AskedChoiceProperty, new AskedChoice(choice));
        if (asked is null && grid.ItemsSource is not null)
        {
            return false;
        }

        EnsureCell(grid);
        ShowLoading(grid, true);
        if (!IsWaiting(grid))
        {
            /* #8535: a binding, because its listener stays on the grid and is collected with it. DependencyPropertyDescriptor.AddValueChanged
               keeps the grid, and with it the closed server tab, in a table that lives as long as the process. */
            BindingOperations.SetBinding(grid, RowsArrivedWatchProperty, new Binding
            {
                Source = grid,
                Path = new PropertyPath(ItemsControl.ItemsSourceProperty),
                Mode = BindingMode.OneWay,
            });
            /* After the binding, which reports the rows the grid already has. */
            grid.SetValue(IsWaitingProperty, true);
        }

        if (asked is not null)
        {
            HideOlderAnswer(grid);
        }

        return HasLoadingText(grid);
    }

    /// <summary>#13885: true while <paramref name="grid"/> holds rows of a choice another pick replaced, hidden, and no answer for the new one.</summary>
    public static bool HidesOlderRows(DataGrid grid) => IsWaiting(grid) && (bool)grid.GetValue(RowsHiddenProperty);

    /// <summary>True while <see cref="ShowLoading"/> has its text on the surface.</summary>
    private static readonly DependencyProperty LoadingShownProperty = DependencyProperty.RegisterAttached(
        "LoadingShown", typeof(bool), typeof(EmptyState), new PropertyMetadata(false));

    /// <summary>
    /// #13934: binds <paramref name="text"/> of <paramref name="target"/>, which draws the rows of <paramref name="grid"/> in another form, to what it
    /// says in their place. Null while the grid holds the answer for the picked choice.
    /// </summary>
    internal static void BindWaitText(DependencyObject target, DependencyProperty text, DataGrid grid)
    {
        var binding = new MultiBinding { Converter = new WaitTextConverter(), Mode = BindingMode.OneWay };
        foreach (var state in new[] { IsWaitingProperty, LoadingShownProperty, SaysNotLoadedProperty })
        {
            binding.Bindings.Add(new Binding { Source = grid, Path = new PropertyPath(state) });
        }

        BindingOperations.SetBinding(target, text, binding);
    }

    private sealed class WaitTextConverter : IMultiValueConverter
    {
        public object? Convert(object[] values, Type targetType, object parameter, System.Globalization.CultureInfo culture) =>
            values[0] is not true ? null : values[1] is true ? LoadingText : values[2] is true ? NotLoadedText : "";

        public object[] ConvertBack(object value, Type[] targetTypes, object parameter, System.Globalization.CultureInfo culture)
            => throw new NotSupportedException();
    }

    /// <summary>What a grid says when the pass that should have read it failed as a whole.</summary>
    public const string NotLoadedText = "This did not load.";

    private static readonly DependencyProperty SaysNotLoadedProperty = DependencyProperty.RegisterAttached(
        "SaysNotLoaded", typeof(bool), typeof(EmptyState), new PropertyMetadata(false));

    /// <summary>#13885: ends "Loading..." on a grid whose pass failed. A grid on screen says <see cref="NotLoadedText"/> until its next answer.</summary>
    internal static void EndUnread(DataGrid grid)
    {
        var older = Anchor(grid).Parent is Grid cell ? MessagesBeside(grid, cell).Where(m => m.Clip == Geometry.Empty).ToList() : [];
        ShowLoading(grid, false);
        if (grid.Visibility == Visibility.Visible)
        {
            foreach (var message in older)
            {
                message.SetCurrentValue(UIElement.VisibilityProperty, Visibility.Collapsed); // about the earlier pick, its next read sets it again
            }

            Show(grid, isEmpty: true, NotLoadedText);
            grid.SetValue(SaysNotLoadedProperty, true);
        }
    }

    private static readonly DependencyProperty IsOwnCellProperty = DependencyProperty.RegisterAttached(
        "IsOwnCell", typeof(bool), typeof(EmptyState), new PropertyMetadata(false));

    /// <summary>A cell made by <see cref="EnsureCell"/> is as high as its grid, so the text keeps clear of the column headers.</summary>
    private static Thickness TextMargin(Grid cell) => (bool)cell.GetValue(IsOwnCellProperty) ? new Thickness(0, 36, 0, 8) : new Thickness(0);

    /// <summary>#13885: a grid in a StackPanel, an Expander or another parent that is no <see cref="Grid"/> gets a cell of its own in its place,
    /// so every grid has a place for the texts.</summary>
    private static void EnsureCell(DataGrid grid)
    {
        var anchor = Anchor(grid);
        var cell = new Grid();
        cell.SetValue(IsOwnCellProperty, true);
        switch (anchor.Parent)
        {
            case Grid:
                return;

            case Panel panel:
                var index = panel.Children.IndexOf(anchor);
                panel.Children.RemoveAt(index);
                DockPanel.SetDock(cell, DockPanel.GetDock(anchor));
                cell.Children.Add(anchor);
                panel.Children.Insert(index, cell);
                return;

            case Decorator decorator:
                decorator.Child = null;
                cell.Children.Add(anchor);
                decorator.Child = cell;
                return;

            case ContentControl control when ReferenceEquals(control.Content, anchor):
                control.Content = null;
                cell.Children.Add(anchor);
                control.Content = cell;
                return;
        }
    }

    private sealed record AskedChoice(object? Choice);

    /// <summary>The choice the grid was last asked to show, null before the first time.</summary>
    private static readonly DependencyProperty AskedChoiceProperty = DependencyProperty.RegisterAttached(
        "AskedChoice", typeof(AskedChoice), typeof(EmptyState), new PropertyMetadata(null));

    /// <summary>True from <see cref="ShowLoadingUntilRead"/> until rows of the asked choice arrive, also after a failed read ended the text.</summary>
    private static readonly DependencyProperty IsWaitingProperty = DependencyProperty.RegisterAttached(
        "IsWaiting", typeof(bool), typeof(EmptyState), new PropertyMetadata(false));

    private static readonly DependencyProperty RowsHiddenProperty = DependencyProperty.RegisterAttached(
        "RowsHidden", typeof(bool), typeof(EmptyState), new PropertyMetadata(false));

    private static bool IsWaiting(DependencyObject surface) => (bool)surface.GetValue(IsWaitingProperty);

    /// <summary>Hides the rows, the sentence and the cell's messages of the choice before. The view's filter hides rows from a copy and an export too.</summary>
    private static void HideOlderAnswer(DataGrid grid)
    {
        HideRows(grid);

        if (Anchor(grid).Parent is not Grid parent)
        {
            return;
        }

        foreach (var text in parent.Children.OfType<TextBlock>())
        {
            if (text.Name == ElementName + "_" + SurfaceKey(grid))
            {
                text.SetValue(SurfaceEmptyProperty, false);
                if (!BindingOperations.IsDataBound(text, UIElement.VisibilityProperty))
                {
                    text.Visibility = Visibility.Collapsed;
                }
            }
            else if (text.Name == FilteredOutElementName + "_" + SurfaceKey(grid))
            {
                text.Visibility = Visibility.Collapsed;
            }
        }

        /* While a comparison stands in the cell, the message is the comparison's. */
        var anchor = Anchor(grid);
        if (!parent.Children.OfType<DataGrid>().Any(other => other != grid && other.Visibility == Visibility.Visible
            && Grid.GetRow(other) == Grid.GetRow(anchor) && Grid.GetColumn(other) == Grid.GetColumn(anchor)))
        {
            foreach (var message in MessagesBeside(grid, parent))
            {
                message.Clip = Geometry.Empty; // the message's owner sets its Visibility
            }
        }
    }

    private static void HideRows(DataGrid grid)
    {
        if (!grid.Items.CanFilter)
        {
            return;
        }

        if (((System.ComponentModel.IEditableCollectionView)grid.Items).IsEditingItem)
        {
            grid.CancelEdit(DataGridEditingUnit.Row);
        }

        grid.SetValue(RowsHiddenProperty, true);
        grid.Items.Filter = static _ => false;
    }

    private static System.Collections.Generic.IEnumerable<TextBlock> MessagesBeside(FrameworkElement surface, Grid parent)
    {
        var anchor = Anchor(surface);
        var beside = parent.Children.OfType<TextBlock>().Where(t => t.Name.EndsWith("Message", StringComparison.Ordinal)
            && Grid.GetRow(t) == Grid.GetRow(anchor) && Grid.GetColumn(t) == Grid.GetColumn(anchor));

        /* #14206: in a card the surface's cell is the card's own, and the page's message stands beside the card. */
        return anchor.TemplatedParent is ChartPanel card && Anchor(card).Parent is Grid page ? beside.Concat(MessagesBeside(card, page)) : beside;
    }

    /// <summary>
    /// Bound to a grid's own <see cref="ItemsControl.ItemsSource"/> by <see cref="ShowLoadingUntilRead"/> while the grid waits for rows.
    /// </summary>
    private static readonly DependencyProperty RowsArrivedWatchProperty = DependencyProperty.RegisterAttached(
        "RowsArrivedWatch",
        typeof(object),
        typeof(EmptyState),
        new PropertyMetadata(null, OnRowsArrived));

    private static void OnRowsArrived(DependencyObject d, DependencyPropertyChangedEventArgs e)
    {
        if (e.NewValue is not null && d is DataGrid grid)
        {
            EndWaiting(grid);
        }
    }

    private static void EndWaiting(DataGrid grid)
    {
        if (!IsWaiting(grid))
        {
            return;
        }

        if (ReadChoice.IsOutdated)
        {
            HideRows(grid);
            return;
        }

        grid.SetValue(IsWaitingProperty, false);
        BindingOperations.ClearBinding(grid, RowsArrivedWatchProperty);
        if ((bool)grid.GetValue(RowsHiddenProperty))
        {
            grid.SetValue(RowsHiddenProperty, false);
            grid.Items.Filter = null;
        }

        ShowLoading(grid, false);
        if ((bool)grid.GetValue(SaysNotLoadedProperty))
        {
            Show(grid, isEmpty: false);
        }
    }

    /// <summary>
    /// #13885: gives <paramref name="grid"/> its rows. <paramref name="fromRead"/> false: the rows it has under other column filters, which
    /// ends no wait. A read can answer with the list the grid already holds, which no property change reports.
    /// </summary>
    internal static void SetRows(DataGrid grid, System.Collections.IEnumerable? rows, bool fromRead)
    {
        if (fromRead)
        {
            grid.ItemsSource = rows;
            EndWaiting(grid);
            return;
        }

        var waiting = IsWaiting(grid);
        grid.SetValue(IsWaitingProperty, false);
        grid.ItemsSource = rows;
        grid.SetValue(IsWaitingProperty, waiting);
        if (waiting)
        {
            HideRows(grid);
        }
    }

    /// <summary>The name given to the filtered-out element, so it is found again and never doubled.</summary>
    public const string FilteredOutElementName = "FilteredOutText";

    /// <summary>What a grid says when its column filters hide every row it has (#8187).</summary>
    public const string FilteredOutText = "No rows match the column filters.";

    /// <summary>The link under that text that clears the filters.</summary>
    public const string ClearFiltersLinkText = "Clear filters";

    /// <summary>
    /// #8187: shows <see cref="FilteredOutText"/> with a <see cref="ClearFiltersLinkText"/> link over
    /// <paramref name="surface"/> when <paramref name="allHidden"/>, hides it otherwise. The link runs
    /// <paramref name="clearFilters"/>. Unlike <see cref="Show"/>'s text it takes the mouse. A grid with no rows is
    /// <see cref="Show"/>'s case, never this one.
    /// </summary>
    public static void ShowFilteredOut(FrameworkElement surface, bool allHidden, Action clearFilters)
    {
        var anchor = Anchor(surface);
        if (anchor.Parent is not Grid parent)
        {
            return;
        }

        allHidden = allHidden && !IsWaiting(surface); // #13885: filters set before the read answers apply to its rows
        var name = FilteredOutElementName + "_" + SurfaceKey(surface);
        var existing = parent.Children.OfType<TextBlock>().FirstOrDefault(t => t.Name == name);

        if (existing is null)
        {
            if (!allHidden)
            {
                return;
            }

            var link = new Hyperlink(new Run(ClearFiltersLinkText));
            link.Click += (_, _) => clearFilters();

            existing = new TextBlock
            {
                Name = name,
                HorizontalAlignment = HorizontalAlignment.Center,
                VerticalAlignment = VerticalAlignment.Center,
                TextAlignment = TextAlignment.Center,
                TextWrapping = TextWrapping.Wrap,
            };
            existing.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
            existing.Inlines.Add(new Run(FilteredOutText + " "));
            existing.Inlines.Add(link);
            Grid.SetRow(existing, Grid.GetRow(anchor));
            Grid.SetColumn(existing, Grid.GetColumn(anchor));
            Grid.SetRowSpan(existing, Grid.GetRowSpan(anchor));
            Grid.SetColumnSpan(existing, Grid.GetColumnSpan(anchor));
            FollowTextClip(existing, surface);
            parent.Children.Add(existing);
        }

        existing.Visibility = allHidden ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>#13846: whether the text made for <paramref name="surface"/>, shown or not, is <paramref name="text"/>.</summary>
    public static bool HoldsText(FrameworkElement surface, string text) =>
        Anchor(surface).Parent is Grid parent
        && parent.Children.OfType<TextBlock>().FirstOrDefault(t => t.Name == ElementName + "_" + SurfaceKey(surface))?.Text == ShownText(text);

    /// <summary>A chart is often wrapped in a Border for its margin; the text then sits in the Border's cell. In a card it sits in the
    /// plot's cell, under the card's title.</summary>
    private static FrameworkElement Anchor(FrameworkElement surface)
    {
        FrameworkElement anchor = surface;
        while (anchor.Parent is Border border)
        {
            anchor = border;
        }

        return anchor.Parent is ChartPanel { PlotCell: { } cell } ? cell : anchor;
    }

    /// <summary>Two surfaces in one cell (the Memory Grants charts are stacked by row, but a cell can hold two) each get their own text.</summary>
    private static string SurfaceKey(FrameworkElement surface) =>
        string.IsNullOrEmpty(surface.Name) ? surface.GetHashCode().ToString("x", System.Globalization.CultureInfo.InvariantCulture) : surface.Name;
}
